//! The org's pull requests in one answer: the overview page's summary,
//! stage strip, aging dots, repos, the stale, failure, review and security
//! panels, this week's events and CoderHelm's slice.
//!
//! Every number covers every pull request in the team's repositories:
//! people's, CoderHelm's and other bots'. CoderHelm's are one slice, in
//! `coderhelm` only.
//!
//! - Computed facts only. Thresholds are percentiles of the scope's own
//!   history (`pr_history`): a repository uses its own once it has
//!   [`pr_history::MIN_MERGED_FOR_OWN`] merges in 90 days, else the org's.
//!   Before 8 weeks of history (or while the backfill runs) the external
//!   bands stand beside them, labeled as external.
//! - No rate is shown on fewer than [`MIN_EVENTS`] events.
//! - What isn't stored yet is `null` and named in `missing`, with
//!   `history` (data CoderHelm records going forward, such as main's
//!   checks, findings and run costs, hasn't reported yet; the text says
//!   which) or `few` (recorded, but too few events to rate). Anything the
//!   backfilled history can answer is answered from it: the trends, the
//!   strip's week-over-week change and the review flow need no snapshots.
//!   A source CoderHelm lacks the permission for says so where it appears.
//!   Nothing is estimated.
//! - No per-person count, ranking or duration is ever returned. A GitHub
//!   login appears only as `summary.attention[].owner`, the owner of one
//!   pull request's next move ([`owner_of`]).
//! - The summary's sentences are fixed templates over [`Fact`]s; every
//!   number in them is a fact's value ([`Builder::num`]).
//!
//! Pure: the gateway reads the rows and calls [`build`].

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Value};

use crate::pr_history::{self, Backfill, History, Snapshot, MIN_MERGED_FOR_OWN, MIN_WEEKS_OWN};
use crate::pr_record::{is_bot, is_coderhelm, PrRecord};
use crate::pr_view::{rfc3339, Row};

const HOUR: i64 = 3_600;
const DAY: i64 = 86_400;

/// No rate on fewer events than this.
pub const MIN_EVENTS: usize = 10;
/// A stale clock never fires under one day, so tiny repos still signal.
pub const STALE_FLOOR_SECS: i64 = DAY;
/// Abandoned candidates: no author action for at least this long.
pub const ABANDONED_FLOOR_SECS: i64 = 14 * DAY;
/// Archive candidates: idle this long.
pub const ARCHIVE_SECS: i64 = 30 * DAY;
/// Most aging dots sent (the oldest).
pub const MAX_DOTS: usize = 400;
/// Most repositories in the table.
pub const MAX_REPOS: usize = 300;
/// Large PR: more changed lines than this.
pub const LARGE_LINES: u32 = 400;
/// A wait is mentioned only past this.
pub const WAIT_FLOOR_SECS: i64 = DAY;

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
    /// The scope's daily snapshots, oldest first (org, or the repo).
    pub snaps: &'a [Snapshot],
    /// Each repository's snapshots, oldest first (those read).
    pub repo_snaps: &'a BTreeMap<String, Vec<Snapshot>>,
    pub backfill: &'a [Backfill],
    pub org: Option<&'a str>,
    pub repo: Option<&'a str>,
    pub window_days: i64,
    pub sla: Sla,
    pub now: i64,
    /// Each repository's default-branch CI (`pr_ci`).
    pub main_ci: &'a [crate::pr_ci::MainCi],
    /// CoderHelm's findings per pull request (`pr_findings`).
    pub findings: &'a [crate::pr_findings::PrFindings],
    /// Sensitive paths per repository (`pr_settings`).
    pub settings: &'a crate::pr_settings::PrSettings,
    /// Open security alerts and whether they can be read.
    pub alerts: &'a Alerts,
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

/// One computed fact the summary may be written from.
#[derive(Debug, Clone, PartialEq)]
pub struct Fact {
    pub id: String,
    pub scope: String,
    pub value: f64,
    pub prev: Option<f64>,
    pub weight: f64,
    pub link: Value,
}

/// The windows' parsing: `7d`, `14d`, `28d`; anything else is 7.
pub fn window_days(w: Option<&str>) -> Option<i64> {
    match w.unwrap_or("7d") {
        "7d" => Some(7),
        "14d" => Some(14),
        "28d" => Some(28),
        _ => None,
    }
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
    pr_history::percentile(v, p)
}

fn share(n: usize, d: usize) -> Option<f64> {
    (d >= MIN_EVENTS).then(|| n as f64 / d as f64)
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

fn median(v: &[i64]) -> Option<i64> {
    pct(v, 50)
}

/// The scope's cycle-time percentiles and where they came from.
#[derive(Debug, Clone, Default)]
struct Lines {
    cycle: Option<[i64; 3]>,
    first_review: Option<[i64; 2]>,
    stage_p85: BTreeMap<String, i64>,
    merged: usize,
    inherited: bool,
}

fn lines_of(hist: &[&History], now: i64) -> Lines {
    let cycles: Vec<i64> = hist
        .iter()
        .filter(|h| h.merged_at > now - 90 * DAY)
        .filter_map(|h| h.cycle_secs())
        .collect();
    let first: Vec<i64> = hist
        .iter()
        .filter(|h| h.closed_at > now - 56 * DAY)
        .filter_map(|h| h.first_review_secs())
        .collect();
    let mut stages: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    for h in hist.iter().filter(|h| h.closed_at > now - 90 * DAY) {
        for (i, s) in h.spans.iter().enumerate() {
            if s.stage.is_empty() {
                continue;
            }
            let to = h
                .spans
                .get(i + 1)
                .map(|n| n.from)
                .unwrap_or(h.closed_at.max(h.merged_at));
            stages
                .entry(s.stage.clone())
                .or_default()
                .push((to - s.from).max(0));
        }
    }
    Lines {
        cycle: match (pct(&cycles, 50), pct(&cycles, 85), pct(&cycles, 95)) {
            (Some(a), Some(b), Some(c)) => Some([a, b, c]),
            _ => None,
        },
        first_review: match (pct(&first, 50), pct(&first, 85)) {
            (Some(a), Some(b)) => Some([a, b]),
            _ => None,
        },
        stage_p85: stages
            .into_iter()
            .filter_map(|(k, v)| pct(&v, 85).map(|p| (k, p)))
            .collect(),
        merged: cycles.len(),
        inherited: false,
    }
}

/// The org's lines, or a repository's own once it has enough merges.
fn scope_lines(all: &[&History], org: Option<&str>, repo: Option<&str>, now: i64) -> Lines {
    let org_name = repo
        .and_then(|r| r.split('/').next())
        .or(org)
        .map(str::to_string);
    let org_hist: Vec<&History> = all
        .iter()
        .copied()
        .filter(|h| in_scope(org_name.as_deref(), None, &h.repo))
        .collect();
    let org_lines = lines_of(&org_hist, now);
    let Some(r) = repo else { return org_lines };
    let own_hist: Vec<&History> = org_hist
        .iter()
        .copied()
        .filter(|h| h.repo.eq_ignore_ascii_case(r))
        .collect();
    let own = lines_of(&own_hist, now);
    if own.merged >= MIN_MERGED_FOR_OWN {
        own
    } else {
        Lines {
            inherited: true,
            ..org_lines
        }
    }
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

fn stage(o: &Open) -> &str {
    o.row.stage.as_deref().unwrap_or("")
}

/// The login or team whose move a pull request is, when one person or
/// team holds it: the only place a name appears.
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

/// Who holds the turn and how long they have been idle: only people's
/// actions reset the clock, and the author's and reviewers' clocks are
/// kept apart.
fn idle_of(o: &Open, now: i64) -> Option<(&'static str, i64)> {
    if o.row.turn != "person" && o.row.turn != "you" {
        return None;
    }
    let on_author = o
        .row
        .next
        .from
        .iter()
        .any(|f| f == "author" || f == &format!("person:{}", o.rec.author));
    let clock = if on_author {
        o.rec.last_author_action_at
    } else {
        o.rec.last_reviewer_action_at
    };
    let since = clock.max(o.rec.ready_or_created());
    Some((
        if on_author { "author" } else { "reviewer" },
        (now - since).max(0),
    ))
}

fn stale_threshold(lines: &Lines, stage: &str) -> i64 {
    lines
        .stage_p85
        .get(stage)
        .copied()
        .unwrap_or(STALE_FLOOR_SECS)
        .max(STALE_FLOOR_SECS)
}

fn is_stale(o: &Open, lines: &Lines, now: i64) -> Option<&'static str> {
    let st = stage(o);
    if st.is_empty() || st == "draft" || st == "blocked" {
        return None;
    }
    let (who, idle) = idle_of(o, now)?;
    // The reviewers' side can't be judged when GitHub didn't give the
    // reviews: it is counted apart ([`stale_unjudged`]), never as stale.
    if who == "reviewer" && o.rec.is_unread("reviews") {
        return None;
    }
    (idle > stale_threshold(lines, st)).then_some(who)
}

/// Idle past the stage's p85 on the reviewers' side, but the reviews are
/// unknown: whether it is stale can't be said.
fn stale_unjudged(o: &Open, lines: &Lines, now: i64) -> bool {
    let st = stage(o);
    if st.is_empty() || st == "draft" || st == "blocked" || !o.rec.is_unread("reviews") {
        return false;
    }
    matches!(idle_of(o, now), Some(("reviewer", idle)) if idle > stale_threshold(lines, st))
}

fn is_abandoned(o: &Open, lines: &Lines, now: i64) -> bool {
    if o.rec.draft {
        return false;
    }
    let floor = lines
        .cycle
        .map(|c| c[2])
        .unwrap_or(0)
        .max(ABANDONED_FLOOR_SECS);
    let last_author = o.rec.last_author_action_at.max(o.rec.ready_or_created());
    let unanswered = o
        .rec
        .review_log
        .iter()
        .any(|r| r.human && r.state == "CHANGES_REQUESTED" && r.at > last_author);
    now - last_author > floor && unanswered
}

fn is_zombie(o: &Open, lines: &Lines, now: i64) -> bool {
    let Some(c) = lines.cycle else { return false };
    let last_human = o
        .rec
        .last_author_action_at
        .max(o.rec.last_reviewer_action_at);
    age(o, now) > c[2] && now - last_human > c[1] && o.rec.last_bot_event_at > now - c[1]
}

fn band(age: i64, lines: &Lines) -> Value {
    match lines.cycle {
        Some([_, _, p95]) if age > p95 => json!("p95"),
        Some([_, p85, _]) if age > p85 => json!("p85"),
        Some([p50, _, _]) if age > p50 => json!("p50"),
        _ => Value::Null,
    }
}

fn past_p85(o: &Open, lines: &Lines, now: i64) -> bool {
    !o.rec.draft && lines.cycle.is_some_and(|c| age(o, now) > c[1])
}

/// The snapshot nearest to `days` ago, when one exists within two days.
fn snap_at(snaps: &[Snapshot], now: i64, days: i64) -> Option<&Snapshot> {
    let want = now - days * DAY;
    snaps
        .iter()
        .filter_map(|s| {
            let t = chrono::NaiveDate::parse_from_str(&s.day, "%Y-%m-%d")
                .ok()?
                .and_hms_opt(12, 0, 0)?
                .and_utc()
                .timestamp();
            Some((s, (t - want).abs()))
        })
        .filter(|(_, d)| *d <= 2 * DAY)
        .min_by_key(|(_, d)| *d)
        .map(|(s, _)| s)
}

/// Eight weekly values of a snapshot field, oldest first, when at least two
/// weeks have one.
fn weekly(snaps: &[Snapshot], now: i64, f: impl Fn(&Snapshot) -> u32) -> Option<Vec<u32>> {
    let v: Vec<u32> = (0..8)
        .rev()
        .filter_map(|w| snap_at(snaps, now, w * 7).map(&f))
        .collect();
    (v.len() >= 2).then_some(v)
}

/// The previous 8 weekly values (not this week), min and max, when all 8 exist.
fn range8(snaps: &[Snapshot], now: i64, f: impl Fn(&Snapshot) -> u32) -> Option<(u32, u32)> {
    let v: Vec<u32> = (1..=8)
        .filter_map(|w| snap_at(snaps, now, w * 7).map(&f))
        .collect();
    (v.len() == 8).then(|| (*v.iter().min().unwrap(), *v.iter().max().unwrap()))
}

fn author_kind(login: &str) -> &'static str {
    pr_history::author_type(login)
}

/// "2026-01-05" for a time (UTC); the one day format the overview's parts share.
pub(crate) fn day_of(t: i64) -> String {
    chrono::DateTime::from_timestamp(t, 0)
        .map(|d| d.format("%Y-%m-%d").to_string())
        .unwrap_or_default()
}

fn gh_search(org: &str, q: &str) -> Value {
    let query = format!("is:pr org:{org} {q}");
    json!({"github": format!("https://github.com/pulls?q={}", urlencode(&query))})
}

fn urlencode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

fn list(q: &str) -> Value {
    json!({"list": q})
}

/// Collects facts while the summary is written, so every number in a
/// sentence is a fact's value.
#[derive(Default)]
pub struct Builder {
    pub facts: Vec<Fact>,
}

impl Builder {
    /// A number in a sentence: records the fact and returns the part.
    pub fn num(&mut self, id: &str, scope: &str, value: f64, unit: &str, link: Value) -> Value {
        self.fact(id, scope, value, None, 0.0, link.clone());
        json!({"n": value, "unit": unit, "fact": id, "link": link})
    }

    pub fn fact(
        &mut self,
        id: &str,
        scope: &str,
        value: f64,
        prev: Option<f64>,
        weight: f64,
        link: Value,
    ) {
        if let Some(f) = self
            .facts
            .iter_mut()
            .find(|f| f.id == id && f.scope == scope)
        {
            f.weight = f.weight.max(weight);
            if prev.is_some() {
                f.prev = prev;
            }
            return;
        }
        self.facts.push(Fact {
            id: id.into(),
            scope: scope.into(),
            value,
            prev,
            weight,
            link,
        });
    }
}

fn t(s: impl Into<String>) -> Value {
    json!({"t": s.into()})
}

/// "11h", "3.1d": the words a sentence uses for a duration.
pub fn dur_words(secs: i64) -> String {
    if secs < HOUR {
        format!("{}m", (secs / 60).max(1))
    } else if secs < DAY {
        format!("{}h", (secs + HOUR / 2) / HOUR)
    } else {
        let d = secs as f64 / DAY as f64;
        if d < 10.0 {
            format!("{:.1}d", d)
        } else {
            format!("{}d", d.round() as i64)
        }
    }
}

/// The whole overview.
pub fn build(i: &Input) -> Value {
    let now = i.now;
    let w = i.window_days.max(1) * DAY;
    let since = now - w;
    let prev_since = now - 2 * w;
    let scope_name = i
        .repo
        .map(str::to_string)
        .or(i.org.map(str::to_string))
        .unwrap_or_else(|| "all".into());
    let org_name = i
        .repo
        .and_then(|r| r.split('/').next())
        .or(i.org)
        .unwrap_or("")
        .to_string();
    let mut missing: Vec<Value> = Vec::new();
    let mut miss = |path: &str, reason: &str, text: &str| {
        missing.push(json!({"path": path, "reason": reason, "text": text}));
    };

    let all_hist: Vec<&History> = i.hist.iter().collect();
    let hist: Vec<&History> = i
        .hist
        .iter()
        .filter(|h| in_scope(i.org, i.repo, &h.repo))
        .collect();
    let open: Vec<&Open> = i
        .open
        .iter()
        .filter(|o| in_scope(i.org, i.repo, &o.rec.repo) && o.rec.is_open())
        .collect();
    let lines = scope_lines(&all_hist, i.org, i.repo, now);

    // ── History: how much there is, and whether the backfill is done ──
    let first_seen = hist
        .iter()
        .map(|h| h.created_at)
        .chain(open.iter().map(|o| o.rec.created_at))
        .filter(|t| *t > 0)
        .min()
        .unwrap_or(now);
    let backfills: Vec<&Backfill> = i
        .backfill
        .iter()
        .filter(|b| org_name.is_empty() || b.owner.eq_ignore_ascii_case(&org_name))
        .collect();
    let backfill_done = !backfills.is_empty() && backfills.iter().all(|b| b.done);
    let history_secs = (now - first_seen).max(0);
    let young = !backfill_done || history_secs < MIN_WEEKS_OWN * 7 * DAY;
    let bf_repos: BTreeSet<String> = backfills
        .iter()
        .flat_map(|b| b.repos.keys().cloned())
        .collect();
    let backfill = if backfills.is_empty() {
        Value::Null
    } else {
        let months = pr_history::BACKFILL_MONTHS;
        let read = backfills
            .iter()
            .map(|b| b.months_read.min(months))
            .min()
            .unwrap_or(0);
        json!({
            "repos": bf_repos.len().max(1),
            "repos_read": if backfill_done { bf_repos.len().max(1) } else { bf_repos.len() },
            "months": months,
            "months_read": read,
            "done": backfill_done,
            "days": (months as i64) * 30,
            "held": backfills.iter().any(|b| b.paused_until > now),
        })
    };
    if !backfill_done {
        miss(
            "history",
            "history",
            "Not enough history yet: CoderHelm is still reading merged and closed pull requests back from GitHub.",
        );
    }

    // ── Thresholds ──
    if lines.cycle.is_none() {
        miss(
            "thresholds.cycle",
            "few",
            "Too few yet: no merged pull requests in 90 days to take percentiles from.",
        );
    }
    let thresholds = json!({
        "scope": if i.repo.is_some() && !lines.inherited { "repo" } else { "org" },
        "inherited": lines.inherited,
        "min_merged": MIN_MERGED_FOR_OWN,
        "min_weeks": MIN_WEEKS_OWN,
        "external": young,
        "cycle": lines.cycle.map(|c| json!({"p50": c[0], "p85": c[1], "p95": c[2]})),
        "first_review": lines.first_review.map(|c| json!({"p50": c[0], "p85": c[1]})),
        "bands": [
            {"key": "linearb_elite_cycle", "label": "LinearB elite cycle time (p75)", "secs": 25 * HOUR, "source": "LinearB benchmarks"},
            {"key": "google_review", "label": "Google whole review (median)", "secs": 4 * HOUR, "source": "Sadowski et al."}
        ],
        "rule": format!("p85 of ready-to-merge over 90 days; a repo with fewer than {MIN_MERGED_FOR_OWN} merges uses the org's; before {MIN_WEEKS_OWN} weeks of history the external bands stand beside it, labeled as external."),
    });

    // ── Strip ──
    const STAGES: [(&str, &str); 6] = [
        ("draft", "Draft"),
        ("first_review", "Waiting for first review"),
        ("in_review", "In review"),
        ("blocked", "Blocked"),
        ("coderhelm_working", "CoderHelm working"),
        ("approved", "Approved, not merged"),
    ];
    let week_ago = snap_at(i.snaps, now, 7);
    // The trends, from history alone; the strip's week-over-week change and
    // its 8 weeks fall back to them when no snapshot is that old.
    let open_recs: Vec<&PrRecord> = open.iter().map(|o| &o.rec).collect();
    let (trends, flow_days) = crate::pr_trends::trends(&hist, &open_recs, now);
    let split_ix = flow_days
        .iter()
        .rposition(|d| d.unknown > 0)
        .map(|x| x + 1)
        .unwrap_or(0);
    let flow_back = |back: usize| -> Option<&crate::pr_trends::FlowDay> {
        let ix = flow_days.len().checked_sub(1 + back)?;
        (ix >= split_ix).then(|| &flow_days[ix])
    };
    let mut strip = Vec::new();
    for (code, label) in STAGES {
        let n = open.iter().filter(|o| stage(o) == code).count() as u32;
        let delta = week_ago
            .map(|s| n as i64 - *s.stages.get(code).unwrap_or(&0) as i64)
            .or_else(|| flow_back(7).map(|d| n as i64 - *d.stages.get(code).unwrap_or(&0) as i64));
        if delta.is_none() {
            miss(
                &format!("strip.{code}.delta"),
                "history",
                "Not enough history yet: the stage change log doesn't reach back 7 days.",
            );
        }
        strip.push(json!({
            "stage": code,
            "label": label,
            "count": n,
            "delta": delta,
            "spark": weekly(i.snaps, now, |s| *s.stages.get(code).unwrap_or(&0)).or_else(|| {
                let v: Vec<u32> = (0..8).rev().filter_map(|w| flow_back(w * 7).map(|d| *d.stages.get(code).unwrap_or(&0))).collect();
                (v.len() >= 2).then_some(v)
            }),
            "past_p85": open.iter().filter(|o| stage(o) == code && past_p85(o, &lines, now)).count(),
            "link": list(&format!("stage={code}")),
        }));
    }
    let open_n = open.iter().filter(|o| !o.rec.draft).count();
    let drafts = open.len() - open_n;
    let nobody = open
        .iter()
        .filter(|o| o.row.next.from.is_empty() || o.row.next.from.iter().all(|f| f == "nobody"))
        .count();
    let turns = json!({
        "person": open.iter().filter(|o| o.row.turn == "person" || o.row.turn == "you").count(),
        "coderhelm": open.iter().filter(|o| o.row.turn == "coderhelm").count(),
        "machines": open.iter().filter(|o| o.row.turn == "machines").count(),
        "nobody": nobody,
    });
    let decisions: Vec<&&Open> = open
        .iter()
        .filter(|o| o.row.state == "needs_decision")
        .collect();
    let needs_decision = json!({
        "count": decisions.len(),
        "oldest_secs": decisions.iter().map(|o| age(o, now)).max(),
        "link": list("view=needs_decision"),
    });

    // ── Conditions and the Stale panel ──
    let stale: Vec<(&&Open, &str)> = open
        .iter()
        .filter_map(|o| is_stale(o, &lines, now).map(|w| (o, w)))
        .collect();
    let abandoned: Vec<&&Open> = open
        .iter()
        .filter(|o| is_abandoned(o, &lines, now))
        .collect();
    let zombie = lines
        .cycle
        .map(|_| open.iter().filter(|o| is_zombie(o, &lines, now)).count());
    if zombie.is_none() {
        miss(
            "conditions.zombie",
            "few",
            "Too few yet: a zombie is open past the p95 cycle time.",
        );
        miss(
            "stale.zombie",
            "few",
            "Too few yet: a zombie is open past the p95 cycle time.",
        );
    }
    let overlaps: Vec<i64> = hist
        .iter()
        .filter(|h| h.merged && h.drift_overlap > 0)
        .map(|h| h.drift_overlap as i64)
        .collect();
    let drift_p85 = (overlaps.len() >= MIN_EVENTS)
        .then(|| pct(&overlaps, 85))
        .flatten();
    let mut drifting: Vec<&&Open> = match drift_p85 {
        Some(p) => open
            .iter()
            .filter(|o| (o.rec.drift_overlap as i64) >= p && o.rec.drift_overlap > 0)
            .collect(),
        None => Vec::new(),
    };
    drifting.sort_by_key(|o| std::cmp::Reverse(o.rec.drift_overlap));
    if drift_p85.is_none() {
        miss(
            "conditions.high_drift",
            "few",
            "Too few yet: drift is judged against the p85 at merge, over 10 or more merges.",
        );
        miss(
            "stale.drift",
            "few",
            "Too few yet: drift is judged against the p85 at merge, over 10 or more merges.",
        );
    }
    let stale_unknown = open
        .iter()
        .filter(|o| stale_unjudged(o, &lines, now))
        .count();
    let stale_prev = week_ago.map(|_| Value::Null);
    let _ = stale_prev;
    let on_author = stale.iter().filter(|(_, w)| *w == "author").count();
    let main_of = |repo: &str| i.main_ci.iter().find(|m| m.repo.eq_ignore_ascii_case(repo));
    let blocked_main: BTreeSet<String> = open
        .iter()
        .filter(|o| main_of(&o.rec.repo).is_some_and(|m| crate::pr_ci::blocked_by_main(&o.rec, m)))
        .map(|o| o.row.key.clone())
        .collect();
    let conditions = json!({
        "stale": {"count": stale.len(), "delta": Value::Null, "author": on_author, "reviewer": stale.len() - on_author, "unknown": stale_unknown},
        "abandoned": abandoned.len(),
        "zombie": zombie,
        "high_drift": drift_p85.map(|_| drifting.len()),
        "blocked_by_main": (!i.main_ci.is_empty()).then_some(blocked_main.len()),
    });
    if i.main_ci.is_empty() {
        miss(
            "conditions.blocked_by_main",
            "history",
            "No default-branch checks have reported since CoderHelm began recording them.",
        );
    }
    let drafts_ages: Vec<i64> = open
        .iter()
        .filter(|o| o.rec.draft)
        .map(|o| age(o, now))
        .collect();
    let past_usual = open.iter().filter(|o| past_p85(o, &lines, now)).count();
    let stale_panel = json!({
        "stale": stale.len(),
        "unknown": stale_unknown,
        "past_usual": lines.cycle.map(|_| past_usual),
        "on_author": on_author,
        "on_reviewer": stale.len() - on_author,
        "abandoned": {"count": abandoned.len(), "oldest_secs": abandoned.iter().map(|o| age(o, now)).max()},
        "zombie": zombie,
        "drift": drift_p85.map(|_| drifting.iter().take(3).map(|o| json!({"key": o.row.key, "overlapping": o.rec.drift_overlap})).collect::<Vec<_>>()),
        "draft_p85_secs": pct(&drafts_ages, 85),
        "archive_candidates": open.iter().filter(|o| !o.rec.draft && idle_of(o, now).is_some_and(|(_, s)| s >= ARCHIVE_SECS)).count(),
    });

    // ── Aging dots ──
    let mut by_age: Vec<&&Open> = open.iter().collect();
    by_age.sort_by_key(|o| std::cmp::Reverse(age(o, now)));
    let dots: Vec<Value> = by_age
        .iter()
        .take(MAX_DOTS)
        .map(|o| {
            let a = age(o, now);
            json!({
                "key": o.row.key,
                "repo": o.rec.repo,
                "number": o.rec.number,
                "title": o.rec.title,
                "stage": stage(o),
                "state": o.row.state,
                "state_label": o.row.state_label,
                "age_secs": a,
                "coderhelm": o.rec.author_is_coderhelm(),
                "author_type": author_kind(&o.rec.author),
                "band": band(a, &lines),
                "idle": is_stale(o, &lines, now).is_some(),
                "main_blocked": blocked_main.contains(&o.row.key),
            })
        })
        .collect();

    // ── Windows over history ──
    let merged_in = |h: &&History, a: i64, b: i64| h.merged && h.merged_at > a && h.merged_at <= b;
    let merged_w: Vec<&History> = hist
        .iter()
        .copied()
        .filter(|h| merged_in(h, since, now))
        .collect();
    let merged_prev: Vec<&History> = hist
        .iter()
        .copied()
        .filter(|h| merged_in(h, prev_since, since))
        .collect();
    // Over the pull requests whose reviews GitHub gave: one whose reviews
    // are unknown is neither human-approved nor unreviewed.
    let human_share = |v: &[&History]| {
        let known: Vec<&&History> = v.iter().filter(|h| !h.reviews_unknown()).collect();
        share(
            known
                .iter()
                .filter(|h| h.coverage == "human_approved")
                .count(),
            known.len(),
        )
    };

    // ── Repos ──
    let mut repo_names: BTreeSet<String> = BTreeSet::new();
    for o in &open {
        repo_names.insert(o.rec.repo.clone());
    }
    for h in &hist {
        if h.closed_at > now - 56 * DAY {
            repo_names.insert(h.repo.clone());
        }
    }
    for r in &bf_repos {
        if in_scope(i.org, i.repo, r) {
            repo_names.insert(r.clone());
        }
    }
    let total_open = open.len().max(1);
    let mut repos: Vec<Value> = Vec::new();
    let mut org_health = ("quiet", 0u8);
    let mut obligation_anywhere = false;
    let rank = |h: &str| match h {
        "slipping" => 3u8,
        "at_risk" => 2,
        "healthy" => 1,
        _ => 0,
    };
    for name in repo_names.iter().take(MAX_REPOS) {
        let ro: Vec<&&Open> = open
            .iter()
            .filter(|o| o.rec.repo.eq_ignore_ascii_case(name))
            .collect();
        let rh: Vec<&History> = all_hist
            .iter()
            .copied()
            .filter(|h| h.repo.eq_ignore_ascii_case(name))
            .collect();
        let rl = scope_lines(&all_hist, None, Some(name), now);
        let mut stages = BTreeMap::new();
        for o in &ro {
            *stages.entry(stage(o).to_string()).or_insert(0u32) += 1;
        }
        let past = ro.iter().filter(|o| past_p85(o, &rl, now)).count() as u32;
        let snaps = i.repo_snaps.get(name).map(Vec::as_slice).unwrap_or(&[]);
        let past_delta = snap_at(snaps, now, 7).map(|s| past as i64 - s.past_p85 as i64);
        let first: Vec<i64> = rh
            .iter()
            .filter(|h| h.closed_at > now - 56 * DAY)
            .filter_map(|h| h.first_review_secs())
            .collect();
        let arrivals = ro
            .iter()
            .filter(|o| o.rec.ready_or_created() > since)
            .count()
            + rh.iter().filter(|h| h.ready_at > since).count();
        let rm: Vec<&History> = rh
            .iter()
            .copied()
            .filter(|h| merged_in(h, since, now))
            .collect();
        let rm_prev: Vec<&History> = rh
            .iter()
            .copied()
            .filter(|h| merged_in(h, prev_since, since))
            .collect();
        let reverts = rh
            .iter()
            .filter(|h| {
                h.reverted_by
                    .as_ref()
                    .is_some_and(|(_, _, t)| *t > now - 14 * DAY)
            })
            .count();
        let reworked = rm.iter().filter(|h| h.reworked()).count();
        let ci_n: Vec<&History> = rh
            .iter()
            .copied()
            .filter(|h| h.closed_at > since && !h.check_log.is_empty())
            .collect();
        let ci_first = share(
            ci_n.iter().filter(|h| first_try_green(h)).count(),
            ci_n.len(),
        );
        let large = share(
            rm.iter()
                .filter(|h| h.additions + h.deletions > LARGE_LINES)
                .count(),
            rm.len(),
        );
        let sec: Vec<(&str, i64)> = ro
            .iter()
            .filter(|o| o.rec.category == "security")
            .filter(|o| age(o, now) > i.sla.days(&o.rec.severity) * DAY)
            .map(|o| (o.rec.severity.as_str(), age(o, now)))
            .collect();
        let worst = ["critical", "high", "medium", "low"].into_iter().find(|s| {
            sec.iter().any(|(x, _)| {
                x == s || (*s == "low" && !["critical", "high", "medium"].contains(x))
            })
        });
        let bypass_unreviewed = rm
            .iter()
            .filter(|h| h.bypass.is_some() && !h.reviews_unknown() && !reviewed_after(h))
            .count();
        let unknown_reviews = rm.iter().filter(|h| h.reviews_unknown()).count();
        let quiet = ro.is_empty() && arrivals == 0 && rm.is_empty();
        let past_range = range8(snaps, now, |s| s.past_p85);
        let merges_range = range8(snaps, now, |s| s.merges);
        let main = main_of(name);
        let red_now = main.and_then(|m| m.red_now());
        let red_secs = main.map(|m| m.red_within(since, now).0);
        let obligation =
            sec.iter().any(|(s, _)| *s == "critical") || bypass_unreviewed > 0 || red_now.is_some();
        let out_of_range = past_range.is_some_and(|(_, hi)| past > hi)
            || merges_range.is_some_and(|(lo, _)| (rm.len() as u32) < lo);
        let health = if quiet {
            "quiet"
        } else if obligation {
            "slipping"
        } else if out_of_range {
            "at_risk"
        } else {
            "healthy"
        };
        let mut flags: Vec<String> = Vec::new();
        if let Some(wst) = worst {
            flags.push(format!("{} {wst} past SLA", sec.len()));
        }
        if bypass_unreviewed > 0 {
            flags.push(format!("{bypass_unreviewed} bypass, no review after"));
        }
        if let Some(e) = red_now {
            flags.push(format!("main red now on {}", e.checks.join(", ")));
        } else if let Some(secs) = red_secs.filter(|s| *s > 0) {
            flags.push(format!("main red {}", dur_words(secs)));
        }
        if reverts > 0 {
            flags.push(format!(
                "{reverts} revert{}",
                if reverts == 1 { "" } else { "s" }
            ));
        }
        if let Some(p) = past_range.filter(|(_, hi)| past > *hi) {
            flags.push(format!("{past} past usual (8 wk {} to {})", p.0, p.1));
        }
        let short = name.split('/').nth(1).unwrap_or(name);
        let why = if quiet {
            format!("No pull request activity in {short} in the window.")
        } else if flags.is_empty() {
            if past_range.is_none() {
                format!("Nothing breached; {short} has no 8-week range yet to judge against.")
            } else {
                format!("Nothing breached, and every number is inside {short}'s 8-week range.")
            }
        } else {
            flags.join("; ")
        };
        if obligation {
            obligation_anywhere = true;
        }
        if ro.len() * 10 >= total_open && rank(health) > org_health.1 {
            org_health = (health, rank(health));
        }
        repos.push(json!({
            "repo": name,
            "open": ro.len(),
            "stages": stages,
            "past_p85": past,
            "past_p85_delta": past_delta,
            "first_review": match (pct(&first, 50), pct(&first, 85)) { (Some(a), Some(b)) => json!({"p50": a, "p85": b}), _ => Value::Null },
            "arrivals": arrivals,
            "merges": rm.len(),
            "spark": weekly(snaps, now, |s| s.open),
            "oldest_secs": ro.iter().map(|o| age(o, now)).max(),
            "reworked": reworked,
            "stale": ro.iter().filter(|o| is_stale(o, &rl, now).is_some()).count(),
            "abandoned": ro.iter().filter(|o| is_abandoned(o, &rl, now)).count(),
            "human_reviewed": human_share(&rm).map(round3),
            "human_reviewed_delta": match (human_share(&rm), human_share(&rm_prev)) { (Some(a), Some(b)) => json!(round3(a - b)), _ => Value::Null },
            "ci_first_try": ci_first.map(round3),
            "main_red_secs": red_secs,
            "reverts": reverts,
            "large_share": large.map(round3),
            "security_past_sla": worst.map(|w| json!({"count": sec.len(), "worst": w})),
            "bypasses_unreviewed": bypass_unreviewed,
            "reviews_unavailable": unknown_reviews,
            "flags": flags,
            "health": health,
            "why": why,
            "inherited": rl.inherited,
            "link": {"overview": format!("repo={name}")},
        }));
    }
    let hrank = |v: &Value| rank(v["health"].as_str().unwrap_or(""));
    repos.sort_by(|a, b| {
        hrank(b)
            .cmp(&hrank(a))
            .then(b["past_p85"].as_u64().cmp(&a["past_p85"].as_u64()))
            .then(b["oldest_secs"].as_i64().cmp(&a["oldest_secs"].as_i64()))
    });
    if obligation_anywhere {
        org_health = ("slipping", 3);
    }

    // ── Review health ──
    let human_reviews_in = |a: i64, b: i64| -> Vec<(String, i64)> {
        let mut v = Vec::new();
        for (log, _repo) in open
            .iter()
            .map(|o| (&o.rec.review_log, &o.rec.repo))
            .chain(hist.iter().map(|h| (&h.review_log, &h.repo)))
        {
            for r in log.iter().filter(|r| r.human && r.at > a && r.at <= b) {
                v.push((r.who.to_ascii_lowercase(), r.at));
            }
        }
        v
    };
    let top20 = |rev: &[(String, i64)]| -> Option<(f64, usize)> {
        let mut per: BTreeMap<&str, usize> = BTreeMap::new();
        for (who, _) in rev {
            *per.entry(who.as_str()).or_default() += 1;
        }
        if rev.len() < MIN_EVENTS || per.len() < 5 {
            return None;
        }
        let mut counts: Vec<usize> = per.values().copied().collect();
        counts.sort_unstable_by(|a, b| b.cmp(a));
        let k = (counts.len() as f64 * 0.2).ceil() as usize;
        Some((
            counts.iter().take(k).sum::<usize>() as f64 / rev.len() as f64,
            per.len(),
        ))
    };
    // What GitHub would not give, over the last 8 weeks and the open pull
    // requests: counted by kind, never read as zero.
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
    let (rev_n, rev_repos) = unread_in("reviews");
    let (chk_n, chk_repos) = unread_in("checks");
    let (rul_n, rul_repos) = unread_in("rules");
    let reviews_unavailable = rev_n > 0;
    let rev30 = human_reviews_in(now - 30 * DAY, now);
    let rev30_prev = human_reviews_in(now - 60 * DAY, now - 30 * DAY);
    let conc = top20(&rev30);
    let conc_prev = top20(&rev30_prev);
    if conc.is_none() {
        miss("review.concentration", "few", "Too few yet: concentration needs 10 or more reviews by people, from 5 or more reviewers, in 30 days.");
    }
    let requests_w = open
        .iter()
        .flat_map(|o| o.rec.request_log.iter())
        .chain(hist.iter().flat_map(|h| h.request_log.iter()))
        .filter(|r| r.at > since)
        .count() as i64;
    let done_w = human_reviews_in(since, now).len() as i64;
    let flow = weekly(i.snaps, now, |s| s.review_requests).zip(weekly(i.snaps, now, |s| s.reviews_done)).map(|(a, b)| {
        a.iter()
            .zip(b.iter())
            .enumerate()
            .map(|(k, (r, d))| json!({"week": day_of(now - (a.len() as i64 - 1 - k as i64) * 7 * DAY), "requests": r, "done": d}))
            .collect::<Vec<_>>()
    });
    // Without snapshots, the same weekly counts from the pull requests' own
    // request and review logs (closed ones included, so the backfill counts).
    let flow = flow.or_else(|| {
        let weeks: Vec<Value> = (0..8i64)
            .rev()
            .map(|k| {
                let (b, a) = (now - k * 7 * DAY, now - (k + 1) * 7 * DAY);
                let requests = open
                    .iter()
                    .flat_map(|o| o.rec.request_log.iter())
                    .chain(hist.iter().flat_map(|h| h.request_log.iter()))
                    .filter(|r| r.at > a && r.at <= b)
                    .count();
                json!({"week": day_of(b), "requests": requests, "done": human_reviews_in(a, b).len()})
            })
            .collect();
        let any = weeks.iter().any(|w| w["requests"].as_u64().unwrap_or(0) + w["done"].as_u64().unwrap_or(0) > 0);
        any.then_some(weeks)
    });
    if flow.is_none() {
        miss(
            "review.flow",
            "few",
            "Too few yet: no review requests or reviews by people in 8 weeks.",
        );
    }
    let mut cov = BTreeMap::from([
        ("human_approved", 0usize),
        ("ai_only", 0),
        ("non_owner_on_owned", 0),
        ("bypass_or_exempt", 0),
        ("no_review", 0),
    ]);
    let unknown_cov = merged_w.iter().filter(|h| h.reviews_unknown()).count();
    for h in merged_w.iter().filter(|h| !h.reviews_unknown()) {
        *cov.entry(match h.coverage.as_str() {
            "human_approved" => "human_approved",
            "ai_only" => "ai_only",
            "non_owner_on_owned" => "non_owner_on_owned",
            "bypass_or_exempt" => "bypass_or_exempt",
            _ => "no_review",
        })
        .or_default() += 1;
    }
    let any_first: Vec<i64> = hist
        .iter()
        .filter(|h| h.closed_at > now - 56 * DAY && h.ready_at > 0)
        .filter_map(|h| {
            h.review_log
                .iter()
                .filter(|r| r.who != h.author)
                .map(|r| r.at)
                .min()
                .map(|t| (t - h.ready_at).max(0))
        })
        .collect();
    let size_bucket = |n: u32| {
        if n < 50 {
            "small"
        } else if n <= LARGE_LINES {
            "medium"
        } else {
            "large"
        }
    };
    let mut stamp: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
    let mut waits: BTreeMap<&str, Vec<i64>> = BTreeMap::new();
    for h in hist.iter().filter(|h| h.closed_at > now - 90 * DAY) {
        for r in h
            .review_log
            .iter()
            .filter(|r| r.human && r.state == "APPROVED")
        {
            if let Some(req) = h
                .request_log
                .iter()
                .filter(|q| q.at <= r.at)
                .map(|q| q.at)
                .max()
            {
                waits
                    .entry(size_bucket(h.additions + h.deletions))
                    .or_default()
                    .push(r.at - req);
            }
        }
    }
    for h in &merged_w {
        let b = size_bucket(h.additions + h.deletions);
        let p10 = waits
            .get(b)
            .and_then(|v| (v.len() >= MIN_EVENTS).then(|| pct(v, 10)).flatten());
        for r in h
            .review_log
            .iter()
            .filter(|r| r.human && r.state == "APPROVED")
        {
            let e = stamp.entry(b).or_default();
            e.1 += 1;
            let req = h
                .request_log
                .iter()
                .filter(|q| q.at <= r.at)
                .map(|q| q.at)
                .max();
            if let (Some(p), Some(q)) = (p10, req) {
                if !r.has_body && r.at - q < p {
                    e.0 += 1;
                }
            }
        }
    }
    let stamp_of = |b: &str| stamp.get(b).and_then(|(n, d)| share(*n, *d)).map(round3);
    let queue_open: Vec<i64> = open
        .iter()
        .filter(|o| stage(o) == "first_review" && !o.rec.is_unread("reviews"))
        .map(|o| age(o, now))
        .collect();
    let queue_unknown = open
        .iter()
        .filter(|o| stage(o) == "first_review" && o.rec.is_unread("reviews"))
        .count();
    let sizes = |v: &[&History]| -> Vec<i64> {
        v.iter()
            .map(|h| (h.additions + h.deletions) as i64)
            .collect()
    };
    let funnel = crate::pr_findings::funnel(
        i.findings
            .iter()
            .filter(|f| in_scope(i.org, i.repo, &f.repo)),
        since,
        now,
    );
    // Paths one reviewer covers: 90 days of merges, per directory (two
    // levels), the busiest reviewer's share of human reviews on 10 or more
    // pull requests. The path is shown, never the person.
    // Changed files are kept from now on; older rows have none, and their
    // zero would read as "none found".
    let files_known = merged_w.iter().any(|h| !h.files.is_empty());
    if !files_known {
        for path in [
            "review.single_reviewer_paths",
            "security.sensitive_without_owner",
        ] {
            miss(path, "history", "Not enough history yet: the files a merged pull request changed are kept from this release on.");
        }
    }
    let single_paths: Vec<Value> = {
        // (repo, directory): the pull requests, and human reviews per reviewer.
        type PathReviews = (BTreeSet<u64>, BTreeMap<String, usize>);
        let mut per: BTreeMap<(String, String), PathReviews> = BTreeMap::new();
        for h in hist
            .iter()
            .filter(|h| h.merged && h.merged_at > now - 90 * DAY)
        {
            let dirs: BTreeSet<String> = h
                .files
                .iter()
                .filter_map(|f| {
                    let parts: Vec<&str> = f.split('/').collect();
                    (parts.len() > 1).then(|| parts[..parts.len().min(3) - 1].join("/"))
                })
                .collect();
            for d in dirs {
                let e = per.entry((h.repo.clone(), d)).or_default();
                e.0.insert(h.number);
                for r in h.review_log.iter().filter(|r| r.human) {
                    *e.1.entry(r.who.to_ascii_lowercase()).or_default() += 1;
                }
            }
        }
        let mut out: Vec<(String, String, f64)> = per
            .into_iter()
            .filter(|(_, (prs, _))| prs.len() >= MIN_EVENTS)
            .filter_map(|((repo, path), (_, who))| {
                let total: usize = who.values().sum();
                let top = who.values().max().copied().unwrap_or(0);
                (total > 0 && top as f64 / total as f64 >= 0.8)
                    .then(|| (repo, path, top as f64 / total as f64))
            })
            .collect();
        out.sort_by(|a, b| b.2.total_cmp(&a.2));
        out.into_iter()
            .take(10)
            .map(|(repo, path, _)| json!({"repo": repo, "path": path}))
            .collect()
    };
    let review = json!({
        "flow": flow,
        "gap": (!reviews_unavailable).then_some(requests_w - done_w),
        "concentration": {
            "top_share": conc.map(|c| round3(c.0)),
            "reviewers": conc.map(|c| c.1).unwrap_or(0),
            "delta": conc.zip(conc_prev).map(|(a, b)| round3(a.0 - b.0)),
            "where": Value::Null,
        },
        "depth": {
            "merged_without_review": share(cov["no_review"], merged_w.len() - unknown_cov).map(round3),
            "rubber_stamp": Value::Null,
            "median_size": median(&sizes(&merged_w)),
            "median_size_delta": median(&sizes(&merged_w)).zip(median(&sizes(&merged_prev))).map(|(a, b)| a - b),
        },
        "coverage": (!merged_w.is_empty()).then(|| json!({
            "merged": merged_w.len(),
            "human": cov["human_approved"],
            "ai_only": cov["ai_only"],
            "non_owner": cov["non_owner_on_owned"],
            "bypass": cov["bypass_or_exempt"],
            "none": cov["no_review"],
            "unknown": unknown_cov,
        })),
        "first_review_human": lines.first_review.map(|c| json!({"p50": c[0], "p85": c[1]})),
        "first_review_any": pct(&any_first, 50).zip(pct(&any_first, 85)).map(|(a, b)| json!({"p50": a, "p85": b})),
        "rubber_stamp_by_size": if stamp.is_empty() { Value::Null } else { json!({"small": stamp_of("small"), "medium": stamp_of("medium"), "large": stamp_of("large")}) },
        "queue": {
            "under_4h": queue_open.iter().filter(|a| **a < 4 * HOUR).count(),
            "h4_24": queue_open.iter().filter(|a| **a >= 4 * HOUR && **a < DAY).count(),
            "d1_3": queue_open.iter().filter(|a| **a >= DAY && **a < 3 * DAY).count(),
            "over_3d": queue_open.iter().filter(|a| **a >= 3 * DAY).count(),
            "unknown": queue_unknown,
        },
        "single_reviewer_paths": files_known.then_some(single_paths),
        "funnel": (funnel.raised > 0).then(|| json!({
            "raised": funnel.raised,
            "acknowledged": funnel.acknowledged,
            "changed": funnel.changed,
            "verified": funnel.verified,
            "incorrect": funnel.dismissed,
        })),
    });
    if funnel.raised == 0 {
        miss(
            "review.funnel",
            "history",
            "CoderHelm's reviewer hasn't raised a finding in this window since findings began being recorded.",
        );
    }
    if merged_w.is_empty() {
        miss(
            "review.coverage",
            "few",
            "Too few yet: no merges in the window.",
        );
    }
    if stamp.is_empty() {
        miss(
            "review.rubber_stamp_by_size",
            "few",
            "Too few yet: fewer than 10 qualifying approvals.",
        );
    }

    // ── Failures ──
    let ci_hist: Vec<&History> = hist
        .iter()
        .copied()
        .filter(|h| h.closed_at > now - 56 * DAY && !h.check_log.is_empty())
        .collect();
    let (red, green) = hist
        .iter()
        .filter(|h| h.closed_at > now - 56 * DAY)
        .flat_map(|h| h.check_log.iter())
        .chain(
            open.iter()
                .flat_map(|o| o.rec.check_log.iter())
                .filter(|c| c.at > now - 56 * DAY),
        )
        .fold((0usize, 0usize), |(r, g), c| match c.rollup.as_str() {
            "red" => (r + 1, g),
            "green" => (r, g + 1),
            _ => (r, g),
        });
    let mut flaky: BTreeMap<(String, String), (usize, i64)> = BTreeMap::new();
    for h in hist.iter().filter(|h| h.closed_at > now - 30 * DAY) {
        for c in &h.flaky_checks {
            let e = flaky
                .entry((c.clone(), h.repo.clone()))
                .or_insert((0, h.closed_at));
            e.0 += 1;
            e.1 = e.1.min(h.closed_at);
        }
    }
    for o in &open {
        for c in crate::pr_record::flaky_checks(&o.rec.check_attempts) {
            let e = flaky.entry((c, o.rec.repo.clone())).or_insert((0, now));
            e.0 += 1;
        }
    }
    let flaky_runs = ci_hist.len() + open.len();
    let flaky_value = (flaky_runs >= MIN_EVENTS).then(|| {
        let mut top: Vec<_> = flaky.iter().filter(|(_, (n, _))| *n >= 2).collect();
        top.sort_by_key(|(_, (n, _))| std::cmp::Reverse(*n));
        json!({
            "count": top.len(),
            "new": top.iter().filter(|(_, (_, first))| *first > since).count(),
            "top": top.iter().take(3).map(|((c, r), (n, _))| json!({"check": c, "repo": r, "retries": n})).collect::<Vec<_>>(),
        })
    });
    if flaky_value.is_none() {
        miss(
            "failures.flaky",
            "history",
            "Not enough history yet: a flaky check needs 10 or more runs.",
        );
    }
    // The default branch's red time and runner waits, over the scope.
    let mains: Vec<&crate::pr_ci::MainCi> = i
        .main_ci
        .iter()
        .filter(|m| in_scope(i.org, i.repo, &m.repo))
        .collect();
    let main_red = (!mains.is_empty()).then(|| {
        let per: Vec<(&str, i64, usize)> = mains
            .iter()
            .map(|m| {
                let (secs, eps) = m.red_within(since, now);
                (m.repo.as_str(), secs, eps.len())
            })
            .collect();
        let secs: i64 = per.iter().map(|p| p.1).sum();
        let episodes: usize = per.iter().map(|p| p.2).sum();
        let worst = per.iter().filter(|p| p.1 > 0).max_by_key(|p| p.1).map(|p| p.0.to_string());
        let closed: Vec<i64> = mains
            .iter()
            .flat_map(|m| m.episodes.iter())
            .filter(|e| e.to > 0 && e.to > now - 56 * DAY)
            .map(|e| e.secs(now))
            .collect();
        json!({
            "episodes": episodes,
            "secs": secs,
            "repo": worst,
            "mean_to_green_secs": (!closed.is_empty()).then(|| closed.iter().sum::<i64>() / closed.len() as i64),
        })
    });
    let waits: Vec<i64> = mains
        .iter()
        .flat_map(|m| m.queue.iter())
        .filter(|q| q.at > now - 56 * DAY)
        .map(|q| q.secs)
        .collect();
    let queue_p95 = (waits.len() >= MIN_EVENTS)
        .then(|| pct(&waits, 95))
        .flatten();
    let reverted_14: Vec<&History> = hist
        .iter()
        .copied()
        .filter(|h| {
            h.reverted_by
                .as_ref()
                .is_some_and(|(_, _, t)| *t > now - 14 * DAY)
        })
        .collect();
    let merged_30: Vec<&History> = hist
        .iter()
        .copied()
        .filter(|h| merged_in(h, now - 30 * DAY, now))
        .collect();
    let ch_merged = merged_w
        .iter()
        .filter(|h| h.author_type == "coderhelm")
        .count();
    let failures = json!({
        "ci_first_try": share(ci_hist.iter().filter(|h| first_try_green(h)).count(), ci_hist.len()).map(|s| json!({"share": round3(s), "lo": Value::Null, "hi": Value::Null, "n": ci_hist.len()})),
        "ci_fail_rate": share(red, red + green).map(|s| json!({"share": round3(s), "n": red + green})),
        "flaky": flaky_value,
        "main_red": main_red,
        "reverts": {
            "count": reverted_14.len(),
            "coderhelm": reverted_14.iter().filter(|h| h.author_type == "coderhelm").count(),
            "coderhelm_merged": ch_merged,
            "people": reverted_14.iter().filter(|h| h.author_type != "coderhelm").count(),
            "people_merged": merged_w.len() - ch_merged,
        },
        "proxy": share(merged_30.iter().filter(|h| h.reworked()).count(), merged_30.len()).map(round3),
        "suspects": hist.iter().filter(|h| h.merged_at > now - 30 * DAY).flat_map(|h| h.follow_ups.iter().map(move |f| json!({"kind": "hotfix", "target": format!("{}#{}", h.repo, h.number), "by": format!("{}#{}", f.repo, f.number), "reason": f.reason}))).take(3).collect::<Vec<_>>(),
        "queue_p95_secs": queue_p95,
    });
    // Recorded from the webhook as checks report; empty only until the
    // default branch's first check, or the first job wait, arrives.
    if main_red.is_none() {
        miss(
            "failures.main_red",
            "history",
            "No default-branch checks have reported since CoderHelm began recording them.",
        );
    }
    if queue_p95.is_none() {
        miss(
            "failures.queue_p95_secs",
            "history",
            &format!("Fewer than {MIN_EVENTS} jobs have waited for a runner since CoderHelm began recording them."),
        );
    }
    if ci_hist.len() < MIN_EVENTS {
        if chk_n > 0 {
            let text = unavailable_text("checks", chk_n, chk_repos.len());
            miss("failures.ci_first_try", "unavailable", &text);
            miss("failures.ci_fail_rate", "unavailable", &text);
        } else {
            miss(
                "failures.ci_first_try",
                "few",
                "Too few yet: fewer than 10 closed PRs with checks in 8 weeks.",
            );
        }
    }

    // ── Security and policy ──
    let sec_open: Vec<&&Open> = open
        .iter()
        .filter(|o| o.rec.category == "security")
        .collect();
    let mut sev = BTreeMap::from([("critical", 0usize), ("high", 0), ("medium", 0), ("low", 0)]);
    for o in &sec_open {
        let k = match o.rec.severity.as_str() {
            "critical" | "kev" => "critical",
            "high" => "high",
            "medium" | "moderate" => "medium",
            _ => "low",
        };
        *sev.entry(k).or_default() += 1;
    }
    let mut past_sla: Vec<(&&Open, i64)> = sec_open
        .iter()
        .map(|o| (*o, age(o, now)))
        .filter(|(o, a)| *a > i.sla.days(&o.rec.severity) * DAY)
        .collect();
    past_sla.sort_by_key(|(o, a)| (sev_rank(&o.rec.severity), std::cmp::Reverse(*a)));
    let bypass_w: Vec<&History> = merged_w
        .iter()
        .copied()
        .filter(|h| h.bypass.is_some())
        .collect();
    let no_human: Vec<&History> = merged_w
        .iter()
        .copied()
        .filter(|h| !h.reviews_unknown())
        .filter(|h| {
            !h.review_log
                .iter()
                .any(|r| r.human && r.state == "APPROVED")
        })
        .collect();
    let dep_group = |g: &str| -> Value {
        let resolved: Vec<&History> = hist
            .iter()
            .copied()
            .filter(|h| {
                h.closed_at > now - 30 * DAY
                    && (h.category == "dependency" || h.category == "security")
            })
            .filter(|h| match g {
                "Dependabot" => h.author.to_ascii_lowercase().starts_with("dependabot"),
                "Renovate" => h.author.to_ascii_lowercase().starts_with("renovate"),
                _ => is_coderhelm(&h.author),
            })
            .collect();
        let merged = resolved.iter().filter(|h| h.merged).count();
        let superseded = resolved
            .iter()
            .filter(|h| !h.merged && is_bot(&h.merged_by.clone()))
            .count();
        json!({"group": g, "merge_rate": share(merged, resolved.len()).map(round3), "superseded": share(superseded, resolved.len()).map(round3)})
    };
    let alerts_np: Vec<&Alert> = i
        .alerts
        .open
        .iter()
        .filter(|a| !a.has_pr && in_scope(i.org, i.repo, &a.repo))
        .collect();
    let alerts_text = match i.alerts.dependabot.as_str() {
        "on" => "Dependabot alerts are read. Code scanning alerts need the security events permission, which CoderHelm doesn't ask for yet.",
        "no_permission" | "not_accepted" => "Dependabot alerts need the Dependabot alerts permission: accept it in the GitHub app's settings. Code scanning alerts need the security events permission.",
        "off" => "Dependabot alerts are off for these repositories. Code scanning alerts need the security events permission.",
        _ => "Dependabot alerts haven't been read yet. Code scanning alerts need the security events permission.",
    };
    let security = json!({
        "sla_days": {"critical": i.sla.critical, "high": i.sla.high, "medium": i.sla.medium, "low": i.sla.low},
        "open": sev,
        "past_sla": past_sla.iter().take(10).map(|(o, a)| json!({"key": o.row.key, "severity": o.rec.severity, "age_secs": a})).collect::<Vec<_>>(),
        "bypasses": {"count": bypass_w.len(), "reviewed_after": bypass_w.iter().filter(|h| reviewed_after(h)).count()},
        "exempt_by_coderhelm": merged_w.iter().filter(|h| h.merged_by_type == "coderhelm" && h.bypass.is_some()).count(),
        "no_human_approval": {
            "total": no_human.len(),
            "person": no_human.iter().filter(|h| h.author_type == "person").count(),
            "coderhelm": no_human.iter().filter(|h| h.author_type == "coderhelm").count(),
            "bot": no_human.iter().filter(|h| h.author_type == "bot").count(),
            "unknown": unknown_cov,
        },
        "sensitive_without_owner": files_known.then(|| merged_w
            .iter()
            .filter(|h| i.settings.touches_sensitive(&h.repo, &h.files))
            .filter(|h| !h.reviews_unknown())
            .filter(|h| matches!(h.coverage.as_str(), "non_owner_on_owned" | "ai_only" | "bypass_or_exempt" | "no_review"))
            .count()),
        "alerts": {
            "open_without_pr": {
                "critical": alerts_np.iter().filter(|a| a.severity == "critical").count(),
                "high": alerts_np.iter().filter(|a| a.severity == "high").count(),
                "medium": alerts_np.iter().filter(|a| a.severity == "medium").count(),
                "low": alerts_np.iter().filter(|a| a.severity == "low").count(),
            },
            "past_sla_without_pr": alerts_np.iter().filter(|a| a.age_secs > i.sla.days(&a.severity) * DAY).count(),
            "oldest_secs": alerts_np.iter().map(|a| a.age_secs).max(),
            "dependabot": if i.alerts.dependabot.is_empty() { "unknown" } else { i.alerts.dependabot.as_str() },
            "code_scanning": "needs_permission",
            "text": alerts_text,
        },
        "dependency": [dep_group("Dependabot"), dep_group("Renovate"), dep_group("CoderHelm")],
    });

    // ── Events ──
    let mut events: Vec<(u8, i64, Value)> = Vec::new();
    for h in &reverted_14 {
        if let Some((by_repo, by_n, at)) = &h.reverted_by {
            if *at > since {
                events.push((2, *at, json!({"at": rfc3339(*at), "repo": h.repo, "kind": "revert", "text": format!("Revert merged: {by_repo}#{by_n} reverted #{} ({}'s PR), {} after it merged", h.number, match h.author_type.as_str() { "coderhelm" => "CoderHelm", "bot" => "a bot", _ => "a person" }, dur_words((at - h.merged_at).max(0))), "link": list(&format!("pr={}#{}", h.repo, h.number)), "severity": 2})));
            }
        }
    }
    for h in &bypass_w {
        events.push((3, h.merged_at, json!({"at": rfc3339(h.merged_at), "repo": h.repo, "kind": "bypass", "text": format!("Bypass merge #{} ({}){}", h.number, h.bypass.clone().unwrap_or_default(), if h.reviews_unknown() { ", reviews not available" } else if reviewed_after(h) { ", reviewed after" } else { ", no review after" }), "link": list(&format!("pr={}#{}", h.repo, h.number)), "severity": 3})));
    }
    for (o, a) in &past_sla {
        let crossed = now - a + i.sla.days(&o.rec.severity) * DAY;
        if crossed > since {
            events.push((3, crossed, json!({"at": rfc3339(crossed), "repo": o.rec.repo, "kind": "sla", "text": format!("{} security fix #{} passed its {}-day SLA", o.rec.severity, o.rec.number, i.sla.days(&o.rec.severity)), "link": list(&format!("pr={}", o.row.key)), "severity": 3})));
        }
    }
    for ((c, r), (n, first)) in &flaky {
        if *first > since && *n >= 2 {
            events.push((1, *first, json!({"at": rfc3339(*first), "repo": r, "kind": "flaky", "text": format!("New flaky check {c}: failed then passed on the same commit {n} times"), "link": list(&format!("repo={r}&state=checks_failing")), "severity": 1})));
        }
    }
    for h in hist
        .iter()
        .filter(|h| h.closed_at > since && matches!(h.run_outcome.as_str(), "gave_up" | "stopped"))
    {
        events.push((2, h.closed_at, json!({"at": rfc3339(h.closed_at), "repo": h.repo, "kind": "agent_stopped", "text": format!("CoderHelm {} on #{}{}", if h.run_outcome == "stopped" { "was stopped" } else { "gave up" }, h.number, if h.stop_reason.is_empty() { String::new() } else { format!(": {}", h.stop_reason) }), "link": list(&format!("pr={}#{}", h.repo, h.number)), "severity": 2})));
    }
    // A red default branch: an episode longer than the repository's p85
    // episode, or any episode where there was none in 8 weeks.
    for m in &mains {
        let lens: Vec<i64> = m
            .episodes
            .iter()
            .filter(|e| e.to > 0)
            .map(|e| e.secs(now))
            .collect();
        let p85 = pct(&lens, 85);
        for e in m.episodes.iter().filter(|e| e.from > since) {
            let earlier = m
                .episodes
                .iter()
                .any(|x| x.from < e.from && x.from > e.from - 56 * DAY);
            let long = p85.is_some_and(|p| e.secs(now) > p);
            if !earlier || long {
                let state = if e.to == 0 {
                    format!("red for {} so far", dur_words(e.secs(now)))
                } else {
                    format!("red {}, green again", dur_words(e.secs(now)))
                };
                events.push((
                    3,
                    e.from,
                    json!({
                        "at": rfc3339(e.from),
                        "repo": m.repo,
                        "kind": "main_red",
                        "text": format!("Main {state} on {}", e.checks.join(", ")),
                        "link": list(&format!("repo={}&state=checks_failing", m.repo)),
                        "severity": 3,
                    }),
                ));
            }
        }
    }
    events.sort_by(|a, b| b.0.cmp(&a.0).then(b.1.cmp(&a.1)));
    let events: Vec<Value> = events.into_iter().take(20).map(|e| e.2).collect();

    // ── CoderHelm's slice ──
    let ch_open: Vec<&&Open> = open
        .iter()
        .filter(|o| o.rec.author_is_coderhelm())
        .collect();
    let ch_hist_w: Vec<&History> = hist
        .iter()
        .copied()
        .filter(|h| h.author_type == "coderhelm" && h.closed_at > since)
        .collect();
    let ch_opened = ch_open.iter().filter(|o| o.rec.created_at > since).count()
        + hist
            .iter()
            .filter(|h| h.author_type == "coderhelm" && h.created_at > since)
            .count();
    let ch_merged_n = ch_hist_w.iter().filter(|h| h.merged).count();
    let ch_closed = ch_hist_w.len() - ch_merged_n;
    let ch_cycles: Vec<i64> = ch_hist_w.iter().filter_map(|h| h.cycle_secs()).collect();
    let (wait, open_time) = ch_open.iter().fold((0i64, 0i64), |(w, t), o| {
        let start = o.rec.ready_or_created();
        (
            w + pr_history::waiting_on_person(&o.rec.spans, start, now),
            t + (now - start).max(0),
        )
    });
    let fixer: Vec<&History> = hist
        .iter()
        .copied()
        .filter(|h| h.coderhelm_role == "fixer" && h.closed_at > since)
        .collect();
    let fixer_open = open
        .iter()
        .filter(|o| {
            !o.rec.author_is_coderhelm()
                && (!o.rec.coderhelm.run_id.is_empty() || !o.rec.coderhelm.run_ids.is_empty())
        })
        .count();
    let reviewed: Vec<&History> = hist
        .iter()
        .copied()
        .filter(|h| h.first_coderhelm_review_at > since)
        .collect();
    let looks: Vec<i64> = reviewed
        .iter()
        .map(|h| (h.first_coderhelm_review_at - h.ready_at).max(0))
        .collect();
    let outcomes: Vec<&History> = hist
        .iter()
        .copied()
        .filter(|h| h.closed_at > since && !h.run_outcome.is_empty())
        .collect();
    let runs = (!outcomes.is_empty()).then(|| {
        let c = |k: &str| outcomes.iter().filter(|h| h.run_outcome == k).count();
        let mut reasons: BTreeMap<&str, usize> = BTreeMap::new();
        for h in outcomes.iter().filter(|h| !h.stop_reason.is_empty()) {
            *reasons.entry(h.stop_reason.as_str()).or_default() += 1;
        }
        json!({
            "first_try": c("first_try"), "after_fixes": c("after_fixes"), "rerun_only": c("rerun_only"),
            "gave_up": c("gave_up"), "blocked": c("blocked"), "stopped": c("stopped"),
            "reasons": reasons.iter().map(|(r, n)| json!({"reason": r, "count": n})).collect::<Vec<_>>(),
        })
    });
    if runs.is_none() {
        miss(
            "coderhelm.runs",
            "few",
            "Too few yet: no CoderHelm run on a pull request ended in this window.",
        );
    }
    let ch_merged_w: Vec<&History> = merged_w
        .iter()
        .copied()
        .filter(|h| h.author_type == "coderhelm")
        .collect();
    let people_merged_w: Vec<&History> = merged_w
        .iter()
        .copied()
        .filter(|h| h.author_type != "coderhelm")
        .collect();
    let ch_decisions: Vec<&&Open> = ch_open
        .iter()
        .copied()
        .filter(|o| o.row.state == "needs_decision")
        .collect();
    // Over the merged PRs whose runs' cost was recorded: 0 means "not
    // recorded", never "free", so those stay out of the average.
    let costed: Vec<u64> = ch_merged_w
        .iter()
        .map(|h| h.cost_micro_usd)
        .filter(|c| *c > 0)
        .collect();
    let cost_per_merged = (!costed.is_empty())
        .then(|| round3(costed.iter().sum::<u64>() as f64 / 1_000_000.0 / costed.len() as f64));
    let coderhelm = json!({
        "author": {
            "opened": ch_opened,
            "merged": ch_merged_n,
            "closed_unmerged": ch_closed,
            "open": ch_open.len(),
            "merge_rate": share(ch_merged_n, ch_hist_w.len()).map(round3),
            "p50_merge_secs": median(&ch_cycles),
            "waiting_on_people": (open_time > 0).then(|| round3(wait as f64 / open_time as f64)),
            "rule": "Merged / (merged + closed unmerged) for PRs resolved in the window; open PRs excluded; shown on 10 or more.",
        },
        "fixer": {"fixed": fixer.len() + fixer_open, "merged": fixer.iter().filter(|h| h.merged).count(), "closed_unmerged": fixer.iter().filter(|h| !h.merged).count(), "open": fixer_open},
        "reviewer": {"reviewed": reviewed.len(), "findings": (funnel.raised > 0).then(|| json!({"p0": funnel.p0, "p1": funnel.p1, "p2": funnel.p2})), "verified_rate": share(funnel.verified, funnel.raised).map(round3), "p50_first_look_secs": median(&looks)},
        "runs": runs,
        "exceptions": {
            "needs_decision": ch_decisions.len(),
            "oldest_secs": ch_decisions.iter().map(|o| age(o, now)).max(),
            "reworked": {
                "coderhelm": ch_merged_w.iter().filter(|h| h.reworked()).count(),
                "people": people_merged_w.iter().filter(|h| h.reworked()).count(),
                "coderhelm_merged": ch_merged_w.len(),
                "people_merged": people_merged_w.len(),
            },
            "merges": {
                "on_approval": ch_merged_w.iter().filter(|h| h.review_log.iter().any(|r| r.human && r.state == "APPROVED")).count(),
                "own_authority": ch_merged_w.iter().filter(|h| !h.reviews_unknown() && h.merged_by_type == "coderhelm" && !h.review_log.iter().any(|r| r.human && r.state == "APPROVED")).count(),
                "unknown": ch_merged_w.iter().filter(|h| h.reviews_unknown()).count(),
                "exempt": ch_merged_w.iter().filter(|h| h.merged_by_type == "coderhelm" && h.bypass.is_some()).count(),
            },
            "cost_per_merged": cost_per_merged,
        }
    });

    if !ch_merged_w.iter().any(|h| h.cost_micro_usd > 0) {
        miss(
            "coderhelm.exceptions.cost_per_merged",
            "history",
            "No pull request CoderHelm worked on has merged with its runs' cost recorded in this window.",
        );
    }

    // ── What GitHub would not give ──
    let mut unavailable: Vec<Value> = Vec::new();
    for (what, n, repos) in [
        ("reviews", rev_n, &rev_repos),
        ("checks", chk_n, &chk_repos),
        ("rules", rul_n, &rul_repos),
    ] {
        if n == 0 {
            continue;
        }
        let text = unavailable_text(what, n, repos.len());
        unavailable.push(json!({
            "what": what,
            "label": unavailable_label(what),
            "prs": n,
            "repos": repos.len(),
            "repo_names": repos.iter().take(5).collect::<Vec<_>>(),
            "needs": unavailable_needs(what),
            "text": text,
        }));
    }
    if reviews_unavailable {
        let text = unavailable_text("reviews", rev_n, rev_repos.len());
        for path in [
            "review.first_review_human",
            "review.first_review_any",
            "review.gap",
            "review.depth.merged_without_review",
            "security.no_human_approval",
            "summary.tiles.reviewed",
        ] {
            miss(path, "unavailable", &text);
        }
        if unknown_cov > 0 {
            miss("review.coverage", "unavailable", &text);
        }
        if stale_unknown > 0 {
            miss("stale.reviewer", "unavailable", &text);
        }
        if queue_unknown > 0 {
            miss("review.queue", "unavailable", &text);
        }
    }
    if rul_n > 0 {
        miss(
            "security.bypasses",
            "unavailable",
            &unavailable_text("rules", rul_n, rul_repos.len()),
        );
    }

    // ── Summary ──
    let ctx = SummaryCtx {
        red_now: mains
            .iter()
            .filter_map(|m| m.red_now().map(|e| (m.repo.clone(), e.checks.clone())))
            .collect(),
        main_red_secs: main_red.as_ref().and_then(|m| m["secs"].as_i64()),
        org: &org_name,
        scope: &scope_name,
        repos_n: repos.len(),
        open: &open,
        open_n,
        stale: &stale,
        past_usual,
        lines: &lines,
        merged_w: &merged_w,
        merged_prev: &merged_prev,
        merges_range: range8(i.snaps, now, |s| s.merges),
        merges_median: {
            let v: Vec<i64> = (1..=8)
                .filter_map(|w| snap_at(i.snaps, now, w * 7).map(|s| s.merges as i64))
                .collect();
            (v.len() == 8).then(|| median(&v)).flatten()
        },
        past_range: range8(i.snaps, now, |s| s.past_p85),
        past_sla: &past_sla,
        bypass_w: &bypass_w,
        reverted_14: &reverted_14,
        merged_30: &merged_30,
        strip: &strip,
        decisions: &ch_decisions,
        ch_opened,
        ch_merged: ch_merged_n,
        ch_reverted: ch_merged_w
            .iter()
            .filter(|h| h.reverted_by.is_some())
            .count(),
        ch_outcomes: &outcomes,
        ch_reviewed: reviewed.len(),
        human_now: human_share(&merged_w),
        human_prev: human_share(&merged_prev),
        org_health: org_health.0,
        sla: i.sla,
        since,
        now,
        window_days: i.window_days,
    };
    let mut b = Builder::default();
    let summary = summary(&ctx, &mut b);
    let facts: Vec<Value> = b
        .facts
        .iter()
        .map(|f| json!({"id": f.id, "kind": "count", "scope": f.scope, "value": f.value, "prev": f.prev, "delta": f.prev.map(|p| f.value - p), "unusual": false, "weight": f.weight, "link": f.link}))
        .collect();

    json!({
        "scope": {"org": if org_name.is_empty() { Value::Null } else { json!(org_name) }, "repo": i.repo, "window": format!("{}d", i.window_days), "vs": "8w", "repos": repos.len(), "repos_read": repos.len()},
        "generated_at": rfc3339(now),
        "history": {
            "days": history_secs / DAY,
            "weeks": history_secs / (7 * DAY),
            "young": young,
            "merged_90d": hist.iter().filter(|h| h.merged && h.merged_at > now - 90 * DAY).count(),
            "since": rfc3339(first_seen),
            "backfill": backfill,
        },
        "thresholds": thresholds,
        "open": open_n,
        "drafts": drafts,
        "strip": strip,
        "turns": turns,
        "conditions": conditions,
        "needs_decision": needs_decision,
        "aging": {"dots": dots, "total": open.len(), "shown": open.len().min(MAX_DOTS)},
        "trends": trends,
        "repos": repos,
        "rollup": {"health": org_health.0, "repo": Value::Null, "rule": ROLLUP_RULE},
        "review": review,
        "stale": stale_panel,
        "failures": failures,
        "security": security,
        "events": events,
        "coderhelm": coderhelm,
        "facts": facts,
        "summary": summary,
        "unavailable": unavailable,
        "missing": missing,
    })
}

/// The verdict's printed roll-up rule.
pub const ROLLUP_RULE: &str = "Slipping: any obligation breached (a critical security fix past its SLA, an unreviewed bypass) or main red now. At risk: a headline number outside its 8-week range in the bad direction. Quiet: merges under a quarter of the 8-week median and nothing past usual. Healthy otherwise. The org takes the worst state of any repo holding 10% or more of open PRs, plus any obligation breach anywhere.";

const METHOD: &str = "Facts are computed from CoderHelm's records of every pull request in the installed repos, people's, CoderHelm's and other bots'. Each is ranked by its effect on the org total; a change is mentioned only when it is at least 2 and 10% of the week before, a wait only past 24 hours, and no rate on fewer than 10 events. Each line is a fixed template over one fact; no number is written that isn't in the facts.";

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
/// requests). Needs Pull requests: read."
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

fn sev_rank(s: &str) -> u8 {
    match s {
        "critical" | "kev" => 0,
        "high" => 1,
        "medium" | "moderate" => 2,
        _ => 3,
    }
}

/// The first required-check rollup on the pull request turned green, not red.
fn first_try_green(h: &History) -> bool {
    h.check_log
        .iter()
        .find(|c| c.rollup == "red" || c.rollup == "green")
        .is_some_and(|c| c.rollup == "green")
}

/// A person reviewed it after it merged (a bypass's after-review).
fn reviewed_after(h: &History) -> bool {
    h.review_log
        .iter()
        .any(|r| r.human && r.at > h.merged_at && h.merged_at > 0)
}

struct SummaryCtx<'a> {
    /// Repositories whose default branch is red now, with the failing checks.
    red_now: Vec<(String, Vec<String>)>,
    /// Seconds the default branches were red in the window; `None` before
    /// any default-branch check has reported.
    main_red_secs: Option<i64>,
    org: &'a str,
    scope: &'a str,
    repos_n: usize,
    open: &'a [&'a Open],
    open_n: usize,
    stale: &'a [(&'a &'a Open, &'a str)],
    past_usual: usize,
    lines: &'a Lines,
    merged_w: &'a [&'a History],
    merged_prev: &'a [&'a History],
    merges_range: Option<(u32, u32)>,
    merges_median: Option<i64>,
    past_range: Option<(u32, u32)>,
    past_sla: &'a [(&'a &'a Open, i64)],
    bypass_w: &'a [&'a History],
    reverted_14: &'a [&'a History],
    merged_30: &'a [&'a History],
    strip: &'a [Value],
    decisions: &'a [&'a &'a Open],
    ch_opened: usize,
    ch_merged: usize,
    ch_reverted: usize,
    ch_outcomes: &'a [&'a History],
    ch_reviewed: usize,
    human_now: Option<f64>,
    human_prev: Option<f64>,
    org_health: &'a str,
    sla: Sla,
    since: i64,
    now: i64,
    window_days: i64,
}

/// A change worth mentioning: at least 2 and at least 10% of before.
pub fn passes_floor(now: f64, prev: f64) -> bool {
    let d = (now - prev).abs();
    d >= 2.0 && d >= 0.1 * prev.abs()
}

fn summary(c: &SummaryCtx, b: &mut Builder) -> Value {
    let scope = c.scope;
    let merged_link = gh_search(c.org, &format!("is:merged merged:>={}", day_of(c.since)));
    let merges = c.merged_w.len() as f64;
    // A bypass whose reviews GitHub didn't give is not "no review after".
    let unreviewed_bypass: Vec<&&History> = c
        .bypass_w
        .iter()
        .filter(|h| !h.reviews_unknown() && !reviewed_after(h))
        .collect();
    let critical: Vec<&(&&Open, i64)> = c
        .past_sla
        .iter()
        .filter(|(o, _)| sev_rank(&o.rec.severity) == 0)
        .collect();
    let quiet_week = c.merges_median.is_some_and(|m| (merges as i64) * 4 < m) && c.past_usual == 0;
    let past_out = c.past_range.is_some_and(|(_, hi)| c.past_usual as u32 > hi);
    let merges_out = c.merges_range.is_some_and(|(lo, _)| (merges as u32) < lo);
    let state =
        if !critical.is_empty() || !unreviewed_bypass.is_empty() || c.org_health == "slipping" {
            "slipping"
        } else if past_out || merges_out || c.org_health == "at_risk" {
            "at_risk"
        } else if quiet_week {
            "quiet"
        } else {
            "healthy"
        };
    b.fact(
        "merges",
        scope,
        merges,
        Some(c.merged_prev.len() as f64),
        0.2,
        merged_link.clone(),
    );
    let usual = |b: &mut Builder| -> Vec<Value> {
        let mut v = vec![b.num("merges", scope, merges, "count", merged_link.clone())];
        match c.merges_range {
            Some((lo, hi)) => {
                v.push(t(" merged (usual "));
                v.push(b.num(
                    "merges_8w_low",
                    scope,
                    lo as f64,
                    "count",
                    merged_link.clone(),
                ));
                v.push(t(" to "));
                v.push(b.num(
                    "merges_8w_high",
                    scope,
                    hi as f64,
                    "count",
                    merged_link.clone(),
                ));
                v.push(t(")."));
            }
            None => v.push(t(" merged.")),
        }
        v
    };
    let mut parts: Vec<Value> = Vec::new();
    match state {
        "slipping" => {
            for (repo, checks) in c.red_now.iter().take(2) {
                parts.push(t(format!(
                    "{} main is red now on {}. ",
                    repo.split('/').nth(1).unwrap_or(repo),
                    checks.join(", ")
                )));
            }
            if !critical.is_empty() {
                parts.push(b.num(
                    "security_past_sla",
                    scope,
                    critical.len() as f64,
                    "count",
                    list("past=sla"),
                ));
                parts.push(t(format!(
                    " critical security {} past the ",
                    if critical.len() == 1 {
                        "fix is"
                    } else {
                        "fixes are"
                    }
                )));
                parts.push(b.num(
                    "sla_critical_days",
                    scope,
                    c.sla.critical as f64,
                    "count",
                    list("past=sla"),
                ));
                parts.push(t("-day SLA"));
                parts.push(t(if unreviewed_bypass.is_empty() {
                    ". "
                } else {
                    ", and "
                }));
            }
            if !unreviewed_bypass.is_empty() {
                parts.push(b.num(
                    "bypass_unreviewed",
                    scope,
                    unreviewed_bypass.len() as f64,
                    "count",
                    list("view=needs_decision"),
                ));
                parts.push(t(format!(
                    " {} through a bypass with no review after. ",
                    if unreviewed_bypass.len() == 1 {
                        "merge went"
                    } else {
                        "merges went"
                    }
                )));
            }
            if critical.is_empty() && unreviewed_bypass.is_empty() && c.red_now.is_empty() {
                parts.push(t("A repo holding 10% or more of open PRs is slipping. "));
            }
            parts.extend(usual(b));
        }
        "at_risk" => {
            if past_out {
                let (lo, hi) = c.past_range.unwrap_or((0, 0));
                parts.push(b.num(
                    "past_p85",
                    scope,
                    c.past_usual as f64,
                    "count",
                    list("past=p85"),
                ));
                parts.push(t(" open PRs are past usual (8-week range "));
                parts.push(b.num(
                    "past_p85_8w_low",
                    scope,
                    lo as f64,
                    "count",
                    list("past=p85"),
                ));
                parts.push(t(" to "));
                parts.push(b.num(
                    "past_p85_8w_high",
                    scope,
                    hi as f64,
                    "count",
                    list("past=p85"),
                ));
                parts.push(t("). "));
            } else if merges_out {
                parts.push(t("Merges fell below their 8-week range: "));
            } else {
                parts.push(t(
                    "A repo holding 10% or more of open PRs is outside its 8-week range. ",
                ));
            }
            parts.extend(usual(b));
        }
        "quiet" => {
            parts.extend(usual(b));
            parts.push(t(" Nothing is past usual."));
        }
        _ => {
            parts.extend(usual(b));
            if let Some([p50, _, _]) = c.lines.cycle {
                parts.push(t(" Half of merged PRs take under "));
                parts.push(b.num("cycle_p50", scope, p50 as f64, "secs", merged_link.clone()));
                parts.push(t("; nothing is past a deadline."));
            } else {
                parts.push(t(" Nothing is past a deadline."));
            }
        }
    }
    let word = match state {
        "slipping" => "Slipping",
        "at_risk" => "At risk",
        "quiet" => "Quiet",
        _ => "Healthy",
    };

    // Three fixed tiles.
    let human_link = gh_search(
        c.org,
        &format!("is:merged review:approved merged:>={}", day_of(c.since)),
    );
    let stale_n = c.stale.len() as f64;
    b.fact("stale", scope, stale_n, None, 0.3, list("view=stale"));
    if let Some(h) = c.human_now {
        b.fact(
            "reviewed",
            scope,
            round3(h),
            c.human_prev.map(round3),
            0.2,
            human_link.clone(),
        );
    }
    let reverts = c
        .reverted_14
        .iter()
        .filter(|h| h.reverted_by.as_ref().is_some_and(|(_, _, t)| *t > c.since))
        .count();
    b.fact(
        "reverts",
        scope,
        reverts as f64,
        None,
        0.1,
        gh_search(c.org, "is:merged revert in:title"),
    );
    let tiles = json!([
        {"fact": "stale", "label": "Stale: idle past the stage p85", "value": c.stale.len(), "unit": "count", "delta": Value::Null, "link": list("view=stale")},
        {"fact": "failures", "label": "Failures: main red this week", "value": c.main_red_secs, "unit": "secs", "delta": Value::Null,
         "second": {"value": reverts, "unit": "count", "label": if reverts == 1 { "revert" } else { "reverts" }, "link": gh_search(c.org, "is:merged revert in:title")},
         "link": list("state=checks_failing")},
        {"fact": "reviewed", "label": "Reviewed: human-approved merges", "value": c.human_now.map(round3), "unit": "share",
         "delta": c.human_now.zip(c.human_prev).map(|(a, p)| round3(a - p)), "link": human_link},
    ]);

    // Needs attention: obligations, then stale by age, then decisions.
    let mut items: Vec<(u8, i64, Value)> = Vec::new();
    for (o, a) in c.past_sla.iter().take(3) {
        let (owner, kind) = owner_of(&o.row);
        items.push((0, *a, json!({
            "fact": "security_past_sla", "owner": owner, "owner_kind": kind,
            "owner_note": if owner.is_none() { json!("no owner on the fix yet") } else { Value::Null },
            "age_secs": a, "link": list(&format!("pr={}", o.row.key)),
            "parts": [t(format!("{} is a {} security fix past its SLA", short_key(&o.row.key), o.rec.severity))],
        })));
    }
    for h in unreviewed_bypass.iter().take(2) {
        items.push((1, c.now - h.merged_at, json!({
            "fact": "bypass", "owner": Value::Null, "owner_kind": Value::Null, "owner_note": "no reviewer after the merge",
            "age_secs": c.now - h.merged_at, "link": list(&format!("pr={}#{}", h.repo, h.number)),
            "parts": [t(format!("{}#{} merged through a bypass ({}), no review after", h.repo.split('/').nth(1).unwrap_or(&h.repo), h.number, h.bypass.clone().unwrap_or_default()))],
        })));
    }
    let mut stale_sorted: Vec<&(&&Open, &str)> = c.stale.iter().collect();
    stale_sorted
        .sort_by_key(|(o, _)| std::cmp::Reverse(idle_of(o, c.now).map(|x| x.1).unwrap_or(0)));
    for (o, who) in stale_sorted.iter().take(5) {
        let idle = idle_of(o, c.now).map(|x| x.1).unwrap_or(0);
        if idle < WAIT_FLOOR_SECS {
            continue;
        }
        let (owner, kind) = owner_of(&o.row);
        items.push((3, idle, json!({
            "fact": "stale", "owner": owner, "owner_kind": kind,
            "owner_note": if owner.is_none() { json!(if *who == "reviewer" { "no reviewer assigned" } else { "nobody holds it" }) } else { Value::Null },
            "age_secs": idle, "link": list(&format!("pr={}", o.row.key)),
            // The state's words, never the needs sentence: that one can
            // name people, and a name appears only as the owner.
            "parts": [t(format!("{}: {}, nobody acting on it", short_key(&o.row.key), o.row.state_label.to_lowercase()))],
        })));
    }
    for o in c.decisions.iter().take(1) {
        let (owner, kind) = owner_of(&o.row);
        items.push((
            2,
            age(o, c.now),
            json!({
                "fact": "needs_decision", "owner": owner, "owner_kind": kind,
                "owner_note": if owner.is_none() { json!("nobody asked yet") } else { Value::Null },
                "age_secs": age(o, c.now), "link": list(&format!("pr={}", o.row.key)),
                "parts": [t(format!("CoderHelm needs a decision on {}", short_key(&o.row.key)))],
            }),
        ));
    }
    items.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
    let total_items = items.len();
    let attention: Vec<Value> = items
        .into_iter()
        .take(5)
        .enumerate()
        .map(|(k, (_, _, mut v))| {
            v["rank"] = json!(k + 1);
            v
        })
        .collect();
    let more =
        (total_items > 5).then(|| json!({"count": total_items - 5, "link": list("view=stale")}));
    let quiet = attention.is_empty().then(|| {
        let mut p = vec![t("Nothing needs you. Checked ")];
        p.push(b.num(
            "repos",
            scope,
            c.repos_n as f64,
            "count",
            json!({"overview": ""}),
        ));
        p.push(t(" repos and "));
        p.push(b.num("open", scope, c.open_n as f64, "count", list("")));
        p.push(t(
            " open PRs: none stale past a day, no security fix past SLA, no bypasses, no reverts.",
        ));
        json!({"repos": c.repos_n, "open": c.open_n, "parts": p})
    });

    // What changed: the largest stage change past the floor.
    let mut changed: Option<Value> = None;
    let mut best = 0.0;
    for s in c.strip {
        if let (Some(n), Some(d)) = (s["count"].as_f64(), s["delta"].as_f64()) {
            let prev = n - d;
            if passes_floor(n, prev) && d.abs() > best {
                best = d.abs();
                let label = s["label"].as_str().unwrap_or("").to_string();
                let code = s["stage"].as_str().unwrap_or("").to_string();
                let id = format!("stage_{code}");
                b.fact(
                    &id,
                    scope,
                    n,
                    Some(prev),
                    d.abs() / (c.open_n.max(1) as f64),
                    list(&format!("stage={code}")),
                );
                let before = format!("{id}_before");
                b.fact(
                    &before,
                    scope,
                    prev,
                    None,
                    0.0,
                    list(&format!("stage={code}")),
                );
                let pp = b.num(
                    &before,
                    scope,
                    prev,
                    "count",
                    list(&format!("stage={code}")),
                );
                let pn = b.num(&id, scope, n, "count", list(&format!("stage={code}")));
                changed = Some(
                    json!({"fact": id, "parts": [t(format!("{label} {} from ", if d > 0.0 { "rose" } else { "fell" })), pp, t(" to "), pn, t(".")]}),
                );
            }
        }
    }

    // Stability: always.
    let mut st = vec![b.num(
        "reverts",
        scope,
        reverts as f64,
        "count",
        gh_search(c.org, "is:merged revert in:title"),
    )];
    st.push(t(format!(
        " revert{} this window",
        if reverts == 1 { "" } else { "s" }
    )));
    let reworked = c.merged_30.iter().filter(|h| h.reworked()).count();
    match share(reworked, c.merged_30.len()) {
        Some(sh) => {
            st.push(t(
                "; merged PRs later reverted or hotfixed over the last month: ",
            ));
            st.push(b.num("proxy", scope, round3(sh), "share", merged_link.clone()));
            st.push(t("."));
        }
        None => st.push(t("; too few merges in the last month to give a rate.")),
    }

    // CoderHelm: always, its failures first.
    let ch_link = list("turn=coderhelm");
    let mut ch: Vec<Value> = Vec::new();
    let short_runs = c
        .ch_outcomes
        .iter()
        .filter(|h| matches!(h.run_outcome.as_str(), "gave_up" | "blocked" | "stopped"))
        .count();
    if c.ch_reverted > 0 {
        ch.push(b.num(
            "coderhelm_reverted",
            scope,
            c.ch_reverted as f64,
            "count",
            ch_link.clone(),
        ));
        ch.push(t(" of its merged PRs were reverted. "));
    }
    if short_runs > 0 {
        ch.push(b.num(
            "coderhelm_stopped",
            scope,
            short_runs as f64,
            "count",
            ch_link.clone(),
        ));
        ch.push(t(" of its runs stopped short. "));
    }
    if c.ch_opened == 0 && c.ch_merged == 0 && c.ch_reviewed == 0 {
        ch.push(t("No PRs from CoderHelm in this window: opened "));
        ch.push(b.num("coderhelm_opened", scope, 0.0, "count", ch_link.clone()));
        ch.push(t(", reviewed "));
        ch.push(b.num("coderhelm_reviewed", scope, 0.0, "count", ch_link.clone()));
        ch.push(t(". Every number above is people's and other bots' work."));
    } else {
        ch.push(t("Opened "));
        ch.push(b.num(
            "coderhelm_opened",
            scope,
            c.ch_opened as f64,
            "count",
            ch_link.clone(),
        ));
        ch.push(t(", merged "));
        ch.push(b.num(
            "coderhelm_merged",
            scope,
            c.ch_merged as f64,
            "count",
            gh_search(
                c.org,
                &format!(
                    "is:merged author:app/coderhelm merged:>={}",
                    day_of(c.since)
                ),
            ),
        ));
        ch.push(t(", reviewed "));
        ch.push(b.num(
            "coderhelm_reviewed",
            scope,
            c.ch_reviewed as f64,
            "count",
            ch_link.clone(),
        ));
        ch.push(t("."));
    }
    let _ = (c.open, c.window_days);

    json!({
        "window": {"from": rfc3339(c.since), "to": rfc3339(c.now)},
        "computed_at": rfc3339(c.now),
        "verdict": {"state": state, "word": word, "parts": parts, "rule": ROLLUP_RULE},
        "tiles": tiles,
        "attention": attention,
        "more": more,
        "quiet": quiet,
        "changed": changed,
        "stability": {"fact": "reverts", "parts": st},
        "coderhelm": {"fact": "coderhelm_opened", "parts": ch, "link": ch_link},
        "method": METHOD,
    })
}

fn short_key(key: &str) -> String {
    key.split('/').nth(1).unwrap_or(key).to_string()
}

/// Every number in the summary, with the fact it names: for the tests and
/// the incident case.
pub fn summary_numbers(v: &Value) -> Vec<(String, f64)> {
    fn walk(v: &Value, out: &mut Vec<(String, f64)>) {
        match v {
            Value::Object(m) => {
                if let (Some(n), Some(f)) = (
                    m.get("n").and_then(Value::as_f64),
                    m.get("fact").and_then(Value::as_str),
                ) {
                    out.push((f.to_string(), n));
                }
                for x in m.values() {
                    walk(x, out);
                }
            }
            Value::Array(a) => a.iter().for_each(|x| walk(x, out)),
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(&v["summary"], &mut out);
    out
}
