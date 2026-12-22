//! What a merged pull request really took: the tokens and the people's time
//! behind it, with the attempts that didn't merge counted in.
//!
//! [`super::token_use`] answers "what did the merged pull requests' own runs
//! use". That leaves out every run that failed or whose pull request was
//! closed, which a team paid for too. Here all the work that has ended
//! counts, and is divided by the pull requests it got merged:
//!
//! * runs are first put together into pieces of work ([`Work`]): every run
//!   on one pull request is one piece, a run that opened none is its own;
//! * a failed or closed piece on the same ticket and repository as a pull
//!   request that merged later is an attempt at it, and joins it;
//! * a piece belongs to the period its first run started in (for a merged
//!   pull request, the first run on that pull request), with all of its runs,
//!   so the list of pull requests and the totals are the same numbers.
//!
//! Work still open and runs that ended with nothing to change are not in the
//! number; they are reported beside it, so nothing is left out unseen.
//!
//! Tokens on a person's own Claude plan (a run on their machine) are their
//! own number everywhere, never added to CoderHelm's.

use std::collections::{BTreeMap, HashMap, HashSet};

use common::scorecard::PrRecord;
use common::token_limits::tokens_text;
use common::usage::work_kind;
use serde::Serialize;
use serde_json::json;

use super::{median, RunRow, Window};

/// Merged pull requests below which a number is a count, not a rate to
/// compare: no change against the period before, no "times the usual".
pub const ENOUGH: usize = 5;
/// Pull requests in the "took the most" list.
const HEAVIEST: usize = 5;
/// How long before the period before runs are read, so an attempt from
/// just before it still joins its pull request.
pub const LOOK_BACK_DAYS: i64 = 30;
const WEEK_DAYS: i64 = 7;
/// Work on a voyage's items, apart from single tickets.
const VOYAGES: &str = "voyages";

// ── What the page and the API get ──────────────────────────────────────────

/// Times a person had to step in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, utoipa::ToSchema)]
pub struct Touches {
    /// All of the below.
    #[schema(example = 9)]
    pub total: u64,
    /// Commits people pushed to the pull requests.
    #[schema(example = 3)]
    pub commits: u64,
    /// People's reviews that asked for changes.
    #[schema(example = 2)]
    pub change_requests: u64,
    /// Answers to CoderHelm's questions.
    #[schema(example = 2)]
    pub answers: u64,
    /// Messages sent to a run while it worked or after it.
    #[schema(example = 1)]
    pub messages: u64,
    /// Failed runs a person started again.
    #[schema(example = 1)]
    pub retries: u64,
    /// Pull requests whose commits and reviews by people were not recorded.
    /// When it isn't 0, `total` is the least it can be.
    #[schema(example = 0)]
    pub prs_not_recorded: u64,
}

impl Touches {
    fn add(&mut self, o: &Touches) {
        self.commits += o.commits;
        self.change_requests += o.change_requests;
        self.answers += o.answers;
        self.messages += o.messages;
        self.retries += o.retries;
        self.prs_not_recorded += o.prs_not_recorded;
        self.total =
            self.commits + self.change_requests + self.answers + self.messages + self.retries;
    }
}

/// Finished work and what it took, over the pull requests it got merged.
#[derive(Debug, Clone, Default, PartialEq, Serialize, utoipa::ToSchema)]
pub struct Cost {
    /// Pull requests that merged.
    #[schema(example = 12)]
    pub merged_prs: usize,
    /// Every finished run counted here.
    #[schema(example = 19)]
    pub runs: usize,
    /// Of those, runs that failed or whose pull request was closed.
    #[schema(example = 5)]
    pub unmerged_runs: usize,
    /// All tokens CoderHelm used: new input, cache reads, cache writes and
    /// output.
    #[schema(example = 48_000_000)]
    pub tokens: u64,
    /// The part of `tokens` read again from the cache.
    #[schema(example = 41_000_000)]
    pub cache_read_tokens: u64,
    /// The part of `tokens` used by `unmerged_runs`.
    #[schema(example = 9_000_000)]
    pub unmerged_tokens: u64,
    /// `tokens` over `merged_prs`; null when none merged.
    #[schema(example = 4_000_000)]
    pub tokens_per_pr: Option<u64>,
    /// Tokens on people's own Claude plans, for runs on their machines.
    /// Never part of `tokens`, a limit or a bill.
    #[schema(example = 6_000_000)]
    pub claude_plan_tokens: u64,
    /// `claude_plan_tokens` over `merged_prs`; null when none merged.
    #[schema(example = 500_000)]
    pub claude_plan_tokens_per_pr: Option<u64>,
    /// Times a person had to step in.
    pub touches: Touches,
    /// `touches.total` over `merged_prs`; null when none merged.
    #[schema(example = 0.8)]
    pub touches_per_pr: Option<f64>,
    /// Whether enough pull requests merged (5) for the averages to mean
    /// something. When false, read the counts.
    #[schema(example = true)]
    pub enough: bool,
}

/// One repository's or one kind of work's part.
#[derive(Debug, Clone, Default, PartialEq, Serialize, utoipa::ToSchema)]
pub struct CostRow {
    /// The repository, or the kind of work: `ticket_runs`, `voyages`,
    /// `security`, `logs` or `other`. Empty for runs that never got as far
    /// as a repository.
    #[schema(example = "your-team/web")]
    pub name: String,
    /// What it took.
    pub cost: Cost,
}

/// Seven days of the period (the last may be shorter).
#[derive(Debug, Clone, Default, PartialEq, Serialize, utoipa::ToSchema)]
pub struct CostWeek {
    /// Its first day.
    #[schema(example = "2026-12-01")]
    pub start: String,
    /// Its last day.
    #[schema(example = "2026-12-07")]
    pub end: String,
    /// What the work started in it took.
    pub cost: Cost,
}

/// Work that isn't in the number.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, utoipa::ToSchema)]
pub struct NotCounted {
    /// Pull requests still open.
    #[schema(example = 3)]
    pub open_prs: usize,
    /// Runs on open pull requests, and runs still working or waiting.
    #[schema(example = 6)]
    pub open_runs: usize,
    /// Tokens those runs used so far.
    #[schema(example = 12_000_000)]
    pub open_tokens: u64,
    /// Runs that ended with nothing to change (an answer, or work already
    /// done).
    #[schema(example = 2)]
    pub no_change_runs: usize,
    /// Tokens those used.
    #[schema(example = 700_000)]
    pub no_change_tokens: u64,
    /// Tokens both used on people's own Claude plans.
    #[schema(example = 0)]
    pub claude_plan_tokens: u64,
}

/// A merged pull request that took a lot, and why.
#[derive(Debug, Clone, Default, PartialEq, Serialize, utoipa::ToSchema)]
pub struct HeavyPr {
    #[schema(example = "your-team/web")]
    /// The repository.
    pub repo: String,
    /// The pull request.
    #[schema(example = 140)]
    pub pr_number: u64,
    /// Its page on GitHub.
    #[schema(example = "https://github.com/your-team/web/pull/140")]
    pub pr_url: String,
    /// What it was for.
    #[schema(example = "Move the checkout form to the new layout")]
    pub title: String,
    /// Its newest run.
    #[schema(example = "01JB8X6F4M2C9QZ3T7V5W1K0HA")]
    pub run_id: String,
    /// The kind of work ([`CostRow::name`]).
    #[schema(example = "ticket_runs")]
    pub kind: String,
    /// Runs on it and on the attempts before it.
    #[schema(example = 4)]
    pub runs: usize,
    /// Attempts on the same ticket that failed or were closed first.
    #[schema(example = 1)]
    pub attempts_before: usize,
    /// Everything CoderHelm used on it, those attempts included.
    #[schema(example = 15_000_000)]
    pub tokens: u64,
    /// Tokens on people's own Claude plans.
    #[schema(example = 0)]
    pub claude_plan_tokens: u64,
    /// Times a person had to step in.
    pub touches: Touches,
    /// Why it took this much, from its records.
    #[schema(example = json!(["CI went red and took 4 rounds of fixes."]))]
    pub why: Vec<String>,
}

/// What a merged pull request took, with failed and closed attempts counted.
#[derive(Debug, Clone, Default, PartialEq, Serialize, utoipa::ToSchema)]
pub struct MergedPrCost {
    /// When the period starts.
    #[schema(example = "2026-11-25T00:00:00+00:00")]
    pub start: String,
    /// When it ends.
    #[schema(example = "2026-12-25T00:00:00+00:00")]
    pub end: String,
    /// The period's finished work.
    pub total: Cost,
    /// The period before's; null when the two can't be compared.
    pub previous: Option<Cost>,
    /// Why not: `too_few_merged` (fewer than 5 in either) or
    /// `run_records_were_partial` (older runs kept only part of their
    /// tokens).
    #[schema(example = "too_few_merged")]
    pub not_compared: Option<String>,
    /// Work not in the number.
    pub not_counted: NotCounted,
    /// By repository, most tokens first.
    pub by_repo: Vec<CostRow>,
    /// By kind of work, most tokens first.
    pub by_kind: Vec<CostRow>,
    /// By week, oldest first; empty for a period under two weeks.
    pub weeks: Vec<CostWeek>,
    /// The merged pull requests that took the most, at most 5.
    pub heaviest: Vec<HeavyPr>,
}

// ── Pieces of work ─────────────────────────────────────────────────────────

/// How a piece of work stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stand {
    Merged,
    /// Its pull request was closed without merging.
    Closed,
    /// It failed, or a person stopped it, before a pull request.
    Failed,
    /// Its pull request is open, or it still works or waits.
    Open,
    /// It ended with nothing to change.
    NoChange,
}

impl Stand {
    fn word(self) -> &'static str {
        match self {
            Stand::Merged => "merged",
            Stand::Closed => "closed",
            Stand::Failed => "failed",
            Stand::Open => "open",
            Stand::NoChange => "no_change",
        }
    }
    fn counted(self) -> bool {
        matches!(self, Stand::Merged | Stand::Closed | Stand::Failed)
    }
}

/// The runs on one pull request, or one run that opened none, with the
/// attempts before it when it merged.
struct Work<'a> {
    stand: Stand,
    /// Oldest first; never empty.
    runs: Vec<&'a RunRow>,
    attempts: Vec<Work<'a>>,
}

fn kind_of(r: &RunRow) -> &'static str {
    match super::token_use::run_kind(r) {
        work_kind::TICKET_RUNS => match r.source.as_str() {
            "voyage" => VOYAGES,
            "skill_run" | "plugin" => work_kind::OTHER,
            _ => work_kind::TICKET_RUNS,
        },
        k => k,
    }
}

fn stand_without_pr(r: &RunRow) -> Stand {
    use common::run_status as st;
    if r.failed() {
        return Stand::Failed;
    }
    match r.status.as_str() {
        st::CLOSED | st::CANCELLED | st::RETRIED => Stand::Failed,
        st::NO_CHANGE | st::COVERED_BY_PR | st::COMPLETED | st::SUCCESS | st::MERGED => {
            Stand::NoChange
        }
        _ => Stand::Open,
    }
}

/// All the tokens CoderHelm used on a run, and the part read from cache.
fn used(r: &RunRow) -> (u64, u64) {
    (
        r.tokens().max(0.0).round() as u64,
        r.cache_read_tokens.max(0.0).round() as u64,
    )
}

type Records = HashMap<(String, u64), PrRecord>;

impl<'a> Work<'a> {
    fn first(&self) -> &'a RunRow {
        self.runs[0]
    }
    fn last(&self) -> &'a RunRow {
        self.runs[self.runs.len() - 1]
    }
    /// Every run, the attempts' included.
    fn all_runs(&self) -> Vec<&'a RunRow> {
        let mut out: Vec<&RunRow> = self.attempts.iter().flat_map(|a| a.all_runs()).collect();
        out.extend(self.runs.iter().copied());
        out
    }
    fn own_touches(&self, records: &Records) -> Touches {
        let mut t = Touches::default();
        for r in &self.runs {
            t.answers += r.answers;
            t.messages += r.messages;
            t.retries += u64::from(r.failed_then_retried());
        }
        if self.first().has_pr() {
            let rec = records.get(&self.first().pr_key());
            let counted = self.runs.iter().filter_map(|r| r.human_commits).max();
            t.commits = counted
                .or(rec.map(common::scorecard::people_commits))
                .unwrap_or(0);
            t.change_requests = rec.map_or(0, |r| r.change_requests.len() as u64);
            t.prs_not_recorded = u64::from(rec.is_none());
        }
        let mut out = Touches::default();
        out.add(&t);
        out
    }
    fn touches(&self, records: &Records) -> Touches {
        let mut t = self.own_touches(records);
        for a in &self.attempts {
            t.add(&a.touches(records));
        }
        t
    }
}

/// Puts the runs together into pieces of work and joins each failed or
/// closed one to the pull request on its ticket that merged after it.
fn pieces(runs: &[RunRow]) -> Vec<Work<'_>> {
    let mut by_pr: HashMap<(String, u64), Vec<&RunRow>> = HashMap::new();
    let mut out: Vec<Work> = Vec::new();
    for r in runs {
        if r.has_pr() {
            by_pr.entry(r.pr_key()).or_default().push(r);
        } else {
            out.push(Work {
                stand: stand_without_pr(r),
                runs: vec![r],
                attempts: vec![],
            });
        }
    }
    for mut runs in by_pr.into_values() {
        runs.sort_by(|a, b| (&a.created_at, &a.run_id).cmp(&(&b.created_at, &b.run_id)));
        let stand = if runs.iter().any(|r| r.merged()) {
            Stand::Merged
        } else if runs.iter().any(|r| r.pr_outcome == "closed") {
            Stand::Closed
        } else {
            Stand::Open
        };
        out.push(Work {
            stand,
            runs,
            attempts: vec![],
        });
    }
    out.sort_by(|a, b| {
        (&a.first().created_at, &a.first().run_id).cmp(&(&b.first().created_at, &b.first().run_id))
    });

    // Attempts. A run that failed before a repository was picked names none:
    // its ticket alone says what it was for.
    let (tries, mut rest): (Vec<Work>, Vec<Work>) = out
        .into_iter()
        .partition(|w| matches!(w.stand, Stand::Closed | Stand::Failed));
    for t in tries {
        let (ticket, repo, at) = {
            let r = t.first();
            (r.ticket_id.as_str(), r.repo.as_str(), &r.created_at)
        };
        let home = rest.iter_mut().find(|w| {
            w.stand == Stand::Merged
                && !ticket.is_empty()
                && w.first().ticket_id == ticket
                && (repo.is_empty() || w.first().repo.eq_ignore_ascii_case(repo))
                && w.last().created_at > *at
        });
        match home {
            Some(w) => w.attempts.push(t),
            None => rest.push(t),
        }
    }
    rest
}

fn cost_of(work: &[&Work], records: &Records) -> Cost {
    let mut c = Cost::default();
    fn add(c: &mut Cost, w: &Work) {
        let merged = w.stand == Stand::Merged;
        c.merged_prs += usize::from(merged);
        for r in &w.runs {
            let (tokens, cached) = used(r);
            c.runs += 1;
            c.tokens += tokens;
            c.cache_read_tokens += cached;
            c.claude_plan_tokens += r.machine.total_tokens;
            if !merged {
                c.unmerged_runs += 1;
                c.unmerged_tokens += tokens;
            }
        }
        for a in &w.attempts {
            add(c, a);
        }
    }
    for w in work.iter().filter(|w| w.stand.counted()) {
        add(&mut c, w);
        c.touches.add(&w.touches(records));
    }
    if c.merged_prs > 0 {
        let n = c.merged_prs as f64;
        c.tokens_per_pr = Some((c.tokens as f64 / n).round() as u64);
        c.claude_plan_tokens_per_pr = Some((c.claude_plan_tokens as f64 / n).round() as u64);
        c.touches_per_pr = Some((c.touches.total as f64 / n * 10.0).round() / 10.0);
    }
    c.enough = c.merged_prs >= ENOUGH;
    c
}

fn rows<'a>(
    work: &[&'a Work<'a>],
    records: &Records,
    name: impl Fn(&'a Work<'a>) -> String,
) -> Vec<CostRow> {
    let mut by: BTreeMap<String, (String, Vec<&Work>)> = BTreeMap::new();
    for w in work.iter().copied().filter(|w| w.stand.counted()) {
        let n = name(w);
        // One repository however its name was capitalised.
        by.entry(n.to_lowercase())
            .or_insert_with(|| (n, vec![]))
            .1
            .push(w);
    }
    let mut out: Vec<CostRow> = by
        .into_values()
        .map(|(name, ws)| CostRow {
            name,
            cost: cost_of(&ws, records),
        })
        .collect();
    out.sort_by(|a, b| {
        (b.cost.tokens, b.cost.claude_plan_tokens, &a.name).cmp(&(
            a.cost.tokens,
            a.cost.claude_plan_tokens,
            &b.name,
        ))
    });
    out
}

fn times(n: u64, one: &str, many: &str) -> String {
    match n {
        1 => format!("1 {one}"),
        n => format!("{n} {many}"),
    }
}

/// Why a pull request took what it did: only what its records say. `usual`
/// is the middle merged pull request of the period, when enough merged.
fn why(w: &Work, touches: &Touches, usual: Option<f64>) -> Vec<String> {
    let mut out = Vec::new();
    let runs = w.all_runs();
    let (total, cached) = runs
        .iter()
        .map(|r| used(r))
        .fold((0, 0), |a, b| (a.0 + b.0, a.1 + b.1));
    if let Some(u) = usual.filter(|u| *u > 0.0) {
        let x = total as f64 / u;
        if x >= 2.0 {
            out.push(format!(
                "It took {:.0} times the tokens of the middle merged pull request here.",
                x.round()
            ));
        }
    }
    let before = w.attempts.len() as u64;
    if before > 0 {
        let spent: u64 = w
            .attempts
            .iter()
            .flat_map(|a| a.all_runs())
            .map(|r| used(r).0)
            .sum();
        out.push(format!(
            "{} on the same ticket came first and didn't merge: {}.",
            times(before, "attempt", "attempts"),
            tokens_text(spent)
        ));
    }
    if w.runs.len() > 1 {
        out.push(format!("{} runs worked on it.", w.runs.len()));
    }
    let ci: u64 = w.runs.iter().map(|r| r.ci_fix_attempts).sum();
    if ci > 0 {
        out.push(format!(
            "CI went red and took {} of fixes.",
            times(ci, "round", "rounds")
        ));
    }
    if touches.change_requests > 0 {
        out.push(format!(
            "People asked for changes {}.",
            match touches.change_requests {
                1 => "once".to_string(),
                n => format!("{n} times"),
            }
        ));
    }
    if out.is_empty() {
        out.push(
            "One run did all of it, with no attempt before it and no CI fix: the change itself \
             took this much."
                .into(),
        );
    }
    if total > 0 && cached * 10 >= total * 8 {
        out.push(format!(
            "{}% of the tokens were text read again from the cache, which weighs far less than \
             new input.",
            cached * 100 / total
        ));
    }
    out
}

/// The whole answer for `window`, against `prev`. `runs` reach back
/// [`LOOK_BACK_DAYS`] before `prev`; `prev_complete` is whether runs of that
/// period recorded all of their tokens.
pub fn merged_pr_cost(
    window: Window,
    prev: Window,
    runs: &[RunRow],
    records: &Records,
    repo: Option<&str>,
    prev_complete: bool,
) -> MergedPrCost {
    let all = pieces(runs);
    let pick = |w: Window| -> Vec<&Work> {
        all.iter()
            .filter(|p| {
                w.contains(&p.first().created_at)
                    && repo.is_none_or(|want| p.first().repo.eq_ignore_ascii_case(want))
            })
            .collect()
    };
    let cur = pick(window);
    let total = cost_of(&cur, records);
    let before = cost_of(&pick(prev), records);
    let not_compared = if !prev_complete {
        Some("run_records_were_partial")
    } else if !total.enough || !before.enough {
        Some("too_few_merged")
    } else {
        None
    };

    let mut not_counted = NotCounted::default();
    for w in &cur {
        let (open, none) = (w.stand == Stand::Open, w.stand == Stand::NoChange);
        if !open && !none {
            continue;
        }
        not_counted.open_prs += usize::from(open && w.first().has_pr());
        for r in &w.runs {
            let (tokens, _) = used(r);
            not_counted.claude_plan_tokens += r.machine.total_tokens;
            if open {
                not_counted.open_runs += 1;
                not_counted.open_tokens += tokens;
            } else {
                not_counted.no_change_runs += 1;
                not_counted.no_change_tokens += tokens;
            }
        }
    }

    let slots = window.day_slots();
    let mut weeks = Vec::new();
    if slots >= 2 * WEEK_DAYS {
        for i in 0..(slots + WEEK_DAYS - 1) / WEEK_DAYS {
            let w: Vec<&Work> = cur
                .iter()
                .copied()
                .filter(|p| window.at(&p.first().created_at).map(|d| d / WEEK_DAYS) == Some(i))
                .collect();
            let day = |n: i64| {
                (window.start + chrono::Duration::days(n))
                    .format("%Y-%m-%d")
                    .to_string()
            };
            weeks.push(CostWeek {
                start: day(i * WEEK_DAYS),
                end: day(((i + 1) * WEEK_DAYS).min(slots) - 1),
                cost: cost_of(&w, records),
            });
        }
    }

    let mut merged: Vec<(u64, u64, &Work)> = cur
        .iter()
        .copied()
        .filter(|w| w.stand == Stand::Merged)
        .map(|w| {
            let c = cost_of(&[w], records);
            (c.tokens, c.claude_plan_tokens, w)
        })
        .collect();
    let usual = total
        .enough
        .then(|| median(merged.iter().map(|m| m.0 as f64).collect()))
        .flatten();
    merged.sort_by(|a, b| {
        (b.0, b.1)
            .cmp(&(a.0, a.1))
            .then(a.2.first().run_id.cmp(&b.2.first().run_id))
    });
    let heaviest = merged
        .into_iter()
        .filter(|m| m.0 + m.1 > 0)
        .take(HEAVIEST)
        .map(|(tokens, plan, w)| {
            let r = w.last();
            let touches = w.touches(records);
            HeavyPr {
                repo: r.repo.clone(),
                pr_number: r.pr_number,
                pr_url: r.pr_url.clone(),
                title: r.title.clone(),
                run_id: r.run_id.clone(),
                kind: kind_of(w.first()).into(),
                runs: w.all_runs().len(),
                attempts_before: w.attempts.len(),
                tokens,
                claude_plan_tokens: plan,
                why: why(w, &touches, usual),
                touches,
            }
        })
        .collect();

    MergedPrCost {
        start: window.start.to_rfc3339(),
        end: window.end.to_rfc3339(),
        by_repo: rows(&cur, records, |w| w.first().repo.clone()),
        by_kind: rows(&cur, records, |w| kind_of(w.first()).to_string()),
        previous: not_compared.is_none().then_some(before),
        not_compared: not_compared.map(str::to_string),
        not_counted,
        total,
        weeks,
        heaviest,
    }
}

// ── The download ───────────────────────────────────────────────────────────

const CSV_HEAD: [&str; 26] = [
    "outcome",
    "counted",
    "repository",
    "pull_request",
    "url",
    "title",
    "ticket",
    "kind_of_work",
    "first_run_started_at",
    "merged_at",
    "runs",
    "attempts_before_it",
    "tokens",
    "new_input_tokens",
    "output_tokens",
    "cache_read_tokens",
    "cache_write_tokens",
    "tokens_of_attempts_before_it",
    "claude_plan_tokens",
    "human_touches",
    "commits_by_people",
    "change_requests",
    "answers",
    "messages",
    "retries",
    "commits_and_reviews_recorded",
];

/// One cell. Text a spreadsheet would run as a formula is kept as text.
fn cell(v: &str) -> String {
    let formula = v.starts_with(['=', '+', '-', '@', '\t', '\r']);
    let v = if formula { format!("'{v}") } else { v.into() };
    if v.contains(['"', ',', '\n', '\r']) {
        format!("\"{}\"", v.replace('"', "\"\""))
    } else {
        v
    }
}

/// One row for each piece of work of the period, oldest first. The rows
/// with `counted` "yes" add up to the page's totals.
pub fn csv(window: Window, runs: &[RunRow], records: &Records, repo: Option<&str>) -> String {
    let mut out = CSV_HEAD.join(",");
    out.push_str("\r\n");
    let mut all = pieces(runs);
    all.sort_by(|a, b| a.first().created_at.cmp(&b.first().created_at));
    for w in all.iter().filter(|p| {
        window.contains(&p.first().created_at)
            && repo.is_none_or(|want| p.first().repo.eq_ignore_ascii_case(want))
    }) {
        let (r, rs) = (w.last(), w.all_runs());
        let sum = |f: &dyn Fn(&RunRow) -> f64| rs.iter().map(|r| f(r).max(0.0)).sum::<f64>();
        let t = w.touches(records);
        let merged_at = w
            .runs
            .iter()
            .map(|r| r.merged_at.as_str())
            .find(|m| w.stand == Stand::Merged && !m.is_empty())
            .unwrap_or("");
        let attempts: u64 = w
            .attempts
            .iter()
            .flat_map(|a| a.all_runs())
            .map(|r| used(r).0)
            .sum();
        let yes = |b: bool| if b { "yes" } else { "no" }.to_string();
        let row = [
            w.stand.word().into(),
            yes(w.stand.counted()),
            r.repo.clone(),
            if r.has_pr() {
                r.pr_number.to_string()
            } else {
                String::new()
            },
            r.pr_url.clone(),
            r.title.clone(),
            r.ticket_id.clone(),
            kind_of(w.first()).into(),
            w.first().created_at.clone(),
            merged_at.into(),
            rs.len().to_string(),
            w.attempts.len().to_string(),
            rs.iter().map(|r| used(r).0).sum::<u64>().to_string(),
            format!("{:.0}", sum(&|r| r.tokens_in)),
            format!("{:.0}", sum(&|r| r.tokens_out)),
            format!("{:.0}", sum(&|r| r.cache_read_tokens)),
            format!("{:.0}", sum(&|r| r.cache_write_tokens)),
            attempts.to_string(),
            rs.iter()
                .map(|r| r.machine.total_tokens)
                .sum::<u64>()
                .to_string(),
            t.total.to_string(),
            t.commits.to_string(),
            t.change_requests.to_string(),
            t.answers.to_string(),
            t.messages.to_string(),
            t.retries.to_string(),
            yes(t.prs_not_recorded == 0),
        ];
        out.push_str(&row.iter().map(|c| cell(c)).collect::<Vec<_>>().join(","));
        out.push_str("\r\n");
    }
    out
}

/// The pull requests worth asking the scorecard about.
pub fn pr_keys(runs: &[RunRow]) -> HashSet<(String, u64)> {
    runs.iter()
        .filter(|r| r.has_pr())
        .map(|r| r.pr_key())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use common::run_status as st;

    fn windows() -> (Window, Window) {
        Window::last_days(Utc.with_ymd_and_hms(2026, 12, 31, 0, 0, 0).unwrap(), 30)
    }

    /// A run `day` days into the 30-day period (negative: before it).
    fn run(id: &str, day: i64, ticket: &str, status: &str, pr: u64, tokens: f64) -> RunRow {
        let (w, _) = windows();
        RunRow {
            run_id: id.into(),
            ticket_id: ticket.into(),
            created_at: (w.start + chrono::Duration::days(day)).to_rfc3339(),
            status: status.into(),
            repo: "fernway/shop".into(),
            title: format!("Work {id}"),
            pr_number: pr,
            pr_outcome: match status {
                st::MERGED => "merged".into(),
                "pr_closed" => "closed".into(),
                _ => String::new(),
            },
            tokens_in: tokens,
            ..Default::default()
        }
    }
    fn failed(id: &str, day: i64, ticket: &str, tokens: f64) -> RunRow {
        run(id, day, ticket, st::FAILED, 0, tokens)
    }
    fn rec(repo: &str, pr: u64, asked: usize) -> ((String, u64), PrRecord) {
        (
            (repo.into(), pr),
            PrRecord {
                repo: repo.into(),
                pr,
                change_requests: (0..asked).map(|i| i.to_string()).collect(),
                ..Default::default()
            },
        )
    }
    fn ask(runs: &[RunRow], records: &Records) -> MergedPrCost {
        let (w, p) = windows();
        merged_pr_cost(w, p, runs, records, None, true)
    }

    #[test]
    fn failed_and_closed_attempts_count_and_open_work_does_not() {
        let runs = [
            run("a", 1, "FERN-1", st::MERGED, 10, 100.0),
            run("b", 2, "FERN-2", "pr_closed", 11, 40.0),
            failed("c", 3, "FERN-3", 60.0),
            run("d", 4, "FERN-4", st::COMPLETED, 12, 500.0),
            run("e", 5, "FERN-5", st::RUNNING, 0, 7.0),
            run("f", 6, "FERN-6", st::NO_CHANGE, 0, 9.0),
            run("g", 6, "FERN-7", st::NEEDS_INPUT, 0, 3.0),
        ];
        let c = ask(&runs, &Records::new());
        assert_eq!((c.total.merged_prs, c.total.runs), (1, 3));
        assert_eq!(c.total.tokens, 200);
        assert_eq!((c.total.unmerged_runs, c.total.unmerged_tokens), (2, 100));
        assert_eq!(c.total.tokens_per_pr, Some(200));
        assert!(!c.total.enough);
        assert_eq!(
            (c.not_counted.open_prs, c.not_counted.open_runs),
            (1, 3),
            "an open pull request, a running run and a waiting one"
        );
        assert_eq!(c.not_counted.open_tokens, 510);
        assert_eq!(
            (c.not_counted.no_change_runs, c.not_counted.no_change_tokens),
            (1, 9)
        );
    }

    #[test]
    fn attempts_join_the_pull_request_that_merged_after_them_on_their_ticket() {
        let mut no_repo = failed("a", -3, "FERN-1", 10.0);
        no_repo.repo = String::new();
        let mut elsewhere = failed("x", 1, "FERN-1", 1000.0);
        elsewhere.repo = "fernway/api".into();
        let runs = [
            // Before the period: it still belongs to the pull request below.
            no_repo,
            run("b", 1, "FERN-1", "pr_closed", 20, 30.0),
            elsewhere,
            run("c", 2, "FERN-1", st::MERGED, 21, 100.0),
            run("d", 3, "FERN-1", st::COMPLETED, 21, 5.0),
            // After it merged: its own piece.
            failed("e", 9, "FERN-1", 50.0),
        ];
        let c = ask(&runs, &Records::new());
        let h = &c.heaviest[0];
        assert_eq!((h.pr_number, h.attempts_before, h.runs), (21, 2, 4));
        assert_eq!(h.tokens, 145);
        assert_eq!(h.run_id, "d", "its newest run");
        assert_eq!(c.total.tokens, 145 + 1000 + 50);
        assert!(h.why[0].starts_with("2 attempts on the same ticket came first"));
        assert_eq!(h.why[1], "2 runs worked on it.");
        // By repository adds up to the total.
        assert_eq!(c.by_repo.iter().map(|r| r.cost.tokens).sum::<u64>(), 1195);
        assert_eq!(c.by_repo[0].name, "fernway/api");
        assert_eq!(c.by_repo[0].cost.tokens_per_pr, None, "none merged there");
    }

    #[test]
    fn a_run_with_no_ticket_is_never_another_ones_attempt() {
        let runs = [
            failed("a", 1, "", 10.0),
            run("b", 2, "", st::MERGED, 5, 100.0),
        ];
        let c = ask(&runs, &Records::new());
        assert_eq!(c.heaviest[0].attempts_before, 0);
        assert_eq!(c.total.tokens, 110);
    }

    #[test]
    fn tokens_on_a_persons_plan_are_never_added_to_the_clouds() {
        let mut r = run("a", 1, "FERN-1", st::MERGED, 10, 100.0);
        r.machine = runner_api::usage::Tokens::new(3000, 500, 500);
        let mut open = run("b", 1, "FERN-2", st::RUNNING, 0, 1.0);
        open.machine = runner_api::usage::Tokens::new(7, 0, 0);
        let c = ask(&[r, open], &Records::new());
        assert_eq!((c.total.tokens, c.total.claude_plan_tokens), (100, 4000));
        assert_eq!(c.total.claude_plan_tokens_per_pr, Some(4000));
        assert_eq!(c.heaviest[0].tokens, 100);
        assert_eq!(c.not_counted.claude_plan_tokens, 7);
    }

    #[test]
    fn touches_add_up_and_say_when_some_were_not_recorded() {
        let mut a = run("a", 2, "FERN-1", st::MERGED, 10, 1.0);
        a.human_commits = Some(2);
        a.answers = 1;
        a.messages = 3;
        let mut before = failed("b", 1, "FERN-1", 1.0);
        before.status = st::RETRIED.into();
        before.failed_pass = "implement".into();
        let c = ask(
            &[a, before, run("c", 3, "FERN-2", st::MERGED, 11, 1.0)],
            &Records::from([rec("fernway/shop", 10, 2)]),
        );
        let t = c.total.touches;
        assert_eq!(
            (
                t.commits,
                t.change_requests,
                t.answers,
                t.messages,
                t.retries
            ),
            (2, 2, 1, 3, 1)
        );
        assert_eq!((t.total, t.prs_not_recorded), (9, 1));
        assert_eq!(c.total.touches_per_pr, Some(4.5));
    }

    #[test]
    fn few_merged_pull_requests_are_counts_and_never_compared() {
        let mk = |n: i64, from: i64| -> Vec<RunRow> {
            (0..n)
                .map(|i| {
                    run(
                        &format!("r{from}-{i}"),
                        from + i,
                        &format!("FERN-{from}{i}"),
                        st::MERGED,
                        (100 + from + i) as u64,
                        10.0,
                    )
                })
                .collect()
        };
        let mut runs = mk(4, 0);
        runs.extend(mk(6, -20));
        let c = ask(&runs, &Records::new());
        assert_eq!(c.previous, None);
        assert_eq!(c.not_compared.as_deref(), Some("too_few_merged"));

        let mut runs = mk(5, 0);
        runs.extend(mk(6, -20));
        runs[0].tokens_in = 95.0;
        let c = ask(&runs, &Records::new());
        assert_eq!(c.previous.as_ref().map(|p| p.merged_prs), Some(6));
        assert!(
            c.heaviest[0].why[0].contains("10 times the tokens"),
            "{:?}",
            c.heaviest[0].why
        );
        let (w, p) = windows();
        let c = merged_pr_cost(w, p, &runs, &Records::new(), None, false);
        assert_eq!(c.not_compared.as_deref(), Some("run_records_were_partial"));
        assert_eq!(c.previous, None);
    }

    #[test]
    fn weeks_cover_the_period_and_add_up() {
        let runs = [
            run("a", 0, "FERN-1", st::MERGED, 1, 10.0),
            run("b", 6, "FERN-2", st::MERGED, 2, 10.0),
            run("c", 7, "FERN-3", st::MERGED, 3, 10.0),
            failed("d", 29, "FERN-4", 5.0),
        ];
        let c = ask(&runs, &Records::new());
        let n: Vec<usize> = c.weeks.iter().map(|w| w.cost.merged_prs).collect();
        assert_eq!(n, [2, 1, 0, 0, 0]);
        assert_eq!(
            (c.weeks[0].start.as_str(), c.weeks[0].end.as_str()),
            ("2026-12-01", "2026-12-07")
        );
        assert_eq!(c.weeks[4].end, "2026-12-30");
        assert_eq!(c.weeks[4].cost.tokens_per_pr, None);
        assert_eq!(
            c.weeks.iter().map(|w| w.cost.tokens).sum::<u64>(),
            c.total.tokens
        );
        let (w, p) = Window::last_days(windows().0.end, 7);
        let short = merged_pr_cost(w, p, &runs, &Records::new(), None, true);
        assert!(short.weeks.is_empty());
    }

    #[test]
    fn kinds_of_work_and_one_repository() {
        let mut v = run("a", 1, "FERN-1", st::MERGED, 1, 10.0);
        v.source = "voyage".into();
        let mut alert = run("b", 1, "ALERT-2", st::MERGED, 2, 20.0);
        alert.source = "alert".into();
        alert.repo = "Fernway/API".into();
        let runs = [v, alert];
        let c = ask(&runs, &Records::new());
        let names: Vec<&str> = c.by_kind.iter().map(|k| k.name.as_str()).collect();
        assert_eq!(names, ["logs", "voyages"]);
        let (w, p) = windows();
        let one = merged_pr_cost(w, p, &runs, &Records::new(), Some("fernway/api"), true);
        assert_eq!((one.total.merged_prs, one.total.tokens), (1, 20));
    }

    #[test]
    fn a_simple_change_says_so_and_ci_fixes_are_named() {
        let plain = run("a", 1, "FERN-1", st::MERGED, 1, 10.0);
        let mut red = run("b", 1, "FERN-2", st::MERGED, 2, 20.0);
        red.ci_fix_attempts = 4;
        red.cache_read_tokens = 180.0;
        let c = ask(&[plain, red], &Records::from([rec("fernway/shop", 2, 1)]));
        assert_eq!(
            c.heaviest[0].why,
            [
                "CI went red and took 4 rounds of fixes.",
                "People asked for changes once.",
                "90% of the tokens were text read again from the cache, which weighs far less \
                 than new input."
            ]
        );
        assert!(c.heaviest[1].why[0].starts_with("One run did all of it"));
    }

    #[test]
    fn the_download_adds_up_to_the_page_and_never_runs_as_a_formula() {
        let mut a = run("a", 2, "FERN-1", st::MERGED, 10, 100.0);
        a.title = "=HYPERLINK(\"x\"), then \"more\"".into();
        a.merged_at = "2026-12-05T10:00:00Z".into();
        let runs = [
            a,
            failed("b", 1, "FERN-1", 25.0),
            failed("c", 1, "FERN-2", 5.0),
            run("d", 1, "FERN-3", st::RUNNING, 0, 900.0),
        ];
        let (w, _) = windows();
        let text = csv(w, &runs, &Records::new(), None);
        let lines: Vec<&str> = text.trim_end().split("\r\n").collect();
        assert_eq!(lines.len(), 4);
        assert_eq!(lines[0].split(',').count(), CSV_HEAD.len());
        let merged = lines.iter().find(|l| l.starts_with("merged,yes")).unwrap();
        assert!(merged.contains("\"'=HYPERLINK(\"\"x\"\"), then \"\"more\"\"\""));
        assert!(merged.contains(",2,1,125,125,0,0,0,25,0,"), "{merged}");
        assert!(lines.iter().any(|l| l.starts_with("open,no")));
        assert!(lines.iter().any(|l| l.starts_with("failed,yes")));
        assert_eq!(cell("-5"), "'-5");
    }
}
