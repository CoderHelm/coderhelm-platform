//! What happened to every pull request after it closed, kept long enough to
//! answer "how long do our pull requests usually take" from the org's own
//! history, and the nightly snapshot of each org and repository that the
//! overview reads instead of scanning pull requests on page load.
//!
//! - One history row per merged or closed pull request (`pk` = team id,
//!   `sk` = [`hist_sk`]), written when it closes, kept [`HISTORY_KEEP_SECS`]
//!   (over a year: a quarter-on-quarter comparison and a year of reverts
//!   fit). It carries every duration from **ready for review**, human
//!   review times that leave out the author and every bot, the wait
//!   ledger's turn changes, the review, request and check logs, CoderHelm's
//!   runs and review sessions on it, and its revert and follow-up links.
//! - One snapshot per scope and day (`sk` = [`snap_sk`]): counts by stage
//!   and turn, arrivals, merges, reviews asked and done, and the cycle-time
//!   percentiles the thresholds come from ([`Percentiles`]). A repository
//!   uses its own percentiles once it has [`MIN_MERGED_FOR_OWN`] merges in
//!   90 days, else the org's, and says so ([`Snapshot::inherited`]).
//!
//! Everything here is pure except the storage functions at the end, and
//! every read and write is keyed by the team.

use std::collections::{BTreeMap, BTreeSet};

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client as DynamoClient;
use serde::{Deserialize, Serialize};

use crate::pr_needs::{self, Status};
use crate::pr_record::{
    self, is_bot, is_coderhelm, CheckTransition, Item, Link, PrRecord, RequestEvent, ReviewEvent,
    Span,
};

/// Sort-key prefix of the history rows.
pub const HIST_PREFIX: &str = "PRHIST#";
/// Sort-key prefix of the daily snapshots.
pub const SNAP_PREFIX: &str = "PRSNAP#";
/// How long a history row and a snapshot are kept.
pub const HISTORY_KEEP_SECS: i64 = 400 * 86_400;
/// A repository uses its own percentiles from this many merges in 90 days.
pub const MIN_MERGED_FOR_OWN: usize = 30;
/// Weeks of history before the org's own percentiles stand on their own.
pub const MIN_WEEKS_OWN: i64 = 8;
/// A revert or a follow-up within this long of the merge counts as rework.
pub const REWORK_WINDOW_SECS: i64 = 14 * 86_400;
/// Most repositories one snapshot run covers per team.
pub const MAX_SNAPSHOT_REPOS: usize = 300;
/// Most history rows one snapshot run reads per team.
pub const MAX_HISTORY_READ: usize = 25_000;

const DAY: i64 = 86_400;

pub fn hist_sk(repo: &str, number: u64) -> String {
    format!("{HIST_PREFIX}{repo}#{number:06}")
}

/// `org` for the org scope, `org/repo` for a repository.
pub fn snap_sk(scope: &str, day: &str) -> String {
    format!("{SNAP_PREFIX}{scope}#{day}")
}

/// The days a merge rate and a "last month" sentence look back over.
pub const CLOSED_WINDOW_DAYS: i64 = 30;

/// Who wrote it.
pub fn author_type(login: &str) -> &'static str {
    if is_coderhelm(login) {
        "coderhelm"
    } else if is_bot(login) {
        "bot"
    } else {
        "person"
    }
}

/// A merged or closed pull request.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct History {
    pub repo: String,
    pub number: u64,
    pub title: String,
    pub author: String,
    /// `person`, `coderhelm` or `bot`.
    pub author_type: String,
    pub created_at: i64,
    pub ready_at: i64,
    pub first_human_review_at: i64,
    pub first_coderhelm_review_at: i64,
    pub final_approval_at: i64,
    pub merged: bool,
    pub merged_at: i64,
    pub closed_at: i64,
    pub merged_by: String,
    /// Who closed it without merging, when an event said so (a login).
    pub closed_by: String,
    /// When someone last worked on it ([`PrRecord::last_touched_at`]); 0 on
    /// rows read back from GitHub's search, which doesn't say.
    pub last_touched_at: i64,
    /// The tickets its title and branch name ([`Self::ticket_keys`] reads
    /// the title on rows from before this field).
    pub tickets: Vec<String>,
    /// People's rounds of changes requested.
    pub changes_rounds: u32,
    pub additions: u32,
    pub deletions: u32,
    /// CoderHelm's part: `author`, `fixer`, `reviewer` or `none`.
    pub coderhelm_role: String,
    pub run_ids: Vec<String>,
    pub session_ids: Vec<String>,
    /// The person who asked CoderHelm for it.
    pub requester: String,
    pub spans: Vec<Span>,
    pub review_log: Vec<ReviewEvent>,
    pub request_log: Vec<RequestEvent>,
    pub check_log: Vec<CheckTransition>,
    pub links: Vec<Link>,
    /// The pull request that reverted it, and when (certain).
    pub reverted_by: Option<(String, u64, i64)>,
    /// Later pull requests suspected of fixing it, each with its reason
    /// (suspect, never cause).
    pub follow_ups: Vec<Suspect>,
    /// How it was reviewed: `human_approved`, `ai_only`,
    /// `non_owner_on_owned`, `bypass_or_exempt` or `no_review`
    /// ([`coverage_of`]).
    pub coverage: String,
    /// Merged past a rule that still held it, and which: CoderHelm's own
    /// merges included (`merged_by_type`).
    pub bypass: Option<String>,
    pub merged_by_type: String,
    /// `feature`, `dependency` or `security`, its severity, and when its
    /// clock started (ready for review).
    pub category: String,
    pub severity: String,
    /// Checks that failed and then passed on the same commit.
    pub flaky_checks: Vec<String>,
    /// How far the base had moved under it at the end.
    pub drift_behind: u32,
    pub drift_overlap: u32,
    /// CoderHelm's last run on it: how it ended, and why it stopped when a
    /// person had to act (`handback` code).
    pub run_outcome: String,
    pub stop_reason: String,
    /// The paths it changed (the record's): who knows which files, for
    /// the For you page's review suggestions; who reviewed which paths,
    /// and which merges touched a sensitive path.
    pub files: Vec<String>,
    /// What CoderHelm's runs on it cost, in millionths of a dollar.
    pub cost_micro_usd: u64,
    /// New input plus output tokens CoderHelm's runs on it used: what a
    /// person is shown (0 on rows from before they were kept).
    pub tokens: u64,
    /// Where the row came from: `events` (written when the pull request
    /// closed, from its record) or `search` (the backfill). An events row
    /// is never thinned by a search row ([`merge`]).
    pub source: String,
    /// What GitHub would not give when the row was written (`reviews`,
    /// `rules`): what is built from it is "not available", never zero.
    pub unread: Vec<String>,
    /// The reviews were read (from the search or from REST) when the row
    /// was written. Rows from before this field have it false, and an
    /// empty review log on one of them proves nothing
    /// ([`History::reviews_unknown`]).
    pub reviews_checked: bool,
}

/// A later pull request suspected of fixing an earlier one.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Suspect {
    pub repo: String,
    pub number: u64,
    pub at: i64,
    /// Why it is suspected, in words ("names it in its description",
    /// "labeled hotfix and names it").
    pub reason: String,
}

/// How a closed pull request was reviewed, one of five.
pub fn coverage_of(r: &PrRecord) -> &'static str {
    let human = r
        .review_log
        .iter()
        .any(|v| v.human && v.state == "APPROVED");
    let bot = r
        .review_log
        .iter()
        .any(|v| !v.human && v.state == "APPROVED" && is_bot(&v.who));
    // Reviews GitHub didn't give say nothing: not "no review".
    if r.is_unread("reviews") {
        return "unknown";
    }
    // GitHub's decision counts only when it was read or worked out after
    // the last review and request; a stale one never names a bypass.
    let held = r.decision_fresh()
        && matches!(
            r.review_decision.as_deref(),
            Some("REVIEW_REQUIRED") | Some("CHANGES_REQUESTED")
        );
    if human && held && r.codeowners_required {
        "non_owner_on_owned"
    } else if human {
        "human_approved"
    } else if r.status == "merged" && (held || r.approvals_required > 0) {
        "bypass_or_exempt"
    } else if bot {
        "ai_only"
    } else {
        "no_review"
    }
}

/// The rule a merge went past, when GitHub still held it at the merge.
pub fn bypass_of(r: &PrRecord) -> Option<String> {
    if r.status != "merged" {
        return None;
    }
    let f = r.facts();
    let (failing, _) = f.checks.blocking();
    // The review decision and GitHub's merge state come from the sync or
    // are worked out at each review event: a decision older than the last
    // review or request says nothing about the merge, so no bypass is
    // named from it.
    let fresh = r.decision_fresh();
    if fresh && matches!(r.review_decision.as_deref(), Some("CHANGES_REQUESTED")) {
        Some("merged with changes requested".into())
    } else if fresh && matches!(r.review_decision.as_deref(), Some("REVIEW_REQUIRED")) {
        Some("merged before the required review".into())
    } else if !failing.is_empty() && !f.checks.required.is_empty() {
        Some(format!(
            "merged with required checks failing: {}",
            failing.join(", ")
        ))
    } else if fresh && r.synced_at >= r.decision_at && r.merge_state == "blocked" {
        Some("merged while the branch's rules blocked it".into())
    } else {
        None
    }
}

impl History {
    pub fn from_record(r: &PrRecord) -> History {
        let role = if r.author_is_coderhelm() {
            "author"
        } else if !r.coderhelm.run_ids.is_empty() || !r.coderhelm.run_id.is_empty() {
            "fixer"
        } else if r.first_coderhelm_review_at().is_some() || !r.coderhelm.session_id.is_empty() {
            "reviewer"
        } else {
            "none"
        };
        let mut run_ids = r.coderhelm.run_ids.clone();
        if !r.coderhelm.run_id.is_empty() && !run_ids.contains(&r.coderhelm.run_id) {
            run_ids.push(r.coderhelm.run_id.clone());
        }
        let mut session_ids = r.coderhelm.session_ids.clone();
        if !r.coderhelm.session_id.is_empty() && !session_ids.contains(&r.coderhelm.session_id) {
            session_ids.push(r.coderhelm.session_id.clone());
        }
        let merged = r.status == "merged";
        History {
            repo: r.repo.clone(),
            number: r.number,
            title: r.title.clone(),
            author: r.author.clone(),
            author_type: author_type(&r.author).into(),
            created_at: r.created_at,
            ready_at: r.ready_or_created(),
            first_human_review_at: r.first_human_review_at().unwrap_or(0),
            first_coderhelm_review_at: r.first_coderhelm_review_at().unwrap_or(0),
            final_approval_at: r.final_approval_at().unwrap_or(0),
            merged,
            merged_at: if merged { r.closed_at } else { 0 },
            closed_at: r.closed_at,
            merged_by: r.merged_by.clone(),
            closed_by: if merged {
                String::new()
            } else {
                r.events
                    .iter()
                    .rev()
                    .find(|e| e.kind == "closed")
                    .map(|e| e.actor.clone())
                    .unwrap_or_default()
            },
            last_touched_at: r.last_touched_at(),
            tickets: crate::course_state::keys_of_pr(&r.title, &r.head_ref),
            changes_rounds: r.changes_rounds(),
            additions: r.additions,
            deletions: r.deletions,
            coderhelm_role: role.into(),
            run_ids,
            session_ids,
            requester: r.requester.clone(),
            spans: r.spans.clone(),
            review_log: r.review_log.clone(),
            request_log: r.request_log.clone(),
            check_log: r.check_log.clone(),
            links: r.links.clone(),
            reverted_by: None,
            follow_ups: Vec::new(),
            coverage: coverage_of(r).into(),
            bypass: bypass_of(r),
            merged_by_type: if r.merged_by.is_empty() {
                String::new()
            } else {
                author_type(&r.merged_by).into()
            },
            category: r.category.clone(),
            severity: r.severity.clone(),
            flaky_checks: pr_record::flaky_checks(&r.check_attempts),
            unread: r.unread.clone(),
            reviews_checked: !r.is_unread("reviews"),
            drift_behind: r.drift_behind,
            drift_overlap: r.drift_overlap,
            run_outcome: String::new(),
            stop_reason: String::new(),
            files: r.files.clone(),
            cost_micro_usd: 0,
            tokens: 0,
            source: "events".into(),
        }
    }

    /// Whether who reviewed it is unknown: GitHub didn't give its reviews,
    /// or the row is an old backfilled one with an empty review log that
    /// was never checked. Its coverage, review times and approvals are then
    /// "not available", never "no review".
    pub fn reviews_unknown(&self) -> bool {
        self.unread.iter().any(|u| u == "reviews")
            || self.coverage == "unknown"
            || (self.source == "search" && !self.reviews_checked && self.review_log.is_empty())
    }

    /// Takes the pull request's reviews as read from GitHub (the REST list
    /// of reviews), ending what was unknown about them: the log and every
    /// number worked out from it. The coverage is worked out as
    /// [`coverage_of`] does, from what the row kept: a merge that went past
    /// a rule is a bypass.
    pub fn take_reviews(&mut self, log: Vec<ReviewEvent>) {
        let mut log = log;
        log.sort_by_key(|r| r.at);
        self.review_log = log;
        self.first_human_review_at = self
            .review_log
            .iter()
            .filter(|r| r.human && r.state != "DISMISSED")
            .map(|r| r.at)
            .min()
            .unwrap_or(0);
        self.first_coderhelm_review_at = self
            .review_log
            .iter()
            .filter(|r| is_coderhelm(&r.who))
            .map(|r| r.at)
            .min()
            .unwrap_or(0);
        self.final_approval_at = self
            .review_log
            .iter()
            .filter(|r| r.human && r.state == "APPROVED")
            .map(|r| r.at)
            .max()
            .unwrap_or(0);
        self.changes_rounds = self
            .review_log
            .iter()
            .filter(|r| r.human && r.state == "CHANGES_REQUESTED")
            .count() as u32;
        let human = self
            .review_log
            .iter()
            .any(|v| v.human && v.state == "APPROVED");
        let bot = self
            .review_log
            .iter()
            .any(|v| !v.human && v.state == "APPROVED" && is_bot(&v.who));
        self.coverage = if human {
            "human_approved"
        } else if self.merged && self.bypass.is_some() {
            "bypass_or_exempt"
        } else if bot {
            "ai_only"
        } else {
            "no_review"
        }
        .into();
        self.unread.retain(|u| u != "reviews");
        self.reviews_checked = true;
    }

    /// The tickets it was for.
    pub fn ticket_keys(&self) -> Vec<String> {
        if self.tickets.is_empty() {
            crate::course_state::keys_of_pr(&self.title, "")
        } else {
            self.tickets.clone()
        }
    }

    /// When someone last worked on it, from what the row has: a person's
    /// or CoderHelm's review, a review being asked for, and when it was
    /// opened or made ready stand in where the time itself wasn't kept.
    pub fn touched_at(&self) -> i64 {
        let reviews = self
            .review_log
            .iter()
            .filter(|r| r.human || is_coderhelm(&r.who))
            .map(|r| r.at);
        let asked = self.request_log.iter().map(|r| r.at);
        reviews
            .chain(asked)
            .chain([self.last_touched_at, self.ready_at, self.created_at])
            .filter(|t| self.closed_at == 0 || *t <= self.closed_at)
            .max()
            .unwrap_or(0)
    }

    /// Ready to merged, in seconds.
    pub fn cycle_secs(&self) -> Option<i64> {
        (self.merged && self.merged_at > 0 && self.ready_at > 0)
            .then(|| (self.merged_at - self.ready_at).max(0))
    }

    /// Ready to the first human review, in seconds.
    pub fn first_review_secs(&self) -> Option<i64> {
        (self.first_human_review_at > 0 && self.ready_at > 0)
            .then(|| (self.first_human_review_at - self.ready_at).max(0))
    }

    /// Seconds a person held the turn, from ready to the end.
    pub fn waiting_on_person_secs(&self) -> i64 {
        waiting_on_person(
            &self.spans,
            self.ready_at,
            self.closed_at.max(self.merged_at),
        )
    }

    /// Reverted, or fixed by a later pull request, within 14 days of its
    /// merge (a proxy for a failed change, labeled as one).
    pub fn reworked(&self) -> bool {
        let within = |t: i64| {
            self.merged_at > 0 && t >= self.merged_at && t - self.merged_at <= REWORK_WINDOW_SECS
        };
        self.reverted_by
            .as_ref()
            .is_some_and(|(_, _, t)| within(*t))
            || self.follow_ups.iter().any(|f| within(f.at))
    }
}

/// Seconds the turn was a person's between `start` and `end`.
pub fn waiting_on_person(spans: &[Span], start: i64, end: i64) -> i64 {
    let mut total = 0;
    for (i, s) in spans.iter().enumerate() {
        let to = spans.get(i + 1).map(|n| n.from).unwrap_or(end);
        let from = s.from.max(start);
        if s.turn == "person" && to > from {
            total += to - from;
        }
    }
    total
}

/// The value at percentile `p` (0 to 100) of `v`, nearest rank; `None`
/// when empty.
pub fn percentile(v: &[i64], p: u32) -> Option<i64> {
    if v.is_empty() {
        return None;
    }
    let mut s = v.to_vec();
    s.sort_unstable();
    let rank = ((p as usize * s.len()).div_ceil(100)).max(1);
    Some(s[rank.min(s.len()) - 1])
}

/// The percentiles a scope's thresholds come from.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Percentiles {
    /// Ready to merged over the last 90 days: p50, p85, p95 (seconds).
    pub cycle: Vec<i64>,
    /// Ready to first human review over the last 8 weeks: p50, p85.
    pub first_review: Vec<i64>,
    /// Time in each plain status before leaving it, p85, over 90 days.
    pub stage_p85: BTreeMap<String, i64>,
    /// Merges they come from.
    pub merged: usize,
}

/// One scope's day.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Snapshot {
    /// `acme` (the org) or `acme/web`.
    pub scope: String,
    pub day: String,
    /// Open pull requests by plain status (`pr_needs::Status`) and by turn.
    pub stages: BTreeMap<String, u32>,
    pub turns: BTreeMap<String, u32>,
    pub open: u32,
    /// Open pull requests past the scope's p85 cycle time.
    pub past_p85: u32,
    /// In the 7 days to the snapshot.
    pub arrivals: u32,
    pub merges: u32,
    pub closed_unmerged: u32,
    pub review_requests: u32,
    pub reviews_done: u32,
    pub reverts: u32,
    /// Merges by author type.
    pub merges_by: BTreeMap<String, u32>,
    pub pct: Percentiles,
    /// The scope had too few merges and uses the org's percentiles.
    pub inherited: bool,
    /// The org has less than 8 weeks of history: external bands stand in.
    pub young: bool,
}

fn stage_durations(spans: &[Span], end: i64) -> BTreeMap<String, Vec<i64>> {
    let mut out: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    for (i, s) in spans.iter().enumerate() {
        let Some(status) = s.status() else {
            continue;
        };
        let to = spans.get(i + 1).map(|n| n.from).unwrap_or(end);
        out.entry(status.code().to_string())
            .or_default()
            .push((to - s.from).max(0));
    }
    out
}

fn pct_of(hist: &[&History], now: i64) -> Percentiles {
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
        for (k, v) in stage_durations(&h.spans, h.closed_at) {
            stages.entry(k).or_default().extend(v);
        }
    }
    Percentiles {
        cycle: [50, 85, 95]
            .iter()
            .filter_map(|p| percentile(&cycles, *p))
            .collect(),
        first_review: [50, 85]
            .iter()
            .filter_map(|p| percentile(&first, *p))
            .collect(),
        stage_p85: stages
            .into_iter()
            .filter_map(|(k, v)| percentile(&v, 85).map(|p| (k, p)))
            .collect(),
        merged: cycles.len(),
    }
}

/// Every scope's snapshot for the day of `now`: the org of each owner and
/// each repository (the first [`MAX_SNAPSHOT_REPOS`]).
pub fn snapshots(open: &[(PrRecord, Status, String)], hist: &[History], now: i64) -> Vec<Snapshot> {
    let day = chrono::DateTime::from_timestamp(now, 0)
        .map(|d| d.format("%Y-%m-%d").to_string())
        .unwrap_or_default();
    let week = now - 7 * DAY;
    let mut scopes: BTreeSet<String> = BTreeSet::new();
    for (r, _, _) in open {
        scopes.insert(r.org().to_string());
        scopes.insert(r.repo.clone());
    }
    for h in hist {
        scopes.insert(h.repo.split('/').next().unwrap_or("").to_string());
        scopes.insert(h.repo.clone());
    }
    let first_seen = hist
        .iter()
        .map(|h| h.created_at)
        .chain(open.iter().map(|(r, _, _)| r.created_at))
        .filter(|t| *t > 0)
        .min()
        .unwrap_or(now);
    let young = now - first_seen < MIN_WEEKS_OWN * 7 * DAY;
    let in_scope = |scope: &str, repo: &str| {
        if scope.contains('/') {
            repo.eq_ignore_ascii_case(scope)
        } else {
            repo.split('/')
                .next()
                .is_some_and(|o| o.eq_ignore_ascii_case(scope))
        }
    };
    let mut orgs: BTreeMap<String, Percentiles> = BTreeMap::new();
    let mut out = Vec::new();
    let mut repos = 0;
    // Orgs first, so a repository can inherit its org's percentiles.
    let ordered: Vec<String> = scopes
        .iter()
        .filter(|s| !s.contains('/'))
        .chain(scopes.iter().filter(|s| s.contains('/')))
        .cloned()
        .collect();
    for scope in ordered {
        if scope.is_empty() {
            continue;
        }
        if scope.contains('/') {
            repos += 1;
            if repos > MAX_SNAPSHOT_REPOS {
                break;
            }
        }
        let h: Vec<&History> = hist.iter().filter(|h| in_scope(&scope, &h.repo)).collect();
        let own = pct_of(&h, now);
        let org = scope.split('/').next().unwrap_or("").to_string();
        let (pct, inherited) = if scope.contains('/') && own.merged < MIN_MERGED_FOR_OWN {
            (orgs.get(&org).cloned().unwrap_or(own), true)
        } else {
            (own, false)
        };
        if !scope.contains('/') {
            orgs.insert(scope.clone(), pct.clone());
        }
        let mut s = Snapshot {
            scope: scope.clone(),
            day: day.clone(),
            pct: pct.clone(),
            inherited,
            young,
            ..Default::default()
        };
        for st in pr_needs::STATUSES {
            s.stages.insert(st.code().into(), 0);
        }
        let p85 = pct.cycle.get(1).copied();
        for (r, stage, turn) in open.iter().filter(|(r, _, _)| in_scope(&scope, &r.repo)) {
            *s.stages.entry(stage.code().into()).or_default() += 1;
            *s.turns.entry(turn.clone()).or_default() += 1;
            s.open += 1;
            let age = now - r.ready_or_created();
            if *stage != Status::Draft && p85.is_some_and(|p| age > p) {
                s.past_p85 += 1;
            }
            if r.ready_or_created() > week {
                s.arrivals += 1;
            }
            s.review_requests += r.request_log.iter().filter(|q| q.at > week).count() as u32;
            s.reviews_done += r
                .review_log
                .iter()
                .filter(|q| q.human && q.at > week)
                .count() as u32;
        }
        for h in &h {
            if h.ready_at > week {
                s.arrivals += 1;
            }
            if h.merged && h.merged_at > week {
                s.merges += 1;
                *s.merges_by.entry(h.author_type.clone()).or_default() += 1;
            } else if !h.merged && h.closed_at > week {
                s.closed_unmerged += 1;
            }
            if h.reverted_by.as_ref().is_some_and(|(_, _, t)| *t > week) {
                s.reverts += 1;
            }
            s.review_requests += h.request_log.iter().filter(|q| q.at > week).count() as u32;
            s.reviews_done += h
                .review_log
                .iter()
                .filter(|q| q.human && q.at > week)
                .count() as u32;
        }
        out.push(s);
    }
    out
}

// ─── The history backfill ───────────────────────────────────────────────────

/// Sort-key prefix of each organization's backfill progress.
pub const BACKFILL_PREFIX: &str = "PRBACKFILL#";
/// Months of closed pull requests the backfill reads (over 400 days).
pub const BACKFILL_MONTHS: u32 = 14;

pub fn backfill_sk(owner: &str) -> String {
    format!("{BACKFILL_PREFIX}{owner}")
}

/// How far one organization's history backfill has read: a month at a time,
/// newest first, resumed from its page cursor after a pause.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Backfill {
    pub owner: String,
    /// Months fully read (0 is the current month).
    pub months_read: u32,
    /// The page cursor inside the month being read.
    pub cursor: Option<String>,
    pub done: bool,
    /// The budget held it until then (epoch seconds; 0 not held).
    pub paused_until: i64,
    /// Why it is held, in words.
    pub paused_why: String,
    /// History rows written, by repository.
    pub repos: BTreeMap<String, u32>,
    pub pages: u32,
    pub started_at: i64,
    pub updated_at: i64,
    /// The last day the reconcile read after the backfill was done.
    pub reconciled_to: String,
}

impl Backfill {
    /// The window of month `i` back from `now` (`YYYY-MM-DD` inclusive).
    pub fn window(now: i64, i: u32) -> (String, String) {
        use chrono::{Datelike, Duration, NaiveDate};
        let today = chrono::DateTime::from_timestamp(now, 0)
            .map(|d| d.date_naive())
            .unwrap_or_default();
        let mut y = today.year();
        let mut m = today.month() as i32 - i as i32;
        while m <= 0 {
            m += 12;
            y -= 1;
        }
        let first = NaiveDate::from_ymd_opt(y, m as u32, 1).unwrap_or(today);
        let next = if m == 12 {
            NaiveDate::from_ymd_opt(y + 1, 1, 1)
        } else {
            NaiveDate::from_ymd_opt(y, m as u32 + 1, 1)
        }
        .unwrap_or(today);
        let last = (next - Duration::days(1)).min(today);
        (
            first.format("%Y-%m-%d").to_string(),
            last.format("%Y-%m-%d").to_string(),
        )
    }
}

pub async fn load_backfill(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    owner: &str,
) -> Result<Option<Backfill>, Err> {
    pr_record::get_doc(dynamo, table, team_id, &backfill_sk(owner)).await
}

pub async fn save_backfill(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    b: &Backfill,
) -> Result<(), Err> {
    dynamo
        .put_item()
        .table_name(table)
        .item("pk", AttributeValue::S(team_id.into()))
        .item("sk", AttributeValue::S(backfill_sk(&b.owner)))
        .item("doc", AttributeValue::S(serde_json::to_string(b)?))
        .send()
        .await?;
    Ok(())
}

/// A closed pull request from the sync's search, as its history row.
pub fn history_of_node(repo: &str, node: &serde_json::Value, now: i64) -> Option<History> {
    let number = node["number"].as_u64()?;
    let mut r = PrRecord::new(repo, number);
    r.apply_node(node, now, now);
    (!r.is_open()).then(|| History {
        source: "search".into(),
        ..History::from_record(&r)
    })
}

// ─── Storage ────────────────────────────────────────────────────────────────

type Err = Box<dyn std::error::Error + Send + Sync>;

fn empty(v: &serde_json::Value) -> bool {
    match v {
        serde_json::Value::Null => true,
        serde_json::Value::String(s) => s.is_empty(),
        serde_json::Value::Number(n) => n.as_f64() == Some(0.0),
        serde_json::Value::Array(a) => a.is_empty(),
        serde_json::Value::Object(o) => o.is_empty(),
        serde_json::Value::Bool(b) => !b,
    }
}

/// One row out of the stored one and a new one, never thinner than
/// either. The row from events wins over the search's (it holds the change
/// log, the runs and the logs the search can't see); between two of the
/// same source the newer wins. Every field the winner left empty is taken
/// from the other, and revert and follow-up links are kept from both.
pub fn merge(new: &History, old: &History) -> History {
    let new_wins = !(old.source == "events" && new.source == "search");
    let (win, other) = if new_wins { (new, old) } else { (old, new) };
    let mut w = serde_json::to_value(win).unwrap_or_default();
    let o = serde_json::to_value(other).unwrap_or_default();
    if let (Some(w), Some(o)) = (w.as_object_mut(), o.as_object()) {
        for (k, v) in o {
            if w.get(k).is_none_or(empty) && !empty(v) {
                w.insert(k.clone(), v.clone());
            }
        }
    }
    let mut h: History = serde_json::from_value(w).unwrap_or_else(|_| win.clone());
    // What was unread is the winner's own word: a field filled from the
    // other row may not bring its unread list along, and a row that was
    // read, when the other was not, keeps its reviews.
    h.unread = win.unread.clone();
    h.reviews_checked = win.reviews_checked;
    if win.reviews_unknown() && !other.reviews_unknown() {
        h.review_log = other.review_log.clone();
        h.first_human_review_at = other.first_human_review_at;
        h.first_coderhelm_review_at = other.first_coderhelm_review_at;
        h.final_approval_at = other.final_approval_at;
        h.changes_rounds = other.changes_rounds;
        h.coverage = other.coverage.clone();
        h.unread = other.unread.clone();
        h.reviews_checked = other.reviews_checked;
    }
    h.reverted_by = new.reverted_by.clone().or_else(|| old.reverted_by.clone());
    h.follow_ups = old.follow_ups.clone();
    for f in &new.follow_ups {
        if !h
            .follow_ups
            .iter()
            .any(|x| x.repo == f.repo && x.number == f.number)
        {
            h.follow_ups.push(f.clone());
        }
    }
    h
}

/// Write a closed pull request's history (again, when it closes again),
/// merged with the stored row ([`merge`]): the backfill and the reconcile
/// never thin a row the gateway wrote from events.
pub async fn put(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    h: &History,
    now: i64,
) -> Result<(), Err> {
    let h = match load(dynamo, table, team_id, &h.repo, h.number).await? {
        Some(old) => merge(h, &old),
        None => h.clone(),
    };
    dynamo
        .put_item()
        .table_name(table)
        .item("pk", AttributeValue::S(team_id.into()))
        .item("sk", AttributeValue::S(hist_sk(&h.repo, h.number)))
        .item("doc", AttributeValue::S(serde_json::to_string(&h)?))
        .item("closed_at", AttributeValue::N(h.closed_at.to_string()))
        .item(
            "ttl",
            AttributeValue::N((h.closed_at.max(now) + HISTORY_KEEP_SECS).to_string()),
        )
        .send()
        .await?;
    Ok(())
}

pub async fn load(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    repo: &str,
    number: u64,
) -> Result<Option<History>, Err> {
    pr_record::get_doc(dynamo, table, team_id, &hist_sk(repo, number)).await
}

/// A merged pull request reverting or following up an earlier one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rework<'a> {
    /// The earlier pull request.
    pub target: (&'a str, u64),
    /// The later one, and when it merged.
    pub by: (&'a str, u64),
    pub at: i64,
    pub revert: bool,
    /// Why a follow-up is suspected.
    pub reason: String,
}

/// Mark the earlier pull request reverted or followed up: only a merged
/// pull request of the same team, and a follow-up within the rework window.
pub async fn mark(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    w: &Rework<'_>,
    now: i64,
) -> Result<bool, Err> {
    let (target, by, at, revert) = (w.target, w.by, w.at, w.revert);
    let Some(mut h) = load(dynamo, table, team_id, target.0, target.1).await? else {
        return Ok(false);
    };
    if !h.merged || at < h.merged_at || (!revert && at - h.merged_at > REWORK_WINDOW_SECS) {
        return Ok(false);
    }
    if revert {
        h.reverted_by = Some((by.0.to_string(), by.1, at));
    } else if !h
        .follow_ups
        .iter()
        .any(|f| f.repo == by.0 && f.number == by.1)
    {
        h.follow_ups.push(Suspect {
            repo: by.0.to_string(),
            number: by.1,
            at,
            reason: w.reason.clone(),
        });
    } else {
        return Ok(false);
    }
    put(dynamo, table, team_id, &h, now).await?;
    Ok(true)
}

/// Every history row of a team closed after `since` (bounded).
pub async fn all_since(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    since: i64,
) -> Result<Vec<History>, Err> {
    since_under(dynamo, table, team_id, HIST_PREFIX, since).await
}

/// Every history row of one repository closed after `since`.
pub async fn repo_since(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    repo: &str,
    since: i64,
) -> Result<Vec<History>, Err> {
    let prefix = format!("{HIST_PREFIX}{repo}#");
    since_under(dynamo, table, team_id, &prefix, since).await
}

async fn since_under(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    prefix: &str,
    since: i64,
) -> Result<Vec<History>, Err> {
    let mut out = Vec::new();
    let mut start: Option<Item> = None;
    loop {
        let page = dynamo
            .query()
            .table_name(table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .filter_expression("closed_at >= :s")
            .expression_attribute_values(":pk", AttributeValue::S(team_id.into()))
            .expression_attribute_values(":p", AttributeValue::S(prefix.into()))
            .expression_attribute_values(":s", AttributeValue::N(since.to_string()))
            .set_exclusive_start_key(start)
            .send()
            .await?;
        for item in page.items() {
            if let Some(h) = item
                .get("doc")
                .and_then(|v| v.as_s().ok())
                .and_then(|d| serde_json::from_str::<History>(d).ok())
            {
                out.push(h);
            }
        }
        start = page.last_evaluated_key().cloned();
        if start.is_none() || out.len() >= MAX_HISTORY_READ {
            // Reverts and fixes, worked out from the rows on every read
            // (nothing ever wrote them; `pr_rework`).
            crate::pr_rework::fill(&mut out);
            return Ok(out);
        }
    }
}

/// Write the day's snapshots.
pub async fn put_snapshots(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    snaps: &[Snapshot],
    now: i64,
) -> Result<usize, Err> {
    let mut n = 0;
    for s in snaps {
        dynamo
            .put_item()
            .table_name(table)
            .item("pk", AttributeValue::S(team_id.into()))
            .item("sk", AttributeValue::S(snap_sk(&s.scope, &s.day)))
            .item("doc", AttributeValue::S(serde_json::to_string(s)?))
            .item(
                "ttl",
                AttributeValue::N((now + HISTORY_KEEP_SECS).to_string()),
            )
            .send()
            .await?;
        n += 1;
    }
    Ok(n)
}

/// A scope's snapshots from `since_day` (`YYYY-MM-DD`) on, oldest first.
pub async fn snapshots_of(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    scope: &str,
    since_day: &str,
) -> Result<Vec<Snapshot>, Err> {
    let out = dynamo
        .query()
        .table_name(table)
        .key_condition_expression("pk = :pk AND sk BETWEEN :a AND :b")
        .expression_attribute_values(":pk", AttributeValue::S(team_id.into()))
        .expression_attribute_values(":a", AttributeValue::S(snap_sk(scope, since_day)))
        .expression_attribute_values(":b", AttributeValue::S(snap_sk(scope, "9999")))
        .send()
        .await?;
    Ok(out
        .items()
        .iter()
        .filter_map(|i| i.get("doc").and_then(|v| v.as_s().ok()))
        .filter_map(|d| serde_json::from_str(d).ok())
        .collect())
}

/// The open records of a team with their stage and turn, for a snapshot.
pub fn open_with_status(recs: Vec<PrRecord>, now: i64) -> Vec<(PrRecord, Status, String)> {
    recs.into_iter()
        .filter(PrRecord::is_open)
        .filter_map(|r| {
            let f = r.facts();
            let n = pr_needs::decide(&r.repo, &f);
            let stage = crate::pr_view::status_of_record(&r, &n, &f, now)?;
            Some((r, stage, n.turn.code().to_string()))
        })
        .collect()
}

/// `pr_record` is the source of every history row.
pub fn from_records(recs: &[PrRecord]) -> Vec<History> {
    recs.iter()
        .filter(|r| !r.is_open())
        .map(History::from_record)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000;

    fn merged(repo: &str, n: u64, ready_ago: i64, merged_ago: i64) -> History {
        History {
            repo: repo.into(),
            number: n,
            author: "octocat".into(),
            author_type: "person".into(),
            created_at: NOW - ready_ago,
            ready_at: NOW - ready_ago,
            merged: true,
            merged_at: NOW - merged_ago,
            closed_at: NOW - merged_ago,
            ..Default::default()
        }
    }

    #[test]
    fn durations_start_at_ready_and_human_review_leaves_out_bots_and_the_author() {
        let mut r = PrRecord::new("acme/web", 1);
        r.author = "octocat".into();
        r.created_at = NOW - 10 * DAY;
        r.ready_at = NOW - 4 * DAY;
        r.status = "merged".into();
        r.closed_at = NOW;
        for (who, at, human) in [
            ("coderhelm[bot]", NOW - 3 * DAY, false),
            ("octocat", NOW - 3 * DAY + 1, false),
            ("mara", NOW - 2 * DAY, true),
        ] {
            r.review_log.push(ReviewEvent {
                who: who.into(),
                state: "APPROVED".into(),
                at,
                human,
                ..Default::default()
            });
        }
        let h = History::from_record(&r);
        assert_eq!(h.cycle_secs(), Some(4 * DAY));
        assert_eq!(h.first_review_secs(), Some(2 * DAY));
        assert_eq!(h.coderhelm_role, "reviewer");
        assert_eq!(h.first_coderhelm_review_at, NOW - 3 * DAY);
    }

    #[test]
    fn waiting_on_a_person_sums_the_person_turns_from_ready() {
        let spans = vec![
            Span {
                who: "nobody".into(),
                state: "draft".into(),
                from: 0,
                turn: "person".into(),
            },
            Span {
                who: "person:mara".into(),
                state: "needs_review".into(),
                from: 100,
                turn: "person".into(),
            },
            Span {
                who: "ci".into(),
                state: "checks_running".into(),
                from: 300,
                turn: "machines".into(),
            },
        ];
        assert_eq!(waiting_on_person(&spans, 100, 400), 200);
    }

    #[test]
    fn percentiles_are_nearest_rank() {
        let v: Vec<i64> = (1..=100).collect();
        assert_eq!(percentile(&v, 50), Some(50));
        assert_eq!(percentile(&v, 85), Some(85));
        assert_eq!(percentile(&v, 95), Some(95));
        assert_eq!(percentile(&[], 50), None);
    }

    #[test]
    fn a_small_repository_inherits_its_orgs_percentiles_and_says_so() {
        let mut hist: Vec<History> = (0..40)
            .map(|i| merged("acme/web", i, (i as i64 + 1) * 3600, 0))
            .collect();
        hist.extend((0..5).map(|i| merged("acme/api", 100 + i, 10 * DAY, 0)));
        let snaps = snapshots(&[], &hist, NOW);
        let org = snaps.iter().find(|s| s.scope == "acme").unwrap();
        let web = snaps.iter().find(|s| s.scope == "acme/web").unwrap();
        let api = snaps.iter().find(|s| s.scope == "acme/api").unwrap();
        assert!(!web.inherited);
        assert!(api.inherited);
        assert_eq!(api.pct, org.pct);
        assert_eq!(org.merges, 45);
        assert!(org.young, "less than 8 weeks of history");
    }

    #[test]
    fn rework_counts_only_inside_the_window() {
        let mut h = merged("acme/web", 1, DAY, 20 * DAY);
        h.follow_ups.push(Suspect {
            repo: "acme/web".into(),
            number: 2,
            at: NOW - 19 * DAY,
            reason: "names it in its description".into(),
        });
        assert!(h.reworked());
        h.follow_ups[0].at = NOW;
        assert!(!h.reworked());
    }

    #[test]
    fn a_revert_names_what_it_reverts() {
        assert_eq!(
            crate::pr_record::reverted(
                "Revert \"Round cart totals\"",
                "Reverts acme/web#318",
                "acme/web"
            ),
            Some(("acme/web".to_string(), 318))
        );
        assert_eq!(
            crate::pr_record::reverted("Round cart totals", "Reverts acme/web#318", "acme/web"),
            None
        );
        assert_eq!(
            crate::pr_record::references("Follow-up to #318 and acme/api#12.", "acme/web"),
            vec![("acme/web".to_string(), 318), ("acme/api".to_string(), 12)]
        );
    }

    #[test]
    fn coverage_and_bypass_are_named_for_every_merge() {
        let mut r = PrRecord::new("acme/web", 7);
        r.author = "octocat".into();
        r.status = "merged".into();
        r.merged_by = "coderhelm[bot]".into();
        r.review_decision = Some("REVIEW_REQUIRED".into());
        r.decision_at = NOW;
        r.approvals_required = 1;
        let h = History::from_record(&r);
        assert_eq!(h.coverage, "bypass_or_exempt");
        assert_eq!(
            h.bypass.as_deref(),
            Some("merged before the required review")
        );
        assert_eq!(
            h.merged_by_type, "coderhelm",
            "CoderHelm's own merges count too"
        );
        r.review_decision = None;
        r.approvals_required = 0;
        r.review_log.push(ReviewEvent {
            who: "coderhelm[bot]".into(),
            state: "APPROVED".into(),
            ..Default::default()
        });
        assert_eq!(coverage_of(&r), "ai_only");
        r.review_log.push(ReviewEvent {
            who: "mara".into(),
            state: "APPROVED".into(),
            human: true,
            ..Default::default()
        });
        assert_eq!(coverage_of(&r), "human_approved");
    }

    #[test]
    fn a_search_row_never_thins_a_row_written_from_events() {
        let mut events = merged("acme/web", 9, DAY, 0);
        events.source = "events".into();
        events.run_ids = vec!["run-1".into()];
        events.spans = vec![Span {
            who: "person:mara".into(),
            state: "needs_review".into(),
            from: NOW - DAY,
            turn: "person".into(),
        }];
        events.coderhelm_role = "fixer".into();
        let mut search = merged("acme/web", 9, DAY, 0);
        search.source = "search".into();
        search.title = "Shelf labels".into();
        search.coderhelm_role = "none".into();
        let m = merge(&search, &events);
        assert_eq!(m.run_ids, vec!["run-1"]);
        assert_eq!(m.spans.len(), 1);
        assert_eq!(m.coderhelm_role, "fixer");
        assert_eq!(m.source, "events");
        assert_eq!(
            m.title, "Shelf labels",
            "an empty field is filled from the other row"
        );
    }

    #[test]
    fn a_stale_review_decision_never_names_a_bypass() {
        let mut r = PrRecord::new("acme/web", 7);
        r.author = "octocat".into();
        r.status = "merged".into();
        r.review_decision = Some("REVIEW_REQUIRED".into());
        r.decision_at = NOW - 3600;
        r.review_log.push(ReviewEvent {
            who: "mara".into(),
            state: "APPROVED".into(),
            at: NOW - 60,
            human: true,
            ..Default::default()
        });
        assert_eq!(bypass_of(&r), None, "approved after the decision was read");
        assert_eq!(coverage_of(&r), "human_approved");
    }

    // ── Reviews GitHub didn't give: unknown, never "no review" ──

    fn closed_node() -> serde_json::Value {
        serde_json::json!({"number": 9, "state": "MERGED", "isDraft": false,
            "createdAt": "2026-01-05T09:00:00Z", "updatedAt": "2026-01-05T12:00:00Z",
            "mergedAt": "2026-01-05T11:00:00Z", "closedAt": "2026-01-05T11:00:00Z",
            "baseRefName": "main", "headRefOid": "aaa", "author": {"login": "mara", "__typename": "User"},
            "repository": {"nameWithOwner": "acme/web"}})
    }

    fn review(who: &str, kind: &str, state: &str, at: &str) -> serde_json::Value {
        serde_json::json!({"user": {"login": who, "type": kind}, "state": state, "submitted_at": at,
            "commit_id": "aaa", "body": ""})
    }

    #[test]
    fn a_closed_pull_request_without_its_reviews_is_unknown_not_unreviewed() {
        let h = history_of_node("acme/web", &closed_node(), 1_800_000_000).unwrap();
        assert_eq!(h.coverage, "unknown");
        assert!(h.reviews_unknown());
        assert_eq!(h.unread, vec!["checks", "reviews", "rules"]);
        assert_eq!((h.first_human_review_at, h.review_log.len()), (0, 0));
    }

    #[test]
    fn rest_reviews_make_the_row_known_with_the_numbers_the_search_would_give() {
        let reviews = [
            review("alice", "User", "COMMENTED", "2026-01-05T09:20:00Z"),
            review("alice", "User", "APPROVED", "2026-01-05T10:00:00Z"),
            review("coderhelm[bot]", "Bot", "APPROVED", "2026-01-05T09:30:00Z"),
        ];
        // The row as the search gave it, then read from REST.
        let mut h = history_of_node("acme/web", &closed_node(), 1_800_000_000).unwrap();
        let (all, _) = pr_record::rest_reviews_nodes(&reviews);
        h.take_reviews(pr_record::review_events(
            all["nodes"].as_array().unwrap(),
            &h.author,
        ));
        // The same row as the search gives it when it has the reviews itself.
        let mut node = closed_node();
        let (all, latest) = pr_record::rest_reviews_nodes(&reviews);
        node["reviews"] = all;
        node["latestOpinionatedReviews"] = latest;
        let whole = history_of_node("acme/web", &node, 1_800_000_000).unwrap();
        assert!(!h.reviews_unknown() && !whole.reviews_unknown());
        assert_eq!(h.coverage, "human_approved");
        assert_eq!(h.coverage, whole.coverage);
        assert_eq!(h.review_log, whole.review_log);
        assert_eq!(h.first_human_review_at, whole.first_human_review_at);
        assert_eq!(h.first_coderhelm_review_at, whole.first_coderhelm_review_at);
        assert_eq!(h.final_approval_at, whole.final_approval_at);
        // Twenty minutes after ready: the comment, not the approval.
        assert_eq!(h.first_review_secs(), Some(20 * 60));
        assert_eq!(h.unread, vec!["checks", "rules"]);
    }

    #[test]
    fn coverage_is_worked_out_the_way_the_search_does() {
        type Case<'a> = (&'a [(&'a str, &'a str, &'a str)], &'a str);
        let cases: [Case; 4] = [
            (&[], "no_review"),
            (&[("coderhelm[bot]", "Bot", "APPROVED")], "ai_only"),
            (
                &[
                    ("alice", "User", "APPROVED"),
                    ("coderhelm[bot]", "Bot", "APPROVED"),
                ],
                "human_approved",
            ),
            // The author's own approval, and a person's comment, are no approval.
            (
                &[("mara", "User", "APPROVED"), ("alice", "User", "COMMENTED")],
                "no_review",
            ),
        ];
        for (reviews, want) in cases {
            let list: Vec<_> = reviews
                .iter()
                .map(|(w, k, st)| review(w, k, st, "2026-01-05T10:00:00Z"))
                .collect();
            let mut node = closed_node();
            let (all, latest) = pr_record::rest_reviews_nodes(&list);
            node["reviews"] = all.clone();
            node["latestOpinionatedReviews"] = latest;
            let whole = history_of_node("acme/web", &node, 1_800_000_000).unwrap();
            assert_eq!(whole.coverage, want, "{reviews:?}");
            let mut h = history_of_node("acme/web", &closed_node(), 1_800_000_000).unwrap();
            h.take_reviews(pr_record::review_events(
                all["nodes"].as_array().unwrap(),
                &h.author,
            ));
            assert_eq!(h.coverage, want, "{reviews:?} read from REST");
        }
    }

    #[test]
    fn a_later_read_of_the_reviews_is_never_thinned_by_an_older_row_that_lacked_them() {
        let unread = history_of_node("acme/web", &closed_node(), 1_800_000_000).unwrap();
        let mut read = unread.clone();
        read.take_reviews(pr_record::review_events(
            pr_record::rest_reviews_nodes(&[review(
                "alice",
                "User",
                "APPROVED",
                "2026-01-05T10:00:00Z",
            )])
            .0["nodes"]
                .as_array()
                .unwrap(),
            "mara",
        ));
        // Stored unread, new read: the new row wins and carries no unread reviews.
        let m = merge(&read, &unread);
        assert_eq!(m.coverage, "human_approved");
        assert!(!m.reviews_unknown());
        // Stored read, new unread (a refused page): the stored reviews stay.
        let m = merge(&unread, &read);
        assert_eq!(m.coverage, "human_approved");
        assert!(!m.reviews_unknown());
        assert_eq!(m.review_log.len(), 1);
    }

    #[test]
    fn an_old_backfilled_row_with_an_empty_log_was_never_checked() {
        let h = History {
            source: "search".into(),
            ..Default::default()
        };
        assert!(h.reviews_unknown());
        let events = History {
            source: "events".into(),
            ..Default::default()
        };
        assert!(!events.reviews_unknown());
        let checked = History {
            source: "search".into(),
            reviews_checked: true,
            ..Default::default()
        };
        assert!(!checked.reviews_unknown());
    }
}
