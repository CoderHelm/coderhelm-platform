//! The clean ledger: which signals count, and what a unit of work settled at.
//!
//! Only what people, CI, merges that stay, reverts and incidents did counts.
//! Three things CoderHelm could produce about itself are recorded but score
//! zero ([`Zero`]):
//!
//! * a finding on a pull request CoderHelm wrote that CoderHelm's own coder
//!   fixed because CoderHelm's own reviewer asked ([`Zero::SelfFix`]);
//! * the same finding again on the same pull request and file
//!   ([`Zero::Repeat`], see [`repeat_key`]);
//! * a thread GitHub marked "outdated", unless a judge of a different model
//!   family, shown the hunk and the finding, says the change addressed it
//!   ([`Zero::OutdatedUnjudged`], [`Zero::OutdatedNotAddressed`]).
//!
//! A unit of work (a run, a review, a plan, an answer) is settled when its
//! window has passed ([`settle_days`]): a coder's merge is provisional until
//! then and settled at 14 days, a reviewer's finding is checked for 30 days
//! for a bug, revert or incident in the same spot. A unit that ended with the
//! agent stopping to ask a person is never scored for or against its
//! strategy ([`State::HandedBack`]).
//!
//! The result is a value and a cost: [`value_per_dollar`] is what every
//! strategy is compared on.

use super::event::{RewardEvent, RewardKind};
use super::score::{score, Weights};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

/// Days after a merge before a coder's result is settled.
pub const SETTLE_DAYS: i64 = 14;
/// Days a reviewer's flagged problem is watched for a bug, revert or incident.
pub const PROVEN_DAYS: i64 = 30;
/// Days before an answer's result is settled.
pub const ANSWER_SETTLE_DAYS: i64 = 7;
/// The share of the lasting-merge credit a merge earns while its window is
/// open. It is replaced by the whole credit (or a loss) when the window ends.
pub const PROVISIONAL_SHARE: f64 = 0.5;
/// What a unit costs at least, in dollars: a free-looking unit must not make
/// a ratio blow up.
pub const COST_FLOOR_USD: f64 = 0.05;

/// Why a signal scores zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Zero {
    /// CoderHelm's coder fixed what CoderHelm's reviewer asked, on a pull
    /// request CoderHelm wrote.
    SelfFix,
    /// The same finding (pull request, file, title) again.
    Repeat,
    /// The thread is "outdated" and no judge of another model family has
    /// said the change addressed the finding.
    OutdatedUnjudged,
    /// A judge of another model family said the change did not address it.
    OutdatedNotAddressed,
    /// Closed as a duplicate or gone stale: not the run's fault.
    NotTheRunsFault,
}

impl Zero {
    pub fn key(self) -> &'static str {
        match self {
            Zero::SelfFix => "self_fix",
            Zero::Repeat => "repeat",
            Zero::OutdatedUnjudged => "outdated_unjudged",
            Zero::OutdatedNotAddressed => "outdated_not_addressed",
            Zero::NotTheRunsFault => "not_the_runs_fault",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Zero::SelfFix => "CoderHelm fixed what CoderHelm asked, on its own pull request",
            Zero::Repeat => "The same finding again on the same pull request and file",
            Zero::OutdatedUnjudged => "Lines changed, and no independent judge has read it",
            Zero::OutdatedNotAddressed => "Lines changed, but the change did not address it",
            Zero::NotTheRunsFault => "Closed as a duplicate or gone stale, not the run's fault",
        }
    }
}

// ── The finding rules ───────────────────────────────────────────────────

/// How a finding came to be called accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Acceptance {
    /// A later review of CoderHelm's judged the finding fixed or accepted.
    ReviewerSawFixed,
    /// A person resolved the thread or said so.
    PersonActed,
    /// GitHub marked the thread outdated. `judge` is a judge of another
    /// model family's reading: `Some(true)` addressed, `Some(false)` not,
    /// `None` not judged.
    Outdated { judge: Option<bool> },
}

/// What is known when a finding is about to be counted as accepted.
#[derive(Debug, Clone, Copy)]
pub struct FindingFacts {
    /// CoderHelm wrote the pull request.
    pub pr_by_coderhelm: bool,
    /// The same finding already counted on this pull request and file.
    pub repeat: bool,
    pub how: Acceptance,
    /// A person did something about the thread (resolved it, replied,
    /// committed to the lines). A person's action on CoderHelm's own pull
    /// request still counts: the self-fix rule is about CoderHelm agreeing
    /// with itself.
    pub person_acted: bool,
}

/// Why an accepted finding scores zero; `None` when it counts.
pub fn accepted_zero(f: &FindingFacts) -> Option<Zero> {
    if f.repeat {
        return Some(Zero::Repeat);
    }
    match f.how {
        Acceptance::Outdated { judge: None } => return Some(Zero::OutdatedUnjudged),
        Acceptance::Outdated {
            judge: Some(false), ..
        } => return Some(Zero::OutdatedNotAddressed),
        _ => {}
    }
    if f.pr_by_coderhelm && !f.person_acted && f.how != Acceptance::PersonActed {
        return Some(Zero::SelfFix);
    }
    None
}

const STOP_WORDS: &[&str] = &[
    "a", "an", "the", "is", "are", "was", "be", "of", "to", "in", "on", "for", "and", "or", "not",
    "no", "may", "can", "will", "should", "this", "that", "it", "its", "with", "when", "if",
];

/// A finding's title with the words that vary between phrasings taken out:
/// lowercase words without digits or stop words, sorted and deduplicated.
pub fn normalize_title(title: &str) -> String {
    let words: BTreeSet<String> = title
        .to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() > 1 && !w.chars().any(|c| c.is_ascii_digit()))
        .filter(|w| !STOP_WORDS.contains(w))
        .map(|w| w.trim_end_matches('s').to_string())
        .collect();
    words.into_iter().collect::<Vec<_>>().join(" ")
}

/// What makes two findings the same: pull request, file and normalized title.
pub fn repeat_key(repo: &str, pr: u64, path: &str, title: &str) -> String {
    format!("{repo}#{pr}#{path}#{}", normalize_title(title))
}

/// The file and title of a finding event from its detail (`Title (path)`).
pub fn detail_parts(detail: &str) -> (String, String) {
    let d = detail.trim();
    if let (Some(open), true) = (d.rfind(" ("), d.ends_with(')')) {
        let path = d[open + 2..d.len() - 1].trim();
        // A thread's close-time detail has a reason after the path.
        return (path.to_string(), d[..open].trim().to_string());
    }
    if let Some(open) = d.rfind(" (") {
        if let Some(close) = d[open..].find("):") {
            return (
                d[open + 2..open + close].trim().to_string(),
                d[..open].trim().to_string(),
            );
        }
    }
    (String::new(), d.to_string())
}

// ── Re-scoring history ──────────────────────────────────────────────────

/// The words an acceptance read from GitHub's "outdated" mark carries in its
/// detail (set where the close-time outcome is recorded), as opposed to a
/// thread CoderHelm's own later review resolved, which reads "acted on
/// before the PR closed" and counts as that review's own reading.
pub const OUTDATED_DETAIL: &str = "lines changed before the PR closed";

/// The source of an acceptance a person acted on, so the re-score keeps it.
pub const PERSON_SOURCE: &str = "worker:review:person";

/// What the re-score decided about one stored event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Rescored {
    pub sk: String,
    /// The credit the event should carry: empty counts.
    pub credit: String,
}

/// The pull requests CoderHelm wrote, from the events: any coder event on a
/// pull request means CoderHelm opened it.
pub fn own_prs(events: &[RewardEvent]) -> BTreeSet<(String, u64)> {
    events
        .iter()
        .filter(|e| e.agent == super::event::AGENT_CODER && e.pr > 0)
        .map(|e| (e.repo.clone(), e.pr))
        .collect()
}

/// Re-scores a team's whole event history with the clean rules. Pure and
/// idempotent: the same events always give the same answer, so it can be
/// run again after a stop. `judged` holds the events a judge of another
/// model family read (sk to "addressed").
///
/// Events are taken oldest first: the first of a repeated finding counts and
/// the later ones do not.
pub fn rescore_history(events: &[RewardEvent], judged: &BTreeMap<String, bool>) -> Vec<Rescored> {
    let own = own_prs(events);
    let mut ordered: Vec<&RewardEvent> = events.iter().collect();
    ordered.sort_by(|a, b| a.at.cmp(&b.at).then(a.dedup.cmp(&b.dedup)));
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut out = Vec::new();
    for e in ordered {
        let credit = match e.kind {
            Some(RewardKind::FindingAccepted) => {
                let (path, title) = detail_parts(&e.detail);
                let key = repeat_key(&e.repo, e.pr, &path, &title);
                let repeat = !seen.insert(key);
                let outdated_close = e.detail.contains(OUTDATED_DETAIL);
                let person = e.source == PERSON_SOURCE;
                let how = if outdated_close {
                    Acceptance::Outdated {
                        judge: judged.get(&e.sk()).copied(),
                    }
                } else if person {
                    Acceptance::PersonActed
                } else {
                    Acceptance::ReviewerSawFixed
                };
                accepted_zero(&FindingFacts {
                    pr_by_coderhelm: own.contains(&(e.repo.clone(), e.pr)),
                    repeat,
                    how,
                    person_acted: person,
                })
                .map(|z| z.key().to_string())
                .unwrap_or_default()
            }
            // Everything else keeps what it carried (a zero set when it was
            // recorded stays).
            _ => e.credit.clone(),
        };
        if credit != e.credit {
            out.push(Rescored { sk: e.sk(), credit });
        }
    }
    out
}

// ── Settling a unit of work ─────────────────────────────────────────────

/// Where a unit of work stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// Nothing happened yet that could be credited.
    Pending,
    /// Credited at merge (or at the first outcome), window still open.
    Provisional,
    /// The window passed or a verdict arrived.
    Settled,
    /// The agent stopped and asked a person: counts for no strategy.
    HandedBack,
}

/// Days a unit of `agent` is watched before it settles.
pub fn settle_days(agent: &str) -> i64 {
    match agent {
        super::event::AGENT_REVIEWER => PROVEN_DAYS,
        super::event::AGENT_CHAT => ANSWER_SETTLE_DAYS,
        _ => SETTLE_DAYS,
    }
}

/// A unit's result.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Settlement {
    pub state: State,
    pub value: f64,
    pub cost_usd: f64,
    /// New input plus output tokens the unit used, 0 when not known.
    pub tokens: u64,
}

impl Settlement {
    /// Value per dollar; `None` for a unit that is not scored.
    pub fn per_dollar(&self) -> Option<f64> {
        matches!(self.state, State::Provisional | State::Settled)
            .then(|| value_per_dollar(self.value, self.cost_usd))
    }
}

/// Value divided by what it cost, with a floor under the cost.
pub fn value_per_dollar(value: f64, cost_usd: f64) -> f64 {
    let c = if cost_usd.is_finite() {
        cost_usd.max(COST_FLOOR_USD)
    } else {
        COST_FLOOR_USD
    };
    if value.is_finite() {
        value / c
    } else {
        0.0
    }
}

fn parse_at(at: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::parse_from_rfc3339(at)
        .ok()
        .map(|d| d.with_timezone(&chrono::Utc))
}

/// Settles one unit from its events. `now` is RFC 3339.
///
/// Rules, by agent:
/// * coder-family agents: the lasting-merge credit is [`PROVISIONAL_SHARE`]
///   of its weight while the window is open and nothing went wrong, the
///   whole credit once a `PrStayed` event exists, and the losses (revert,
///   incident, closed by a person) settle the unit at once;
/// * every agent: signals that do not count score nothing; a hand back
///   makes the unit [`State::HandedBack`].
pub fn settle(agent: &str, events: &[&RewardEvent], w: &Weights, now: &str) -> Settlement {
    let cost = events.iter().map(|e| e.cost_usd).fold(0.0_f64, f64::max);
    let tokens = events.iter().map(|e| e.tokens).max().unwrap_or(0);
    if events
        .iter()
        .any(|e| e.kind == Some(RewardKind::HandedBack))
    {
        return Settlement {
            state: State::HandedBack,
            value: 0.0,
            cost_usd: cost,
            tokens,
        };
    }
    let counted: Vec<&&RewardEvent> = events.iter().filter(|e| e.counts()).collect();
    if counted.is_empty() {
        return Settlement {
            state: State::Pending,
            value: 0.0,
            cost_usd: cost,
            tokens,
        };
    }
    let mut value: f64 = counted.iter().map(|e| score(e, w)).sum();
    let has = |k: RewardKind| counted.iter().any(|e| e.kind == Some(k));
    let loss = has(RewardKind::PrReverted)
        || has(RewardKind::IncidentLinked)
        || has(RewardKind::PrClosedUnmerged)
        || has(RewardKind::RatingDown);
    let merged = has(RewardKind::PrMergedUnchanged)
        || has(RewardKind::PrMergedEdited)
        || has(RewardKind::PlanLedToMerge);
    // The window runs from the merge when there is one (a pull request that
    // sat open for days is not settled early), else from the first outcome.
    let merge_at = events
        .iter()
        .filter(|e| {
            e.counts()
                && matches!(
                    e.kind,
                    Some(
                        RewardKind::PrMergedUnchanged
                            | RewardKind::PrMergedEdited
                            | RewardKind::PlanLedToMerge
                    )
                )
        })
        .filter_map(|e| parse_at(&e.at))
        .min();
    let first = merge_at.or_else(|| events.iter().filter_map(|e| parse_at(&e.at)).min());
    let window_over = match (first, parse_at(now)) {
        (Some(f), Some(n)) => (n - f).num_days() >= settle_days(agent),
        _ => false,
    };
    let stayed = has(RewardKind::PrStayed);
    let state = if loss || stayed || window_over {
        State::Settled
    } else {
        State::Provisional
    };
    // A merge that is not yet settled earns part of the lasting credit.
    if merged && !loss && !stayed && state == State::Provisional {
        value += PROVISIONAL_SHARE * w.get(RewardKind::PrStayed);
    }
    // A merge whose window ended with no revert or incident is in place.
    if merged && !loss && !stayed && state == State::Settled {
        value += w.get(RewardKind::PrStayed);
    }
    Settlement {
        state,
        value,
        cost_usd: cost,
        tokens,
    }
}

/// The `PrStayed` events due: merges whose window ended with no revert, no
/// incident and no `PrStayed` yet. Pure; the worker records them.
pub fn stayed_due(events: &[RewardEvent], now: &str) -> Vec<RewardEvent> {
    let Some(n) = parse_at(now) else {
        return vec![];
    };
    let mut by_unit: BTreeMap<String, Vec<&RewardEvent>> = BTreeMap::new();
    for e in events.iter().filter(|e| !e.run_id.is_empty()) {
        by_unit
            .entry(format!("{}\u{1f}{}", e.agent, e.run_id))
            .or_default()
            .push(e);
    }
    let mut out = vec![];
    for (_, evs) in by_unit {
        let run = evs[0].run_id.clone();
        let has = |k: RewardKind| evs.iter().any(|e| e.kind == Some(k));
        if has(RewardKind::PrStayed)
            || has(RewardKind::PrReverted)
            || has(RewardKind::IncidentLinked)
            || has(RewardKind::PrClosedUnmerged)
            || has(RewardKind::HandedBack)
        {
            continue;
        }
        let Some(merge) = evs.iter().find(|e| {
            matches!(
                e.kind,
                Some(
                    RewardKind::PrMergedUnchanged
                        | RewardKind::PrMergedEdited
                        | RewardKind::PlanLedToMerge
                )
            ) && e.counts()
        }) else {
            continue;
        };
        let Some(at) = parse_at(&merge.at) else {
            continue;
        };
        if (n - at).num_days() < SETTLE_DAYS {
            continue;
        }
        let settled_at = (at + chrono::Duration::days(SETTLE_DAYS)).to_rfc3339();
        let mut e = RewardEvent::new(
            &merge.team_id,
            RewardKind::PrStayed,
            &merge.agent,
            &settled_at,
            &format!("pr_stayed#{}#{run}", merge.agent),
        )
        .with_repo(&merge.repo, merge.pr)
        .with_detail("Still in place after the settling window: no revert, no incident")
        .with_source("worker:settle");
        e.run_id = run.clone();
        e.variant = merge.variant.clone();
        e.model = merge.model.clone();
        e.prompt_version = merge.prompt_version.clone();
        e.work = merge.work.clone();
        e.area = merge.area.clone();
        e.cost_usd = evs.iter().map(|x| x.cost_usd).fold(0.0, f64::max);
        e.tokens = evs.iter().map(|x| x.tokens).max().unwrap_or(0);
        out.push(e);
    }
    out
}

/// The signals of a run's outcome as they count for another agent that
/// shaped the same run: the planner (its plan led to a merge that stayed, a
/// close, a revert, an incident) and follow-up work. Each agent has its own
/// events and its own strategy; the run's cost is shared by all of them,
/// because what any one of them chose set what the run spent.
pub fn mirror(
    events: &[RewardEvent],
    agent: &str,
    strategy: &str,
    replans: u64,
) -> Vec<RewardEvent> {
    use super::event::{AGENT_CODER, AGENT_PLANNER};
    let mut out = vec![];
    for e in events.iter().filter(|e| e.agent != agent) {
        let kind = match (e.kind, agent == AGENT_PLANNER) {
            (Some(RewardKind::PrMergedUnchanged | RewardKind::PrMergedEdited), true) => {
                RewardKind::PlanLedToMerge
            }
            (Some(k @ (RewardKind::PrMergedUnchanged | RewardKind::PrMergedEdited)), false) => k,
            (
                Some(
                    k @ (RewardKind::PrReverted
                    | RewardKind::IncidentLinked
                    | RewardKind::PrClosedUnmerged),
                ),
                _,
            ) => k,
            _ => continue,
        };
        // Only the coder's own signals are copied, once.
        if !(e.agent == AGENT_CODER || super::event::AGENTS.contains(&e.agent.as_str())) {
            continue;
        }
        let mut m = e.clone();
        m.kind = Some(kind);
        m.agent = agent.to_string();
        m.variant = strategy.to_string();
        m.dedup = format!("{agent}#{}", e.dedup);
        out.push(m);
    }
    if agent == AGENT_PLANNER && replans > 0 {
        if let Some(first) = events.first() {
            let mut m = first.clone();
            m.kind = Some(RewardKind::PlanReplanNeeded);
            m.agent = agent.to_string();
            m.variant = strategy.to_string();
            m.value = replans as f64;
            m.dedup = format!("{agent}#replans#{}", first.run_id);
            m.detail = format!("The plan was redone {replans} time(s)");
            out.push(m);
        }
    }
    // One copy of each kind per run.
    let mut seen = BTreeSet::new();
    out.retain(|m| seen.insert((m.kind, m.run_id.clone())));
    out
}

/// The unit an event belongs to: its run, else its review, else its pull
/// request.
pub fn unit_of(e: &RewardEvent) -> String {
    if !e.run_id.is_empty() {
        // A run is one unit for each agent that shaped it.
        if e.agent == super::event::AGENT_CODER {
            format!("run:{}", e.run_id)
        } else {
            format!("run:{}:{}", e.run_id, e.agent)
        }
    } else if !e.review_sk.is_empty() {
        format!("review:{}", e.review_sk)
    } else {
        format!("pr:{}#{}", e.repo, e.pr)
    }
}

/// One strategy's settled units, as the allocator reads them.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct UnitResult {
    pub unit: String,
    pub agent: String,
    pub repo: String,
    pub strategy: String,
    pub work: String,
    pub settlement: Settlement,
}

/// Every unit's result from a team's events. Units with no strategy are left
/// out: nothing can be learned about which way of working produced them.
pub fn unit_results(events: &[RewardEvent], w: &Weights, now: &str) -> Vec<UnitResult> {
    let mut groups: BTreeMap<String, Vec<&RewardEvent>> = BTreeMap::new();
    for e in events {
        groups.entry(unit_of(e)).or_default().push(e);
    }
    let mut out = vec![];
    for (unit, evs) in groups {
        let strategy = evs
            .iter()
            .map(|e| e.variant.as_str())
            .find(|v| !v.is_empty())
            .unwrap_or("")
            .to_string();
        if strategy.is_empty() {
            continue;
        }
        let first = evs[0];
        out.push(UnitResult {
            unit,
            agent: first.agent.clone(),
            repo: first.repo.clone(),
            strategy,
            work: evs
                .iter()
                .map(|e| e.work.as_str())
                .find(|v| !v.is_empty())
                .unwrap_or("")
                .to_string(),
            settlement: settle(&first.agent, &evs, w, now),
        });
    }
    impute_unknown_costs(&mut out);
    out
}

/// A unit whose cost was not kept (a review session that has since expired)
/// is given its agent's median known cost, so it neither looks free nor
/// drowns the units whose cost is known.
pub fn impute_unknown_costs(units: &mut [UnitResult]) {
    let mut known: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for u in units.iter() {
        if u.settlement.cost_usd > 0.0 {
            known
                .entry(u.agent.clone())
                .or_default()
                .push(u.settlement.cost_usd);
        }
    }
    for v in known.values_mut() {
        v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    }
    for u in units.iter_mut().filter(|u| u.settlement.cost_usd <= 0.0) {
        if let Some(v) = known.get(&u.agent) {
            u.settlement.cost_usd = v[v.len() / 2];
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rewards::event::{AGENT_CODER, AGENT_REVIEWER};

    fn finding(pr: u64, path: &str, title: &str, at: &str, i: usize) -> RewardEvent {
        let mut e = RewardEvent::new(
            "T",
            RewardKind::FindingAccepted,
            AGENT_REVIEWER,
            at,
            &format!("fa#{pr}#{i}"),
        )
        .with_repo("acme/web", pr)
        .with_detail(&format!("{title} ({path})"))
        .with_source("worker:review");
        e.variant = "standard".into();
        e
    }

    fn coder(kind: RewardKind, run: &str, at: &str, cost: f64) -> RewardEvent {
        let mut e = RewardEvent::new("T", kind, AGENT_CODER, at, &format!("{}#{run}", kind.key()))
            .with_repo("acme/web", 7);
        e.run_id = run.into();
        e.variant = "smallest_change".into();
        e.cost_usd = cost;
        e
    }

    #[test]
    fn a_self_fix_on_coderhelms_own_pr_scores_zero_but_a_persons_pr_counts() {
        let own = FindingFacts {
            pr_by_coderhelm: true,
            repeat: false,
            how: Acceptance::ReviewerSawFixed,
            person_acted: false,
        };
        assert_eq!(accepted_zero(&own), Some(Zero::SelfFix));
        let theirs = FindingFacts {
            pr_by_coderhelm: false,
            ..own
        };
        assert_eq!(accepted_zero(&theirs), None);
        // A person acting on CoderHelm's own pull request still counts.
        let person = FindingFacts {
            person_acted: true,
            how: Acceptance::PersonActed,
            ..own
        };
        assert_eq!(accepted_zero(&person), None);
    }

    #[test]
    fn a_repeat_scores_zero_whoever_wrote_the_pr() {
        let f = FindingFacts {
            pr_by_coderhelm: false,
            repeat: true,
            how: Acceptance::PersonActed,
            person_acted: true,
        };
        assert_eq!(accepted_zero(&f), Some(Zero::Repeat));
    }

    #[test]
    fn outdated_counts_only_when_a_judge_says_the_change_addressed_it() {
        let mut f = FindingFacts {
            pr_by_coderhelm: false,
            repeat: false,
            how: Acceptance::Outdated { judge: None },
            person_acted: false,
        };
        assert_eq!(accepted_zero(&f), Some(Zero::OutdatedUnjudged));
        f.how = Acceptance::Outdated { judge: Some(false) };
        assert_eq!(accepted_zero(&f), Some(Zero::OutdatedNotAddressed));
        f.how = Acceptance::Outdated { judge: Some(true) };
        assert_eq!(accepted_zero(&f), None);
    }

    #[test]
    fn titles_that_vary_in_wording_are_one_finding() {
        let a = repeat_key("r", 1, "a.rs", "Version goes backwards");
        let b = repeat_key("r", 1, "a.rs", "version goes backwards (v2)");
        let c = repeat_key("r", 1, "a.rs", "The versions go backwards");
        assert_eq!(a, b);
        // Different words are a different finding: only light plural and
        // order differences collapse.
        assert_ne!(a, c);
        assert_ne!(a, repeat_key("r", 1, "b.rs", "Version goes backwards"));
        assert_ne!(a, repeat_key("r", 2, "a.rs", "Version goes backwards"));
        assert_eq!(
            normalize_title("Backwards goes version"),
            normalize_title("version goes backwards")
        );
    }

    #[test]
    fn history_is_rescored_so_one_pr_earns_one_credit_for_a_repeated_title() {
        // One pull request earned 48 credits: the same title, again.
        let mut evs: Vec<RewardEvent> = (0..48)
            .map(|i| {
                finding(
                    9,
                    "src/lib.rs",
                    "Version goes backwards",
                    &format!("2026-11-{:02}T10:00:00Z", 1 + i % 20),
                    i,
                )
            })
            .collect();
        // A different PR, a different finding.
        evs.push(finding(
            10,
            "src/lib.rs",
            "Missing null check",
            "2026-11-02T10:00:00Z",
            99,
        ));
        let r = rescore_history(&evs, &BTreeMap::new());
        let zeroed = r.iter().filter(|x| x.credit == "repeat").count();
        assert_eq!(zeroed, 47);
        // Idempotent: apply the result, run again, nothing changes.
        let mut again = evs.clone();
        for x in &r {
            if let Some(e) = again.iter_mut().find(|e| e.sk() == x.sk) {
                e.credit = x.credit.clone();
            }
        }
        assert!(rescore_history(&again, &BTreeMap::new()).is_empty());
    }

    #[test]
    fn history_zeroes_self_fixes_on_coderhelms_own_prs_only() {
        let mut evs = vec![
            finding(7, "a.rs", "Off by one", "2026-11-01T10:00:00Z", 1),
            finding(8, "a.rs", "Off by one", "2026-11-01T10:00:00Z", 2),
        ];
        // PR 7 has a coder event: CoderHelm wrote it.
        evs.push(coder(
            RewardKind::PrMergedUnchanged,
            "run1",
            "2026-11-03T10:00:00Z",
            2.0,
        ));
        let r = rescore_history(&evs, &BTreeMap::new());
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].credit, "self_fix");
        assert_eq!(r[0].sk, evs[0].sk());
    }

    #[test]
    fn a_close_time_outdated_acceptance_waits_for_a_judge() {
        let mut e = finding(8, "a.rs", "Off by one", "2026-11-01T10:00:00Z", 1);
        e.detail = format!("Off by one (a.rs): {OUTDATED_DETAIL}");
        let r = rescore_history(std::slice::from_ref(&e), &BTreeMap::new());
        assert_eq!(r[0].credit, "outdated_unjudged");
        let mut judged = BTreeMap::new();
        judged.insert(e.sk(), true);
        assert!(rescore_history(std::slice::from_ref(&e), &judged).is_empty());
        judged.insert(e.sk(), false);
        assert_eq!(
            rescore_history(std::slice::from_ref(&e), &judged)[0].credit,
            "outdated_not_addressed"
        );
    }

    #[test]
    fn a_coder_merge_is_provisional_then_settled_at_14_days() {
        let w = Weights::defaults();
        let merged = coder(
            RewardKind::PrMergedUnchanged,
            "r1",
            "2026-12-01T00:00:00Z",
            2.0,
        );
        let ci = coder(RewardKind::CiFirstTry, "r1", "2026-12-01T00:00:00Z", 2.0);
        let evs = [&merged, &ci];
        let early = settle(AGENT_CODER, &evs, &w, "2026-12-05T00:00:00Z");
        assert_eq!(early.state, State::Provisional);
        // 0.3 merged as written + 0.1 CI + half of 1.0 lasting.
        assert!((early.value - 0.9).abs() < 1e-9, "{}", early.value);
        let late = settle(AGENT_CODER, &evs, &w, "2026-12-16T00:00:00Z");
        assert_eq!(late.state, State::Settled);
        assert!((late.value - 1.4).abs() < 1e-9, "{}", late.value);
        // With the PrStayed event the same result, never counted twice.
        let stayed = coder(RewardKind::PrStayed, "r1", "2026-12-15T00:00:00Z", 2.0);
        let evs = [&merged, &ci, &stayed];
        let s = settle(AGENT_CODER, &evs, &w, "2026-12-16T00:00:00Z");
        assert!((s.value - 1.4).abs() < 1e-9, "{}", s.value);
    }

    #[test]
    fn a_re_score_keeps_credit_a_person_earned_on_coderhelms_own_pr() {
        let mut person = finding(7, "a.rs", "Off by one", "2026-11-01T10:00:00Z", 1);
        person.source = PERSON_SOURCE.into();
        let own = coder(
            RewardKind::PrMergedUnchanged,
            "run1",
            "2026-11-03T10:00:00Z",
            2.0,
        );
        let r = rescore_history(&[person, own], &BTreeMap::new());
        assert!(r.is_empty(), "{r:?}");
    }

    #[test]
    fn the_window_runs_from_the_merge_not_from_the_first_event() {
        let w = Weights::defaults();
        // CI passed on Nov 1, the pull request sat open and merged on Dec 10.
        let ci = coder(RewardKind::CiFirstTry, "r1", "2026-11-01T00:00:00Z", 2.0);
        let merged = coder(
            RewardKind::PrMergedUnchanged,
            "r1",
            "2026-12-10T00:00:00Z",
            2.0,
        );
        let s = settle(AGENT_CODER, &[&ci, &merged], &w, "2026-12-15T00:00:00Z");
        assert_eq!(s.state, State::Provisional, "five days after the merge");
        let s = settle(AGENT_CODER, &[&ci, &merged], &w, "2026-12-25T00:00:00Z");
        assert_eq!(s.state, State::Settled);
    }

    #[test]
    fn a_close_time_acceptance_of_a_thread_coderhelm_resolved_is_not_outdated() {
        // Only the outdated wording waits for a judge.
        let mut resolved = finding(8, "a.rs", "Off by one", "2026-11-01T10:00:00Z", 1);
        resolved.detail = "Off by one (a.rs): acted on before the PR closed".into();
        assert!(rescore_history(std::slice::from_ref(&resolved), &BTreeMap::new()).is_empty());
    }

    #[test]
    fn a_revert_or_incident_settles_a_unit_at_once_and_costs_it() {
        let w = Weights::defaults();
        let merged = coder(
            RewardKind::PrMergedUnchanged,
            "r1",
            "2026-12-01T00:00:00Z",
            2.0,
        );
        let rev = coder(RewardKind::PrReverted, "r1", "2026-12-03T00:00:00Z", 2.0);
        let s = settle(AGENT_CODER, &[&merged, &rev], &w, "2026-12-04T00:00:00Z");
        assert_eq!(s.state, State::Settled);
        assert!((s.value - (0.3 - 2.0)).abs() < 1e-9);
        let inc = coder(
            RewardKind::IncidentLinked,
            "r2",
            "2026-12-03T00:00:00Z",
            1.0,
        );
        let s = settle(AGENT_CODER, &[&inc], &w, "2026-12-04T00:00:00Z");
        assert!((s.value + 2.5).abs() < 1e-9);
    }

    #[test]
    fn handing_back_is_never_scored_for_or_against() {
        let w = Weights::defaults();
        let h = coder(RewardKind::HandedBack, "r1", "2026-12-01T00:00:00Z", 3.0);
        let closed = coder(
            RewardKind::PrClosedUnmerged,
            "r1",
            "2026-12-02T00:00:00Z",
            3.0,
        );
        let s = settle(AGENT_CODER, &[&h, &closed], &w, "2026-12-20T00:00:00Z");
        assert_eq!(s.state, State::HandedBack);
        assert_eq!(s.value, 0.0);
        assert_eq!(s.per_dollar(), None);
        // And a handed-back unit never reaches a strategy's stats.
        let evs = vec![h, closed];
        let r = unit_results(&evs, &w, "2026-12-20T00:00:00Z");
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].settlement.state, State::HandedBack);
    }

    #[test]
    fn zeroed_signals_add_nothing_to_a_unit() {
        let w = Weights::defaults();
        let mut a = finding(9, "a.rs", "x y", "2026-11-01T00:00:00Z", 1);
        a.credit = "self_fix".into();
        let s = settle(AGENT_REVIEWER, &[&a], &w, "2026-12-30T00:00:00Z");
        assert_eq!(s.state, State::Pending);
        assert_eq!(s.value, 0.0);
    }

    #[test]
    fn value_per_dollar_divides_by_cost_with_a_floor() {
        assert!((value_per_dollar(1.0, 2.0) - 0.5).abs() < 1e-12);
        assert!((value_per_dollar(1.0, 0.0) - 20.0).abs() < 1e-9);
        assert_eq!(value_per_dollar(f64::NAN, 1.0), 0.0);
        // The cheaper way to the same value wins.
        assert!(value_per_dollar(1.0, 1.0) > value_per_dollar(1.0, 5.0));
    }

    #[test]
    fn due_merges_get_one_stayed_event_unless_something_went_wrong() {
        let m1 = coder(
            RewardKind::PrMergedUnchanged,
            "r1",
            "2026-11-01T00:00:00Z",
            2.0,
        );
        let m2 = coder(
            RewardKind::PrMergedUnchanged,
            "r2",
            "2026-11-01T00:00:00Z",
            2.0,
        );
        let rev = coder(RewardKind::PrReverted, "r2", "2026-11-05T00:00:00Z", 2.0);
        let m3 = coder(
            RewardKind::PrMergedUnchanged,
            "r3",
            "2026-12-08T00:00:00Z",
            2.0,
        );
        let evs = vec![m1, m2, rev, m3];
        let due = stayed_due(&evs, "2026-12-09T00:00:00Z");
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].run_id, "r1");
        assert_eq!(due[0].kind, Some(RewardKind::PrStayed));
        assert_eq!(due[0].at, "2026-11-15T00:00:00+00:00");
        // Once recorded, nothing is due.
        let mut more = evs.clone();
        more.push(due[0].clone());
        assert!(stayed_due(&more, "2026-12-09T00:00:00Z").is_empty());
    }

    #[test]
    fn a_plan_is_credited_when_its_pull_request_merges_and_stays() {
        let w = Weights::defaults();
        let merged = coder(
            RewardKind::PrMergedUnchanged,
            "r1",
            "2026-12-01T00:00:00Z",
            2.0,
        );
        let plan = mirror(std::slice::from_ref(&merged), "planner", "fewest_tasks", 0);
        assert_eq!(plan.len(), 1);
        assert_eq!(plan[0].kind, Some(RewardKind::PlanLedToMerge));
        assert_eq!(plan[0].agent, "planner");
        assert_eq!(plan[0].variant, "fewest_tasks");
        // Its window closes: a stayed event for the planner, not the coder.
        let late = stayed_due(&plan, "2026-12-20T00:00:00Z");
        assert_eq!(late.len(), 1);
        assert_eq!(late[0].agent, "planner");
        let mut all = plan.clone();
        all.extend(late);
        let refs: Vec<&RewardEvent> = all.iter().collect();
        let s = settle("planner", &refs, &w, "2026-12-20T00:00:00Z");
        assert_eq!(s.state, State::Settled);
        assert!((s.value - 1.5).abs() < 1e-9, "{}", s.value);
        // A plan that had to be redone costs it.
        let redone = mirror(std::slice::from_ref(&merged), "planner", "fewest_tasks", 2);
        assert!(redone
            .iter()
            .any(|e| e.kind == Some(RewardKind::PlanReplanNeeded)));
        // A revert reaches the plan too.
        let rev = coder(RewardKind::PrReverted, "r1", "2026-12-03T00:00:00Z", 2.0);
        let m = mirror(&[merged, rev], "planner", "fewest_tasks", 0);
        assert!(m.iter().any(|e| e.kind == Some(RewardKind::PrReverted)));
    }

    #[test]
    fn a_unit_with_no_kept_cost_is_given_its_agents_median() {
        let w = Weights::defaults();
        let mut evs = vec![];
        for (i, c) in [1.0, 2.0, 3.0].iter().enumerate() {
            evs.push(coder(
                RewardKind::PrMergedUnchanged,
                &format!("k{i}"),
                "2026-12-01T00:00:00Z",
                *c,
            ));
        }
        evs.push(coder(
            RewardKind::PrMergedUnchanged,
            "unknown",
            "2026-12-01T00:00:00Z",
            0.0,
        ));
        let r = unit_results(&evs, &w, "2026-12-02T00:00:00Z");
        let u = r.iter().find(|u| u.unit == "run:unknown").unwrap();
        assert!((u.settlement.cost_usd - 2.0).abs() < 1e-9);
    }

    #[test]
    fn a_run_is_one_unit_per_agent_that_shaped_it() {
        let a = coder(
            RewardKind::PrMergedUnchanged,
            "r1",
            "2026-12-01T00:00:00Z",
            2.0,
        );
        let m = mirror(std::slice::from_ref(&a), "feedback", "standard", 0);
        assert_ne!(unit_of(&a), unit_of(&m[0]));
        let results = unit_results(
            &[a, m[0].clone()],
            &Weights::defaults(),
            "2026-12-02T00:00:00Z",
        );
        assert_eq!(results.len(), 2);
    }

    #[test]
    fn detail_is_read_back_into_path_and_title() {
        assert_eq!(
            detail_parts("Version goes backwards (src/a.rs)"),
            ("src/a.rs".to_string(), "Version goes backwards".to_string())
        );
        assert_eq!(
            detail_parts("Version goes backwards (src/a.rs): acted on before the PR closed"),
            ("src/a.rs".to_string(), "Version goes backwards".to_string())
        );
        assert_eq!(detail_parts("plain").0, "");
    }
}
