//! Is CoderHelm getting better, in plain outcomes.
//!
//! The Learning page's headline figures, built from the same reward events
//! the rest of the page reads, but said the way a lead reads them: of the
//! outcomes that said something (an outcome that scores above zero landed
//! well, below zero landed badly; the neutral ones say nothing either way),
//! what share landed well, this period and the one before, per agent.
//!
//! * [`weekly`]: the same share per week, per agent and repository, so a
//!   chart can read weeks instead of noisy single days;
//! * [`outcomes`]: per agent, this period against the one before, with a
//!   verdict ([`Verdict`]) that waits for [`MIN_VERDICT`] outcomes on both
//!   sides and calls a change only when it is larger than chance would make
//!   it ([`Z_CLEAR`]);
//! * [`cost`]: per agent, what the work behind this period's outcomes cost,
//!   counting each run or review once, and how much of that work has a
//!   recorded cost at all.

use super::event::RewardEvent;
use super::score::{score, Weights};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

/// Outcomes that said something (landed well or badly) each period needs
/// before the page says better or worse.
pub const MIN_VERDICT: u64 = 20;
/// How many standard errors apart two shares must be before the page calls
/// the difference real (about 95% sure).
pub const Z_CLEAR: f64 = 1.96;

/// What changed between two periods.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Better,
    Worse,
    /// Enough outcomes on both sides, and no difference chance can't explain.
    Steady,
    /// Not enough outcomes yet on one side or both.
    TooEarly,
}

impl Verdict {
    pub fn key(self) -> &'static str {
        match self {
            Verdict::Better => "better",
            Verdict::Worse => "worse",
            Verdict::Steady => "steady",
            Verdict::TooEarly => "too_early",
        }
    }
}

/// Outcomes that landed well, badly, or said nothing either way.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Tally {
    pub good: u64,
    pub bad: u64,
    pub neutral: u64,
}

impl Tally {
    pub fn add(&mut self, s: f64) {
        if s > 0.0 {
            self.good += 1;
        } else if s < 0.0 {
            self.bad += 1;
        } else {
            self.neutral += 1;
        }
    }

    /// Outcomes that said something.
    pub fn signed(&self) -> u64 {
        self.good + self.bad
    }

    /// The share that landed well, of those that said something.
    pub fn share(&self) -> Option<f64> {
        let n = self.signed();
        (n > 0).then(|| self.good as f64 / n as f64)
    }

    fn json(&self) -> Value {
        json!({
            "good": self.good,
            "bad": self.bad,
            "neutral": self.neutral,
            "landed_well": self.share().map(r3),
        })
    }
}

fn r3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

/// This period against the one before: better or worse only with enough
/// outcomes on both sides and a gap larger than chance (a two-proportion
/// z-test at [`Z_CLEAR`]).
pub fn verdict(now: &Tally, before: &Tally) -> Verdict {
    let (n1, n0) = (now.signed(), before.signed());
    if n1 < MIN_VERDICT || n0 < MIN_VERDICT {
        return Verdict::TooEarly;
    }
    let (p1, p0) = (now.good as f64 / n1 as f64, before.good as f64 / n0 as f64);
    let pooled = (now.good + before.good) as f64 / (n1 + n0) as f64;
    let se = (pooled * (1.0 - pooled) * (1.0 / n1 as f64 + 1.0 / n0 as f64)).sqrt();
    if se == 0.0 {
        return Verdict::Steady;
    }
    let z = (p1 - p0) / se;
    if z >= Z_CLEAR {
        Verdict::Better
    } else if z <= -Z_CLEAR {
        Verdict::Worse
    } else {
        Verdict::Steady
    }
}

/// The Monday (UTC) of the week an RFC 3339 time falls in, as `YYYY-MM-DD`.
pub fn week_of(at: &str) -> Option<String> {
    use chrono::Datelike;
    let d = chrono::NaiveDate::parse_from_str(at.get(..10)?, "%Y-%m-%d").ok()?;
    let monday = d - chrono::Duration::days(d.weekday().num_days_from_monday() as i64);
    Some(monday.format("%Y-%m-%d").to_string())
}

fn mine<'a>(
    team: &'a str,
    repo: &'a str,
    events: &'a [RewardEvent],
) -> impl Iterator<Item = &'a RewardEvent> {
    events
        .iter()
        .filter(move |e| e.team_id == team && (repo.is_empty() || e.repo == repo))
}

/// Per week, agent and repository: outcomes that landed well, badly or
/// neither. Oldest week first.
pub fn weekly(team: &str, repo: &str, events: &[RewardEvent], w: &Weights) -> Vec<Value> {
    let mut m: BTreeMap<(String, String, String), Tally> = BTreeMap::new();
    for e in mine(team, repo, events) {
        let Some(week) = week_of(&e.at) else { continue };
        m.entry((week, e.agent.clone(), e.repo.clone()))
            .or_default()
            .add(score(e, w));
    }
    m.into_iter()
        .map(|((week, agent, repo), t)| {
            json!({"week": week, "agent": agent, "repo": repo, "good": t.good, "bad": t.bad, "neutral": t.neutral})
        })
        .collect()
}

/// Per agent (and `"all"` first): this period, the one before, the verdict,
/// and when its first outcome in either period was recorded.
pub fn outcomes(
    team: &str,
    repo: &str,
    now: &[RewardEvent],
    before: &[RewardEvent],
    w: &Weights,
) -> Vec<Value> {
    let mut cur: BTreeMap<String, Tally> = BTreeMap::new();
    let mut old: BTreeMap<String, Tally> = BTreeMap::new();
    let mut first: BTreeMap<String, String> = BTreeMap::new();
    let mut seen = |agent: &str, at: &str| {
        for k in [agent, "all"] {
            let f = first.entry(k.to_string()).or_insert_with(|| at.to_string());
            if at < f.as_str() {
                *f = at.to_string();
            }
        }
    };
    for e in mine(team, repo, now) {
        let s = score(e, w);
        cur.entry(e.agent.clone()).or_default().add(s);
        cur.entry("all".into()).or_default().add(s);
        seen(&e.agent, &e.at);
    }
    for e in mine(team, repo, before) {
        let s = score(e, w);
        old.entry(e.agent.clone()).or_default().add(s);
        old.entry("all".into()).or_default().add(s);
        seen(&e.agent, &e.at);
    }
    let agents: BTreeSet<String> = cur.keys().chain(old.keys()).cloned().collect();
    let mut rows: Vec<(String, Tally, Tally)> = agents
        .into_iter()
        .map(|a| {
            let n = cur.get(&a).copied().unwrap_or_default();
            let b = old.get(&a).copied().unwrap_or_default();
            (a, n, b)
        })
        .collect();
    // "all" first, then the busiest agents.
    rows.sort_by(|x, y| {
        (y.0 == "all")
            .cmp(&(x.0 == "all"))
            .then(y.1.signed().cmp(&x.1.signed()))
            .then(x.0.cmp(&y.0))
    });
    rows.into_iter()
        .map(|(agent, n, b)| {
            json!({
                "agent": agent,
                "now": n.json(),
                "before": b.json(),
                "verdict": verdict(&n, &b).key(),
                "first_at": first.get(&agent).cloned().unwrap_or_default(),
            })
        })
        .collect()
}

/// Per agent: the dollars of the work units (runs, reviews) behind this
/// period's outcomes, each unit counted once, and how many units had a
/// recorded cost out of all units with an outcome.
pub fn cost(team: &str, repo: &str, events: &[RewardEvent], w: &Weights) -> Vec<Value> {
    #[derive(Default)]
    struct Agent {
        units: BTreeSet<String>,
        costed: BTreeMap<String, f64>,
        tokens: BTreeMap<String, u64>,
        good: u64,
    }
    let mut m: BTreeMap<String, Agent> = BTreeMap::new();
    for e in mine(team, repo, events) {
        let unit = if !e.run_id.is_empty() {
            format!("run:{}", e.run_id)
        } else if !e.review_sk.is_empty() {
            format!("review:{}", e.review_sk)
        } else {
            continue;
        };
        let a = m.entry(e.agent.clone()).or_default();
        a.units.insert(unit.clone());
        if e.cost_usd > 0.0 {
            let c = a.costed.entry(unit.clone()).or_insert(0.0);
            // A unit's cost is the same on each of its events: keep one.
            *c = c.max(e.cost_usd);
        }
        if e.tokens > 0 {
            let t = a.tokens.entry(unit.clone()).or_insert(0);
            *t = (*t).max(e.tokens);
        }
        if score(e, w) > 0.0 {
            a.good += 1;
        }
    }
    m.into_iter()
        .map(|(agent, a)| {
            let dollars: f64 = a.costed.values().sum();
            json!({
                "agent": agent,
                "dollars": (dollars * 100.0).round() / 100.0,
                // Tokens are what people see (dollars only on the budget page).
                "tokens": a.tokens.values().sum::<u64>(),
                "units_tokens": a.tokens.len(),
                "units": a.units.len(),
                "units_costed": a.costed.len(),
                "good": a.good,
            })
        })
        .collect()
}

/// The month (`YYYY-MM`) of an RFC 3339 time.
pub fn month_of(at: &str) -> Option<String> {
    let m = at.get(..7)?;
    (m.len() == 7 && m.as_bytes()[4] == b'-').then(|| m.to_string())
}

/// Per month, agent and repository: outcomes that landed well, badly or
/// neither. Oldest month first. Long ranges and agents with few outcomes a
/// week read better by month.
pub fn monthly(team: &str, repo: &str, events: &[RewardEvent], w: &Weights) -> Vec<Value> {
    let mut m: BTreeMap<(String, String, String), Tally> = BTreeMap::new();
    for e in mine(team, repo, events) {
        let Some(month) = month_of(&e.at) else {
            continue;
        };
        m.entry((month, e.agent.clone(), e.repo.clone()))
            .or_default()
            .add(score(e, w));
    }
    m.into_iter()
        .map(|((month, agent, repo), t)| {
            json!({"month": month, "agent": agent, "repo": repo, "good": t.good, "bad": t.bad, "neutral": t.neutral})
        })
        .collect()
}

/// The agents a ticket run's pull request belongs to (the planner planned it).
fn ticket_agent(agent: &str) -> bool {
    use super::event::{AGENT_ALERT_FIX, AGENT_CODER, AGENT_SECURITY_FIX};
    [AGENT_CODER, AGENT_ALERT_FIX, AGENT_SECURITY_FIX].contains(&agent)
}

/// The planner's outcomes for runs that have none of their own. Every
/// ticket run is planned, and the planner's outcome is its run's pull
/// request merged and kept, closed or reverted (`ledger::mirror`); runs from
/// before the planner's outcomes were recorded only kept the coding agent's.
/// Returns the derived events only, under the planner's standard way.
pub fn planner_history(events: &[RewardEvent]) -> Vec<RewardEvent> {
    use super::event::AGENT_PLANNER;
    let mut by_run: BTreeMap<&str, Vec<RewardEvent>> = BTreeMap::new();
    let mut planned: BTreeSet<&str> = BTreeSet::new();
    for e in events.iter().filter(|e| !e.run_id.is_empty()) {
        if e.agent == AGENT_PLANNER {
            planned.insert(e.run_id.as_str());
        } else if ticket_agent(&e.agent) {
            by_run.entry(e.run_id.as_str()).or_default().push(e.clone());
        }
    }
    let standard = super::strategies::PLANNER_ARMS[0].key;
    by_run
        .into_iter()
        .filter(|(run, _)| !planned.contains(run))
        .flat_map(|(_, evs)| super::ledger::mirror(&evs, AGENT_PLANNER, standard, 0))
        .collect()
}

/// One pull request CoderHelm opened, as the runs table keeps it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct OpenedPr {
    pub run_id: String,
    /// `owner/name`.
    pub repo: String,
    pub pr: u64,
    /// When it merged; empty if it was closed without merging.
    pub merged_at: String,
    pub closed_at: String,
}

/// What became of CoderHelm's pull requests before its outcomes were
/// recorded (`until`, the first recorded outcome): each merged one landed
/// well, each closed one badly, for the coding agent and the planner that
/// planned it. Nothing else is known about those weeks.
pub fn pr_history(team: &str, prs: &[OpenedPr], until: &str) -> Vec<RewardEvent> {
    use super::event::{RewardKind, AGENT_CODER};
    let mut out = vec![];
    for p in prs {
        let (kind, at) = if !p.merged_at.is_empty() {
            (RewardKind::PrMergedUnchanged, p.merged_at.as_str())
        } else if !p.closed_at.is_empty() {
            (RewardKind::PrClosedUnmerged, p.closed_at.as_str())
        } else {
            continue;
        };
        if !until.is_empty() && at >= until {
            continue;
        }
        let mut e = RewardEvent::new(
            team,
            kind,
            AGENT_CODER,
            at,
            &format!("history#{}", p.run_id),
        )
        .with_repo(&p.repo, p.pr);
        e.run_id = p.run_id.clone();
        e.source = "history:pull_request".into();
        out.push(e);
    }
    let planner = planner_history(&out);
    out.extend(planner);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rewards::event::{RewardKind, AGENT_CODER, AGENT_PLANNER, AGENT_REVIEWER};

    fn ev(kind: RewardKind, agent: &str, at: &str, n: u32) -> RewardEvent {
        RewardEvent::new("TEAM#a", kind, agent, at, &format!("{at}{n}{agent}"))
            .with_repo("acme/web", n as u64)
    }

    fn many(kind: RewardKind, agent: &str, at: &str, n: u32) -> Vec<RewardEvent> {
        (0..n).map(|i| ev(kind, agent, at, i)).collect()
    }

    #[test]
    fn months_group_outcomes_by_calendar_month() {
        let w = Weights::defaults();
        let events = vec![
            ev(
                RewardKind::FindingAccepted,
                AGENT_REVIEWER,
                "2026-11-30T23:00:00Z",
                1,
            ),
            ev(
                RewardKind::FindingDismissed,
                AGENT_REVIEWER,
                "2026-12-01T01:00:00Z",
                2,
            ),
            ev(
                RewardKind::FindingAccepted,
                AGENT_REVIEWER,
                "2026-12-09T01:00:00Z",
                3,
            ),
        ];
        let rows = monthly("TEAM#a", "", &events, &w);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["month"], "2026-11");
        assert_eq!(rows[1]["month"], "2026-12");
        assert_eq!(
            (rows[1]["good"].as_u64(), rows[1]["bad"].as_u64()),
            (Some(1), Some(1))
        );
        assert_eq!(month_of("bad"), None);
    }

    #[test]
    fn a_run_with_no_planner_outcome_gets_one_from_its_pull_request() {
        let mut merged = ev(
            RewardKind::PrMergedUnchanged,
            AGENT_CODER,
            "2026-11-02T00:00:00Z",
            1,
        );
        merged.run_id = "R1".into();
        let mut closed = ev(
            RewardKind::PrClosedUnmerged,
            AGENT_CODER,
            "2026-11-03T00:00:00Z",
            2,
        );
        closed.run_id = "R2".into();
        // R3 already has its planner's own outcome: nothing is added.
        let mut kept = ev(
            RewardKind::PrMergedUnchanged,
            AGENT_CODER,
            "2026-11-04T00:00:00Z",
            3,
        );
        kept.run_id = "R3".into();
        let mut own = ev(
            RewardKind::PlanLedToMerge,
            AGENT_PLANNER,
            "2026-11-04T00:00:00Z",
            4,
        );
        own.run_id = "R3".into();
        // A review's events are never a plan's.
        let mut review = ev(
            RewardKind::FindingAccepted,
            AGENT_REVIEWER,
            "2026-11-04T00:00:00Z",
            5,
        );
        review.run_id = "R4".into();
        let derived = planner_history(&[merged, closed, kept, own, review]);
        let mut got: Vec<(String, Option<RewardKind>)> =
            derived.iter().map(|e| (e.run_id.clone(), e.kind)).collect();
        got.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            got,
            vec![
                ("R1".to_string(), Some(RewardKind::PlanLedToMerge)),
                ("R2".to_string(), Some(RewardKind::PrClosedUnmerged)),
            ]
        );
        assert!(derived
            .iter()
            .all(|e| e.agent == AGENT_PLANNER && e.variant == "standard"));
    }

    #[test]
    fn pull_requests_from_before_the_first_outcome_fill_the_early_weeks() {
        let w = Weights::defaults();
        let prs = vec![
            OpenedPr {
                run_id: "R1".into(),
                repo: "acme/web".into(),
                pr: 1,
                merged_at: "2026-04-02T00:00:00Z".into(),
                closed_at: "2026-04-02T00:00:00Z".into(),
            },
            OpenedPr {
                run_id: "R2".into(),
                repo: "acme/web".into(),
                pr: 2,
                merged_at: String::new(),
                closed_at: "2026-07-10T00:00:00Z".into(),
            },
            // After the first recorded outcome: its own events say what happened.
            OpenedPr {
                run_id: "R3".into(),
                repo: "acme/web".into(),
                pr: 3,
                merged_at: "2026-11-02T00:00:00Z".into(),
                closed_at: String::new(),
            },
            // Still open: nothing to say.
            OpenedPr {
                run_id: "R4".into(),
                repo: "acme/web".into(),
                pr: 4,
                ..Default::default()
            },
        ];
        let h = pr_history("TEAM#a", &prs, "2026-10-26T00:00:00Z");
        let coder: Vec<&RewardEvent> = h.iter().filter(|e| e.agent == AGENT_CODER).collect();
        assert_eq!(coder.len(), 2);
        assert_eq!(h.iter().filter(|e| e.agent == AGENT_PLANNER).count(), 2);
        let rows = monthly("TEAM#a", "", &h, &w);
        let april = rows
            .iter()
            .find(|r| r["month"] == "2026-04" && r["agent"] == "coder")
            .unwrap();
        assert_eq!(april["good"], 1);
        let july = rows
            .iter()
            .find(|r| r["month"] == "2026-07" && r["agent"] == "planner")
            .unwrap();
        assert_eq!(july["bad"], 1);
        assert!(h.iter().all(|e| e.source == "history:pull_request"));
    }

    #[test]
    fn a_share_counts_only_outcomes_that_said_something() {
        let w = Weights::defaults();
        let mut t = Tally::default();
        for e in [
            ev(
                RewardKind::FindingAccepted,
                AGENT_REVIEWER,
                "2026-10-01T00:00:00Z",
                1,
            ),
            ev(
                RewardKind::FindingDismissed,
                AGENT_REVIEWER,
                "2026-10-01T00:00:00Z",
                2,
            ),
            ev(
                RewardKind::FindingAccepted,
                AGENT_REVIEWER,
                "2026-10-01T00:00:00Z",
                3,
            ),
            // Left open at close: neutral, not in the share.
            ev(
                RewardKind::FindingIgnored,
                AGENT_REVIEWER,
                "2026-10-01T00:00:00Z",
                4,
            ),
        ] {
            t.add(score(&e, &w));
        }
        assert_eq!((t.good, t.bad, t.neutral), (2, 1, 1));
        assert!((t.share().unwrap() - 2.0 / 3.0).abs() < 1e-9);
        assert_eq!(Tally::default().share(), None);
    }

    #[test]
    fn the_verdict_waits_for_enough_outcomes_and_a_real_gap() {
        let t = |good, bad| Tally {
            good,
            bad,
            neutral: 0,
        };
        // Too few on one side.
        assert_eq!(verdict(&t(19, 0), &t(10, 10)), Verdict::TooEarly);
        assert_eq!(verdict(&t(40, 10), &t(5, 5)), Verdict::TooEarly);
        // 80% against 50% on 50 each: clearly better, and the other way worse.
        assert_eq!(verdict(&t(40, 10), &t(25, 25)), Verdict::Better);
        assert_eq!(verdict(&t(25, 25), &t(40, 10)), Verdict::Worse);
        // 55% against 50% on 40 each: chance explains it.
        assert_eq!(verdict(&t(22, 18), &t(20, 20)), Verdict::Steady);
        // Everything landed well on both sides.
        assert_eq!(verdict(&t(30, 0), &t(30, 0)), Verdict::Steady);
    }

    #[test]
    fn weeks_start_on_monday() {
        assert_eq!(
            week_of("2026-12-10T08:00:00Z").as_deref(),
            Some("2026-12-07")
        );
        assert_eq!(
            week_of("2026-12-07T00:00:00Z").as_deref(),
            Some("2026-12-07")
        );
        assert_eq!(
            week_of("2026-12-06T23:59:59Z").as_deref(),
            Some("2026-11-30")
        );
        assert_eq!(week_of("bad"), None);
    }

    #[test]
    fn weekly_rows_split_by_agent_and_repository_for_one_team() {
        let w = Weights::defaults();
        let mut events = vec![
            ev(
                RewardKind::FindingAccepted,
                AGENT_REVIEWER,
                "2026-12-08T00:00:00Z",
                1,
            ),
            ev(
                RewardKind::FindingDismissed,
                AGENT_REVIEWER,
                "2026-12-09T00:00:00Z",
                2,
            ),
            ev(RewardKind::PrStayed, AGENT_CODER, "2026-12-01T00:00:00Z", 3),
        ];
        let mut other = ev(
            RewardKind::PrReverted,
            AGENT_CODER,
            "2026-12-01T00:00:00Z",
            4,
        );
        other.team_id = "TEAM#b".into();
        events.push(other);
        let rows = weekly("TEAM#a", "", &events, &w);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["week"], "2026-11-30");
        assert_eq!(rows[0]["agent"], "coder");
        assert_eq!(rows[0]["good"], 1);
        assert_eq!(rows[1]["week"], "2026-12-07");
        assert_eq!(
            (rows[1]["good"].as_u64(), rows[1]["bad"].as_u64()),
            (Some(1), Some(1))
        );
        assert!(weekly("TEAM#a", "acme/api", &events, &w).is_empty());
    }

    #[test]
    fn outcomes_compare_each_agent_with_the_period_before() {
        let w = Weights::defaults();
        let mut now = many(
            RewardKind::FindingAccepted,
            AGENT_REVIEWER,
            "2026-12-08T00:00:00Z",
            40,
        );
        now.extend(many(
            RewardKind::FindingDismissed,
            AGENT_REVIEWER,
            "2026-12-08T00:00:00Z",
            10,
        ));
        now.extend(many(
            RewardKind::PrStayed,
            AGENT_PLANNER,
            "2026-12-10T00:00:00Z",
            2,
        ));
        let mut before = many(
            RewardKind::FindingAccepted,
            AGENT_REVIEWER,
            "2026-11-08T00:00:00Z",
            25,
        );
        before.extend(many(
            RewardKind::FindingDismissed,
            AGENT_REVIEWER,
            "2026-11-08T00:00:00Z",
            25,
        ));
        let rows = outcomes("TEAM#a", "", &now, &before, &w);
        assert_eq!(rows[0]["agent"], "all");
        let reviewer = rows.iter().find(|r| r["agent"] == "reviewer").unwrap();
        assert_eq!(reviewer["now"]["landed_well"], 0.8);
        assert_eq!(reviewer["before"]["landed_well"], 0.5);
        assert_eq!(reviewer["verdict"], "better");
        assert_eq!(reviewer["first_at"], "2026-11-08T00:00:00Z");
        let planner = rows.iter().find(|r| r["agent"] == "planner").unwrap();
        assert_eq!(planner["verdict"], "too_early");
        assert_eq!(planner["now"]["good"], 2);
        assert_eq!(planner["before"]["landed_well"], Value::Null);
        assert_eq!(planner["first_at"], "2026-12-10T00:00:00Z");
    }

    #[test]
    fn cost_counts_each_unit_once_and_says_how_many_have_a_cost() {
        let w = Weights::defaults();
        let mut a = ev(RewardKind::PrStayed, AGENT_CODER, "2026-12-08T00:00:00Z", 1);
        a.run_id = "R1".into();
        a.cost_usd = 4.0;
        a.tokens = 840_000;
        let mut b = ev(
            RewardKind::CiFirstTry,
            AGENT_CODER,
            "2026-12-08T00:00:00Z",
            2,
        );
        b.run_id = "R1".into();
        b.cost_usd = 4.0;
        b.tokens = 840_000;
        let mut c = ev(
            RewardKind::PrClosedUnmerged,
            AGENT_CODER,
            "2026-12-08T00:00:00Z",
            3,
        );
        c.run_id = "R2".into();
        let rows = cost("TEAM#a", "", &[a, b, c], &w);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["dollars"], 4.0);
        assert_eq!(rows[0]["units"], 2);
        assert_eq!(rows[0]["units_costed"], 1);
        // What the page shows: each unit's tokens once.
        assert_eq!(rows[0]["tokens"], 840_000);
        assert_eq!(rows[0]["units_tokens"], 1);
        assert_eq!(rows[0]["good"], 2);
    }
}
