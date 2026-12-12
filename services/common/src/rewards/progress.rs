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

/// Per agent: the tokens of the work units (runs, reviews) behind this
/// period's outcomes, each unit counted once, and how many units had a
/// recorded token count out of all units with an outcome. Tokens, never
/// dollars: model cost in dollars is shown only on Settings, Budget.
pub fn cost(team: &str, repo: &str, events: &[RewardEvent], w: &Weights) -> Vec<Value> {
    #[derive(Default)]
    struct Agent {
        units: BTreeSet<String>,
        counted: BTreeMap<String, u64>,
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
        if e.tokens > 0 {
            let t = a.counted.entry(unit).or_insert(0);
            // A unit's tokens are the same on each of its events: keep one.
            *t = (*t).max(e.tokens);
        }
        if score(e, w) > 0.0 {
            a.good += 1;
        }
    }
    m.into_iter()
        .map(|(agent, a)| {
            let tokens: u64 = a.counted.values().sum();
            json!({
                "agent": agent,
                "tokens": tokens,
                "units": a.units.len(),
                "units_counted": a.counted.len(),
                "good": a.good,
            })
        })
        .collect()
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
    fn cost_counts_each_unit_once_in_tokens_and_says_how_many_have_a_count() {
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
        assert_eq!(rows[0]["tokens"], 840_000);
        assert!(
            rows[0].get("dollars").is_none(),
            "no dollars outside Budget"
        );
        assert_eq!(rows[0]["units"], 2);
        assert_eq!(rows[0]["units_counted"], 1);
        assert_eq!(rows[0]["good"], 2);
    }
}
