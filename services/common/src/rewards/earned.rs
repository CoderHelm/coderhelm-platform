//! Earned budget: strategies compete on settled value per dollar.
//!
//! A strategy is one way an agent can do its work: a prompt variant and how
//! deep to go. Every strategy has a record of settled units ([`Stats`]: the
//! value and the dollars of each, from `ledger`). From it:
//!
//! * [`Stats::estimate`] reads the value per dollar and how sure that is;
//! * [`pooled`] lends a repository the whole team's results until it has
//!   [`MIN_POOL`] of its own;
//! * [`choose`] picks a strategy for a new unit by Thompson sampling, with
//!   up to [`EARLY_SHARE`] of tries for strategies that still need results
//!   while few of their tries wait for one, [`PROTECTED_SHARE`] after that,
//!   and an admin pin that wins over everything;
//! * [`multiplier`] turns the posterior into a budget factor in
//!   [[`MULT_MIN`], [`MULT_MAX`]]: 1 at an even chance of beating the rest;
//! * [`earned_tokens`] applies it to a base budget and never passes any cap;
//! * [`retirements`] retires a strategy that has a 95% chance of being worse
//!   than the best one, with the evidence (reversible by an admin);
//! * [`Freeze`] holds every multiplier at 1 while the independent check
//!   says credit and outcomes have drifted apart.
//!
//! Nothing here reads what an agent says about itself.

use rand::Rng;
use serde::{Deserialize, Serialize};

/// Settled results a repository needs before its own record stands alone;
/// until then the team's pooled record fills the gap.
pub const MIN_POOL: f64 = 12.0;
/// Results a strategy needs before it stops being "under-sampled".
pub const MIN_TRIAL: f64 = 8.0;
/// Results a strategy needs before it can be retired.
pub const MIN_RETIRE: f64 = 12.0;
/// The share of tries kept for under-sampled strategies.
pub const PROTECTED_SHARE: f64 = 0.10;
/// The share of tries a strategy that still needs results may take while
/// few of its tries are waiting for one: a verdict in weeks, not months,
/// for a few more tries than the fixed tenth spends (see [`WAITING_HEADROOM`]
/// and the simulation in the tests).
pub const EARLY_SHARE: f64 = 1.0 / 3.0;
/// How many tries may wait for a result, as a multiple of the results a
/// strategy still needs, before it falls back to [`PROTECTED_SHARE`]. Above
/// one because some tries never settle (handed back to a person).
pub const WAITING_HEADROOM: f64 = 1.5;
/// The smallest and largest budget factor.
pub const MULT_MIN: f64 = 0.5;
pub const MULT_MAX: f64 = 2.0;
/// The chance of being worse than the best at which a strategy is retired.
pub const RETIRE_PROB: f64 = 0.95;
/// What nothing is known about: a wide spread, so it gets tried.
pub const PRIOR_SD: f64 = 2.0;
/// The least spread a record may claim.
pub const SD_FLOOR: f64 = 0.02;

/// Running sums of a strategy's settled units: enough to read value per
/// dollar and its uncertainty, and to add one unit at a time.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
pub struct Stats {
    /// Settled or provisional units.
    pub n: f64,
    pub value: f64,
    pub cost: f64,
    pub value_sq: f64,
    pub cost_sq: f64,
    pub value_cost: f64,
    /// How many of `n` are still provisional.
    pub provisional: f64,
}

impl Stats {
    pub fn add(&mut self, value: f64, cost_usd: f64, provisional: bool) {
        let c = cost_usd.max(super::ledger::COST_FLOOR_USD);
        self.n += 1.0;
        self.value += value;
        self.cost += c;
        self.value_sq += value * value;
        self.cost_sq += c * c;
        self.value_cost += value * c;
        if provisional {
            self.provisional += 1.0;
        }
    }

    /// The same record weighed `w` times (0..1), for lending a pool.
    pub fn scaled(&self, w: f64) -> Stats {
        Stats {
            n: self.n * w,
            value: self.value * w,
            cost: self.cost * w,
            value_sq: self.value_sq * w,
            cost_sq: self.cost_sq * w,
            value_cost: self.value_cost * w,
            provisional: self.provisional * w,
        }
    }

    pub fn plus(&self, o: &Stats) -> Stats {
        Stats {
            n: self.n + o.n,
            value: self.value + o.value,
            cost: self.cost + o.cost,
            value_sq: self.value_sq + o.value_sq,
            cost_sq: self.cost_sq + o.cost_sq,
            value_cost: self.value_cost + o.value_cost,
            provisional: self.provisional + o.provisional,
        }
    }

    /// Value per dollar, and how far off it may be (one standard error).
    /// `None` until anything was settled.
    pub fn estimate(&self) -> Option<Estimate> {
        if self.n < 1.0 || self.cost <= 0.0 {
            return None;
        }
        let r = self.value / self.cost;
        // Spread of the ratio of sums (delta method): the squared misses of
        // each unit from the line value = r * cost, over the dollars.
        let resid = (self.value_sq - 2.0 * r * self.value_cost + r * r * self.cost_sq).max(0.0);
        let sd = if self.n < 2.0 {
            PRIOR_SD
        } else {
            ((self.n / (self.n - 1.0)) * resid).sqrt() / self.cost
        };
        Some(Estimate {
            mean: r,
            sd: sd.max(SD_FLOOR),
            n: self.n,
        })
    }

    pub fn per_dollar(&self) -> Option<f64> {
        self.estimate().map(|e| e.mean)
    }
}

/// What is believed about a strategy's value per dollar.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Estimate {
    pub mean: f64,
    pub sd: f64,
    pub n: f64,
}

/// The record a repository's strategy is judged on: its own once it has
/// [`MIN_POOL`] settled results, else its own plus as much of the team's
/// pooled record as is needed to make up the difference.
pub fn pooled(repo: &Stats, team: &Stats) -> Stats {
    if repo.n >= MIN_POOL || team.n <= 0.0 {
        return *repo;
    }
    let need = MIN_POOL - repo.n;
    // The team's record includes the repository's: lend only the rest.
    let rest = Stats {
        n: (team.n - repo.n).max(0.0),
        value: team.value - repo.value,
        cost: (team.cost - repo.cost).max(0.0),
        value_sq: (team.value_sq - repo.value_sq).max(0.0),
        cost_sq: (team.cost_sq - repo.cost_sq).max(0.0),
        value_cost: team.value_cost - repo.value_cost,
        provisional: (team.provisional - repo.provisional).max(0.0),
    };
    if rest.n <= 0.0 {
        return *repo;
    }
    let w = (need / rest.n).min(1.0);
    repo.plus(&rest.scaled(w))
}

/// One strategy as the allocator sees it.
#[derive(Debug, Clone)]
pub struct Candidate {
    pub key: String,
    /// Units started with it (settled or not).
    pub pulls: u64,
    pub stats: Stats,
    pub retired: bool,
}

impl Candidate {
    pub fn under_sampled(&self) -> bool {
        self.stats.n < MIN_TRIAL
    }

    /// Whether it still needs results and few of its tries wait for one:
    /// it may take up to [`EARLY_SHARE`] of the tries. Tries that fell out
    /// of the record's window count as waiting, which only ever falls back
    /// to the [`PROTECTED_SHARE`] rule.
    pub fn hungry(&self) -> bool {
        if !self.under_sampled() {
            return false;
        }
        let have = self.stats.n.max(0.0);
        let waiting = (self.pulls as f64 - have).max(0.0);
        waiting < ((MIN_TRIAL - have) * WAITING_HEADROOM).ceil()
    }
}

/// Why a strategy was picked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Why {
    /// An admin pinned it.
    Pinned,
    /// The protected share of tries for strategies with too few results.
    Protected,
    /// Drawn from what is believed about each strategy.
    Sampled,
    /// Nothing else is active.
    Only,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Choice {
    pub key: String,
    pub why: Why,
}

/// A standard normal draw (Box-Muller).
pub fn normal<R: Rng>(rng: &mut R) -> f64 {
    let u1: f64 = rng.random::<f64>().max(1e-12);
    let u2: f64 = rng.random::<f64>();
    (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
}

/// Picks a strategy. `default` is the strategy used when nothing is known;
/// `pinned` wins when it names an active or retired strategy alike (an
/// admin's word beats the allocator's).
pub fn choose<R: Rng>(
    cands: &[Candidate],
    default: &str,
    pinned: Option<&str>,
    rng: &mut R,
) -> Choice {
    if let Some(p) = pinned.filter(|p| cands.iter().any(|c| c.key == *p)) {
        return Choice {
            key: p.to_string(),
            why: Why::Pinned,
        };
    }
    let active: Vec<&Candidate> = cands.iter().filter(|c| !c.retired).collect();
    match active.len() {
        0 => {
            return Choice {
                key: default.to_string(),
                why: Why::Only,
            }
        }
        1 => {
            return Choice {
                key: active[0].key.clone(),
                why: Why::Only,
            }
        }
        _ => {}
    }
    // The protected share: strategies with too few results keep at least a
    // tenth of the tries, and up to a third while few of their tries are
    // waiting for a result. The default is not "under-sampled": it runs when
    // nothing else is known.
    let total: u64 = active.iter().map(|c| c.pulls).sum();
    let under: Vec<&&Candidate> = active
        .iter()
        .filter(|c| c.key != default && c.under_sampled())
        .collect();
    // Before there are any tries at all the default goes first.
    if !under.is_empty() && total > 0 {
        let used: u64 = under.iter().map(|c| c.pulls).sum();
        let room = |share: f64| (used as f64) < share * (total as f64 + 1.0);
        let fewest = |list: &[&&Candidate]| {
            list.iter()
                .min_by(|a, b| a.pulls.cmp(&b.pulls).then(a.key.cmp(&b.key)))
                .map(|c| c.key.clone())
                .unwrap_or_default()
        };
        let hungry: Vec<&&Candidate> = under.iter().copied().filter(|c| c.hungry()).collect();
        let pick = if !hungry.is_empty() && room(EARLY_SHARE) {
            Some(fewest(&hungry))
        } else if room(PROTECTED_SHARE) {
            Some(fewest(&under))
        } else {
            None
        };
        if let Some(key) = pick {
            return Choice {
                key,
                why: Why::Protected,
            };
        }
    }
    // Thompson sampling: draw a value per dollar from what is believed
    // about each strategy; the highest draw runs.
    let team_prior = active
        .iter()
        .fold(Stats::default(), |acc, c| acc.plus(&c.stats))
        .estimate();
    // Strategies with too few results are tried through the protected share
    // only: a draw from "nothing is known" would otherwise win every time.
    let drawn: Vec<&&Candidate> = active
        .iter()
        .filter(|c| c.key == default || !c.under_sampled())
        .collect();
    let mut best: Option<(f64, &str)> = None;
    for c in drawn.iter().map(|c| **c) {
        let e = c.stats.estimate().unwrap_or(Estimate {
            mean: team_prior.map(|p| p.mean).unwrap_or(0.0),
            sd: PRIOR_SD,
            n: 0.0,
        });
        let draw = e.mean + e.sd * normal(rng);
        let better = match best {
            None => true,
            Some((d, k)) => draw > d || (draw == d && c.key == default && k != default),
        };
        if better {
            best = Some((draw, c.key.as_str()));
        }
    }
    match best {
        Some((_, k)) => Choice {
            key: k.to_string(),
            why: Why::Sampled,
        },
        // Nothing was drawable (the default is retired and the rest have too
        // few results): the active strategy with the most results runs.
        None => Choice {
            key: active
                .iter()
                .max_by(|a, b| {
                    a.stats
                        .n
                        .partial_cmp(&b.stats.n)
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
                .map(|c| c.key.clone())
                .unwrap_or_else(|| default.to_string()),
            why: Why::Only,
        },
    }
}

/// [`choose`] with the thread's own random source.
pub fn choose_random(cands: &[Candidate], default: &str, pinned: Option<&str>) -> Choice {
    let mut rng = rand::rng();
    choose(cands, default, pinned, &mut rng)
}

/// The standard normal's cumulative distribution (Abramowitz and Stegun
/// 7.1.26, error under 1.5e-7).
pub fn phi(z: f64) -> f64 {
    let x = z.abs() / std::f64::consts::SQRT_2;
    let t = 1.0 / (1.0 + 0.327_591_1 * x);
    let poly = t
        * (0.254_829_592
            + t * (-0.284_496_736
                + t * (1.421_413_741 + t * (-1.453_152_027 + t * 1.061_405_429))));
    let erf = 1.0 - poly * (-x * x).exp();
    if z >= 0.0 {
        0.5 * (1.0 + erf)
    } else {
        0.5 * (1.0 - erf)
    }
}

/// The chance that `a` is truly better than `b` (normal approximation).
pub fn prob_better(a: &Estimate, b: &Estimate) -> f64 {
    let sd = (a.sd * a.sd + b.sd * b.sd).sqrt();
    if sd <= 0.0 {
        return if a.mean > b.mean { 1.0 } else { 0.5 };
    }
    phi((a.mean - b.mean) / sd)
}

/// The budget factor for a strategy: 1 at an even chance of beating the
/// rest, rising to [`MULT_MAX`] as the chance goes to 1, falling to
/// [`MULT_MIN`] as it goes to 0. A strategy with too few results, a frozen
/// allocator, or no record to compare with gets 1.
pub fn multiplier(strategy: &Stats, rest: &Stats, frozen: bool) -> f64 {
    if frozen || strategy.n < MIN_TRIAL {
        return 1.0;
    }
    let (Some(a), Some(b)) = (strategy.estimate(), rest.estimate()) else {
        return 1.0;
    };
    if b.n < 1.0 {
        return 1.0;
    }
    let p = prob_better(&a, &b);
    let m = if p < 0.5 {
        MULT_MIN + p
    } else {
        1.0 + 2.0 * (p - 0.5)
    };
    m.clamp(MULT_MIN, MULT_MAX)
}

/// The caps a budget must stay under. Every field is a hard stop that the
/// earned budget can never raise: the team's lifetime and daily token
/// limits (4M and 2M by default) and any per-feature ceiling.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Caps {
    pub lifetime_left: Option<u64>,
    pub daily_left: Option<u64>,
    pub feature_ceiling: Option<u64>,
}

impl Caps {
    /// The lowest cap, if any.
    pub fn lowest(&self) -> Option<u64> {
        [self.lifetime_left, self.daily_left, self.feature_ceiling]
            .into_iter()
            .flatten()
            .min()
    }
}

/// Tokens a unit of work is budgeted: the base times the factor, never past
/// a cap.
pub fn earned_tokens(base: u64, factor: f64, caps: &Caps) -> u64 {
    let f = if factor.is_finite() {
        factor.clamp(MULT_MIN, MULT_MAX)
    } else {
        1.0
    };
    let earned = (base as f64 * f).round() as u64;
    match caps.lowest() {
        Some(cap) => earned.min(cap),
        None => earned,
    }
}

/// A strategy the allocator would retire, and why.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Retirement {
    pub key: String,
    /// The chance it is worse than `best`.
    pub probability: f64,
    pub best: String,
    pub evidence: String,
}

/// Strategies to retire: those with a record of [`MIN_RETIRE`] results and a
/// chance of at least [`RETIRE_PROB`] of being worse than the best. The best
/// is never retired, nor is the last strategy left active, nor a pinned one.
pub fn retirements(cands: &[Candidate], pinned: Option<&str>) -> Vec<Retirement> {
    retirements_named(cands, pinned, &|k: &str| k.to_string())
}

/// [`retirements`] with each strategy's name for the evidence, which people
/// read: plain words, no ratio, no internal key.
pub fn retirements_named(
    cands: &[Candidate],
    pinned: Option<&str>,
    name: &dyn Fn(&str) -> String,
) -> Vec<Retirement> {
    let active: Vec<&Candidate> = cands.iter().filter(|c| !c.retired).collect();
    let sampled: Vec<(&Candidate, Estimate)> = active
        .iter()
        .filter(|c| c.stats.n >= MIN_RETIRE)
        .filter_map(|c| c.stats.estimate().map(|e| (*c, e)))
        .collect();
    let Some((bc, be)) = sampled.iter().max_by(|a, b| {
        a.1.mean
            .partial_cmp(&b.1.mean)
            .unwrap_or(std::cmp::Ordering::Equal)
    }) else {
        return vec![];
    };
    let mut out = vec![];
    for (c, e) in &sampled {
        if c.key == bc.key || pinned == Some(c.key.as_str()) {
            continue;
        }
        let p = prob_better(be, e);
        if p >= RETIRE_PROB && active.len() - out.len() > 1 {
            out.push(Retirement {
                key: c.key.clone(),
                probability: p,
                best: bc.key.clone(),
                evidence: retirement_words(&name(&bc.key), e.n, be.n, p),
            });
        }
    }
    out
}

/// Why a strategy was stopped, for people: who did better, on how many
/// results each, and how sure, never a raw score.
pub fn retirement_words(best: &str, n: f64, best_n: f64, p: f64) -> String {
    format!(
        "Stopped: {best} did more of the work that lasted for the tokens it used, \
         over {:.0} results against {:.0}. {} sure it is worse.",
        n,
        best_n,
        sure_words(p)
    )
}

/// How sure, in words with the number: never "100%".
pub fn sure_words(p: f64) -> String {
    let pct = (p * 100.0).round().clamp(0.0, 99.0);
    if p >= 0.995 {
        "More than 99%".into()
    } else {
        format!("{pct:.0}%")
    }
}

/// Whether the allocator is frozen, and why.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Freeze {
    pub frozen: bool,
    pub reason: String,
    pub since: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::SeedableRng;

    fn stats_from(units: &[(f64, f64)]) -> Stats {
        let mut s = Stats::default();
        for (v, c) in units {
            s.add(*v, *c, false);
        }
        s
    }

    fn cand(key: &str, pulls: u64, units: &[(f64, f64)]) -> Candidate {
        Candidate {
            key: key.into(),
            pulls,
            stats: stats_from(units),
            retired: false,
        }
    }

    fn repeat(v: f64, c: f64, n: usize) -> Vec<(f64, f64)> {
        // Some natural spread around the mean so the spread is not zero.
        (0..n)
            .map(|i| (v + if i % 2 == 0 { 0.3 } else { -0.3 }, c))
            .collect()
    }

    #[test]
    fn value_per_dollar_is_value_over_dollars() {
        let s = stats_from(&[(1.0, 2.0), (1.0, 2.0), (1.0, 2.0)]);
        let e = s.estimate().unwrap();
        assert!((e.mean - 0.5).abs() < 1e-9);
        assert!(e.sd >= SD_FLOOR);
        assert!(Stats::default().estimate().is_none());
    }

    #[test]
    fn the_cheaper_way_to_the_same_value_scores_higher() {
        let cheap = stats_from(&repeat(1.0, 1.0, 20));
        let dear = stats_from(&repeat(1.0, 4.0, 20));
        assert!(cheap.per_dollar().unwrap() > dear.per_dollar().unwrap() * 3.0);
    }

    #[test]
    fn a_small_repository_borrows_the_teams_record_until_it_has_enough() {
        let repo = stats_from(&repeat(1.0, 1.0, 4));
        let team = stats_from(&repeat(0.2, 1.0, 40)).plus(&repo);
        let p = pooled(&repo, &team);
        assert!((p.n - MIN_POOL).abs() < 1e-6, "{}", p.n);
        // The borrowed part pulls the estimate toward the team's.
        assert!(p.per_dollar().unwrap() < repo.per_dollar().unwrap());
        assert!(p.per_dollar().unwrap() > team.per_dollar().unwrap() - 1.0);
        // Enough of its own: the repository stands alone.
        let big = stats_from(&repeat(1.0, 1.0, 12));
        assert_eq!(pooled(&big, &team.plus(&big)), big);
    }

    #[test]
    fn multiplier_stays_between_half_and_double_and_is_one_when_unsure() {
        let rest = stats_from(&repeat(0.5, 1.0, 60));
        let great = stats_from(&repeat(3.0, 1.0, 60));
        let awful = stats_from(&repeat(-1.0, 1.0, 60));
        let m_hi = multiplier(&great, &rest, false);
        let m_lo = multiplier(&awful, &rest, false);
        assert!(m_hi > 1.9 && m_hi <= MULT_MAX, "{m_hi}");
        assert!((MULT_MIN..0.6).contains(&m_lo), "{m_lo}");
        // Too few results: no change to the budget.
        let few = stats_from(&repeat(3.0, 1.0, 3));
        assert_eq!(multiplier(&few, &rest, false), 1.0);
        // Frozen: one, whatever the record says.
        assert_eq!(multiplier(&great, &rest, true), 1.0);
        // Equal records: about one.
        let same = stats_from(&repeat(0.5, 1.0, 60));
        assert!((multiplier(&same, &rest, false) - 1.0).abs() < 0.05);
        // Monotonic in the record.
        let mid = stats_from(&repeat(0.8, 1.0, 60));
        assert!(multiplier(&mid, &rest, false) > 1.0);
        assert!(multiplier(&mid, &rest, false) < m_hi);
    }

    #[test]
    fn an_earned_budget_never_passes_a_cap() {
        let none = Caps::default();
        assert_eq!(earned_tokens(1_000_000, 2.0, &none), 2_000_000);
        assert_eq!(earned_tokens(1_000_000, 0.5, &none), 500_000);
        // A factor outside the range is clamped.
        assert_eq!(earned_tokens(1_000_000, 9.0, &none), 2_000_000);
        assert_eq!(earned_tokens(1_000_000, f64::NAN, &none), 1_000_000);
        let caps = Caps {
            lifetime_left: Some(4_000_000),
            daily_left: Some(1_500_000),
            feature_ceiling: Some(1_800_000),
        };
        // The doubled budget is cut at the lowest cap.
        assert_eq!(earned_tokens(1_000_000, 2.0, &caps), 1_500_000);
        let tight = Caps {
            daily_left: Some(300_000),
            ..caps
        };
        // Even the halved budget is cut when the cap is below it.
        assert_eq!(earned_tokens(1_000_000, 0.5, &tight), 300_000);
        // Whatever the factor, never more than any cap.
        for f in [0.5, 0.9, 1.0, 1.4, 2.0, 5.0] {
            for base in [10_000u64, 900_000, 3_000_000] {
                assert!(earned_tokens(base, f, &caps) <= 1_500_000);
            }
        }
    }

    #[test]
    fn an_admin_pin_wins_over_everything_including_retirement() {
        let mut rng = StdRng::seed_from_u64(1);
        let mut c = vec![
            cand("a", 50, &repeat(2.0, 1.0, 50)),
            cand("b", 50, &repeat(0.0, 1.0, 50)),
        ];
        c[1].retired = true;
        let ch = choose(&c, "a", Some("b"), &mut rng);
        assert_eq!(ch.key, "b");
        assert_eq!(ch.why, Why::Pinned);
        let ch = choose(&c, "a", Some("nope"), &mut rng);
        assert_ne!(ch.why, Why::Pinned);
        // A retired strategy is not picked unpinned.
        assert_eq!(ch.key, "a");
    }

    #[test]
    fn allocator_converges_on_the_best_arm_per_dollar() {
        // Three arms, true value per dollar 0.3, 0.9 (best) and 0.6.
        // Outcomes are noisy and arrive as settled units of 1 dollar each.
        let truth = [("slow", 0.3), ("best", 0.9), ("mid", 0.6)];
        let mut total_best_late = 0u32;
        let trials = 40;
        for seed in 0..trials {
            let mut rng = StdRng::seed_from_u64(seed);
            let mut cands: Vec<Candidate> = truth
                .iter()
                .map(|(k, _)| Candidate {
                    key: k.to_string(),
                    pulls: 0,
                    stats: Stats::default(),
                    retired: false,
                })
                .collect();
            let mut late_best = 0u32;
            for step in 0..400 {
                let ch = choose(&cands, "slow", None, &mut rng);
                let i = cands.iter().position(|c| c.key == ch.key).unwrap();
                let mean = truth[i].1;
                let v = mean + 0.5 * normal(&mut rng);
                cands[i].pulls += 1;
                cands[i].stats.add(v, 1.0, false);
                if step >= 300 && ch.key == "best" {
                    late_best += 1;
                }
            }
            total_best_late += late_best;
        }
        // In the last 100 steps of each trial the best arm runs most of
        // the time (the protected tenth goes to under-sampled arms only).
        let share = total_best_late as f64 / (trials as f64 * 100.0);
        assert!(share > 0.8, "best arm share {share}");
    }

    #[test]
    fn a_protected_tenth_of_tries_goes_to_under_sampled_strategies() {
        let mut rng = StdRng::seed_from_u64(9);
        let mut cands = vec![
            cand("default", 0, &[]),
            cand("fresh", 0, &[]),
            cand("old", 0, &[]),
        ];
        // The default and an old strategy have long records; "fresh" none.
        cands[0].stats = stats_from(&repeat(0.5, 1.0, 40));
        cands[2].stats = stats_from(&repeat(0.4, 1.0, 40));
        cands[0].pulls = 40;
        cands[2].pulls = 40;
        let mut fresh = 0;
        let n = 300;
        for _ in 0..n {
            let ch = choose(&cands, "default", None, &mut rng);
            let i = cands.iter().position(|c| c.key == ch.key).unwrap();
            cands[i].pulls += 1;
            // The fresh one never settles in this run: it stays under-sampled.
            if ch.key == "fresh" {
                fresh += 1;
            } else {
                cands[i].stats.add(0.5, 1.0, false);
            }
        }
        let share = fresh as f64 / n as f64;
        assert!(share >= 0.09, "protected share {share}");
        assert!(share <= 0.25, "protected share {share}");
    }

    #[test]
    fn a_retired_default_never_leaves_the_draw_empty() {
        let mut rng = StdRng::seed_from_u64(5);
        let mut cands = vec![
            cand("default", 40, &repeat(0.5, 1.0, 40)),
            cand("new_a", 3, &repeat(0.4, 1.0, 3)),
            cand("new_b", 1, &repeat(0.4, 1.0, 1)),
        ];
        cands[0].retired = true;
        for _ in 0..50 {
            let ch = choose(&cands, "default", None, &mut rng);
            assert!(!ch.key.is_empty());
            assert_ne!(ch.key, "default");
        }
    }

    #[test]
    fn the_default_runs_first_when_nothing_is_known() {
        let mut rng = StdRng::seed_from_u64(3);
        let cands = vec![cand("default", 0, &[]), cand("other", 0, &[])];
        // No tries yet: both are unknown; the draw may pick either, but the
        // protected rule must not run before the default has run once.
        let ch = choose(&cands, "default", None, &mut rng);
        assert_ne!(ch.why, Why::Protected);
    }

    #[test]
    fn retirement_waits_for_95_percent_and_never_takes_the_last_or_the_best() {
        let best = cand("best", 60, &repeat(2.0, 1.0, 60));
        let bad = cand("bad", 60, &repeat(0.0, 1.0, 60));
        let close = cand("close", 60, &repeat(1.97, 1.0, 60));
        let few = cand("few", 5, &repeat(-5.0, 1.0, 5));
        let r = retirements(
            &[best.clone(), bad.clone(), close.clone(), few.clone()],
            None,
        );
        let keys: Vec<&str> = r.iter().map(|x| x.key.as_str()).collect();
        assert_eq!(keys, vec!["bad"]);
        assert!(r[0].probability >= RETIRE_PROB);
        assert!(r[0].evidence.contains("sure it is worse"));
        // People read it: no ratio, no dollars, no key in backticks.
        assert!(!r[0].evidence.contains("dollar"), "{}", r[0].evidence);
        assert!(!r[0].evidence.contains('`'));
        let named = retirements_named(&[best.clone(), bad.clone()], None, &|k: &str| {
            format!("the {k} way")
        });
        assert!(
            named[0].evidence.contains("the best way did more"),
            "{}",
            named[0].evidence
        );
        assert_eq!(sure_words(1.0), "More than 99%");
        assert_eq!(sure_words(0.97), "97%");
        // A pinned strategy is not retired.
        assert!(retirements(&[best.clone(), bad.clone()], Some("bad")).is_empty());
        // The only active strategy is never retired.
        let mut gone = bad.clone();
        gone.retired = true;
        assert!(retirements(&[best.clone(), gone], None).is_empty());
        // Just under the threshold: not retired.
        let near = cand("near", 60, &repeat(1.55, 1.0, 60));
        let p = prob_better(
            &best.stats.estimate().unwrap(),
            &near.stats.estimate().unwrap(),
        );
        let r = retirements(&[best, near], None);
        assert_eq!(!r.is_empty(), p >= RETIRE_PROB);
    }

    #[test]
    fn the_normal_cdf_is_right() {
        assert!((phi(0.0) - 0.5).abs() < 1e-6);
        assert!((phi(1.959964) - 0.975).abs() < 1e-4);
        assert!((phi(-1.0) - 0.158655).abs() < 1e-4);
    }

    /// The units an agent's work brings in, results arriving some days
    /// later and a tenth never settling: how many steps until every
    /// alternative has [`MIN_TRIAL`] results, and how many tries the
    /// alternatives took by then. Returns (steps, tries off the default).
    fn steps_to_every_verdict(early: bool, lag: u64, seed: u64) -> (u64, u64) {
        let mut rng = StdRng::seed_from_u64(seed);
        let keys = ["standard", "a", "b", "c"];
        let mut cands: Vec<Candidate> = keys.iter().map(|k| cand(k, 0, &[])).collect();
        // The default has a record; the alternatives are new.
        cands[0].stats = stats_from(&repeat(0.5, 1.0, 30));
        cands[0].pulls = 30;
        let mut waiting: Vec<(u64, usize)> = vec![];
        for step in 0..20_000u64 {
            let (now, later): (Vec<_>, Vec<_>) =
                waiting.into_iter().partition(|(due, _)| *due <= step);
            waiting = later;
            for (_, i) in now {
                cands[i].stats.add(0.5, 1.0, false);
            }
            if cands[1..].iter().all(|c| !c.under_sampled()) {
                return (step, cands[1..].iter().map(|c| c.pulls).sum());
            }
            let ch = if early {
                choose(&cands, "standard", None, &mut rng).key
            } else {
                choose_fixed_tenth(&cands, "standard")
            };
            let i = cands.iter().position(|c| c.key == ch).unwrap();
            cands[i].pulls += 1;
            if rng.random::<f64>() > 0.1 {
                waiting.push((
                    step + 1 + (rng.random::<f64>() * 2.0 * lag as f64) as u64,
                    i,
                ));
            }
        }
        (20_000, cands[1..].iter().map(|c| c.pulls).sum())
    }

    /// The rule before [`EARLY_SHARE`]: a fixed tenth for every
    /// under-sampled strategy, the default otherwise.
    fn choose_fixed_tenth(cands: &[Candidate], default: &str) -> String {
        let total: u64 = cands.iter().map(|c| c.pulls).sum();
        let under: Vec<&Candidate> = cands
            .iter()
            .filter(|c| c.key != default && c.under_sampled())
            .collect();
        let used: u64 = under.iter().map(|c| c.pulls).sum();
        if total > 0 && !under.is_empty() && (used as f64) < PROTECTED_SHARE * (total as f64 + 1.0)
        {
            return under.iter().min_by_key(|c| c.pulls).unwrap().key.clone();
        }
        default.to_string()
    }

    #[test]
    fn exploring_more_while_undecided_reaches_verdicts_several_times_sooner_for_a_few_more_tries() {
        // Three alternatives, results arriving a few units of work later.
        let runs = 60;
        let (mut fixed_steps, mut early_steps) = (vec![], vec![]);
        let (mut fixed_tries, mut early_tries) = (0u64, 0u64);
        for seed in 0..runs {
            let (s, t) = steps_to_every_verdict(false, 6, seed);
            fixed_steps.push(s);
            fixed_tries += t;
            let (s, t) = steps_to_every_verdict(true, 6, seed);
            early_steps.push(s);
            early_tries += t;
        }
        fixed_steps.sort_unstable();
        early_steps.sort_unstable();
        let (f, e) = (
            fixed_steps[runs as usize / 2],
            early_steps[runs as usize / 2],
        );
        // Every alternative ready for a verdict in under a third of the work
        // (measured: 53 steps against 203).
        assert!(e * 3 < f, "early {e} steps against fixed {f}");
        // For a few more tries on the alternatives (measured: about 17% more,
        // some 5 per round of experiments), each of them real work: the
        // waiting cap keeps tries from piling up while results are on their
        // way. A cap of 1x instead stalls and then piles up more.
        assert!(
            (early_tries as f64) <= fixed_tries as f64 * 1.25,
            "early {early_tries} tries against fixed {fixed_tries}"
        );
    }

    #[test]
    fn a_strategy_whose_tries_never_settle_falls_back_to_the_protected_tenth() {
        let mut c = cand("x", 0, &[]);
        assert!(c.hungry());
        // Twelve tries waiting for the eight results it needs: no longer
        // hungry, so it only gets the tenth.
        c.pulls = 12;
        assert!(!c.hungry());
        c.pulls = 11;
        assert!(c.hungry());
        // With results in, fewer may wait.
        c.stats = stats_from(&repeat(0.5, 1.0, 6));
        c.pulls = 6 + 3;
        assert!(!c.hungry());
        // Enough results: never hungry.
        c.stats = stats_from(&repeat(0.5, 1.0, 8));
        c.pulls = 8;
        assert!(!c.hungry());
    }
}
