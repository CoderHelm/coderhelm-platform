//! zk. The reviewer's score was half its own coder agreeing with it: every
//! accepted finding was judged accepted by the reviewer itself, 45 in 100 on
//! pull requests CoderHelm wrote, and a third of the rest the same finding
//! again. Nothing counted what a review or a run cost, so a review that sent
//! the coder through five rounds scored better than one that was right the
//! first time, the shape of the loop that ran away on Dec 7. A bandit chose
//! the reviewer's prompt on that score.
//!
//! Guarantee: a signal CoderHelm can produce about itself (its own coder
//! fixing its own reviewer's finding on CoderHelm's pull request, the same
//! finding again, an "outdated" thread no independent judge has read)
//! scores zero and feeds no counter. Strategies are compared on settled
//! value per dollar, so a strategy that earns hollow credit or loops cannot
//! earn budget. Every budget is under the team's caps, every brief is free
//! of threats and says only what is true, and a run that stops to ask a
//! person is never counted against its strategy.

use common::rewards::brief::{self, Brief};
use common::rewards::earned::{self, Caps};
use common::rewards::event::{RewardEvent, RewardKind, AGENTS};
use common::rewards::ledger::{self, State};
use common::rewards::score::Weights;
use common::rewards::strategies;

fn src(name: &str) -> String {
    let p = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/passes");
    std::fs::read_to_string(p.join(name)).unwrap_or_default()
}

#[test]
fn a_self_fix_a_repeat_and_an_unjudged_outdated_thread_score_zero() {
    use ledger::{accepted_zero, Acceptance, FindingFacts, Zero};
    let base = FindingFacts {
        pr_by_coderhelm: true,
        repeat: false,
        how: Acceptance::ReviewerSawFixed,
        person_acted: false,
    };
    assert_eq!(accepted_zero(&base), Some(Zero::SelfFix));
    assert_eq!(
        accepted_zero(&FindingFacts {
            repeat: true,
            pr_by_coderhelm: false,
            ..base
        }),
        Some(Zero::Repeat)
    );
    assert_eq!(
        accepted_zero(&FindingFacts {
            pr_by_coderhelm: false,
            how: Acceptance::Outdated { judge: None },
            ..base
        }),
        Some(Zero::OutdatedUnjudged)
    );
}

#[test]
fn a_looping_strategy_gets_the_floor_and_is_retired() {
    let w = Weights::defaults();
    let mut evs = vec![];
    for i in 0..40u64 {
        for (name, cost) in [("loop", 18.0), ("lean", 2.0)] {
            let run = format!("{name}{i}");
            for (kind, at) in [
                (RewardKind::PrMergedUnchanged, "2026-10-01T00:00:00Z"),
                (RewardKind::PrStayed, "2026-10-15T00:00:00Z"),
            ] {
                let mut e =
                    RewardEvent::new("T", kind, "coder", at, &format!("{}#{run}", kind.key()))
                        .with_repo("acme/web", 100 + i);
                e.run_id = run.clone();
                e.variant = name.into();
                e.cost_usd = cost + (i % 3) as f64 * 0.2;
                evs.push(e);
            }
        }
    }
    let results = ledger::unit_results(&evs, &w, "2026-12-09T00:00:00Z");
    assert!(results.iter().all(|r| r.settlement.state == State::Settled));
    let rows = common::rewards::earned_store::rows_from(&results);
    let get = |k: &str| {
        rows.iter()
            .find(|r| r.strategy == k)
            .map(|r| r.stats)
            .unwrap()
    };
    let rest = get("lean");
    assert!(earned::multiplier(&get("loop"), &rest, false) < 0.6);
}

#[test]
fn a_budget_stays_under_every_cap_and_a_frozen_allocator_is_at_one() {
    let caps = Caps {
        lifetime_left: Some(4_000_000),
        daily_left: Some(2_000_000),
        feature_ceiling: Some(1_200_000),
    };
    assert!(earned::earned_tokens(900_000, 2.0, &caps) <= 1_200_000);
    let s = common::rewards::earned::Stats::default();
    assert_eq!(earned::multiplier(&s, &s, true), 1.0);
}

#[test]
fn every_agents_brief_is_true_and_has_no_threat() {
    for a in AGENTS {
        let t = Brief {
            agent: a.to_string(),
            budget_tokens: 500_000,
            budget_usd: None,
            similar_range: None,
            hard_limit_tokens: Some(4_000_000),
            steps_line: false,
        }
        .text();
        brief::check(&t).unwrap();
        assert!(t.contains("What you report about your own work is not counted."));
        assert!(t.contains("never counted against you"));
        assert!(!strategies::builtin(a).is_empty());
    }
}

#[test]
fn the_worker_uses_the_clean_ledger_and_the_allocator() {
    let whole = src("rewards.rs");
    let rewards = whole
        .split("#[cfg(test)]")
        .next()
        .unwrap_or_default()
        .to_string();
    assert!(
        rewards.contains("accepted_zero("),
        "findings go through the clean ledger"
    );
    assert!(rewards.contains("claim_first("), "repeats are recognized");
    assert!(
        rewards.contains("earned::pick"),
        "strategies come from the allocator"
    );
    assert!(
        !rewards.contains("bandit::choose("),
        "the self-credited bandit no longer chooses"
    );
    let sweep = src("earned.rs");
    assert!(sweep.contains("rescore_history("), "history is re-scored");
    assert!(sweep.contains("decide_freeze("), "drift freezes budgets");
    assert!(
        sweep.contains("record_hand_backs("),
        "hand backs are not scored"
    );
}
