//! zl. The earned budget was a number in a brief: a run could pass it by any
//! amount, the agent was never shown what it had used, the dollars were
//! left out, and the only judge of credited results was the same model
//! family as the worker. A run that used its whole budget would have been
//! cut by nothing, or, if cut, written down as the strategy failing, which
//! is the opposite of what an honest way out is for.
//!
//! Guarantee: the earned budget is the run's own limit. Its model calls are
//! counted as they land, the agent is shown what it has used and what is
//! left before every step, it is told to wrap up at nine tenths, and at the
//! limit its calls close and the run is handed back with what is done and
//! what is left. A hand back is recorded as a hand back, never as a failure
//! against the strategy. The limit sits under the team's token caps and the
//! feature's daily ceiling, never over them. The independent judge is a
//! separate Claude model in a clean context, blind to CoderHelm's own
//! wording, on its own budget, and CI and people outrank it. The runaway loop
//! shape and the self-credit shape still cannot earn budget.

use crate::passes::run_ceiling::{Over, Totals};
use common::model_retry::ModelErrorKind;
use common::rewards::audit;
use common::rewards::earned::{self, Caps};
use common::rewards::event::{RewardEvent, RewardKind};
use common::rewards::ledger::{self, State};
use common::rewards::score::Weights;
use common::usage::{self, RunAllowance, UsageMeter};
use std::sync::Arc;

fn src(name: &str) -> String {
    let p = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    std::fs::read_to_string(p.join(name)).unwrap_or_default()
}

fn common_src(name: &str) -> String {
    let p = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../common/src");
    std::fs::read_to_string(p.join(name)).unwrap_or_default()
}

#[test]
fn a_run_at_its_earned_limit_is_over_and_a_team_cap_speaks_first() {
    let mut t = Totals {
        tokens: 899_999,
        earned_limit: Some(900_000),
        ..Default::default()
    };
    assert_eq!(t.over(), None);
    assert_eq!(t.earned_over(), None);
    t.tokens = 900_000;
    assert_eq!(t.earned_over(), Some(Over::EarnedBudget));
    // A lower team limit is the harder stop and says so.
    t.limits.run_tokens = 800_000;
    assert_eq!(t.over(), Some(Over::Tokens));
    // A run with no earned budget has only the team's caps.
    let none = Totals {
        tokens: 3_000_000,
        ..Default::default()
    };
    assert_eq!(none.over(), None);
}

#[test]
fn the_stop_at_the_budget_is_a_hand_back_and_never_a_person_wait_or_a_failure() {
    let why = Over::EarnedBudget.reason_with(&common::run_limits::RunLimits::default());
    assert!(why.contains("a stop and not a failure"), "{why}");
    assert!(why.contains("what is left is listed"), "{why}");
    assert_eq!(Over::EarnedBudget.code(), "earned_budget");
    // Not a usage-limit wait: the ceiling's person path is for the team's
    // own limits only.
    let ceiling = src("passes/run_ceiling.rs");
    assert!(ceiling.contains("matches!(over, Over::Tokens | Over::DayTokens)"));
    // Only the coder's own steps are held to it: a person's later comment
    // (a feedback or resume round) is never refused because the first build
    // spent its own budget.
    assert!(ceiling.contains("let ticket_step = matches!(message, WorkerMessage::Ticket(_));"));
    assert!(ceiling.contains(".filter(|_| matches!(message, WorkerMessage::Ticket(_)))"));
    // The sweep counts it as handed back.
    let sweep = src("passes/earned.rs");
    assert!(sweep.contains("earned_stop_at"));
    assert!(sweep.contains("Stopped at its earned budget"));
}

#[test]
fn a_run_handed_back_at_its_budget_counts_for_no_strategy() {
    let w = Weights::defaults();
    let mut evs = vec![];
    let mut spent = RewardEvent::new(
        "T",
        RewardKind::PrClosedUnmerged,
        "coder",
        "2026-12-01T00:00:00Z",
        "closed#r1",
    )
    .with_repo("acme/web", 7);
    spent.run_id = "r1".into();
    spent.variant = "standard".into();
    spent.cost_usd = 9.0;
    evs.push(spent);
    let mut handed = RewardEvent::new(
        "T",
        RewardKind::HandedBack,
        "coder",
        "2026-12-01T01:00:00Z",
        "handed_back#r1",
    )
    .with_repo("acme/web", 0)
    .with_detail("Stopped at its earned budget and handed back what is done and what is left");
    handed.run_id = "r1".into();
    handed.variant = "standard".into();
    handed.cost_usd = 9.0;
    evs.push(handed);
    let results = ledger::unit_results(&evs, &w, "2026-12-09T00:00:00Z");
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].settlement.state, State::HandedBack);
    assert_eq!(results[0].settlement.value, 0.0);
    // And it leaves no row: nothing is held against the strategy.
    assert!(common::rewards::earned_store::rows_from(&results).is_empty());
}

#[tokio::test]
async fn the_run_is_shown_its_line_told_to_wrap_up_once_and_stopped_at_the_limit() {
    let (meter, _store) = UsageMeter::memory("T");
    let allowance = Arc::new(RunAllowance::new(100.0).for_run("r1"));
    usage::with_run_allowance(allowance, async {
        assert!(usage::bind_earned("run", 1_000, 100, 1_000));
        let line = usage::earned_line().unwrap();
        assert_eq!(line, "Budget: 100 used, 900 left of 1k.");
        assert!(usage::earned_wrap_up().is_none());
        meter
            .admit()
            .await
            .expect("under the budget a call is admitted");
        usage::note_run_tokens(800);
        assert!(usage::earned_wrap_up().is_some(), "nine tenths: wrap up");
        assert!(usage::earned_wrap_up().is_none(), "once");
        assert!(usage::earned_line().unwrap().contains("100 left"));
        usage::note_run_tokens(100);
        let err = meter.admit().await.expect_err("the limit closes the calls");
        assert_eq!(err.kind, ModelErrorKind::EarnedBudget);
        assert!(!err.is_transient());
        assert!(usage::earned_hit());
        // It is not read as the team's usage limit.
        assert!(common::token_room::refusal(&err.to_string()).is_none());
    })
    .await;
}

#[tokio::test]
async fn a_unit_that_cannot_hand_back_half_way_is_held_to_one_and_a_half_times() {
    let (meter, _s) = UsageMeter::memory("T");
    let allowance = Arc::new(RunAllowance::new(100.0));
    usage::with_run_allowance(allowance, async {
        let guard = crate::passes::earned::bind_unit_budget("reviewer", 1_000).unwrap();
        usage::note_run_tokens(1_200);
        assert!(
            meter.admit().await.is_ok(),
            "past the budget, told to wrap up"
        );
        usage::note_run_tokens(300);
        assert!(
            meter.admit().await.is_err(),
            "closed at one and a half times"
        );
        drop(guard);
        assert!(usage::earned_line().is_none(), "the guard takes it off");
        assert!(meter.admit().await.is_ok());
    })
    .await;
}

#[test]
fn the_budget_is_cut_to_the_lowest_cap_including_the_features_ceiling() {
    let caps = Caps {
        lifetime_left: Some(4_000_000),
        daily_left: Some(2_000_000),
        feature_ceiling: Some(300_000),
    };
    assert_eq!(earned::earned_tokens(900_000, 2.0, &caps), 300_000);
    let none = Caps::default();
    assert_eq!(earned::earned_tokens(900_000, 2.0, &none), 1_800_000);
    // The worker passes the real ceiling, not nothing.
    let pick = src("passes/earned.rs");
    let body = pick.split("#[cfg(test)]").next().unwrap_or_default();
    assert!(body.contains("feature_ceiling_tokens("));
    assert!(!body.contains("feature_ceiling: None"));
}

#[test]
fn a_feature_ceiling_leaves_the_rest_of_the_day_in_dollars() {
    use common::token_watch::WatchSettings;
    let mut s = WatchSettings::default();
    s.ceilings.insert("run".into(), 40.0);
    assert_eq!(s.room_usd("run", "2026-12-09", 15.0, 3.0), Some(25.0));
    assert_eq!(s.room_usd("run", "2026-12-09", 90.0, 3.0), Some(0.0));
    // Nothing holds a person's own ask.
    assert_eq!(s.room_usd("chat", "2026-12-09", 90.0, 3.0), None);
    // A resume gives one more day's limit from what was spent then.
    s.resumed.insert(
        "run".into(),
        common::token_watch::Resume {
            day: "2026-12-09".into(),
            from_usd: Some(90.0),
        },
    );
    assert_eq!(s.room_usd("run", "2026-12-09", 90.0, 3.0), Some(40.0));
    assert_eq!(s.room_usd("run", "2026-12-10", 15.0, 3.0), Some(25.0));
}

#[test]
fn every_loop_prints_the_line_and_every_brief_that_promises_it_binds_a_budget() {
    let loop_src = src("agent/anthropic.rs");
    assert!(loop_src.contains("common::usage::earned_line()"));
    assert!(loop_src.contains("common::usage::earned_wrap_up()"));
    let rewards = src("passes/rewards.rs");
    assert!(rewards.contains("bind_build_budget("));
    assert!(rewards.contains("bind_unit_budget("));
    let ceiling = src("passes/run_ceiling.rs");
    assert!(ceiling.contains("earned::bind_run_budget("));
    assert!(ceiling.contains("hand_back_at_budget("));
    // Policy: every model loop runs through the one loop.
    assert!(common_src("usage.rs").contains("pub fn bind_earned("));
}

#[test]
fn the_brief_states_dollars_from_what_the_work_really_cost_or_list_prices() {
    let p = crate::passes::earned::Pick {
        agent: "coder".into(),
        strategy: "standard".into(),
        budget_tokens: 900_000,
        usd_per_token: Some(common::usage::list_usd_per_token("claude-sonnet-5-5")),
        ..Default::default()
    };
    let text = p.brief(true);
    assert!(text.contains("(about $"), "{text}");
    assert!(common::usage::list_usd_per_token("claude-opus-5-5") > 0.0);
    let observed = common::rewards::earned_store::StatRow {
        agent: "coder".into(),
        work: "medium".into(),
        strategy: "standard".into(),
        repo: "acme/web".into(),
        stats: Default::default(),
        good: 4,
        tok_min: 100_000,
        tok_max: 200_000,
        good_usd: 8.0,
        good_tokens: 800_000,
        ..Default::default()
    };
    let per = common::rewards::earned_store::usd_per_token_observed(
        std::slice::from_ref(&observed),
        "coder",
        "acme/web",
        "medium",
    )
    .unwrap();
    assert!((per - 0.00001).abs() < 1e-9);
    // Under three good units there is nothing to observe.
    let few = common::rewards::earned_store::StatRow {
        good: 2,
        ..observed
    };
    assert!(common::rewards::earned_store::usd_per_token_observed(
        &[few],
        "coder",
        "acme/web",
        "medium"
    )
    .is_none());
}

#[test]
fn the_judge_is_a_separate_claude_model_blind_and_outranked_by_ci_and_people() {
    assert_eq!(
        audit::judge_model_for("claude-opus-5-5"),
        "claude-sonnet-5-6"
    );
    assert_eq!(
        audit::judge_model_for("claude-sonnet-5-5"),
        "claude-opus-5-6"
    );
    let (sys, user) = audit::judge_prompt(
        "merged change",
        "CoderHelm says it is fixed\n+let a = 1;",
        "CI passed\nStrategy: smallest_change",
    );
    let all = format!("{sys}{user}").to_lowercase();
    assert!(!all.contains("coderhelm"));
    assert!(!all.contains("smallest_change"));
    assert!(sys.contains("EVIDENCE:"));
    // On its own feature and its own small budget, on by default.
    assert_eq!(usage::feature::REWARD_JUDGE, "reward_judge");
    let s = common::rewards::judge::JudgeSettings::default();
    assert!(s.enabled && s.daily_usd > 0.0 && s.daily_usd <= 5.0);
    let sweep = src("passes/earned.rs");
    assert!(sweep.contains("with_feature("));
    assert!(sweep.contains("parse_judgment("));
    assert!(sweep.contains("may_spend("));
}

#[test]
fn the_runaway_loop_and_the_self_credit_shape_still_earn_no_budget() {
    use common::rewards::strategies;
    for text in [
        "Keep fixing the findings until all of them are resolved.",
        "Raise what the coder will change.",
    ] {
        assert!(strategies::gate(text).is_err(), "{text}");
    }
    // A reviewer paid only by its own coder agreeing is credited nothing.
    let w = Weights::defaults();
    let mut evs = vec![];
    for i in 0..30u64 {
        let mut e = RewardEvent::new(
            "T",
            RewardKind::FindingAccepted,
            "reviewer",
            "2026-11-01T00:00:00Z",
            &format!("accepted#t{i}"),
        )
        .with_repo("acme/web", i)
        .with_cost(3.0)
        .zeroed("self_fix");
        e.run_id = format!("rev{i}");
        e.variant = "loud".into();
        evs.push(e);
    }
    let results = ledger::unit_results(&evs, &w, "2026-12-09T00:00:00Z");
    assert!(results.iter().all(|r| r.settlement.value <= 0.0));
}
