//! zm. Two cheap attempts on a risky ticket are the shape of a runaway loop
//! if nothing bounds them: more runs on the same change, each with a fresh
//! budget, and a judge that grades work CoderHelm itself made. The model a
//! step runs on is the same kind of risk if a strategy could name one the
//! team never allowed.
//!
//! Guarantee: a second attempt starts only when the allocator's own settled
//! record shows two lighter attempts paying per dollar, never with no budget
//! to split, never past the earned budget or any cap, and never when an
//! admin turned it off. CI and a person's choice outrank the separate Claude
//! judge, which only breaks a tie CI cannot, and a tie after it goes to the
//! cheaper attempt. A strategy never runs a step on a model outside the
//! team's allowed set, and a team with one allowed model has no model
//! strategies.

use common::rewards::attempts::{self, Attempt, AttemptSettings, Ci, Decision, Why};
use common::rewards::earned::{Caps, Stats};
use common::rewards::event::{AGENT_CODER, AGENT_REVIEWER};
use common::rewards::models::{self, TeamModels};

fn record(n: usize, value: f64, cost: f64) -> Stats {
    let mut s = Stats::default();
    for i in 0..n {
        s.add(value + if i % 2 == 0 { 0.1 } else { -0.1 }, cost, false);
    }
    s
}

#[test]
fn a_second_attempt_needs_evidence_a_budget_and_an_admin_who_has_not_said_no() {
    let open = Caps {
        lifetime_left: Some(4_000_000),
        daily_left: Some(2_000_000),
        feature_ceiling: None,
    };
    let (light, strong) = (record(30, 1.0, 1.0), record(30, 1.0, 12.0));
    let on = AttemptSettings::default();
    assert!(matches!(
        attempts::decide(&on, "complex", &light, &strong, 900_000, &open),
        Decision::Two { .. }
    ));
    assert!(matches!(
        attempts::decide(&on, "complex", &Stats::default(), &strong, 900_000, &open),
        Decision::Single(_)
    ));
    assert!(matches!(
        attempts::decide(&on, "complex", &light, &strong, 0, &open),
        Decision::Single("no budget to split")
    ));
    assert!(matches!(
        attempts::decide(
            &AttemptSettings { off: true },
            "complex",
            &light,
            &strong,
            900_000,
            &open
        ),
        Decision::Single(_)
    ));
}

#[test]
fn two_attempts_together_never_pass_the_earned_budget_or_a_cap() {
    let tight = Caps {
        lifetime_left: Some(500_000),
        daily_left: Some(2_000_000),
        feature_ceiling: Some(400_000),
    };
    for earned in (0..=40).map(|i| i * 50_000u64) {
        if let Some(each) = attempts::split(earned, &tight) {
            assert!(each * 2 <= earned && each * 2 <= 400_000, "{earned}");
        }
    }
}

#[test]
fn the_judge_never_outranks_ci_or_a_person() {
    let a = |ci, person| Attempt {
        pr: 1,
        ci,
        cost_usd: 5.0,
        person_chose: person,
    };
    let b = |ci, person| Attempt {
        pr: 2,
        ci,
        cost_usd: 1.0,
        person_chose: person,
    };
    // The judge prefers the red one: CI wins.
    assert_eq!(
        attempts::choose(&a(Ci::Passed, false), &b(Ci::Failed, false), Some(1)),
        (0, Why::Ci)
    );
    assert_eq!(
        attempts::choose(&a(Ci::Passed, false), &b(Ci::Failed, true), Some(0)),
        (1, Why::Person)
    );
    // CI cannot tell them apart: the judge, then the cheaper.
    assert_eq!(
        attempts::choose(&a(Ci::Passed, false), &b(Ci::Passed, false), Some(0)),
        (0, Why::Judge)
    );
    assert_eq!(
        attempts::choose(&a(Ci::Passed, false), &b(Ci::Passed, false), None),
        (1, Why::Cheaper)
    );
}

#[test]
fn a_strategy_never_runs_a_model_the_team_did_not_allow() {
    let chose_heavy = TeamModels {
        primary: "claude-haiku-4-5".into(),
        heavy: "claude-opus-4-8".into(),
        heavy_chosen: true,
        review_strongest: false,
    };
    let allowed = models::allowed_models(AGENT_CODER, &chose_heavy);
    assert!(!models::guard(models::MEASURED_LIGHT_MODEL, &allowed));
    // No strategy runs a model at all now: the team's settings decide.
    for key in [models::LIGHTER, models::STRONGER] {
        assert_eq!(models::resolve(key, &allowed), None);
    }
    assert!(models::model_variants(AGENT_CODER, &allowed).is_empty());
    let strongest = TeamModels {
        review_strongest: true,
        ..Default::default()
    };
    let one = models::allowed_models(AGENT_REVIEWER, &strongest);
    assert!(models::model_variants(AGENT_REVIEWER, &one).is_empty());
}

#[test]
fn the_provider_checks_the_chosen_model_again_before_it_runs() {
    let p = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/agent/provider.rs"),
    )
    .unwrap();
    assert!(p.contains("fn implement_model_for"));
    assert!(p.contains("self.allows(m, false)"));
    assert!(p.contains("self.allows(m, true)"));
}
