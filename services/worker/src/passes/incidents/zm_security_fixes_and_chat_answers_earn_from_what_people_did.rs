//! zm. Security fixes ran under the alert fix's strategies and were credited
//! to it, so what a security fix cost and whether it merged and stayed never
//! reached its own record. A plan chat answer had no outcome at all: nothing
//! said whether a person found it good or acted on it, so its strategies
//! could not compete.
//!
//! Guarantee: a security fix run is its own agent, picked through the same
//! allocator as the coder with its own record, budget and brief, and its
//! outcome is credited to the security fix agent and its strategy. A plan
//! chat answer earns only from a person's thumbs (the first rating of an
//! answer counts) or from the plan it made being accepted, under the
//! strategy the chat was answered under, once per answer and once per plan.

use common::rewards::chat;
use common::rewards::event::{AGENT_CHAT, AGENT_SECURITY_FIX};
use common::rewards::ledger;
use common::rewards::score::Weights;
use common::rewards::{RewardEvent, RewardKind};

fn src(name: &str) -> String {
    let p = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/passes");
    std::fs::read_to_string(p.join(name)).unwrap_or_default()
}

#[test]
fn a_security_fix_outcome_is_credited_to_the_security_fix_agent_and_its_strategy() {
    let at = "2026-12-01T10:00:00Z";
    let mut merged = RewardEvent::new(
        "T",
        RewardKind::PrMergedUnchanged,
        AGENT_SECURITY_FIX,
        at,
        "merged#1",
    )
    .with_repo("acme/api", 41)
    .with_cost(1.2);
    merged.run_id = "run-sec-1".into();
    merged.variant = "smallest_change".into();
    let mut stayed = RewardEvent::new(
        "T",
        RewardKind::PrStayed,
        AGENT_SECURITY_FIX,
        "2026-12-15T10:00:00Z",
        "stayed#1",
    )
    .with_repo("acme/api", 41)
    .with_cost(1.2);
    stayed.run_id = "run-sec-1".into();
    stayed.variant = "smallest_change".into();
    let results = ledger::unit_results(
        &[merged, stayed],
        &Weights::defaults(),
        "2026-12-16T00:00:00Z",
    );
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].agent, AGENT_SECURITY_FIX);
    assert_eq!(results[0].strategy, "smallest_change");
    assert_eq!(results[0].settlement.state, ledger::State::Settled);
    assert!(results[0].settlement.value > 1.0);
}

#[test]
fn the_ticket_pipeline_picks_the_agent_from_the_ticket_not_from_alerts_alone() {
    let m = src("mod.rs");
    assert!(
        m.contains("earned::agent_for_ticket(msg)"),
        "a security fix is its own agent"
    );
    let e = src("earned.rs");
    assert!(e.contains("AGENT_SECURITY_FIX"));
}

#[test]
fn a_chat_answer_earns_only_from_a_persons_thumbs_or_an_accepted_plan() {
    let up = chat::rating_event(
        "T",
        "c1",
        "m1",
        "source_first",
        true,
        "2026-12-09T10:00:00Z",
    )
    .unwrap();
    let again = chat::rating_event(
        "T",
        "c1",
        "m1",
        "source_first",
        false,
        "2026-12-09T10:09:00Z",
    )
    .unwrap();
    assert_eq!(up.dedup, again.dedup, "one rating counts per answer");
    let acted =
        chat::acted_on_event("T", "c1", "p1", "source_first", "2026-12-09T10:00:00Z").unwrap();
    let again =
        chat::acted_on_event("T", "c1", "p1", "source_first", "2026-12-09T12:00:00Z").unwrap();
    assert_eq!(acted.dedup, again.dedup, "one acted-on per plan");
    for e in [&up, &acted] {
        assert_eq!(e.agent, AGENT_CHAT);
        assert!(e.counts());
        assert!(e.source.starts_with("dashboard:"), "{}", e.source);
    }
}

#[test]
fn the_gateway_records_ratings_and_accepted_plans_from_the_chats_own_strategy() {
    let g = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../gateway/src/routes/plans.rs");
    let g = std::fs::read_to_string(g).unwrap_or_default();
    assert!(g.contains("pub async fn rate_chat_answer("));
    assert!(g.contains("chat::strategy_of("));
    assert!(g.contains("note_chat_plan_accepted("));
    let c = src("plan_chat.rs");
    assert!(
        c.contains("chat::note_strategy("),
        "the chat's strategy is noted once"
    );
}
