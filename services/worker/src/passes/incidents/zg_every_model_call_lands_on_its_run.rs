//! zg. A run's record held only about two thirds of what its model calls
//! cost. The team's counters took every call, once, as it was made; the run
//! took a step's usage when the step wrote its end, so a step the time limit
//! cut off wrote nothing, a run that had ended refused a late write, and a
//! helper that was handed a throwaway usage (a judge, a comment reply, a
//! change wait) never reached the run at all.
//!
//! Guarantee: a call made for a run is added to that run's record by the
//! call's own write, in the same transaction that counts it for the team and
//! writes its once-only marker. The run is known to the message's allowance
//! (`run_ceiling::worked`, or `bind_run` once a fresh ticket's record is
//! written), so nothing a step does or forgets changes what the record holds.
//! The step's own write adds only what that write has not already got.

use std::sync::{Arc, Mutex};

use common::usage::{
    bind_run, run_attribution, with_run_allowance, CallUsage, MemoryStore, RunAllowance,
    UsageMeter, RUN_ATTRIBUTED_COST,
};

use crate::models::TokenUsage;

fn call(out: u64) -> CallUsage {
    CallUsage {
        uncached_input: 2_000,
        cache_read: 30_000,
        cache_write_5m: 4_000,
        cache_write_1h: 0,
        output: out,
    }
}

fn meter() -> (UsageMeter, Arc<MemoryStore>) {
    let store = Arc::new(MemoryStore::default());
    (
        UsageMeter::with_store("TEAM#acme", store.clone()).without_waits(),
        store,
    )
}

#[tokio::test]
async fn a_cut_off_step_an_ended_run_and_a_throwaway_usage_all_reach_the_record() {
    let (meter, store) = meter();
    store.open_run("run-a");
    let model = "claude-opus-5-5";

    // A step that made two calls and was cut off by the time limit: it never
    // reaches the place that writes its usage to the run.
    let cut_off = Mutex::new(TokenUsage::default());
    with_run_allowance(Arc::new(RunAllowance::new(50.0).for_run("run-a")), async {
        for out in [800, 900] {
            meter.record(model, &call(out)).await;
            cut_off.lock().unwrap().add_call(model, &call(out));
        }
        // ...and here the step is gone: no write of `cut_off.unrecorded()`.
    })
    .await;

    // A later message of the same run, after it ended: the helper has a usage
    // of its own that nothing ever writes.
    let throwaway = Mutex::new(TokenUsage::default());
    with_run_allowance(Arc::new(RunAllowance::new(50.0).for_run("run-a")), async {
        meter.record(model, &call(30)).await;
        throwaway.lock().unwrap().add_call(model, &call(30));
    })
    .await;

    let held = store.run("run-a").unwrap();
    let team: f64 = store
        .calls
        .lock()
        .unwrap()
        .iter()
        .map(|c| c.usage.cost_usd(&c.model))
        .sum();
    assert_eq!(held.calls, 3, "every call is on the record");
    assert!(
        (held.cost_usd - team).abs() < 1e-9,
        "the record holds what the team was counted: {} vs {team}",
        held.cost_usd
    );
    // What the steps would have written adds nothing a second time.
    assert_eq!(cut_off.lock().unwrap().unrecorded().cost_usd, 0.0);
    assert_eq!(throwaway.lock().unwrap().unrecorded().cost_usd, 0.0);
}

#[tokio::test]
async fn a_call_made_outside_any_run_is_still_for_the_step_to_write() {
    let model = "claude-sonnet-5-5";
    let mut usage = TokenUsage::default();
    usage.add_call(model, &call(10));
    assert!(usage.unrecorded().cost_usd > 0.0);
    // A run's calls inside an allowance are recorded; the usage that merges
    // them keeps that, and counts only the call made outside.
    let mut inner = TokenUsage::default();
    with_run_allowance(Arc::new(RunAllowance::new(50.0).for_run("run-b")), async {
        inner.add_call(model, &call(20));
    })
    .await;
    usage.merge(&inner);
    let left = usage.unrecorded();
    assert!((left.cost_usd - call(10).cost_usd(model)).abs() < 1e-9);
}

#[tokio::test]
async fn a_fresh_tickets_calls_wait_for_its_record_then_follow_it() {
    let (meter, store) = meter();
    store.open_run("run-c");
    with_run_allowance(Arc::new(RunAllowance::new(50.0)), async {
        meter.record("claude-opus-5-5", &call(5)).await;
        bind_run("run-c");
        meter.record("claude-opus-5-5", &call(6)).await;
    })
    .await;
    assert_eq!(store.run("run-c").unwrap().calls, 1);
}

#[test]
fn the_run_is_bound_where_a_message_starts_and_where_a_ticket_has_its_record() {
    let services = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let read = |p: &str| std::fs::read_to_string(services.join(p)).unwrap();
    let ceiling = read("worker/src/passes/run_ceiling.rs");
    assert!(ceiling.contains("allowance.for_run(r)"));
    let orchestrate = read("worker/src/passes/mod.rs");
    let bind = orchestrate
        .find("common::usage::bind_run(&run_id)")
        .expect("a ticket binds its run");
    let passes = orchestrate[bind..]
        .find("run_passes(state, &mut msg")
        .expect("the passes follow");
    assert!(passes > 0);
    let record = orchestrate
        .find("create_run_record(state, &msg, &run_id")
        .unwrap();
    assert!(
        record < bind,
        "the record is written before the run is bound"
    );
}

#[test]
fn the_daily_check_reads_the_same_counters_the_calls_write() {
    use aws_sdk_dynamodb::types::AttributeValue as V;
    let item = std::collections::HashMap::from([
        ("feature#run#cost_usd".to_string(), V::N("100".to_string())),
        (RUN_ATTRIBUTED_COST.to_string(), V::N("60".to_string())),
    ]);
    let a = run_attribution(Some(&item));
    assert!(a.drifted(0.05, 1.0), "40 of 100 on no record is said");
}
