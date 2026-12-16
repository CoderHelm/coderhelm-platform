//! zz. "Give the sprint to CoderHelm" (invented tickets ACME-412, ACME-415
//! and ACME-418, given by Dana). A person sets the order in Navigator and
//! gives every ticket at once; CoderHelm must run them one after the other,
//! never all at once, never stall behind a ticket that failed, and never
//! start one while the team is over its token limit.
//!
//! Guarantees:
//!
//! - one after the other is the order rule a person can write ("starts
//!   after ACME-412 merges"), held by the same hold as every rule: the
//!   next ticket starts when the one before it merges, and not before;
//! - a ticket whose run failed or was stopped doesn't hold the rest: the
//!   queue's rule on it goes and that ticket is flagged;
//! - a token limit or a person's pause holds the queue's tickets, and says
//!   so on the run page;
//! - the gives are For you's give (one run per ticket, `ticket_lock`), and
//!   nothing else starts a run: no second engine, no new message.

use common::course_state::{item_state, record_merge, Facts, FixedCompare, MemoryFacts};
use common::give_queue::{self, Gate, Live, Queue};
use common::order_rules::{
    add, blockers, draft_to_rule, Ctx, Draft, Gate as RuleGate, ItemState, MemoryRules, RuleStore,
    Source,
};

const A: &str = "TEAM#acme";
const T0: i64 = 1_790_000_000;

const GATEWAY: &str = include_str!("../../../../gateway/src/routes/give_queue.rs");
const ORDER_GATE: &str = include_str!("../order_gate.rs");
const WORKER: &str = include_str!("../give_queue.rs");

fn queue(keys: &[&str]) -> Queue {
    let t: Vec<(String, String)> = keys
        .iter()
        .map(|k| (k.to_string(), format!("Invented work for {k}")))
        .collect();
    Queue::new(
        "71",
        "Sprint 14",
        "ACME",
        1,
        "USER#dana",
        "Dana Ortiz",
        &t,
        T0,
    )
}

async fn held(store: &MemoryRules, facts: &MemoryFacts, subject: &str) -> Vec<String> {
    let rules = store.read(A).await.unwrap().rules;
    let cmp = FixedCompare::default();
    let mut states = std::collections::HashMap::new();
    for r in &rules {
        if let Some(o) = &r.object_key {
            states.insert(
                o.clone(),
                item_state(facts as &dyn Facts, &cmp, A, o, false).await,
            );
        }
    }
    let of = |k: &str| {
        states
            .get(k)
            .cloned()
            .unwrap_or_else(|| ItemState::unknown("not read"))
    };
    let ctx = Ctx {
        state_of: &of,
        sprint: None,
    };
    blockers(&rules, subject, RuleGate::Start, &ctx)
        .into_iter()
        .map(|b| b.text)
        .collect()
}

#[tokio::test]
async fn the_next_ticket_starts_when_the_one_before_merges_and_not_before() {
    let q = queue(&["ACME-412", "ACME-415", "ACME-418"]);
    let keys: Vec<String> = q.entries.iter().map(|e| e.key.clone()).collect();
    let store = MemoryRules::default();
    for (s, o) in give_queue::chain(&keys, q.parallel) {
        let d = Draft {
            subject_key: s,
            kind: Some(common::course_model::RuleKind::StartAfter),
            object_key: Some(o),
            ..Draft::default()
        };
        let r = draft_to_rule(&d, Source::Person, true, &q.rule_by(), T0).unwrap();
        add(&store, A, r, &[]).await.unwrap();
    }
    let facts = MemoryFacts::default();
    // The first starts at once; the others wait their turn.
    assert!(held(&store, &facts, "ACME-412").await.is_empty());
    assert_eq!(
        held(&store, &facts, "ACME-415").await,
        vec!["Waits on ACME-412 to merge".to_string()]
    );
    assert_eq!(
        held(&store, &facts, "ACME-418").await,
        vec!["Waits on ACME-415 to merge".to_string()]
    );
    // ACME-412 merges: only ACME-415 goes.
    record_merge(
        &facts,
        A,
        &["ACME-412".into()],
        "acme/web",
        51,
        "m51",
        T0 + 60,
    )
    .await
    .unwrap();
    assert!(held(&store, &facts, "ACME-415").await.is_empty());
    assert!(!held(&store, &facts, "ACME-418").await.is_empty());
    // The rules are the queue's, by name: a stop removes exactly them.
    let ours = store
        .read(A)
        .await
        .unwrap()
        .rules
        .iter()
        .filter(|r| r.created_by == "give-all:71")
        .count();
    assert_eq!(ours, 2);
}

#[test]
fn a_failed_ticket_never_holds_the_rest_and_a_limit_holds_them_with_words() {
    use crate::passes::give_queue::live_of_status;
    assert_eq!(
        give_queue::moves_on(&live_of_status(common::run_status::FAILED)),
        Some("Its run failed".into())
    );
    assert_eq!(give_queue::moves_on(&Live::Working), None);
    let mut q = queue(&["ACME-412", "ACME-415"]);
    give_queue::flag(&mut q, "ACME-412", "Its run failed", T0);
    let v = give_queue::view(&q, &|_| Live::Held);
    assert_eq!(v.words, "0 of 2 done, next ACME-415");
    let (g, _) = give_queue::gate(&mut q, Some("Monthly token limit exceeded"), Ok(()), T0);
    assert_eq!(
        g,
        Gate::Hold {
            line: "The queue for Sprint 14 is paused: Monthly token limit exceeded".into(),
            waits_for: "the queue to go on".into(),
        }
    );
}

#[test]
fn the_queue_rides_the_existing_hold_and_give() {
    // The worker reads the queue inside the one start hold.
    assert!(ORDER_GATE.contains("super::give_queue::gate("));
    assert!(WORKER.contains("order_rules::remove("));
    // The gateway writes order rules and gives the For you way.
    assert!(GATEWAY.contains("give_queue::chain("));
    assert!(GATEWAY.contains("super::foryou_give::give("));
    // No other way to start a run: no queue message, no run record.
    for start in ["send_to_queue", "WorkerMessage::Ticket", "put_item()"] {
        assert!(!GATEWAY.contains(start), "the give-all route uses {start}");
        assert!(!WORKER.contains(start), "the worker's queue uses {start}");
    }
}
