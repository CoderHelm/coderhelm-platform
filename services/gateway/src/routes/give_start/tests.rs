//! Giving a ticket to start after another one: the order rule and the give
//! are one action, over the real store's contract.

use std::sync::Mutex;

use super::*;
use common::course_state::{FixedCompare, MemoryFacts, MergedPr};
use common::order_rules::MemoryRules;

const TEAM: &str = "TEAM#acme";
const NOW: i64 = 1_790_000_000;

#[derive(Default)]
struct World {
    rules: MemoryRules,
    facts: MemoryFacts,
    cmp: FixedCompare,
}

impl World {
    fn order(&self) -> Order<'_> {
        Order {
            store: &self.rules,
            facts: &self.facts,
            cmp: &self.cmp,
            team: TEAM,
            now: NOW,
        }
    }

    async fn rule(&self, subject: &str, object: &str) -> Rule {
        let r = rule(subject, object, None);
        order_rules::add(&self.rules, TEAM, r, &[]).await.unwrap()
    }

    fn merged(&self, key: &str) {
        self.facts.merged.lock().unwrap().push((
            TEAM.into(),
            MergedPr {
                key: key.into(),
                repo: "acme/api".into(),
                number: 41,
                merge_sha: "m41".into(),
                merged_at: NOW - 60,
            },
        ));
    }

    /// The stored rules, as their words.
    fn said(&self) -> Vec<String> {
        let mut v: Vec<String> = self.rules.all(TEAM).iter().map(Rule::text).collect();
        v.sort();
        v
    }
}

fn rule(subject: &str, object: &str, condition: Option<Condition>) -> Rule {
    let after = StartAfter {
        ticket: object.into(),
        condition,
    };
    match start_of(subject, Some(&after), false, "dana", NOW) {
        Ok(Start::After(r)) => *r,
        other => panic!("{other:?}"),
    }
}

fn after(object: &str, condition: Option<Condition>) -> Start {
    Start::After(Box::new(rule("ACME-12", object, condition)))
}

/// Gives ACME-12, with Jira answering `jira`; what the give was told.
async fn give(
    w: &World,
    start: &Start,
    jira: Result<(), &str>,
) -> (Result<Changed, Refusal>, Vec<String>) {
    let told: Mutex<Vec<String>> = Mutex::default();
    let out = give_with(&w.order(), "ACME-12", start, |waits| {
        told.lock().unwrap().push(waits);
        let jira = jira.map_err(|e| refuse(StatusCode::CONFLICT, e));
        async move { jira }
    })
    .await;
    (out, told.into_inner().unwrap())
}

#[tokio::test]
async fn given_after_another_ticket_saves_the_rule_and_waits() {
    let w = World::default();
    let (out, told) = give(&w, &after("ACME-9", None), Ok(())).await;
    let got = out.unwrap();
    assert_eq!(w.said(), vec!["ACME-12 starts after ACME-9 merges"]);
    assert_eq!(
        told,
        vec!["ACME-9 to merge"],
        "the give says what it waits for"
    );
    assert_eq!(
        given_message("ACME-12", &got, false),
        "CoderHelm has ACME-12. It waits for ACME-9 to merge, then starts by itself."
    );
    assert!(given_message("ACME-12", &got, true).contains("asks for your OK before it codes"));
    assert_eq!(waits_json(&got.waits)[0]["ticket"], "ACME-9");
    assert_eq!(waits_json(&got.waits)[0]["unknown"], Value::Null);
}

#[tokio::test]
async fn an_order_that_closes_a_loop_is_refused_and_starts_nothing() {
    let w = World::default();
    w.rule("ACME-9", "ACME-12").await;
    let (out, told) = give(&w, &after("ACME-9", None), Ok(())).await;
    let (code, Json(v)) = out.unwrap_err();
    assert_eq!(code, StatusCode::BAD_REQUEST);
    assert!(
        v["error"].as_str().unwrap().contains("can never be met"),
        "{v}"
    );
    assert!(told.is_empty(), "the ticket was not given");
    assert_eq!(w.said(), vec!["ACME-9 starts after ACME-12 merges"]);
}

#[tokio::test]
async fn a_give_that_fails_leaves_the_order_as_it_was() {
    let w = World::default();
    w.rule("ACME-12", "ACME-7").await;
    let (out, told) = give(&w, &after("ACME-9", None), Err("Jira didn't take it.")).await;
    let (code, Json(v)) = out.unwrap_err();
    assert_eq!(code, StatusCode::CONFLICT);
    assert_eq!(v["error"], "Jira didn't take it.");
    assert_eq!(told.len(), 1);
    assert_eq!(w.said(), vec!["ACME-12 starts after ACME-7 merges"]);
}

#[tokio::test]
async fn waiting_for_something_that_already_happened_just_starts() {
    let w = World::default();
    w.merged("ACME-9");
    let (out, told) = give(&w, &after("ACME-9", None), Ok(())).await;
    let got = out.unwrap();
    assert!(w.said().is_empty(), "no rule is kept for it");
    assert_eq!(told, vec![""]);
    assert_eq!(
        given_message("ACME-12", &got, false),
        "ACME-9 has merged already, so CoderHelm starts ACME-12 now. You stay the owner."
    );
}

#[tokio::test]
async fn a_deploy_nobody_reported_is_waited_for_and_said() {
    let w = World::default();
    w.merged("ACME-9");
    let (out, _) = give(&w, &after("ACME-9", Some(Condition::OnStaging)), Ok(())).await;
    let got = out.unwrap();
    assert_eq!(w.said(), vec!["ACME-12 starts after ACME-9 is on staging"]);
    let said = given_message("ACME-12", &got, false);
    assert!(
        said.contains("It waits for ACME-9 to reach staging"),
        "{said}"
    );
    assert!(
        said.contains("It can't be told yet: deploy state unknown for acme/api"),
        "{said}"
    );
}

#[tokio::test]
async fn a_give_that_says_nothing_of_the_start_keeps_the_order() {
    let w = World::default();
    w.rule("ACME-12", "ACME-9").await;
    let (out, told) = give(&w, &Start::Keep, Ok(())).await;
    assert_eq!(
        told,
        vec!["ACME-9 to merge"],
        "an older page's give waits, and says so"
    );
    assert_eq!(out.unwrap().change, StartChange::default());
    assert_eq!(w.said().len(), 1);
}

#[tokio::test]
async fn start_now_removes_what_holds_the_ticket_and_nothing_else() {
    let w = World::default();
    w.rule("ACME-12", "ACME-9").await;
    w.rule("ACME-20", "ACME-9").await;
    let got = w.order().change("ACME-12", &Start::Now).await.unwrap();
    assert!(got.waits.is_empty());
    assert_eq!(w.said(), vec!["ACME-20 starts after ACME-9 merges"]);
    // The worker's gate asks the same question of the same store: it opens.
    assert!(w.order().waits("ACME-12").await.unwrap().is_empty());
    assert_eq!(
        change_message("ACME-12", &got, true),
        "CoderHelm starts ACME-12 now."
    );
    assert_eq!(
        change_message("ACME-12", &got, false),
        "CoderHelm starts ACME-12 within 15 minutes."
    );
}

#[tokio::test]
async fn changing_what_it_waits_for_replaces_the_rule_and_is_judged_at_once() {
    let w = World::default();
    w.rule("ACME-12", "ACME-9").await;
    let got = w
        .order()
        .change("ACME-12", &after("ACME-7", None))
        .await
        .unwrap();
    assert_eq!(w.said(), vec!["ACME-12 starts after ACME-7 merges"]);
    assert_eq!(waits_words(&got.waits), "ACME-7 to merge");
    // Changed to a ticket that merged: nothing holds it any more.
    w.merged("ACME-5");
    let got = w
        .order()
        .change("ACME-12", &after("ACME-5", None))
        .await
        .unwrap();
    assert!(got.waits.is_empty());
    assert!(w.said().is_empty());
    assert_eq!(
        change_message("ACME-12", &got, true),
        "ACME-5 has merged already, so CoderHelm starts ACME-12 now."
    );
}

#[test]
fn both_now_and_after_is_refused_and_so_is_the_ticket_itself() {
    let a = StartAfter {
        ticket: "ACME-9".into(),
        condition: None,
    };
    assert!(start_of("ACME-12", Some(&a), true, "dana", NOW).is_err());
    let own = StartAfter {
        ticket: "acme-12".into(),
        condition: None,
    };
    let (_, Json(v)) = start_of("ACME-12", Some(&own), false, "dana", NOW).unwrap_err();
    assert_eq!(v["error"], "ACME-12 can't be ordered against itself.");
}

#[test]
fn only_a_run_the_order_holds_can_be_started_or_changed() {
    let by_rule = r#"{"ticket":"ACME-9","rule_id":"r1"}"#;
    let by_plan = r#"{"ticket":"ACME-9"}"#;
    let held = place("run1", "awaiting_change", by_rule);
    assert_eq!(
        held,
        Where::Held {
            run_id: "run1".into()
        }
    );
    assert!(too_late("ACME-12", &held).is_none());
    let needs = too_late("ACME-12", &place("run1", "awaiting_change", by_plan)).unwrap();
    assert!(needs.contains("It waits for ACME-9 to merge"), "{needs}");
    for s in ["running", "queued", "needs_input", "awaiting_ci"] {
        let why = too_late("ACME-12", &place("run1", s, "")).unwrap();
        assert!(why.contains("has already started ACME-12"), "{why}");
    }
    for s in ["completed", "failed", "closed", "cancelled"] {
        assert_eq!(place("run1", s, ""), Where::NotStarted);
    }
}

#[test]
fn a_give_still_on_its_way_is_not_cancelled_under_it() {
    let g = common::foryou::Given {
        given_at: NOW,
        ..Default::default()
    };
    assert!(just_given(&g, NOW + 10));
    assert!(!just_given(&g, NOW + STARTING_SECS));
}
