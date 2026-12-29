//! zf. A fix round on an open pull request did its work, and the write that
//! ended the run was refused by the database before it looked at the run:
//! "Value provided in ExpressionAttributeNames unused in expressions: keys:
//! {#plan_owed}".
//!
//! Every done or waiting ending is written under a condition that holds it
//! while the run's plan still owes a repository (the plan gate), which the
//! status write adds with its name and value. The resumed round's ending
//! set its own condition (never over a run a person ended) after the status
//! write: the gate's condition was replaced, its name and value stayed, and
//! DynamoDB refuses a request that gives a name no expression uses. The
//! round's tokens rode on the same write and were lost with it, the worker
//! logged "Resume failed", and the run page said the last fix round didn't
//! finish because it "hit an error".
//!
//! Guarantees: the status write comes last of a request's expressions and
//! joins the plan gate to the condition the caller set, so the ending is
//! held to both halves; what it returns takes values and is sent, with no
//! way to set a condition, a name or an expression after it, and nothing
//! else makes one; every status update in every service is held to
//! DynamoDB's own rule (every name and value given is used, every one used
//! is given); a round's tokens are written before its ending, so a refused
//! ending never loses them; and a refused ending says which half refused
//! it.

use super::fixture::fn_src;
use crate::models::UsageDelta;
use crate::passes::resume::{self, EndRefused};
use common::handback::{HandBack, HumanOnly};
use common::run_ending::{self, DONE_GATE, PLAN_GATE};
use common::run_status as st;

const TEAM: &str = "TEAM#acme";
const RUN: &str = "01HZX3M5Q8R2T4V6W7Y9A1B2C4";
const PR_URL: &str = "https://github.com/acme/site/pull/52";
const BRANCH: &str = "coderhelm/gh-41-card-block";

/// A DynamoDB client that sends nothing: the request is only built.
fn offline() -> aws_sdk_dynamodb::Client {
    let conf = aws_sdk_dynamodb::Config::builder()
        .behavior_version(aws_sdk_dynamodb::config::BehaviorVersion::latest())
        .region(aws_sdk_dynamodb::config::Region::new("us-east-1"))
        .build();
    aws_sdk_dynamodb::Client::from_conf(conf)
}

/// What the round's model calls used.
fn round_usage() -> UsageDelta {
    UsageDelta {
        input_tokens: 1_200,
        output_tokens: 300,
        cache_read_tokens: 40_000,
        cache_write_tokens: 2_000,
        cost_usd: 0.05,
    }
}

/// The request `end_run` builds for a review fix round that finished on
/// pull request 52, as DynamoDB reads it.
#[test]
fn the_ending_of_a_finished_fix_round_is_a_request_dynamo_takes() {
    let update = resume::ending_update(
        &offline(),
        "runs",
        (TEAM, RUN),
        st::COMPLETED,
        None,
        (PR_URL, 52, BRANCH),
        &round_usage(),
        140,
        "2030-03-04T10:20:00Z",
    );
    // DynamoDB's own rule: nothing given goes unused, nothing used is
    // missing. The old request failed here, on `#plan_owed`.
    assert_eq!(run_ending::placeholders(update.request()), Ok(()));
    // The condition holds both halves: never over a run a person ended,
    // and never while the plan still owes a repository.
    let cond = update
        .request()
        .get_condition_expression()
        .clone()
        .unwrap_or_default();
    assert_eq!(cond, format!("({}) AND {DONE_GATE}", st::not_ended("#s")));
    let names = update
        .request()
        .get_expression_attribute_names()
        .clone()
        .unwrap_or_default();
    assert_eq!(
        names.get("#plan_owed").map(String::as_str),
        Some(common::plan_repos::OWED_FIELD)
    );
    let values = update
        .request()
        .get_expression_attribute_values()
        .clone()
        .unwrap_or_default();
    let text = |k: &str| values.get(k).and_then(|v| v.as_s().ok()).cloned();
    let number = |k: &str| values.get(k).and_then(|v| v.as_n().ok()).cloned();
    // It ends the run completed on its pull request, with its ending kept.
    assert_eq!(text(":s").as_deref(), Some(st::COMPLETED));
    let done = run_ending::delivered(st::COMPLETED, 52, PR_URL);
    let key = text(":sri"); // The gate's own key (`run_ending::gate`).
    assert_eq!(key.as_deref(), Some(run_ending::gate(RUN, &done).sri()));
    assert_eq!(text(":pr").as_deref(), Some(PR_URL));
    assert_eq!(number(":pn").as_deref(), Some("52"));
    assert!(values.contains_key(":run_ending"));
    let expr = update
        .request()
        .get_update_expression()
        .clone()
        .unwrap_or_default();
    assert!(expr.starts_with("SET #run_ending = :run_ending, #s = :s, status_run_id = :sri, "));
    // What is left of the round's tokens rides along, added to the record.
    assert_eq!(number(":ti").as_deref(), Some("1200"));
    assert_eq!(number(":to").as_deref(), Some("300"));
    assert!(expr.contains("tokens_in = if_not_exists(tokens_in, :uzero) + :ti"));
}

/// The same write when the run ends waiting on a person (its pull request's
/// review): the wait's own value is given and used, and both halves hold.
#[test]
fn the_ending_that_waits_on_a_person_holds_both_halves_too() {
    // A wait on a person is only written with the stop judge's decision.
    let judged = crate::passes::stop_judge::test_hold(crate::passes::stop_judge::Kind::Stop);
    let hand_back = HandBack::of(HumanOnly::Approval);
    let wait = crate::passes::stop_pr::review_wait(52, PR_URL, "the branch rule asks for a person");
    let update = resume::ending_update(
        &offline(),
        "runs",
        (TEAM, RUN),
        st::NEEDS_INPUT,
        Some((&judged, &hand_back, &wait)),
        (PR_URL, 52, BRANCH),
        &UsageDelta::default(),
        20,
        "2030-03-04T10:20:00Z",
    );
    assert_eq!(run_ending::placeholders(update.request()), Ok(()));
    let cond = update
        .request()
        .get_condition_expression()
        .clone()
        .unwrap_or_default();
    assert_eq!(cond, format!("({}) AND {PLAN_GATE}", st::not_ended("#s")));
    let values = update
        .request()
        .get_expression_attribute_values()
        .clone()
        .unwrap_or_default();
    assert!(values.contains_key(":wo"));
    assert_eq!(
        values
            .get(":s")
            .and_then(|v| v.as_s().ok())
            .map(String::as_str),
        Some(st::NEEDS_INPUT)
    );
}

/// The old order, on the same request: the caller's condition set after
/// the status write replaces the gate, and DynamoDB refuses it in the
/// words the worker logged.
#[test]
fn the_old_order_is_the_request_dynamo_refused() {
    use common::run_status::EndedValues;
    let update = resume::ending_update(
        &offline(),
        "runs",
        (TEAM, RUN),
        st::COMPLETED,
        None,
        (PR_URL, 52, BRANCH),
        &round_usage(),
        140,
        "2030-03-04T10:20:00Z",
    );
    let old = update
        .request()
        .clone()
        .condition_expression(st::not_ended("#s"))
        .ended_values();
    assert_eq!(
        run_ending::placeholders(&old),
        Err(
            "Value provided in ExpressionAttributeNames unused in expressions: keys: {#plan_owed}"
                .to_string()
        )
    );
    // A status update takes values and is sent; it has no way to set a
    // condition, a name or an expression, so the old order can't be written
    // again. Only the status write makes one: no builder converts into it.
    let gate = include_str!("../../../../common/src/run_ending.rs");
    let wrapper = &gate[gate.find("impl StatusUpdate {").expect("the status update")..];
    let wrapper = &wrapper[..wrapper.find("\n}\n").unwrap()];
    assert!(wrapper.contains("pub async fn send("));
    assert!(wrapper.contains("pub fn expression_attribute_values("));
    for setter in [
        "condition_expression",
        "update_expression",
        "expression_attribute_names",
    ] {
        assert!(!wrapper.contains(setter), "{setter}");
    }
    assert!(!gate.contains("for StatusUpdate {\n    fn from("));
    assert_eq!(gate.matches("StatusUpdate(match").count(), 1);
    // (Literals split: the gate's own guards read every source for them.)
    assert!(gate.contains(concat!(
        "fn run_",
        "status(self, status_value: &str, w: &Write) -> StatusUpdate;"
    )));
    let wait = include_str!("../../../../common/src/run_wait.rs");
    assert!(wait.contains(") -> crate::run_ending::StatusUpdate;"));
    // Every caller of both, in every service, is read from its source and
    // held to the same rule (`common::run_ending`'s own test).
    assert!(
        gate.contains("fn every_status_update_gives_what_its_expressions_use_and_nothing_else()")
    );
}

/// A refused ending says which half refused it, and loses nothing.
#[test]
fn a_refused_ending_says_why_and_keeps_the_rounds_tokens() {
    assert_eq!(
        resume::end_refused(st::CANCELLED, 0),
        EndRefused::EndedByPerson
    );
    assert_eq!(
        resume::end_refused(st::CLOSED, 2),
        EndRefused::EndedByPerson
    );
    assert_eq!(resume::end_refused(st::RUNNING, 1), EndRefused::PlanOwes);
    assert_eq!(resume::end_refused(st::AWAITING_CI, 0), EndRefused::Unknown);

    let src = include_str!("../resume.rs");
    let end = fn_src(src, "\nasync fn end_run(");
    // The tokens first, in their own write; then the ending.
    let tokens = end
        .find("record_usage(state, &msg.team_id, run_id, usage).await;")
        .expect("the tokens' own write");
    let ending = end.find("ending_update(").expect("the ending");
    assert!(tokens < ending);
    // A refusal by the condition is read from the record, never guessed.
    let refused = end
        .find("Err(e) if common::run_fail::is_condition_failed(&e) => {")
        .expect("the refused arm");
    assert!(end[refused..].contains("end_refused(&now_status, owed)"));
    assert!(!end.contains("Run is cancelled"));
    // The request is built with the caller's condition before the status
    // write, in the one place.
    let build = fn_src(src, "\npub(crate) fn ending_update(");
    let cond = build
        .find(".condition_expression(common::run_status::not_ended(\"#s\"))")
        .expect("the caller's condition");
    let status = build
        .find(concat!("update.run_", "status("))
        .expect("the status write");
    let waits = build
        .find(concat!("update.needs_", "input(run_id, w, hb)"))
        .expect("the wait's status write");
    assert!(cond < status && cond < waits);
    let conditions = build.matches(concat!(".condition_", "expression(")).count();
    assert_eq!(conditions, 1);
    // The tokens' own write is one DynamoDB takes too.
    let usage = fn_src(src, "\npub(crate) async fn record_usage(");
    assert!(usage.contains(".condition_expression(\"attribute_exists(run_id)\")"));
    assert!(usage.contains("Ok(_) => usage.mark_recorded(&delta),"));
}
