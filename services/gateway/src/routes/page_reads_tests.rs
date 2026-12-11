//! The reads behind the pages people open: the ones that don't depend on
//! each other are made together, not one after another. The stand-in holds
//! every call for a moment and counts how many were waiting at once, so a
//! read put back in a line fails here.

use std::time::{Duration, Instant};

use axum::{extract::State, Extension};
use serde_json::{json, Value};

use crate::fake_aws;
use crate::models::Claims;

const HOLD_MS: u64 = 120;

fn claims(team: &str) -> Claims {
    Claims {
        sub: "USER#1".into(),
        team_id: team.into(),
        email: "a@example.com".into(),
        role: "admin".into(),
        github_login: None,
        aud: "coderhelm-dashboard".into(),
        exp: 0,
        iat: 0,
        support_view: None,
        custom: None,
        api_key: None,
        held: false,
        via_okta: false,
        okta_sub: None,
        entra: None,
    }
}

#[tokio::test]
async fn the_six_months_of_stats_are_read_together() {
    let f = fake_aws::start().await;
    let state = fake_aws::state_all_tables(&f.url);
    f.store.hold_calls(HOLD_MS);
    let at = Instant::now();
    let Ok(out) = super::api::get_stats_history(State(state), Extension(claims("TEAM#1"))).await
    else {
        panic!("stats history refused");
    };
    let took = at.elapsed();
    assert_eq!(out.0["months"].as_array().map(Vec::len), Some(6));
    assert_eq!(f.store.most_calls_at_once(), 6);
    assert!(
        took < Duration::from_millis(HOLD_MS * 3),
        "six reads in a line would take {}ms; this took {took:?}",
        HOLD_MS * 6
    );
}

#[tokio::test]
async fn the_overview_reads_what_it_needs_together() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    f.store.hold_calls(HOLD_MS);
    let at = Instant::now();
    let v: Value = common::pr_overview_read::read(
        &super::prs::tables(&state),
        "TEAM#1",
        None,
        None,
        1_800_000_000,
        None,
    )
    .await
    .expect("overview read");
    let took = at.elapsed();
    assert!(v.is_object());
    // Records, live work and gates; then history, backfill, default-branch
    // CI, settings, the stale clean-up's log and the alerts (two reads) at
    // once.
    assert!(
        f.store.most_calls_at_once() >= 6,
        "only {} reads were made at once",
        f.store.most_calls_at_once()
    );
    // About a dozen reads, in three steps at most.
    assert!(
        took < Duration::from_millis(HOLD_MS * 6),
        "the overview took {took:?}"
    );
}

#[tokio::test]
async fn the_pull_request_list_reads_records_live_work_and_gates_together() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    f.store.hold_calls(HOLD_MS);
    // Its own team: the list is kept in memory per team, and another test's
    // page read (or the background read it starts) must not answer for it.
    let _ = super::prs::read_all(&state, "TEAM#reads").await;
    assert!(
        f.store.most_calls_at_once() >= 3,
        "only {} reads were made at once",
        f.store.most_calls_at_once()
    );
}

#[tokio::test]
async fn a_runs_page_reads_its_records_and_the_jira_site_together() {
    let f = fake_aws::start().await;
    let state = fake_aws::state_all_tables(&f.url);
    f.store
        .put("settings", &[("pk", json!("TEAM#1")), ("sk", json!("x"))]);
    f.store.hold_calls(HOLD_MS);
    let run: super::run_search::Item = std::collections::HashMap::from([
        (
            "ticket_id".to_string(),
            aws_sdk_dynamodb::types::AttributeValue::S(format!(
                "{}1",
                common::security_fixes::TICKET_PREFIX
            )),
        ),
        (
            "ticket_source".to_string(),
            aws_sdk_dynamodb::types::AttributeValue::S("jira".into()),
        ),
    ]);
    let at = Instant::now();
    let _ = super::run_trigger::load_lookups(&state, "TEAM#1", [&run]).await;
    assert_eq!(f.store.most_calls_at_once(), 2);
    assert!(at.elapsed() < Duration::from_millis(HOLD_MS * 2 - 20));
}

/// The middleware reads the member's record and the team's rule together
/// (both still fresh on every request); the member's answer is taken first.
#[test]
fn the_session_checks_are_made_together_and_the_members_answer_comes_first() {
    let src = include_str!("../middleware/auth.rs");
    for call in ["false", "true"] {
        let join = format!("sign_in::check_session(&state, &claims, &proof, handler, {call}),");
        let join = if call == "true" {
            "sign_in::check_session(state, &claims, &proof, handler, true),".to_string()
        } else {
            join
        };
        let at = src.find(&join).expect("the rule check");
        let before = &src[..at];
        assert!(
            before
                .trim_end()
                .ends_with("check_member_session(&state, &claims),")
                || before
                    .trim_end()
                    .ends_with("check_member_session(state, &claims),"),
            "the member's record is read together with the rule"
        );
        assert!(before.contains("tokio::join!("));
    }
}
