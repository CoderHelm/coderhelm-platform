//! What the terminal asks of runs (`steer`), against the AWS stand-in.
//! Invented data only.

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use serde_json::{json, Value};

use super::steer::{self, Which};
use super::tests::{bearer, enrol, read, setup, PRIYA, TEAM};
use crate::fake_aws;

type AppState = std::sync::Arc<crate::AppState>;

async fn found(state: &AppState, tok: &str, q: &str) -> Vec<Value> {
    let which = Which {
        q: (!q.is_empty()).then(|| q.to_string()),
    };
    let (s, v) =
        read(steer::team_runs(State(state.clone()), bearer(tok), Query(which)).await).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    v["runs"].as_array().unwrap().clone()
}

fn put_run(f: &fake_aws::Fake, id: &str, status: &str, more: &[(&str, Value)]) {
    let mut item = vec![
        ("team_id", json!(TEAM)),
        ("run_id", json!(id)),
        ("repo_owner", json!("larkspur")),
        ("repo_name", json!("checkout")),
        ("ticket_id", json!("SHOP-1")),
        ("title", json!("Show the order total")),
        ("status", json!(status)),
    ];
    item.extend(more.iter().cloned());
    f.store.put("runs", &item);
}

/// `coderhelm retry` is the page's Retry: the same checks, and the old run
/// becomes the one tried again, once.
#[tokio::test]
async fn an_ended_run_is_tried_again_from_the_terminal_once() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let set = |status: &str| {
        put_run(
            &f,
            "RUNS9",
            status,
            &[
                ("repo", json!("larkspur/checkout")),
                ("ticket_source", json!("jira")),
                ("installation_id", json!(7)),
                ("assignee_id", json!(PRIYA)),
            ],
        )
    };
    set("running");
    f.store.put(
        "main",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("META")),
            ("github_install_id", json!(7)),
        ],
    );
    let retry = |place: &'static str| {
        let (state, tok) = (state.clone(), tok.clone());
        async move {
            read(
                steer::retry(
                    State(state),
                    bearer(&tok),
                    Path("RUNS9".into()),
                    Json(runner_api::steer::RetryPost {
                        place: place.into(),
                    }),
                )
                .await,
            )
            .await
        }
    };
    let table = &state.config.settings_table_name;
    let active = || common::local_runs::seen::active_at(&state.dynamo, table, TEAM, PRIYA);
    assert_eq!(active().await, 0);
    let (s, v) = retry("").await;
    assert_eq!(s, StatusCode::CONFLICT, "still working: {v}");
    // A person at the terminal needs no email about what waits.
    assert!(active().await > 0);
    let (s, _) = retry("the moon").await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    set("failed");
    let (s, v) = retry("").await;
    assert_eq!(
        (s, &v["status"]),
        (StatusCode::OK, &json!("retrying")),
        "{v}"
    );
    assert_eq!(found(&state, &tok, "SHOP-1").await[0]["status"], "retried");
    assert_eq!(retry("").await.0, StatusCode::CONFLICT);
}

/// A failed ticket older than the newest twenty is found by its key.
#[tokio::test]
async fn an_older_run_is_found_by_its_ticket() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    put_run(&f, "RUN000", "failed", &[("ticket_id", json!("SHOP-77"))]);
    for n in 100..130 {
        put_run(&f, &format!("RUN{n}"), "completed", &[]);
    }
    let has = |rows: &[Value]| rows.iter().any(|r| r["run_id"] == "RUN000");
    assert!(!has(&found(&state, &tok, "").await));
    assert!(has(&found(&state, &tok, "SHOP-77").await));
}
