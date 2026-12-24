//! A person's Retry of a run that ended, through the real handler against
//! the AWS stand-in (`crate::fake_aws`).
//!
//! The rule: Retry of a run the run guard stopped takes up that run (the
//! new run gets `resume_from`, so its first step loads the earlier plan and
//! keeps its branch) whatever the guard's sentence says; a run that stopped
//! while it was still planning starts over; and a retried run is not
//! retried twice.
//!
//! The guard's sentence once ended "Its plan is kept: a comment on the
//! ticket or Retry goes on from it". The word "plan" in it was read as "the
//! plan failed", so every Retry of such a run planned again from nothing.
//! Runs left failed with that sentence are still on record: this replays
//! their Retry as it is pressed.

use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension,
};
use serde_json::{json, Value};

use crate::auth::jwt::{self, SignInProof};
use crate::fake_aws::{self, Fake};
use crate::middleware::auth::SESSION_TTL_SECS;
use crate::models::Claims;
use crate::AppState;

const TEAM: &str = "TEAM#acme";
const RUN: &str = "01HZX3M5Q8R2T4V6W7Y9A1B2C3";

/// The guard's old sentence, as a run stopped during an outage kept it.
const OLD_SENTENCE: &str = "CoderHelm stopped this run: 4 continuation(s) in a row finished no \
    further planned task (4 task(s) done at best), and no pull request was opened because no \
    branch held the work (CoderHelm's servers refused the request (HTTP 404) without saying why. \
    (broker_refused)). Its plan is kept: a comment on the ticket or Retry goes on from it.";

struct World {
    f: Fake,
    state: Arc<AppState>,
}

impl World {
    /// A team whose one run stopped in `pass`, as the guard's failed ending
    /// left its record.
    async fn with_run_stopped_in(pass: &str) -> World {
        let f = fake_aws::start().await;
        let state = fake_aws::state_all_tables(&f.url);
        f.store.put(
            "runs",
            &[
                ("team_id", json!(TEAM)),
                ("run_id", json!(RUN)),
                ("status", json!("failed")),
                ("ticket_id", json!("GH-41")),
                ("ticket_source", json!("github")),
                ("title", json!("Add the card block")),
                ("repo", json!("acme/site")),
                ("installation_id", json!(4242)),
                ("issue_number", json!(41)),
                ("branch", json!("coderhelm/gh-41-card-block")),
                ("pr_number", json!(52)),
                ("current_pass", json!(pass)),
                ("failed_pass", json!(pass)),
                ("error_message", json!(OLD_SENTENCE)),
                ("error_detail", json!(OLD_SENTENCE)),
                (
                    common::run_recovery::FIELD_ERROR_KIND,
                    json!(common::run_ending::GUARD_STOP),
                ),
                ("guard_open", json!(true)),
                ("loop_stop_reason", json!("converged_with_open_items")),
            ],
        );
        World { f, state }
    }

    fn claims(&self) -> Claims {
        let t = jwt::create_session_token(
            "USER#dana",
            TEAM,
            "dana-ortiz@acme.example",
            "member",
            Some("dana-ortiz"),
            &SignInProof::new(false, "password"),
            &self.state.secrets.jwt_secret,
            SESSION_TTL_SECS,
        )
        .unwrap();
        jwt::validate_token(&t, &self.state.secrets.jwt_secret).unwrap()
    }

    async fn retry(&self) -> Result<String, StatusCode> {
        self.retry_to(None).await
    }

    /// Retry with a person's choice of where it runs (`?where=`).
    async fn retry_to(&self, to: Option<&str>) -> Result<String, StatusCode> {
        super::api::retry_run(
            State(self.state.clone()),
            Extension(self.claims()),
            Path(RUN.to_string()),
            axum::extract::Query(super::api::RetryWhere {
                run_where: to.map(str::to_string),
            }),
        )
        .await
        .map(|r| r.0.status)
    }

    /// The one message the Retry queued, as the worker reads it.
    fn queued(&self) -> (Value, common::messages::TicketMessage) {
        let sent = self.f.store.sent();
        assert_eq!(sent.len(), 1, "{sent:?}");
        let raw: Value = serde_json::from_str(&sent[0]).unwrap();
        let ticket = match serde_json::from_str(&sent[0]).unwrap() {
            common::messages::WorkerMessage::Ticket(t) => t,
            other => panic!("not a ticket message: {other:?}"),
        };
        (raw, ticket)
    }

    async fn status(&self) -> String {
        self.state
            .dynamo
            .get_item()
            .table_name(&self.state.config.runs_table_name)
            .key("team_id", AttributeValue::S(TEAM.to_string()))
            .key("run_id", AttributeValue::S(RUN.to_string()))
            .send()
            .await
            .unwrap()
            .item()
            .and_then(|i| i.get("status"))
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    }
}

#[tokio::test]
async fn retry_of_a_run_the_guard_stopped_takes_up_its_plan_and_branch() {
    let w = World::with_run_stopped_in("review").await;
    assert_eq!(w.retry().await.as_deref(), Ok("retrying"));
    let (raw, ticket) = w.queued();
    assert_eq!(raw["type"], "ticket");
    // The new run is told which run it takes up: its first step loads that
    // run's plan and keeps its branch, and plans nothing again.
    assert_eq!(ticket.resume_from.as_deref(), Some(RUN));
    assert_eq!(ticket.ticket_id, "GH-41");
    assert_eq!(
        (ticket.repo_owner.as_str(), ticket.repo_name.as_str()),
        ("acme", "site")
    );
    assert_eq!(ticket.installation_id, 4242);
    assert_eq!(ticket.issue_number, 41);
    // It is a new run, never a step of the old one.
    assert!(ticket.continuation_run_id.is_none());
    assert_eq!(ticket.continuation, 0);
    // The old run is retried, and can't be retried twice.
    assert_eq!(w.status().await, "retried");
    assert_eq!(w.retry().await, Err(StatusCode::BAD_REQUEST));
    assert_eq!(w.f.store.sent().len(), 1, "a second run was queued");
}

#[tokio::test]
async fn retry_of_a_run_stopped_while_planning_starts_over() {
    let w = World::with_run_stopped_in("plan_review").await;
    assert_eq!(w.retry().await.as_deref(), Ok("retrying"));
    let (raw, ticket) = w.queued();
    // Nothing to take up: the new run plans, and the message says nothing
    // of the old run.
    assert_eq!(ticket.resume_from, None);
    assert!(raw.get("resume_from").is_none(), "{raw}");
    assert_eq!(w.status().await, "retried");
}

/// A Retry keeps the run's assignee (the assignee rule and "Where work
/// runs" read it), and carries the person's choice for this one retry.
#[tokio::test]
async fn retry_keeps_the_assignee_and_carries_a_choice_of_where() {
    let w = World::with_run_stopped_in("plan_review").await;
    w.f.store.put(
        "runs",
        &[
            ("team_id", json!(TEAM)),
            ("run_id", json!(RUN)),
            ("status", json!("failed")),
            ("ticket_id", json!("GH-41")),
            ("ticket_source", json!("github")),
            ("title", json!("Add the card block")),
            ("repo", json!("acme/site")),
            ("installation_id", json!(4242)),
            ("issue_number", json!(41)),
            ("current_pass", json!("plan_review")),
            ("assignee_id", json!("USER#dana")),
        ],
    );
    assert_eq!(w.retry_to(Some("cloud")).await.as_deref(), Ok("retrying"));
    let (_, ticket) = w.queued();
    assert_eq!(ticket.assignee_id.as_deref(), Some("USER#dana"));
    assert_eq!(ticket.route_override.as_deref(), Some("cloud"));
}

/// A machine nobody allowed team work on is refused, and nothing starts.
#[tokio::test]
async fn retry_to_a_machine_without_its_owners_consent_is_refused() {
    let w = World::with_run_stopped_in("plan_review").await;
    assert_eq!(
        w.retry_to(Some("machine:dev-nowhere")).await,
        Err(StatusCode::BAD_REQUEST)
    );
    assert!(w.f.store.sent().is_empty());
    assert_eq!(
        w.retry_to(Some("sideways")).await,
        Err(StatusCode::BAD_REQUEST)
    );
}

/// A run its person took over isn't retried beside them.
#[tokio::test]
async fn a_run_somebody_took_over_is_not_retried() {
    let w = World::with_run_stopped_in("implement").await;
    let mut run = w.f.store.rows("runs")[0].clone();
    run["status"] = json!("needs_input");
    run["local_state"] = json!("taken_over");
    let fields: Vec<(&str, Value)> = run
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.as_str(), v.clone()))
        .collect();
    w.f.store.put("runs", &fields);
    assert_eq!(w.retry().await, Err(StatusCode::CONFLICT));
    assert!(w.f.store.sent().is_empty());
    assert_eq!(w.status().await, "needs_input");
}
