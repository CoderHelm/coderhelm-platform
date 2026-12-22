//! What a person has already seen, so nothing is sent about it.
//!
//! - Who has a run's page in front of them, and when they last did. The page
//!   says so as it refreshes (`GET /api/runs/{id}?watching=true`, only while
//!   its tab is in front of someone using it). [`super::send::tell`] sends
//!   nothing about what the person is looking at, and an email that waits is
//!   dropped once they opened the run. Settings table:
//!   `RUN_SEEN#<run>#<person>`.
//! - When the person last used CoderHelm: the bell says so while they use
//!   the dashboard (`GET /api/local-runs/inbox?active=true`), and so does
//!   each command they type (`coderhelm answer`, `say`, `move`). A machine's
//!   own polling doesn't. `PERSON_ACTIVE#<person>`.

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client;
use chrono::Utc;

const RUN_PREFIX: &str = "RUN_SEEN#";
const ACTIVE_PREFIX: &str = "PERSON_ACTIVE#";
/// The page is in front of the person when it said so this recently: it
/// says so every 15 seconds.
pub const FRESH_SECS: i64 = 25;
/// Kept as long as a waiting email or digest line may need it.
const KEEP_SECS: i64 = 4 * 86_400;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn run_sk(run_id: &str, person: &str) -> String {
    format!("{RUN_PREFIX}{run_id}#{person}")
}

async fn put_now(dynamo: &Client, table: &str, team: &str, sk: &str) -> Result<(), String> {
    let now = Utc::now().timestamp();
    dynamo
        .put_item()
        .table_name(table)
        .item("pk", s(team))
        .item("sk", s(sk))
        .item("seen_at", AttributeValue::N(now.to_string()))
        .item("ttl", AttributeValue::N((now + KEEP_SECS).to_string()))
        .send()
        .await
        .map(|_| ())
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string())
}

/// When it was last marked, in epoch seconds. Never, or a failed read, is
/// 0: a notice too many beats none.
async fn at(dynamo: &Client, table: &str, team: &str, sk: &str) -> i64 {
    dynamo
        .get_item()
        .table_name(table)
        .key("pk", s(team))
        .key("sk", s(sk))
        .consistent_read(true)
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|i| i.get("seen_at")?.as_n().ok()?.parse().ok())
        .unwrap_or(0)
}

/// The person has the run's page in front of them now.
pub async fn mark(
    dynamo: &Client,
    table: &str,
    team: &str,
    run_id: &str,
    person: &str,
) -> Result<(), String> {
    put_now(dynamo, table, team, &run_sk(run_id, person)).await
}

/// Whether the person is looking at the run.
pub async fn looking(dynamo: &Client, table: &str, team: &str, run_id: &str, person: &str) -> bool {
    Utc::now().timestamp() - run_seen_at(dynamo, table, team, run_id, person).await <= FRESH_SECS
}

/// When the person last had the run's page in front of them.
pub async fn run_seen_at(
    dynamo: &Client,
    table: &str,
    team: &str,
    run_id: &str,
    person: &str,
) -> i64 {
    at(dynamo, table, team, &run_sk(run_id, person)).await
}

/// The person uses CoderHelm now.
pub async fn mark_active(
    dynamo: &Client,
    table: &str,
    team: &str,
    person: &str,
) -> Result<(), String> {
    put_now(dynamo, table, team, &format!("{ACTIVE_PREFIX}{person}")).await
}

/// When the person last used CoderHelm, in the dashboard or the terminal.
pub async fn active_at(dynamo: &Client, table: &str, team: &str, person: &str) -> i64 {
    at(dynamo, table, team, &format!("{ACTIVE_PREFIX}{person}")).await
}
