//! Every cloud data tool on a local run's token, against the AWS stand-in:
//! each is offered only when the team connected it and turned its switch
//! on, runs in CoderHelm (the laptop sends the call, never a key), leaves
//! an audit line and a lookup kept with the run, is refused cleanly once
//! the switch is off or the person may not use it, and no key, sealed or
//! opened, is in anything the run gets back.
//!
//! No call here reaches a real service: each source and account is set up
//! so the server stops before the network (an AWS role without its private
//! ID, a key that doesn't open), which is the server's own path for a
//! lookup that can't run. Invented data only.

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use common::live::aws::AwsTarget;
use common::live::connectors::{ConnKind, Connector};
use common::live::store::{Kind, Source};
use runner_api::data::{CONNECTOR_TOOLS, INFRA_TOOLS, TEAM_DATA_TOOLS};
use runner_api::run::ClaimRequest;
use serde_json::{json, Value};

use super::tests::{bearer, beat, enrol, member, poll, read, seed_run, setup, PRIYA, TEAM};
use super::{runner, token};
use crate::fake_aws;
use crate::mcp_server::McpApi;
use crate::AppState;

/// A sealed key no reader may see: it must never be in an answer.
const SEALED: &str = "sealed-key-ochre-5519-never-shown";
const ACCOUNT: &str = "210987654321";

fn target(engine: &str) -> AwsTarget {
    AwsTarget {
        role_arn: format!("arn:aws:iam::{ACCOUNT}:role/CoderHelmLogReader"),
        // No private ID: the server stops before it asks AWS for a session.
        external_id: String::new(),
        region: "us-east-1".into(),
        engine: engine.into(),
        ..Default::default()
    }
}

fn source(id: &str, kind: Kind) -> Source {
    Source {
        id: id.into(),
        kind,
        name: format!("Larkspur {id}"),
        url: "https://api.larkspur.example/graphql".into(),
        auth: common::live::api::AuthStyle::parse(""),
        key_sealed: SEALED.into(),
        key_hint: String::new(),
        enabled: true,
        setup_complete: true,
        status: "ready".into(),
        status_message: String::new(),
        has_mutations: false,
        kinds: None,
        schema_available: false,
        samples: Vec::new(),
        hidden_fields: vec!["email".into()],
        repos: Vec::new(),
        last_checked_at: String::new(),
        created_at: String::new(),
        created_by: String::new(),
        aws: matches!(kind, Kind::Database | Kind::Logs).then(|| target("postgres")),
        header_name: String::new(),
        fixed_headers: Vec::new(),
        paths: vec!["/v1".into()],
        user: String::new(),
        indexes: Vec::new(),
        instructions: String::new(),
        network: String::new(),
    }
}

/// The team's sources (one of each kind), New Relic, Confluence, a metrics
/// and an Airflow connection, and one AWS account.
async fn connect_everything(f: &fake_aws::Fake, state: &Arc<AppState>) {
    let settings = state.config.settings_table_name.clone();
    for (id, kind) in [
        ("orders_db", Kind::Database),
        ("app_logs", Kind::Logs),
        ("billing_api", Kind::Rest),
        ("catalog_graph", Kind::Api),
        ("search_cluster", Kind::Search),
    ] {
        common::live::store::put_source(&state.dynamo, &settings, TEAM, &source(id, kind))
            .await
            .unwrap();
    }
    for kind in [ConnKind::NewRelic, ConnKind::Confluence] {
        let c = Connector {
            enabled: true,
            status: "ready".into(),
            key_sealed: SEALED.into(),
            region: "us".into(),
            site: "https://larkspur.atlassian.net".into(),
            ..Connector::new(kind)
        };
        common::live::connectors::put(&state.dynamo, &settings, TEAM, &c)
            .await
            .unwrap();
    }
    for kind in [ConnKind::Metrics, ConnKind::Airflow] {
        let c = Connector {
            enabled: true,
            status: "ready".into(),
            aws: Some(target("")),
            region: "us-east-1".into(),
            environments: vec!["larkspur-prod".into()],
            ..Connector::new(kind)
        };
        common::live::connectors::put(&state.dynamo, &settings, TEAM, &c)
            .await
            .unwrap();
    }
    f.store.put(
        &state.config.aws_insights_table_name,
        &[
            ("pk", json!(TEAM)),
            (
                "sk",
                json!(format!("{}{ACCOUNT}", common::live::aws_account::PREFIX)),
            ),
            ("account_id", json!(ACCOUNT)),
            (
                "role_arn",
                json!(format!("arn:aws:iam::{ACCOUNT}:role/CoderHelmLogReader")),
            ),
            ("external_id", json!("")),
            ("region", json!("us-east-1")),
            ("status", json!("active")),
        ],
    );
}

/// The team's data block: data sources and infra tools on or off.
async fn switches(state: &Arc<AppState>, sources: bool, infra: bool) {
    let store = crate::routes::agent_policy::store(state);
    let mut p = store.load(TEAM).await.unwrap();
    let before = p.version;
    p.local_runs.data.team_sources = sources;
    p.local_runs.data.infra_tools = infra;
    p.version = before + 1;
    store.save(TEAM, &p, before).await.unwrap();
}

async fn claimed(state: &Arc<AppState>, f: &fake_aws::Fake) -> token::RunClaims {
    let (tok, _, _) = enrol(state, "Priya's MacBook").await;
    seed_run(f, state, "RUN1", "SHOP-412").await;
    let (_, v) = poll(state, &tok, beat()).await;
    let offer = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    let (s, c) = read(
        runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path("RUN1".into()),
            Json(ClaimRequest { offer_id: offer }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{c}");
    token::read_run(
        c["run_token"].as_str().unwrap(),
        &state.secrets.jwt_secret,
        super::now() as u64,
    )
    .unwrap()
}

async fn rpc(state: &Arc<AppState>, c: &token::RunClaims, body: Value) -> (StatusCode, Value) {
    let api = McpApi(axum::Router::new());
    read(super::mcp::post(state, &api, c.clone(), body.to_string().as_bytes()).await).await
}

async fn call(state: &Arc<AppState>, c: &token::RunClaims, name: &str, args: Value) -> Value {
    let (s, v) = rpc(
        state,
        c,
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": args}}),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{name}: {v}");
    v
}

/// Arguments that pass each tool's own checks.
fn args_for(name: &str) -> Value {
    match name {
        "db_query" => json!({"source": "orders_db", "sql": "SELECT id, total FROM orders LIMIT 5"}),
        "logs_search" => {
            json!({"source": "app_logs", "query": "fields @message | filter @message like /checkout/", "log_groups": ["/aws/lambda/checkout"]})
        }
        "api_get" => json!({"source": "billing_api", "path": "/v1/invoices"}),
        "live_lookup" => json!({"source": "catalog_graph", "query": "{ products { id } }"}),
        "search_read" => json!({"source": "search_cluster", "action": "indexes"}),
        "aws_bucket_settings" => json!({"bucket": "larkspur-exports"}),
        "aws_kms_key" => json!({"key": "alias/larkspur"}),
        "waf_sampled_requests" | "waf_log_objects" => {
            json!({"web_acl": "checkout-acl", "rule": "RateLimit"})
        }
        "metrics_list" => json!({"namespace": "AWS/ECS"}),
        "metrics_query" => {
            json!({"metrics": [{"namespace": "AWS/ECS", "metric": "CPUUtilization", "dimensions": {"ClusterName": "checkout"}, "stat": "Average"}]})
        }
        "airflow_task_instances" => json!({"dag_id": "orders_daily", "run_id": "scheduled__1"}),
        "airflow_task_log" => {
            json!({"dag_id": "orders_daily", "run_id": "scheduled__1", "task_id": "load"})
        }
        "newrelic_nrql" => json!({"nrql": "SELECT count(*) FROM Transaction SINCE 1 hour ago"}),
        "newrelic_entities" => json!({"name": "checkout"}),
        "newrelic_deployment_impact" => json!({"app": "checkout", "at": "2026-12-17T10:00:00Z"}),
        "newrelic_golden_metrics" => json!({"app": "checkout"}),
        "confluence_search" => json!({"query": "checkout runbook"}),
        "confluence_page" | "confluence_children" => json!({"page_id": "12345"}),
        _ => json!({}),
    }
}

/// The cloud data tools a local run now gets, besides the infra
/// inventory's own lookups (tested in `data.rs`).
fn cloud_tools() -> Vec<&'static str> {
    TEAM_DATA_TOOLS
        .iter()
        .chain(CONNECTOR_TOOLS)
        .chain(INFRA_TOOLS.iter().filter(|t| super::ops::is_aws_tool(t)))
        .copied()
        .collect()
}

fn listed(v: &Value) -> Vec<String> {
    v["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn every_cloud_data_tool_is_offered_proxied_audited_and_never_hands_out_a_key() {
    let (f, state) = setup().await;
    // Priya may use the team's data sources (the Data sources page).
    member(&f, PRIYA, "admin", Some("priya-raman"), "active");
    connect_everything(&f, &state).await;
    switches(&state, true, true).await;
    let c = claimed(&state, &f).await;

    // Offered: on the token and in the run's tool list.
    let (_, list) = rpc(
        &state,
        &c,
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
    )
    .await;
    let names = listed(&list);
    for t in cloud_tools() {
        assert!(c.tools.iter().any(|x| x == t), "{t} isn't on the token");
        assert!(names.iter().any(|x| x == t), "{t} isn't listed: {names:?}");
    }
    assert!(!names.iter().any(|x| x == "confluence_append"));

    // Proxied and audited: each call runs in CoderHelm and answers as a
    // tool result (a lookup that can't run says why), never a key.
    let settings = state.config.settings_table_name.clone();
    for t in cloud_tools() {
        let v = call(&state, &c, t, args_for(t)).await;
        let text = v.to_string();
        assert!(!text.contains(SEALED), "{t} handed out the key: {text}");
        assert!(
            v["result"]["content"][0]["text"].is_string(),
            "{t} answered nothing: {v}"
        );
    }
    let items: Vec<String> = f
        .store
        .items(&settings, TEAM)
        .into_iter()
        .map(|i| i.to_string())
        .collect();
    for t in cloud_tools() {
        assert!(
            items
                .iter()
                .any(|i| i.contains("run_token_call") && i.contains(&format!("{t}: "))),
            "{t} left no audit line"
        );
    }
    // Each lookup is kept with the run, as a cloud run's are.
    let lookups: Vec<&String> = items
        .iter()
        .filter(|i| i.contains("data_source_lookup"))
        .collect();
    assert!(lookups.len() >= cloud_tools().len(), "{lookups:?}");
    assert!(
        lookups.iter().all(|i| i.contains("RUN1")),
        "a lookup without its run: {lookups:?}"
    );
    // The audit names a hash of the query, never its text.
    assert!(!items
        .iter()
        .any(|i| i.contains("run_token_call") && i.contains("SELECT id, total")));
    // A write never runs from a laptop, whatever the claim.
    let v = call(&state, &c, "db_query", json!({"source": "orders_db", "sql": "DELETE FROM orders"})).await;
    assert_eq!(v["result"]["isError"], true, "{v}");
}

#[tokio::test]
async fn with_the_switches_off_nothing_is_offered_and_every_call_is_refused_cleanly() {
    let (f, state) = setup().await;
    member(&f, PRIYA, "admin", Some("priya-raman"), "active");
    connect_everything(&f, &state).await;
    switches(&state, true, true).await;
    let c = claimed(&state, &f).await;
    // The admin turns both off after the claim: the token still names the
    // tools, and each call is refused with the reason.
    switches(&state, false, false).await;
    for t in cloud_tools() {
        let v = call(&state, &c, t, args_for(t)).await;
        assert_eq!(v["result"]["isError"], true, "{t}: {v}");
        let text = v["result"]["content"][0]["text"].as_str().unwrap_or("");
        assert!(text.contains("turned off"), "{t}: {text}");
    }

    // A run claimed while they are off gets none of them, and a call is
    // refused before anything runs.
    let (f, state) = setup().await;
    member(&f, PRIYA, "admin", Some("priya-raman"), "active");
    connect_everything(&f, &state).await;
    let c = claimed(&state, &f).await;
    for t in cloud_tools() {
        assert!(!c.tools.iter().any(|x| x == t), "{t}");
        let (s, v) = rpc(
            &state,
            &c,
            json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": t, "arguments": args_for(t)}}),
        )
        .await;
        assert_eq!(s, StatusCode::FORBIDDEN, "{t}: {v}");
    }
}

#[tokio::test]
async fn a_person_who_may_not_use_data_sources_gets_no_connector_reads() {
    let (f, state) = setup().await;
    // Priya is a member: the Data sources page isn't hers.
    connect_everything(&f, &state).await;
    switches(&state, true, true).await;
    let c = claimed(&state, &f).await;
    for t in CONNECTOR_TOOLS {
        assert!(!c.tools.iter().any(|x| x == t), "{t}");
    }
    // The AWS reads come with the infra switch, which isn't about her role.
    for t in INFRA_TOOLS.iter().filter(|t| super::ops::is_aws_tool(t)) {
        assert!(c.tools.iter().any(|x| x == t), "{t}");
    }
}

#[tokio::test]
async fn only_what_the_team_connected_is_offered() {
    let (f, state) = setup().await;
    member(&f, PRIYA, "admin", Some("priya-raman"), "active");
    switches(&state, true, true).await;
    let c = claimed(&state, &f).await;
    for t in CONNECTOR_TOOLS
        .iter()
        .chain(INFRA_TOOLS.iter().filter(|t| super::ops::is_aws_tool(t)))
    {
        assert!(!c.tools.iter().any(|x| x == t), "{t} with nothing connected");
    }
}
