//! Typed evidence end to end against the AWS stand-in: bound to the lease,
//! scanned, capped, rate limited, shown only to people who can read the
//! repository, and never a pass. Docker shapes are refused at save.
//! Invented data only.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::{Extension, Json};
use runner_api::evidence::{
    redact, sha256_hex, Env, EvidencePost, Item, Kind, ProducedBy, RunResult, Trust, Verdict,
};
use runner_api::run::ClaimRequest;
use serde_json::{json, Value};

use super::tests::{
    bearer, beat, claims, enrol, poll, read, seed_run, setup, ADMIN, BASE, PRIYA, SAM, TEAM,
};
use super::{dash, evidence, runner};
use crate::AppState;

fn run(exit: i32, passed: u32, failed: u32, tail: &str) -> RunResult {
    RunResult {
        exit,
        passed,
        failed,
        skipped: 0,
        ms: 6200,
        tail: tail.into(),
        tail_sha256: sha256_hex(tail),
    }
}

fn repro(id: &str) -> Item {
    let mut it = Item {
        kind: Kind::CiRepro,
        id: id.into(),
        produced_by: ProducedBy::Runner,
        trust: None,
        check: "test (node 22)".into(),
        step: "Run unit tests".into(),
        command: "pnpm vitest run src/cart.test.ts".into(),
        result: None,
        before: Some(run(1, 23, 1, "Tests  1 failed | 23 passed (24)")),
        after: Some(run(0, 24, 0, "Tests  24 passed (24)")),
        runs: vec![],
        full_step: None,
        env: Some(Env {
            os: "macos-15".into(),
            arch: "arm64".into(),
            tz: "America/New_York".into(),
            ..Default::default()
        }),
        skipped: vec![],
        versions: vec![],
        verdict: Some(Verdict::ReproducedThenPassed),
        reason: String::new(),
        diff_hash: String::new(),
        services: None,
        file: String::new(),
        query: None,
        local_review: None,
        setup_used: None,
    };
    redact(&mut it, &[]);
    it
}

fn post(epoch: u64, items: Vec<Item>) -> EvidencePost {
    EvidencePost {
        round: 1,
        epoch,
        base_sha: BASE.into(),
        diff_hash: String::new(),
        items,
    }
}

async fn send(state: &Arc<AppState>, tok: &str, p: &EvidencePost) -> (StatusCode, Value) {
    let b = "EvT";
    let meta = serde_json::to_string(p).unwrap();
    let body = format!(
        "--{b}\r\nContent-Disposition: form-data; name=\"meta\"\r\n\r\n{meta}\r\n--{b}--\r\n"
    );
    let mut h = bearer(tok);
    h.insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_str(&format!("multipart/form-data; boundary={b}")).unwrap(),
    );
    read(
        evidence::evidence(
            State(state.clone()),
            h,
            Path("RUN1".into()),
            Bytes::from(body),
        )
        .await,
    )
    .await
}

async fn raw_run(
    state: &Arc<AppState>,
) -> std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key(
            "team_id",
            aws_sdk_dynamodb::types::AttributeValue::S(TEAM.into()),
        )
        .key(
            "run_id",
            aws_sdk_dynamodb::types::AttributeValue::S("RUN1".into()),
        )
        .send()
        .await
        .unwrap()
        .item
        .unwrap_or_default()
}

async fn claimed(state: &Arc<AppState>, tok: &str) -> u64 {
    let (_, v) = poll(state, tok, beat()).await;
    let offer = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    let (s, c) = read(
        runner::claim(
            State(state.clone()),
            bearer(tok),
            Path("RUN1".into()),
            Json(ClaimRequest {
                offer_id: offer,
                begin_again: false,
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{c}");
    c["epoch"].as_u64().unwrap()
}

#[tokio::test]
async fn evidence_is_bound_scanned_capped_and_never_a_pass() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUN1", "SHOP-412").await;
    let epoch = claimed(&state, &tok).await;
    let before = raw_run(&state).await;

    // A good reproduction is kept, tagged by the server.
    let (s, v) = send(&state, &tok, &post(epoch, vec![repro("ev_1")])).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["accepted"], json!(["ev_1"]));

    // A forged tag and a secret are refused per item, naming the field and
    // never the value; the good item beside them is kept.
    let mut forged = repro("ev_2");
    forged.trust = Some(Trust::ServerVerified);
    let key = "ghp_aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5";
    let mut leaky = repro("ev_3");
    leaky.after = Some(run(0, 24, 0, &format!("token {key}")));
    let (s, v) = send(
        &state,
        &tok,
        &post(epoch, vec![forged, leaky, repro("ev_4")]),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["accepted"], json!(["ev_4"]));
    assert_eq!(v["refused"][0]["code"], "trust_forged");
    assert_eq!(v["refused"][1]["code"], "secret");
    assert_eq!(v["refused"][1]["field"], "after.tail");
    assert!(!v.to_string().contains(key));

    // Bound to the round: another base, another change, an old epoch.
    let mut p = post(epoch, vec![repro("ev_5")]);
    p.base_sha = "2222222222222222222222222222222222222222".into();
    assert_eq!(send(&state, &tok, &p).await.0, StatusCode::BAD_REQUEST);
    let mut p = post(epoch, vec![repro("ev_5")]);
    p.diff_hash = "a".repeat(64);
    assert_eq!(send(&state, &tok, &p).await.0, StatusCode::BAD_REQUEST);
    let (s, v) = send(&state, &tok, &post(epoch + 1, vec![repro("ev_5")])).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (StatusCode::CONFLICT, Some("epoch_moved"))
    );

    // A file part is refused for now, with words that say so.
    let b = "EvB";
    let meta = serde_json::to_string(&post(epoch, vec![repro("ev_6")])).unwrap();
    let body = format!(
        "--{b}\r\nContent-Disposition: form-data; name=\"meta\"\r\n\r\n{meta}\r\n--{b}\r\nContent-Disposition: form-data; name=\"shot\"; filename=\"cart.png\"\r\n\r\nPNG\r\n--{b}--\r\n"
    );
    let mut h = bearer(&tok);
    h.insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_str(&format!("multipart/form-data; boundary={b}")).unwrap(),
    );
    let (s, v) = read(
        evidence::evidence(
            State(state.clone()),
            h,
            Path("RUN1".into()),
            Bytes::from(body),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["accepted"], json!(["ev_6"]));
    assert_eq!(v["refused"][0]["code"], "files_not_taken");

    // Ten posts a minute.
    let mut limited = false;
    for i in 0..12 {
        let (s, v) = send(&state, &tok, &post(epoch, vec![repro(&format!("ev_r{i}"))])).await;
        if s == StatusCode::TOO_MANY_REQUESTS {
            assert_eq!(v["code"], "rate_limited");
            limited = true;
            break;
        }
    }
    assert!(limited);

    // Never a pass: the run's checks, trust, state and merge hold are as
    // they were, nothing reached the flaky ledger, and no CI event exists.
    let after = raw_run(&state).await;
    for field in [
        "status",
        "local_trust",
        "local_state",
        "local_merge_hold",
        "ci_status",
        "ci_cause",
    ] {
        assert_eq!(
            format!("{:?}", before.get(field)),
            format!("{:?}", after.get(field)),
            "{field} moved"
        );
    }
    assert!(after.contains_key("local_evidence"));
    assert!(f
        .store
        .items("settings", TEAM)
        .iter()
        .all(|i| !i["sk"].as_str().unwrap_or("").starts_with("FLAKY#")));
    assert!(f.store.items("events", "RUN1").iter().all(|i| {
        let sk = i["sk"].as_str().unwrap_or("");
        !sk.contains("ci_passed") && !sk.contains("ci_failed")
    }));

    // The run page shows it to Priya, who can read the repository, and
    // not to Sam, who has no GitHub link.
    let (s, v) = read(
        dash::run_local(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Path("RUN1".into()),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let items = v["evidence"][0]["items"].as_array().unwrap();
    assert!(items.iter().any(|i| i["item"]["id"] == "ev_1"));
    assert!(items.iter().all(|i| i["trust"] == "recorded_by_runner"));
    let (_, v) = read(
        dash::run_local(
            State(state.clone()),
            Extension(claims(SAM, "member", None)),
            Path("RUN1".into()),
        )
        .await,
    )
    .await;
    assert!(v
        .get("evidence")
        .is_none_or(|e| e.as_array().is_none_or(Vec::is_empty)));
}

#[tokio::test]
async fn docker_shapes_are_refused_at_save_with_words_that_say_why() {
    let (_f, state) = setup().await;
    let admin = claims(ADMIN, "admin", Some("dana-k"));
    let p = runner_api::policy::LocalRunsPolicy {
        allowable_commands: vec!["docker compose up *".into()],
        ..Default::default()
    };
    let (s, v) =
        read(dash::save_policy(State(state.clone()), Extension(admin.clone()), Json(p)).await)
            .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    let msg = v["message"].as_str().unwrap();
    assert!(msg.contains("`docker`"), "{msg}");
    assert!(msg.contains("docker compose up *"), "{msg}");
    let ok = runner_api::policy::LocalRunsPolicy {
        allowable_commands: vec![runner_api::commands::EXAMPLE_SHAPE.into()],
        ..Default::default()
    };
    let (s, v) =
        read(dash::save_policy(State(state.clone()), Extension(admin), Json(ok)).await).await;
    assert_eq!(s, StatusCode::OK, "{v}");

    let mut set = runner_api::machines::PersonSettings {
        on: true,
        ..Default::default()
    };
    set.allowed_commands.insert(
        "dev_1".into(),
        vec![runner_api::machines::AllowedCommand {
            shape: "docker compose up *".into(),
            repo: super::tests::REPO.into(),
            note: String::new(),
            on: true,
        }],
    );
    let (s, v) = read(
        dash::save_settings(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            HeaderMap::new(),
            Json(set),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    assert!(v["message"].as_str().unwrap().contains("`docker`"));
}
