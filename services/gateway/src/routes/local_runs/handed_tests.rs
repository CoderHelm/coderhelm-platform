//! Handing a run both ways (`handed`), against the AWS stand-in and the
//! test process's GitHub stand-in: the machine's person takes the run over
//! from the terminal, the machine that was working it is told to keep the
//! copy (only when it says it can), the copy and the give-back are taken
//! only from that person, and a give-back moves the run on once. Invented
//! data only.

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use runner_api::handed::{HandedKind, HandedPost, CAN_HAND_OVER};
use runner_api::machines::LocalState;
use runner_api::poll::HeldRun;
use runner_api::run::ClaimRequest;
use runner_api::upload::diff_hash;
use serde_json::json;

use super::handed;
use super::tables;
use super::tests::{
    bearer, beat, claims, commit, enrol, poll, read, seed_run, setup, BASE, PRIYA, SAM, TEAM,
};
use crate::fake_aws;

async fn claimed(
    f: &fake_aws::Fake,
    state: &std::sync::Arc<crate::AppState>,
    run: &str,
) -> (String, String) {
    let (tok, _refresh, device) = enrol(state, "Priya's MacBook").await;
    seed_run(f, state, run, "SHOP-500").await;
    f.store.put(
        "main",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("META")),
            ("github_install_id", json!(7)),
        ],
    );
    let (_, v) = poll(state, &tok, beat()).await;
    let offer = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    let (s, c) = read(
        super::runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path(run.into()),
            Json(ClaimRequest { offer_id: offer }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{c}");
    tables(state)
        .set_run(
            TEAM,
            run,
            &[("executor", AttributeValue::S("local".into()))],
        )
        .await
        .unwrap();
    (tok, device)
}

/// A run's item as plain JSON (`S` strings and `N` numbers).
async fn run_item(state: &std::sync::Arc<crate::AppState>, run: &str) -> serde_json::Value {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(TEAM.into()))
        .key("run_id", AttributeValue::S(run.into()))
        .send()
        .await
        .unwrap()
        .item()
        .cloned()
        .unwrap();
    let mut m = serde_json::Map::new();
    for (k, v) in item {
        if let Ok(x) = v.as_s() {
            m.insert(k, json!(x));
        } else if let Ok(x) = v.as_n() {
            m.insert(k, json!(x));
        }
    }
    serde_json::Value::Object(m)
}

fn held(run: &str) -> HeldRun {
    HeldRun {
        run_id: run.into(),
        round: 1,
        epoch: 1,
        acked_seq: 0,
        alive: true,
        interrupted: false,
    }
}

fn post(kind: HandedKind, path: &str, body: &str) -> HandedPost {
    let commits = commit(path, body);
    HandedPost {
        kind,
        round: 1,
        base_sha: BASE.into(),
        diff_hash: diff_hash(&commits),
        commits,
    }
}

async fn send(
    state: &std::sync::Arc<crate::AppState>,
    tok: &str,
    run: &str,
    p: HandedPost,
) -> (StatusCode, serde_json::Value) {
    read(handed::handed(State(state.clone()), bearer(tok), Path(run.into()), Json(p)).await).await
}

#[tokio::test]
async fn a_takeover_from_the_terminal_keeps_the_copy_on_the_machine() {
    let (f, state) = setup().await;
    let (tok, device) = claimed(&f, &state, "RUNH1").await;

    // Before any takeover: no copy, no give-back is taken.
    let (s, _) = send(
        &state,
        &tok,
        "RUNH1",
        post(HandedKind::Copy, "src/cart.ts", "x\n"),
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);

    // `coderhelm takeover` on Priya's machine.
    let (s, v) = read(
        handed::runner_takeover(State(state.clone()), bearer(&tok), Path("RUNH1".into())).await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["was_writing"], true);
    assert_eq!(v["copy_on"], "Priya's MacBook");
    let t = tables(&state);
    let rec = t.run_local(TEAM, "RUNH1").await.unwrap().unwrap();
    assert_eq!(rec.state, Some(LocalState::TakenOver));
    assert_eq!(rec.lease.epoch, 2);

    // An old runner is fenced out as before; one that keeps copies is
    // told to keep it.
    let mut b = beat();
    b.held = vec![held("RUNH1")];
    let (_, v) = poll(&state, &tok, b.clone()).await;
    assert_eq!(v["leases"][0]["verdict"], "epoch_moved", "{v}");
    b.can = vec![CAN_HAND_OVER.into()];
    let (_, v) = poll(&state, &tok, b).await;
    assert_eq!(v["leases"][0]["verdict"], "handed_over", "{v}");
    assert!(v["leases"][0].get("run_token").is_none());

    // The copy it sends is kept as the run's work so far, and the run stays
    // with Priya.
    let (s, v) = send(
        &state,
        &tok,
        "RUNH1",
        post(HandedKind::Copy, "src/cart.ts", "export const total = 2;\n"),
    )
    .await;
    assert_eq!(
        (s, v["verdict"].as_str()),
        (StatusCode::OK, Some("accepted")),
        "{v}"
    );
    let rec = t.run_local(TEAM, "RUNH1").await.unwrap().unwrap();
    assert_eq!(rec.state, Some(LocalState::TakenOver));
    let run = &run_item(&state, "RUNH1").await;
    assert!(
        run["local_checkpoint"]
            .as_str()
            .unwrap()
            .ends_with("/1/handed-copy.json"),
        "{run}"
    );
    assert_eq!(run["local_handed_device"], json!(device));

    // A copy that doesn't match its round's start is refused.
    let mut bad = post(HandedKind::Copy, "src/cart.ts", "y\n");
    bad.diff_hash = "0".repeat(64);
    let (s, _) = send(&state, &tok, "RUNH1", bad).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn a_give_back_goes_on_once_and_only_from_the_person() {
    let (f, state) = setup().await;
    let (tok, device) = claimed(&f, &state, "RUNH2").await;
    let priya = claims(PRIYA, "member", Some("priya-raman"));
    let (s, _) = read(
        super::session::takeover(
            State(state.clone()),
            Extension(priya.clone()),
            Path("RUNH2".into()),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK);

    // Someone else can't give it back from the run page.
    let (s, _) = read(
        handed::give_back(
            State(state.clone()),
            Extension(claims(SAM, "member", None)),
            Path("RUNH2".into()),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);

    // Priya presses Give it back: the machine keeping the copy is asked in
    // its next poll, only for the copies it says it keeps.
    let (s, v) = read(
        handed::give_back(
            State(state.clone()),
            Extension(priya.clone()),
            Path("RUNH2".into()),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["waiting_for"], "Priya's MacBook");
    let (_, v) = poll(&state, &tok, beat()).await;
    assert!(v.get("give_back").is_none(), "{v}");
    let mut b = beat();
    // (One run per stand-in: the AWS stand-in keys a team's runs by team.)
    b.handed = vec!["RUNH2".into()];
    let (_, v) = poll(&state, &tok, b).await;
    assert_eq!(v["give_back"], json!(["RUNH2"]), "{v}");
    let _ = device;

    // A secret in the changes refuses the give-back; nothing moves.
    let (s, v) = send(
        &state,
        &tok,
        "RUNH2",
        post(
            HandedKind::GiveBack,
            "src/cart.ts",
            "const k = 'AKIAQWERTYUIOPASDFGH';\n",
        ),
    )
    .await;
    assert_eq!(
        (s, v["verdict"].as_str()),
        (StatusCode::OK, Some("refused")),
        "{v}"
    );
    let t = tables(&state);
    assert_eq!(
        t.run_local(TEAM, "RUNH2").await.unwrap().unwrap().state,
        Some(LocalState::TakenOver)
    );

    // Her changes go back: the takeover ends, the run waits on nobody and
    // goes on from them.
    let (s, v) = send(
        &state,
        &tok,
        "RUNH2",
        post(
            HandedKind::GiveBack,
            "src/cart.ts",
            "export const total = 3;\n",
        ),
    )
    .await;
    assert_eq!(
        (s, v["verdict"].as_str()),
        (StatusCode::OK, Some("accepted")),
        "{v}"
    );
    assert!(v["message"].as_str().unwrap().contains("goes on from them"));
    let run = &run_item(&state, "RUNH2").await;
    assert_eq!(run["status"], "running", "{run}");
    assert!(run.get("waiting_on").is_none(), "{run}");
    assert!(run["local_checkpoint"]
        .as_str()
        .unwrap()
        .ends_with("/1/given-back.json"));
    assert_ne!(
        t.run_local(TEAM, "RUNH2").await.unwrap().unwrap().state,
        Some(LocalState::TakenOver)
    );
    // Once.
    let (s, _) = send(
        &state,
        &tok,
        "RUNH2",
        post(HandedKind::GiveBack, "src/cart.ts", "z\n"),
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);
}

#[tokio::test]
async fn a_give_back_with_no_copy_goes_on_from_the_branch() {
    let (f, state) = setup().await;
    let _ = claimed(&f, &state, "RUNH3").await;
    let priya = claims(PRIYA, "member", Some("priya-raman"));
    // Nothing was writing: the lease lapsed before the takeover.
    tables(&state)
        .set_run(
            TEAM,
            "RUNH3",
            &[("lease_until", AttributeValue::N("1".into()))],
        )
        .await
        .unwrap();
    let (s, v) = read(
        super::session::takeover(
            State(state.clone()),
            Extension(priya.clone()),
            Path("RUNH3".into()),
        )
        .await,
    )
    .await;
    assert_eq!(
        (s, v["was_writing"].as_bool()),
        (StatusCode::OK, Some(false)),
        "{v}"
    );
    assert_eq!(v["copy_on"], "");
    let (s, v) =
        read(handed::give_back(State(state.clone()), Extension(priya), Path("RUNH3".into())).await)
            .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["waiting_for"], "");
    let run = &run_item(&state, "RUNH3").await;
    assert_eq!(run["status"], "running", "{run}");
}
