//! Moving a run in CoderHelm's cloud to a machine before its coding starts,
//! against the AWS stand-in: the assignee's move is kept, said in the run's
//! Activity and sent to the worker; the cloud's coder can no longer start
//! once it is; a move after coding started, or to a machine whose owner
//! hasn't allowed that kind of work, is refused and nothing is sent; the
//! run page says when the move is open and while it is on its way; and the
//! reverse (a round still waiting for a machine, to the cloud) is said in
//! Activity too. Invented data only.

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use common::local_runs::move_run::CAN_ANY;
use common::local_runs::store::{RunRecord, Write};
use common::local_runs::Tick;
use common::messages::WorkerMessage;
use runner_api::machines::{Where, WhereRequest};
use runner_api::team_work::WorkKind;
use serde_json::{json, Value};

use super::tests::{claims, enrol, read, seed_run, setup, ADMIN, PRIYA, TEAM};
use super::{dash, tables};
use crate::fake_aws::Fake;
use crate::AppState;

/// A run the hand-off sent to the cloud (Priya's machine was offline), its
/// coding not started: what `hand_off::keep_for_move` leaves.
fn cloud_run(f: &Fake, run: &str) {
    f.store.put(
        "runs",
        &[
            ("team_id", json!(TEAM)),
            ("run_id", json!(run)),
            ("repo_owner", json!("larkspur")),
            ("repo_name", json!("checkout")),
            ("ticket_id", json!("SHOP-412")),
            ("installation_id", json!(7)),
            ("status", json!("running")),
            ("title", json!("Show the order total")),
            ("assignee_id", json!(PRIYA)),
            ("route_assignee", json!(PRIYA)),
            ("executor", json!("cloud")),
            ("route_reason", json!("no_runner")),
            ("route_why", json!("machine_offline")),
            ("can_move", json!(CAN_ANY)),
            ("local_branch", json!("coderhelm/shop-412")),
        ],
    );
}

async fn record(state: &Arc<AppState>, run: &str) -> RunRecord {
    tables(state).run_local(TEAM, run).await.unwrap().unwrap()
}

fn notes(f: &Fake, run: &str) -> Vec<String> {
    f.store
        .rows("runs")
        .into_iter()
        .find(|i| i["team_id"] == TEAM && i["run_id"] == run)
        .and_then(|i| i["progress_notes"].as_array().cloned())
        .unwrap_or_default()
        .iter()
        .filter_map(|n| n["message"].as_str().map(str::to_string))
        .collect()
}

fn moves_sent(f: &Fake, run: &str) -> usize {
    f.store
        .sent()
        .iter()
        .filter(|b| {
            matches!(
                serde_json::from_str::<WorkerMessage>(b),
                Ok(WorkerMessage::LocalTick(m)) if m.run_id == run && m.tick == Tick::Move
            )
        })
        .count()
}

async fn ask(
    state: &Arc<AppState>,
    who: &str,
    role: &str,
    login: Option<&str>,
    run: &str,
    to: Where,
    machine: Option<&str>,
) -> (StatusCode, Value) {
    read(
        dash::run_where(
            State(state.clone()),
            Extension(claims(who, role, login)),
            Path(run.into()),
            Json(WhereRequest {
                to,
                machine: machine.map(str::to_string),
            }),
        )
        .await,
    )
    .await
}

#[tokio::test]
async fn the_assignees_move_is_kept_said_and_sent_and_the_cloud_coder_can_no_longer_start() {
    let (f, state) = setup().await;
    let (_tok, _, _device) = enrol(&state, "Priya's MacBook").await;
    cloud_run(&f, "RUN_MV");

    // Before: the run page offers it to Priya.
    let (s, v) = read(
        dash::run_local(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Path("RUN_MV".into()),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["placement"]["can_local"], true, "{v}");
    assert_eq!(v["placement"]["can_move"], true, "{v}");
    assert_eq!(v["placement"]["kind"], "assigned", "{v}");

    let (s, v) = ask(
        &state,
        PRIYA,
        "member",
        Some("priya-raman"),
        "RUN_MV",
        Where::Local,
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["placement"]["moving"]["label"], "Priya's machine", "{v}");
    assert_eq!(
        v["placement"]["can_local"], false,
        "one move at a time: {v}"
    );
    let rec = record(&state, "RUN_MV").await;
    let a = rec.move_ask.expect("the ask is kept on the run");
    assert_eq!(a.to, "local");
    assert_eq!(a.by, PRIYA);
    assert!(
        notes(&f, "RUN_MV")
            .iter()
            .any(|n| n == "Moving to Priya's machine before coding starts, asked by priya-raman."),
        "{:?}",
        notes(&f, "RUN_MV")
    );
    assert_eq!(moves_sent(&f, "RUN_MV"), 1, "the worker is told once");

    // A second ask while this one is on its way: refused, nothing more sent.
    let (s, v) = ask(
        &state,
        PRIYA,
        "member",
        Some("priya-raman"),
        "RUN_MV",
        Where::Local,
        None,
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_eq!(moves_sent(&f, "RUN_MV"), 1);

    // The cloud's coder can't start now; its step stops for the move and
    // holds while the move does.
    let t = tables(&state);
    assert_eq!(
        t.coding_starts(TEAM, "RUN_MV", 1_800_000_000)
            .await
            .unwrap(),
        Write::Refused
    );
    assert_eq!(
        t.move_stopped(TEAM, "RUN_MV", 1_800_000_001).await.unwrap(),
        Write::Done
    );
    // The worker settles a move that didn't happen: it finds the step
    // stopped, so it sends the cloud on; then the coder starts.
    assert!(t.settle_move(TEAM, "RUN_MV").await.unwrap());
    assert!(
        !t.settle_move(TEAM, "RUN_MV").await.unwrap(),
        "settled once"
    );
    assert_eq!(
        t.coding_starts(TEAM, "RUN_MV", 1_800_000_002)
            .await
            .unwrap(),
        Write::Done
    );
    // A step that stops after the settle finds no ask: it goes on itself.
    assert_eq!(
        t.move_stopped(TEAM, "RUN_MV", 1_800_000_003).await.unwrap(),
        Write::Refused
    );
}

#[tokio::test]
async fn a_move_after_the_cloud_started_coding_is_refused_and_nothing_is_sent() {
    let (f, state) = setup().await;
    let _ = enrol(&state, "Priya's MacBook").await;
    cloud_run(&f, "RUN_GO");
    assert_eq!(
        tables(&state)
            .coding_starts(TEAM, "RUN_GO", 1_800_000_000)
            .await
            .unwrap(),
        Write::Done
    );
    let (s, v) = ask(
        &state,
        PRIYA,
        "member",
        Some("priya-raman"),
        "RUN_GO",
        Where::Local,
        None,
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert!(
        v["message"]
            .as_str()
            .unwrap_or("")
            .contains("already started"),
        "{v}"
    );
    assert!(record(&state, "RUN_GO").await.move_ask.is_none());
    assert_eq!(moves_sent(&f, "RUN_GO"), 0);
    // The page no longer offers it.
    let (_, v) = read(
        dash::run_local(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Path("RUN_GO".into()),
        )
        .await,
    )
    .await;
    assert_eq!(v["placement"]["can_local"], false, "{v}");
    assert_eq!(v["placement"]["can_move"], false, "{v}");
}

#[tokio::test]
async fn an_admin_moves_it_to_a_machine_only_where_its_owner_allows_that_kind() {
    let (f, state) = setup().await;
    let (_, _, device) = enrol(&state, "Priya's MacBook").await;
    cloud_run(&f, "RUN_ADM");

    // Without Priya's consent for assigned tickets as team work: refused.
    let (s, v) = ask(
        &state,
        ADMIN,
        "admin",
        Some("dana-k"),
        "RUN_ADM",
        Where::Machine,
        Some(&device),
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN, "{v}");
    assert!(
        v["message"]
            .as_str()
            .unwrap_or("")
            .contains("hasn't allowed"),
        "{v}"
    );
    assert_eq!(moves_sent(&f, "RUN_ADM"), 0);
    // A machine that isn't the team's.
    let (s, _) = ask(
        &state,
        ADMIN,
        "admin",
        Some("dana-k"),
        "RUN_ADM",
        Where::Machine,
        Some("dev-nope"),
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);

    // With it: kept with the one-off route to that machine.
    let t = tables(&state);
    let mut set = t.settings_of(TEAM, PRIYA).await.unwrap();
    let v0 = set.version;
    set.team_work
        .insert(device.clone(), vec![WorkKind::Assigned]);
    assert_eq!(
        t.save_settings(TEAM, PRIYA, &set, v0).await.unwrap(),
        Write::Done
    );
    // By its name too.
    let (s, v) = ask(
        &state,
        ADMIN,
        "admin",
        Some("dana-k"),
        "RUN_ADM",
        Where::Machine,
        Some("Priya's MacBook"),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let a = record(&state, "RUN_ADM").await.move_ask.unwrap();
    assert_eq!(a.to, format!("machine:{device}"));
    assert_eq!(
        common::local_runs::team_route::machine_of(&a.route).map(|(d, _)| d.to_string()),
        Some(device.clone())
    );
    assert_eq!(moves_sent(&f, "RUN_ADM"), 1);
    // Someone who isn't the assignee can't take it to "my machine".
    cloud_run(&f, "RUN_ADM2");
    let (s, _) = ask(
        &state,
        ADMIN,
        "admin",
        Some("dana-k"),
        "RUN_ADM2",
        Where::Local,
        None,
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn the_reverse_a_round_still_waiting_for_a_machine_goes_to_the_cloud_and_says_who() {
    let (f, state) = setup().await;
    seed_run(&f, &state, "RUN_BACK", "SHOP-77").await;
    tables(&state)
        .set_route(
            TEAM,
            "RUN_BACK",
            runner_api::machines::Executor::Local,
            runner_api::machines::RouteReason::AssigneeRunner,
            Some(runner_api::machines::LocalState::Queued),
        )
        .await
        .unwrap();
    let (s, v) = ask(
        &state,
        PRIYA,
        "member",
        Some("priya-raman"),
        "RUN_BACK",
        Where::Cloud,
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert!(
        notes(&f, "RUN_BACK")
            .iter()
            .any(|n| n == "Asked to move to CoderHelm's cloud, by priya-raman."),
        "{:?}",
        notes(&f, "RUN_BACK")
    );
    // A machine can't be picked for a run already on one.
    let (s, _) = ask(
        &state,
        PRIYA,
        "member",
        Some("priya-raman"),
        "RUN_BACK",
        Where::Machine,
        Some("dev-x"),
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);
}

/// The machine's work is on its branch, and nothing waits: the run stays as
/// it is, and the answer says so. While the work is still on its way, or
/// another round waits, the run moves.
#[tokio::test]
async fn a_run_whose_work_is_on_its_branch_has_nothing_to_move() {
    use runner_api::machines::{Executor, LocalState, RouteReason};
    let (f, state) = setup().await;
    let t = tables(&state);
    let waits = |run: &str| common::local_runs::store::Work {
        team_id: TEAM.into(),
        person_id: PRIYA.into(),
        run_id: run.into(),
        round: 2,
        state: "queued".into(),
        follow_up: true,
        ..Default::default()
    };
    for (run, lands, waiting) in [
        ("RUN_DONE", false, false),
        ("RUN_LANDS", true, false),
        ("RUN_WAITS", false, true),
    ] {
        seed_run(&f, &state, run, "SHOP-78").await;
        let why = RouteReason::AssigneeRunner;
        let pushed = Some(LocalState::Pushed);
        t.set_route(TEAM, run, Executor::Local, why, pushed)
            .await
            .unwrap();
        let _ = t.delete_work(TEAM, PRIYA, run).await;
        if waiting {
            t.put_work(&waits(run)).await.unwrap();
        }
        if lands {
            let rec = t.run_local(TEAM, run).await.unwrap().unwrap();
            let landing = common::local_runs::LandMessage {
                team_id: TEAM.into(),
                run_id: run.into(),
                round: 1,
                epoch: rec.lease.epoch,
                upload_key: format!("local-runs/larkspur/{run}/1/upload-1.json"),
                regenerate: vec![],
                flags: vec![],
                cloud: String::new(),
                tries: 0,
            };
            let sets = common::local_runs::landing::keep(&landing, super::now());
            t.set_run(TEAM, run, &sets).await.unwrap();
        }
        let before = f.store.sent().len();
        let who = Some("priya-raman");
        let (code, v) = ask(&state, PRIYA, "member", who, run, Where::Cloud, None).await;
        let moves = lands || waiting;
        let want = if moves {
            StatusCode::OK
        } else {
            StatusCode::CONFLICT
        };
        assert_eq!(code, want, "{run}: {v}");
        assert_eq!(f.store.sent().len() - before, usize::from(moves), "{run}");
        let told = notes(&f, run)
            .iter()
            .any(|n| n.starts_with("Asked to move"));
        assert_eq!(told, moves, "{run}");
    }
}
