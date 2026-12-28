//! Handing a run both ways (`handed`), against the AWS stand-in and the
//! test process's GitHub stand-in: the machine's person takes the run over
//! from the terminal, the machine that was working it is told to keep the
//! copy (only when it says it can), the copy and the give-back are taken
//! only from that person, and a give-back moves the run on only when nothing
//! changed: changes stay on the machine, with how to push them. Invented
//! data only.

use crate::behind::on_heap;
use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use common::local_runs::store::Tables;
use runner_api::handed::{HandedKind, HandedPost, CAN_HAND_OVER};
use runner_api::machines::LocalState;
use runner_api::poll::HeldRun;
use runner_api::run::{Brief, ClaimRequest, FinishRequest, Outcome, RepoPart, RoundKind};
use runner_api::upload::diff_hash;
use serde_json::json;

use super::handed;
use super::tables;
use super::tests::{
    bearer, beat, claims, commit, diff_event, enrol, poll, post_events, read, seed_run, setup,
    upload, BASE, PRIYA, SAM, TEAM,
};
use crate::fake_aws;

pub(super) async fn claimed(
    f: &fake_aws::Fake,
    state: &std::sync::Arc<crate::AppState>,
    run: &str,
) -> (String, String) {
    let (tok, _refresh, device) = on_heap(|| enrol(state, "Priya's MacBook")).await;
    on_heap(|| seed_run(f, state, run, "SHOP-500")).await;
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
        on_heap(|| {
            super::runner::claim(
                State(state.clone()),
                bearer(&tok),
                Path(run.into()),
                Json(ClaimRequest { offer_id: offer }),
            )
        })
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
pub(super) async fn run_item(
    state: &std::sync::Arc<crate::AppState>,
    run: &str,
) -> serde_json::Value {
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

pub(super) fn post(kind: HandedKind, path: &str, body: &str) -> HandedPost {
    let commits = commit(path, body);
    HandedPost {
        kind,
        round: 1,
        base_sha: BASE.into(),
        diff_hash: diff_hash(&commits),
        commits,
        pushed: None,
        note: String::new(),
        answers: None,
        from_branch: None,
    }
}

pub(super) async fn send(
    state: &std::sync::Arc<crate::AppState>,
    tok: &str,
    run: &str,
    p: HandedPost,
) -> (StatusCode, serde_json::Value) {
    read(
        on_heap(|| handed::handed(State(state.clone()), bearer(tok), Path(run.into()), Json(p)))
            .await,
    )
    .await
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
        handed::runner_takeover(
            State(state.clone()),
            bearer(&tok),
            Path("RUNH1".into()),
            None,
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["was_writing"], true);
    assert_eq!(v["copy_on"], "Priya's MacBook");
    let t = tables(&state);
    let rec = t.run_local(TEAM, "RUNH1").await.unwrap().unwrap();
    assert_eq!(rec.state, Some(LocalState::TakenOver));
    assert_eq!(rec.lease.epoch, 2);

    // The round there still sends for a few seconds, until its next beat.
    // Nothing it sends is taken, and nothing says the run moved on: a
    // machine told that deletes the copy.
    let more = commit("src/cart.ts", "export const total = 3;\n");
    let (s, v) = post_events(&state, &tok, "RUNH1", 1, vec![diff_event(1, &more)]).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (StatusCode::SERVICE_UNAVAILABLE, Some("unavailable")),
        "{v}"
    );
    let (s, v) = upload(&state, &tok, "RUNH1", 1, more, None).await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE, "{v}");
    let (s, v) = read(
        super::runner::finish(
            State(state.clone()),
            bearer(&tok),
            Path("RUNH1".into()),
            Json(FinishRequest {
                round: 1,
                epoch: 1,
                outcome: Outcome::Done,
                code: String::new(),
                resets_at: String::new(),
                readiness: None,
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE, "{v}");
    let rec = t.run_local(TEAM, "RUNH1").await.unwrap().unwrap();
    assert_eq!((rec.lease.epoch, rec.seq), (2, 0));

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
    // with Priya. It has what the round sent; an earlier round's work stays
    // open.
    let sent = |round| Tables::blob_key(TEAM, "RUNH1", round, "checkpoint-1");
    let open = common::local_runs::sent::opened(&[&sent(0), &sent(1)]);
    t.set_run(TEAM, "RUNH1", &[open]).await.unwrap();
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
    assert_eq!(rec.kept.open(), [sent(0)]);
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

/// Priya takes the run over while a heartbeat is on its way, after CoderHelm
/// read the run for it and before it wrote: that heartbeat changes nothing
/// any more, and the machine is never told to delete her copy.
#[tokio::test]
async fn a_heartbeat_read_before_the_takeover_leaves_it_alone() {
    for (run, what) in [
        ("RUNH7", "interrupts"),
        ("RUNH8", "goes on"),
        ("RUNH9", "renews"),
    ] {
        let (f, state) = setup().await;
        let (tok, device) = claimed(&f, &state, run).await;
        let mut b = beat();
        b.can = vec![CAN_HAND_OVER.into()];
        b.held = vec![held(run)];
        let writes = match what {
            "interrupts" => {
                b.held[0].interrupted = true;
                "interrupted".to_string()
            }
            "goes on" => {
                b.held[0].interrupted = true;
                poll(&state, &tok, b.clone()).await;
                b.held[0].interrupted = false;
                "running".to_string()
            }
            _ => {
                let soon = super::now() + 60;
                let soon = AttributeValue::N(soon.to_string());
                let t = tables(&state);
                t.set_run(TEAM, run, &[("lease_until", soon)])
                    .await
                    .unwrap();
                // The lease's holder, in the renewal's condition.
                format!("local:{device}")
            }
        };
        let stop = f.store.stop_update(&writes);
        let beating = {
            let (state, tok, b) = (state.clone(), tok.clone(), b.clone());
            tokio::spawn(async move { poll(&state, &tok, b).await })
        };
        stop.came.notified().await;
        let (s, v) = read(
            handed::runner_takeover(State(state.clone()), bearer(&tok), Path(run.into()), None)
                .await,
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{what}: {v}");
        stop.go.notify_one();
        let (s, v) = beating.await.unwrap();
        assert_eq!(s, StatusCode::OK, "{what}: {v}");
        assert!(!v.to_string().contains("epoch_moved"), "{what}: {v}");

        let rec = tables(&state).run_local(TEAM, run).await.unwrap().unwrap();
        assert_eq!(rec.state, Some(LocalState::TakenOver), "{what}");
        let more = commit("src/cart.ts", "export const total = 3;\n");
        let (s, v) = upload(&state, &tok, run, 1, more, None).await;
        assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE, "{what}: {v}");
        let (_, v) = poll(&state, &tok, b).await;
        assert_eq!(v["leases"][0]["verdict"], "handed_over", "{what}: {v}");
    }
}

/// The same with a round offered to her machine: the offer that was on its
/// way doesn't put the run back in the queue.
#[tokio::test]
async fn an_offer_on_its_way_leaves_a_takeover_alone() {
    let (f, state) = setup().await;
    let (tok, _) = claimed(&f, &state, "RUNH10").await;
    let t = tables(&state);
    // Its round waits for the machine again.
    let s_of = |v: &str| AttributeValue::S(v.into());
    let mut w = t.work(TEAM, PRIYA, "RUNH10").await.unwrap().unwrap();
    w.state = "queued".into();
    w.device.clear();
    t.put_work(&w).await.unwrap();
    let free = [
        ("lease_holder", s_of("")),
        ("lease_until", AttributeValue::N("0".into())),
        ("local_state", s_of("queued")),
    ];
    t.set_run(TEAM, "RUNH10", &free).await.unwrap();
    let stop = f.store.stop_update("Priya's MacBook");
    let polling = {
        let (state, tok) = (state.clone(), tok.clone());
        tokio::spawn(async move { poll(&state, &tok, beat()).await })
    };
    stop.came.notified().await;
    let (s, v) = read(
        super::session::takeover(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Path("RUNH10".into()),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    stop.go.notify_one();
    let (s, v) = polling.await.unwrap();
    assert_eq!(s, StatusCode::OK, "{v}");
    assert!(!v.to_string().contains("RUNH10"), "not offered: {v}");
    let rec = t.run_local(TEAM, "RUNH10").await.unwrap().unwrap();
    assert_eq!(rec.state, Some(LocalState::TakenOver));
    assert!(t.work(TEAM, PRIYA, "RUNH10").await.unwrap().is_none());
}

#[tokio::test]
async fn a_give_back_goes_on_once_and_only_from_the_person() {
    let (f, state) = setup().await;
    let (tok, device) = claimed(&f, &state, "RUNH2").await;
    let priya = claims(PRIYA, "member", Some("priya-raman"));
    let (s, _) = read(
        on_heap(|| {
            super::session::takeover(
                State(state.clone()),
                Extension(priya.clone()),
                Path("RUNH2".into()),
            )
        })
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK);

    // Someone else can't give it back from the run page.
    let (s, _) = read(
        on_heap(|| {
            handed::give_back(
                State(state.clone()),
                Extension(claims(SAM, "member", None)),
                Path("RUNH2".into()),
            )
        })
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);

    // Priya presses Give it back: the machine keeping the copy is asked in
    // its next poll, only for the copies it says it keeps.
    let (s, v) = read(
        on_heap(|| {
            handed::give_back(
                State(state.clone()),
                Extension(priya.clone()),
                Path("RUNH2".into()),
            )
        })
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

    // The machine was asked once, and the page says why.
    let asked = || async {
        let mut b = beat();
        b.handed = vec!["RUNH2".into()];
        poll(&state, &tok, b).await.1.get("give_back").cloned()
    };
    assert_eq!(asked().await, None);
    assert_eq!(notes(&state, "RUNH2").await.len(), 1);

    // Her changes aren't taken: the run stays hers, the machine keeps the
    // copy, and she reads how to push it. The page's request is answered.
    let press = || async {
        read(
            on_heap(|| {
                handed::give_back(
                    State(state.clone()),
                    Extension(priya.clone()),
                    Path("RUNH2".into()),
                )
            })
            .await,
        )
        .await
    };
    assert_eq!(press().await.0, StatusCode::OK);
    assert_eq!(asked().await, Some(json!(["RUNH2"])));
    let change = post(
        HandedKind::GiveBack,
        "src/cart.ts",
        "export const total = 3;\n",
    );
    let why = refused(&state, &tok, "RUNH2", change.clone()).await;
    assert!(
        why.contains("git push https://github.com/larkspur/checkout.git HEAD:refs/heads/shop-500-my-changes-runh2"),
        "{why}"
    );
    assert!(!why.contains("--force") && !why.contains("cd "), "{why}");
    assert_eq!(asked().await, None);
    let said = notes(&state, "RUNH2").await;
    assert_eq!(said.len(), 2, "{said:?}");
    // The page shows one line of at most 240 characters.
    assert!(said[1].contains("coderhelm giveback SHOP-500"), "{said:?}");
    assert!(said[1].len() < 240 && !said[1].contains('\n'), "{said:?}");
    // What CoderHelm never writes is still the person's to push.
    let ci = post(
        HandedKind::GiveBack,
        ".github/workflows/ci.yml",
        "on: push\n",
    );
    let (_, v) = send(&state, &tok, "RUNH2", ci).await;
    assert_eq!(v["verdict"], "refused", "{v}");
    let last = v["notes"].as_array().unwrap().last().unwrap();
    assert!(
        last["message"].as_str().unwrap().contains("git push "),
        "{v}"
    );
    // Asked from the terminal, the page gets no note.
    refused(&state, &tok, "RUNH2", change).await;
    assert_eq!(notes(&state, "RUNH2").await.len(), 2);

    // The machine says nothing changed while the server has work of the
    // copy: not believed.
    let (s, _) = send(
        &state,
        &tok,
        "RUNH2",
        post(HandedKind::Copy, "src/cart.ts", "x\n"),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    refused(&state, &tok, "RUNH2", nothing()).await;
    // Nor without a copy: from the page, that work isn't left behind.
    set(&state, "RUNH2", "local_handed_device", "").await;
    let (s, v) = press().await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert!(v.to_string().contains("another machine of yours"), "{v}");
    stays_hers(&state, "RUNH2").await;
    // Nor from a machine that isn't the one with the copy.
    set(&state, "RUNH2", "local_checkpoint", "").await;
    set(&state, "RUNH2", "local_handed_device", "another").await;
    refused(&state, &tok, "RUNH2", nothing()).await;
    set(&state, "RUNH2", "local_handed_device", &device).await;

    // A closed run isn't opened again by it.
    set(&state, "RUNH2", "status", "closed").await;
    refused(&state, &tok, "RUNH2", nothing()).await;
    assert_eq!(press().await.0, StatusCode::CONFLICT);
    assert_eq!(run_item(&state, "RUNH2").await["status"], "closed");
    set(&state, "RUNH2", "status", "needs_input").await;

    // What an earlier round kept is on the branch. Nothing changed in this
    // one: the takeover ends and the run goes on, once.
    let old = "local-runs/fernway/RUNH2/0/checkpoint.json";
    set(&state, "RUNH2", "local_checkpoint", old).await;
    let (s, v) = send(&state, &tok, "RUNH2", nothing()).await;
    assert_eq!(
        (s, v["verdict"].as_str()),
        (StatusCode::OK, Some("accepted")),
        "{v}"
    );
    let run = &run_item(&state, "RUNH2").await;
    assert_eq!(run["status"], "running", "{run}");
    assert!(run.get("waiting_on").is_none(), "{run}");
    let (s, _) = send(&state, &tok, "RUNH2", nothing()).await;
    assert_eq!(s, StatusCode::CONFLICT);
}

/// A run across several repositories isn't taken back at all, whatever the
/// machine sent of its own one: the others have copies nobody sent. A fix
/// round's work goes to its pull request.
#[tokio::test]
async fn the_commands_name_every_copy_and_a_fix_rounds_pull_request() {
    let (f, state) = setup().await;
    let (tok, _) = claimed(&f, &state, "RUNH4").await;
    let (s, _) = read(
        handed::runner_takeover(
            State(state.clone()),
            bearer(&tok),
            Path("RUNH4".into()),
            None,
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let t = tables(&state);
    let key = Tables::blob_key(TEAM, "RUNH4", 1, "brief");
    let one: Brief = t.blob(&key).await.unwrap().unwrap();

    let mut two = one.clone();
    two.parts = vec![RepoPart {
        repo: "larkspur/payments".into(),
        base_branch: "main".into(),
        base_sha: BASE.into(),
        plan: Vec::new(),
        scope: Vec::new(),
        commands: Vec::new(),
        recheck: None,
    }];
    t.put_blob(&key, &two).await.unwrap();
    let why = refused(&state, &tok, "RUNH4", nothing()).await;
    for line in [
        "  git push https://github.com/larkspur/checkout.git HEAD:refs/heads/shop-500-my-changes-runh4\n",
        "  cd ../payments && git add -A && git commit -m \"My changes\"\n",
        "  git push https://github.com/larkspur/payments.git HEAD:refs/heads/shop-500-my-changes-runh4\n",
    ] {
        assert!(why.contains(line), "{why}");
    }
    // Nor from the page when no machine has the copies.
    set(&state, "RUNH4", "local_handed_device", "").await;
    let priya = claims(PRIYA, "member", Some("priya-raman"));
    let (s, _) =
        read(handed::give_back(State(state.clone()), Extension(priya), Path("RUNH4".into())).await)
            .await;
    assert_eq!(s, StatusCode::CONFLICT);
    stays_hers(&state, "RUNH4").await;

    let mut fix = one;
    fix.kind = RoundKind::CiFix;
    t.put_blob(&key, &fix).await.unwrap();
    let change = post(HandedKind::GiveBack, "src/cart.ts", "a\n");
    set(&state, "RUNH4", "local_pr_branch", "fix/cart-total").await;
    let why = refused(&state, &tok, "RUNH4", change.clone()).await;
    assert!(
        why.contains("checkout.git HEAD:refs/heads/fix/cart-total\n"),
        "{why}"
    );
    assert!(why.contains("keep its pull request open"), "{why}");
    // A branch name a shell would read as more than a name isn't printed.
    set(&state, "RUNH4", "local_pr_branch", "x;id").await;
    let why = refused(&state, &tok, "RUNH4", change).await;
    assert!(!why.contains("x;id"), "{why}");
}

/// A give-back with nothing changed.
pub(super) fn nothing() -> HandedPost {
    HandedPost {
        kind: HandedKind::GiveBack,
        round: 1,
        base_sha: BASE.into(),
        diff_hash: diff_hash(&[]),
        commits: Vec::new(),
        pushed: None,
        note: String::new(),
        answers: None,
        from_branch: None,
    }
}

async fn stays_hers(state: &std::sync::Arc<crate::AppState>, run: &str) {
    let rec = tables(state).run_local(TEAM, run).await.unwrap().unwrap();
    assert_eq!(rec.state, Some(LocalState::TakenOver));
}

/// Sends a give-back that isn't taken; answers what the person reads.
async fn refused(
    state: &std::sync::Arc<crate::AppState>,
    tok: &str,
    run: &str,
    p: HandedPost,
) -> String {
    let (s, v) = send(state, tok, run, p).await;
    assert_eq!(
        (s, v["verdict"].as_str()),
        (StatusCode::OK, Some("refused")),
        "{v}"
    );
    stays_hers(state, run).await;
    v["notes"][0]["message"].as_str().unwrap().to_string()
}

pub(super) async fn set(state: &std::sync::Arc<crate::AppState>, run: &str, field: &str, to: &str) {
    tables(state)
        .set_run(TEAM, run, &[(field, AttributeValue::S(to.into()))])
        .await
        .unwrap();
}

/// The run page's notes.
pub(super) async fn notes(state: &std::sync::Arc<crate::AppState>, run: &str) -> Vec<String> {
    let o = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(TEAM.into()))
        .key("run_id", AttributeValue::S(run.into()))
        .send()
        .await
        .unwrap();
    let notes = o.item().and_then(|i| i.get("progress_notes")).cloned();
    notes
        .and_then(|v| v.as_l().ok().cloned())
        .unwrap_or_default()
        .iter()
        .filter_map(|n| n.as_m().ok()?.get("message")?.as_s().ok().cloned())
        .collect()
}

#[tokio::test]
async fn a_give_back_with_no_copy_goes_on_from_the_branch() {
    let (f, state) = setup().await;
    let _ = claimed(&f, &state, "RUNH3").await;
    let priya = claims(PRIYA, "member", Some("priya-raman"));
    // Nothing was writing: the round had ended before the takeover.
    tables(&state)
        .set_run(
            TEAM,
            "RUNH3",
            &[
                ("lease_holder", AttributeValue::S(String::new())),
                ("lease_until", AttributeValue::N("0".into())),
            ],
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

/// The machine slept through its lease, so nothing was writing at the
/// takeover: it still has the round's copy, so the page waits for it and
/// never says that nothing changed.
#[tokio::test]
async fn a_machine_that_slept_through_the_takeover_still_has_the_copy() {
    let (f, state) = setup().await;
    let (tok, _) = claimed(&f, &state, "RUNH5").await;
    let priya = claims(PRIYA, "member", Some("priya-raman"));
    let past = [("lease_until", AttributeValue::N("1".into()))];
    tables(&state).set_run(TEAM, "RUNH5", &past).await.unwrap();
    let (s, v) = read(
        super::session::takeover(
            State(state.clone()),
            Extension(priya.clone()),
            Path("RUNH5".into()),
        )
        .await,
    )
    .await;
    assert_eq!((s, &v["was_writing"]), (StatusCode::OK, &json!(false)));
    assert_eq!(v["copy_on"], "Priya's MacBook", "{v}");
    let (s, v) =
        read(handed::give_back(State(state.clone()), Extension(priya), Path("RUNH5".into())).await)
            .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["waiting_for"], "Priya's MacBook");
    stays_hers(&state, "RUNH5").await;
    // It wakes: its copy is taken note of, and its changes stay with it.
    let copy = post(HandedKind::Copy, "src/cart.ts", "a\n");
    let (s, v) = send(&state, &tok, "RUNH5", copy).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let change = post(HandedKind::GiveBack, "src/cart.ts", "b\n");
    refused(&state, &tok, "RUNH5", change).await;
}

/// The page asked the machine for a give-back that didn't happen: the page
/// says why, once, and the run stays with its person.
#[tokio::test]
async fn the_page_hears_why_a_machine_gave_nothing_back() {
    let (f, state) = setup().await;
    let (tok, _) = claimed(&f, &state, "RUNH6").await;
    let priya = claims(PRIYA, "member", Some("priya-raman"));
    let (s, v) = read(
        super::session::takeover(State(state.clone()), Extension(priya), Path("RUNH6".into()))
            .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let why = "The run went on without the copy on this computer.";
    let mut p = nothing();
    p.kind = HandedKind::Stays;
    p.note = format!("{why}\n");
    let said = |all: Vec<String>| all.iter().filter(|n| n.contains(why)).count();
    // Nobody asked on the page: it says nothing.
    send(&state, &tok, "RUNH6", p.clone()).await;
    assert_eq!(said(notes(&state, "RUNH6").await), 0);
    set(&state, "RUNH6", handed::ASKED, "2026-12-24T15:00:00Z").await;
    for _ in 0..2 {
        let (s, v) = send(&state, &tok, "RUNH6", p.clone()).await;
        assert_eq!((s, &v["verdict"]), (StatusCode::OK, &json!("refused")));
        assert_eq!(said(notes(&state, "RUNH6").await), 1);
        stays_hers(&state, "RUNH6").await;
    }
}
