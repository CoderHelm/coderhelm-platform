//! What the terminal reads and cancels (`steer`), against the AWS stand-in:
//! how runs ended in words, whose they are and where they work, and a
//! cancelled run that the machine really leaves. Invented data only.

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use runner_api::poll::HeldRun;
use runner_api::run::ClaimRequest;
use serde_json::{json, Value};

use super::steer::{self, Which};
use super::tables;
use super::tests::{bearer, beat, enrol, poll, read, seed_run, setup, PRIYA, SAM, TEAM};
use crate::fake_aws;

type AppState = std::sync::Arc<crate::AppState>;

async fn rows(state: &AppState, tok: &str, ids: &str, mine: bool) -> Vec<Value> {
    let which = Which {
        ids: (!ids.is_empty()).then(|| ids.to_string()),
        mine: mine.then(|| "1".to_string()),
        q: None,
        active: None,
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

#[tokio::test]
async fn runs_say_how_they_went_whose_they_are_and_where() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    put_run(
        &f,
        "RUN1",
        "failed",
        &[
            ("error_message", json!("\nThe build needs Node 22\nstack")),
            ("assignee_id", json!(PRIYA)),
        ],
    );
    put_run(
        &f,
        "RUN2",
        "needs_input",
        &[
            (
                "waiting_on",
                json!(json!({"action": "Answer CoderHelm's question"}).to_string()),
            ),
            ("assignee_id", json!(SAM)),
        ],
    );
    put_run(
        &f,
        "RUN3",
        "completed",
        &[
            ("pr_number", json!(31)),
            (
                "pr_url",
                json!("https://github.com/larkspur/checkout/pull/31"),
            ),
            ("assignee_id", json!(PRIYA)),
            ("executor", json!("local")),
            ("runner_machine", json!("Priya's desktop")),
        ],
    );
    put_run(
        &f,
        "RUN4",
        "running",
        &[
            ("current_pass", json!("implement")),
            ("route_assignee", json!(PRIYA)),
        ],
    );

    // The named ones, in order; one the team doesn't have is left out.
    let r = rows(&state, &tok, "RUN2,NOPE,RUN1,RUN3", false).await;
    let ids: Vec<&str> = r.iter().map(|x| x["run_id"].as_str().unwrap()).collect();
    assert_eq!(ids, ["RUN2", "RUN1", "RUN3"]);
    assert_eq!(r[0]["reason"], "Answer CoderHelm's question");
    assert_eq!(r[1]["reason"], "The build needs Node 22");
    assert_eq!(r[2]["pr_number"], 31);
    assert_eq!(r[2]["machine"], "Priya's desktop");
    assert_eq!(r[2]["repo"], "larkspur/checkout");

    // The person's own, and one named beside them, each once.
    let r = rows(&state, &tok, "RUN2,RUN1", true).await;
    let mut ids: Vec<&str> = r.iter().map(|x| x["run_id"].as_str().unwrap()).collect();
    ids.sort();
    assert_eq!(ids, ["RUN1", "RUN2", "RUN3", "RUN4"]);
    let r4 = r.iter().find(|x| x["run_id"] == "RUN4").unwrap();
    assert_eq!(
        (&r4["mine"], &r4["step"]),
        (&json!(true), &json!("implement"))
    );
    // CoderHelm's cloud has no machine name, and another's run isn't mine.
    assert!(r4["machine"].is_null());
    let r2 = r.iter().find(|x| x["run_id"] == "RUN2").unwrap();
    assert!(r2["mine"].is_null());

    // Without either, the team's newest.
    assert_eq!(rows(&state, &tok, "", false).await.len(), 4);
}

/// Why a run needed no change, and whether one only waits for its turn.
#[tokio::test]
async fn a_run_says_why_nothing_changed_and_whether_it_waits_for_its_turn() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let why = |t: &str| json!(json!({"reason": t, "checks": []}).to_string());
    put_run(
        &f,
        "RUN1",
        "no_change",
        &[("no_change", why("The total already shows.\nMore."))],
    );
    put_run(
        &f,
        "RUN2",
        "covered_by_pr",
        &[("covered_by", why("Another change adds it"))],
    );
    put_run(&f, "RUN3", "no_change", &[]);
    let there = [
        ("executor", json!("local")),
        ("runner_machine", json!("Priya's MacBook")),
    ];
    let with = |state: &str| [&there[..], &[("local_state", json!(state))]].concat();
    put_run(&f, "RUN4", "running", &with("queued"));
    put_run(&f, "RUN5", "running", &with("running"));
    put_run(&f, "RUN6", "pending", &[]);
    let r = rows(&state, &tok, "RUN1,RUN2,RUN3,RUN4,RUN5,RUN6", false).await;
    assert_eq!(r[0]["reason"], "The total already shows.");
    assert_eq!(r[1]["reason"], "Another change adds it");
    assert!(r[2]["reason"].is_null());
    let waits: Vec<bool> = r.iter().map(|x| x["queued"] == true).collect();
    assert_eq!(waits, [false, false, false, true, false, true]);
}

async fn cancel(state: &AppState, tok: &str, run: &str) -> (StatusCode, Value) {
    read(steer::cancel(State(state.clone()), bearer(tok), Path(run.into())).await).await
}

/// A cancel is answered `stop` with `cancelled: true` on the machine's
/// next beat. What each runner does with that:
///
/// - 0.1.21 and later: Stop ends Claude's process group, then the round
///   tries its checkpoint, which is refused (the run ended); a refused
///   upload keeps what wasn't sent as a patch in `~/.coderhelm/kept`, named
///   in the run's log. `cancelled` only quiets the "moved to the cloud"
///   notice, which Stop never shows.
/// - 0.1.13 to 0.1.18 (no `cancelled` field, no kept patches): Stop ends
///   Claude the same way and the refused checkpoint ends the round as
///   moved on. These runners delete the copy whatever the verdict
///   (`epoch_moved` did the same), so their unsent work is not kept.
///
/// On every version the work ends, nothing it sends afterwards lands, the
/// lease is given back, and the run is never offered again: it has left
/// the person's queue and its status is cancelled.
#[tokio::test]
async fn a_cancelled_run_ends_on_the_machine_too_and_is_never_offered_again() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUNS1", "SHOP-500").await;
    f.store.put(
        "main",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("META")),
            ("github_install_id", json!(7)),
        ],
    );
    let (_, v) = poll(&state, &tok, beat()).await;
    let offer = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    let (s, c) = read(
        super::runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path("RUNS1".into()),
            Json(ClaimRequest { offer_id: offer }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{c}");
    let mut b = beat();
    b.held = vec![HeldRun {
        run_id: "RUNS1".into(),
        round: 1,
        epoch: 1,
        acked_seq: 0,
        alive: true,
        interrupted: false,
    }];
    let (_, v) = poll(&state, &tok, b.clone()).await;
    assert_eq!(v["leases"][0]["verdict"], "held", "{v}");

    let (s, v) = cancel(&state, &tok, "RUNS1").await;
    assert_eq!(
        (s, &v["status"]),
        (StatusCode::OK, &json!("cancelled")),
        "{v}"
    );
    // Work on it isn't taken any more, before the machine even heard.
    assert!(super::runner::held_run(
        &state,
        &super::runner::caller(&state, &bearer(&tok)).await.unwrap(),
        "RUNS1",
        1,
        1
    )
    .await
    .is_err());
    // The machine hears at its next poll, and gives it up.
    let (_, v) = poll(&state, &tok, b).await;
    assert_eq!(v["leases"][0]["verdict"], "stop", "{v}");
    assert_eq!(v["leases"][0]["cancelled"], true);
    let t = tables(&state);
    assert!(t.work(TEAM, PRIYA, "RUNS1").await.unwrap().is_none());
    let rec = t.run_local(TEAM, "RUNS1").await.unwrap().unwrap();
    assert!(rec.lease.holder.is_empty(), "{:?}", rec.lease);
    let (_, v) = poll(&state, &tok, beat()).await;
    assert!(v["offers"].as_array().is_none_or(|o| o.is_empty()), "{v}");

    // Once is enough: there is nothing left to cancel.
    let (s, v) = cancel(&state, &tok, "RUNS1").await;
    assert_eq!(s, StatusCode::CONFLICT);
    assert!(v["message"].as_str().unwrap().contains("nothing to cancel"));
}

#[tokio::test]
async fn a_run_cancelled_while_it_waits_leaves_the_queue() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUNS2", "SHOP-501").await;
    assert_eq!(cancel(&state, &tok, "RUNS2").await.0, StatusCode::OK);
    let (_, v) = poll(&state, &tok, beat()).await;
    assert!(v["offers"].as_array().is_none_or(|o| o.is_empty()), "{v}");
    assert!(tables(&state)
        .work(TEAM, PRIYA, "RUNS2")
        .await
        .unwrap()
        .is_none());
}

/// `coderhelm start` goes through the one start: a ticket that has a run
/// answers with it, and one that ended starts once more on this machine.
#[tokio::test]
async fn a_ticket_starts_from_the_terminal_and_one_at_work_is_shown() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let set = |status: &str| {
        put_run(
            &f,
            "RUNS8",
            status,
            &[
                ("repo", json!("larkspur/checkout")),
                ("ticket_source", json!("jira")),
                ("installation_id", json!(7)),
                ("assignee_id", json!(PRIYA)),
                ("updated_at", json!(chrono::Utc::now().to_rfc3339())),
            ],
        )
    };
    f.store.put(
        "main",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("META")),
            ("github_install_id", json!(7)),
        ],
    );
    let start = |ticket: &'static str| {
        let (state, tok) = (state.clone(), tok.clone());
        async move {
            let ask = runner_api::steer::StartPost {
                ticket: ticket.into(),
            };
            read(steer::start(State(state), bearer(&tok), Json(ask)).await).await
        }
    };
    set("running");
    let (s, v) = start("SHOP-1").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["said"], "CoderHelm is already working on SHOP-1.");
    for bad in ["", "Show the order total"] {
        let (s, v) = start(bad).await;
        assert_eq!(s, StatusCode::BAD_REQUEST, "{bad}: {v}");
    }
    // One that waits for its machine is the ticket's run for as long as it
    // may wait: nothing starts beside it, and it counts as no start.
    let now = chrono::Utc::now();
    put_run(
        &f,
        "RUNS8",
        "running",
        &[
            ("repo", json!("larkspur/checkout")),
            ("ticket_source", json!("jira")),
            ("installation_id", json!(7)),
            ("assignee_id", json!(PRIYA)),
            ("local_state", json!("waiting_for_machine")),
            ("local_fallback_at", json!(now.timestamp() + 7200)),
            (
                "updated_at",
                json!((now - chrono::Duration::hours(4)).to_rfc3339()),
            ),
        ],
    );
    let counted = || {
        let of = |t: &str| f.store.rows(t).into_iter();
        ["main", "settings"]
            .into_iter()
            .flat_map(of)
            .filter(|r| r["sk"].to_string().contains("STARTRATE#"))
            .count()
    };
    let sent = f.store.sent().len();
    let (s, v) = start("SHOP-1").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(
        v["said"],
        "SHOP-1 already has a run. It waits for a machine."
    );
    assert_eq!(f.store.sent().len(), sent);
    assert_eq!(f.store.rows("runs").len(), 1);
    assert_eq!(counted(), 0);
    set("failed");
    let (s, v) = start("SHOP-1").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(
        v["said"],
        "Starting SHOP-1 on this machine. It shows here within a minute."
    );
    assert_eq!(counted(), 1);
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
    assert_eq!(
        rows(&state, &tok, "RUNS9", false).await[0]["status"],
        "retried"
    );
    assert_eq!(retry("").await.0, StatusCode::CONFLICT);
}

#[tokio::test]
async fn an_interrupted_run_waits_on_its_machine_and_never_goes_on_by_itself() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUNS3", "SHOP-502").await;
    f.store.put(
        "main",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("META")),
            ("github_install_id", json!(7)),
        ],
    );
    let (_, v) = poll(&state, &tok, beat()).await;
    let offer = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    let claim = super::runner::claim(
        State(state.clone()),
        bearer(&tok),
        Path("RUNS3".into()),
        Json(ClaimRequest { offer_id: offer }),
    );
    assert_eq!(read(claim.await).await.0, StatusCode::OK);
    let held = |interrupted: bool| {
        let mut b = beat();
        b.held = vec![HeldRun {
            run_id: "RUNS3".into(),
            round: 1,
            epoch: 1,
            acked_seq: 0,
            alive: true,
            interrupted,
        }];
        b
    };
    // The run's page and the terminal say it waits, and that it goes on.
    poll(&state, &tok, held(true)).await;
    assert_eq!(
        rows(&state, &tok, "RUNS3", false).await[0]["interrupted"],
        true
    );
    poll(&state, &tok, held(false)).await;
    assert!(rows(&state, &tok, "RUNS3", false).await[0]["interrupted"].is_null());

    // The machine restarted while it waited: the round is offered to this
    // machine again, only for a yes, and the cloud never takes it.
    let done = super::runner::finish(
        State(state.clone()),
        bearer(&tok),
        Path("RUNS3".into()),
        Json(runner_api::run::FinishRequest {
            round: 1,
            epoch: 1,
            outcome: runner_api::run::Outcome::Stopped,
            code: "R-INTERRUPTED".into(),
            resets_at: String::new(),
            readiness: None,
        }),
    );
    let (s, v) = read(done.await).await;
    assert_eq!((s, &v["next"]), (StatusCode::OK, &json!("waiting")), "{v}");
    let w = tables(&state)
        .work(TEAM, PRIYA, "RUNS3")
        .await
        .unwrap()
        .unwrap();
    assert!(w.ask && w.fallback_at == 0 && w.hold_until == 0, "{w:?}");
    let (_, v) = poll(&state, &tok, beat()).await;
    assert_eq!(v["offers"][0]["ask"], true, "{v}");
    let rec = tables(&state)
        .run_local(TEAM, "RUNS3")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        rec.state,
        Some(runner_api::machines::LocalState::AwaitingStart)
    );
}

/// A command typed, or a key pressed on the screen, is the person using
/// CoderHelm: an email that waits isn't needed. The screen reading on by
/// itself, with nobody there, isn't.
#[tokio::test]
async fn only_someone_typing_counts_as_there() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    put_run(&f, "RUN1", "running", &[("assignee_id", json!(PRIYA))]);
    let table = &state.config.settings_table_name;
    let there = || async {
        let at = common::local_runs::seen::active_at(&state.dynamo, table, TEAM, PRIYA).await;
        let sk = format!("PERSON_ACTIVE#{PRIYA}");
        let never = [
            ("pk", json!(TEAM)),
            ("sk", json!(sk)),
            ("seen_at", json!(0)),
        ];
        f.store.put(table, &never);
        at > 0
    };
    let list = |mine: bool, active: &str| Which {
        ids: mine.then(|| "RUN1".to_string()),
        mine: mine.then(|| "1".to_string()),
        q: None,
        active: Some(active.to_string()),
    };
    for (which, counts) in [
        (list(true, ""), false),
        (list(true, "1"), true),
        // The team's list: only ever a command.
        (list(false, ""), true),
    ] {
        let r = steer::team_runs(State(state.clone()), bearer(&tok), Query(which)).await;
        assert_eq!((r.status(), there().await), (StatusCode::OK, counts));
    }
    for (active, counts) in [("", false), ("1", true)] {
        let q = steer::After {
            after: Some(String::new()),
            active: Some(active.to_string()),
        };
        let r = steer::conversation(
            State(state.clone()),
            bearer(&tok),
            Path("RUN1".into()),
            Query(q),
        )
        .await;
        assert_eq!((r.status(), there().await), (StatusCode::OK, counts));
    }
}

async fn found(state: &AppState, tok: &str, q: &str) -> Vec<Value> {
    let which = Which {
        q: (!q.is_empty()).then(|| q.to_string()),
        ..Default::default()
    };
    let (s, v) =
        read(steer::team_runs(State(state.clone()), bearer(tok), Query(which)).await).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    v["runs"].as_array().unwrap().clone()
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
