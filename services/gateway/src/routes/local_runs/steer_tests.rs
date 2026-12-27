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
use super::tests::{bearer, beat, claims, enrol, poll, read, seed_run, setup, PRIYA, SAM, TEAM};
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

/// Retry on an older run while another run of the ticket works or waits: it
/// names that run, and starts nothing.
#[tokio::test]
async fn retry_beside_another_run_of_the_ticket_names_it() {
    use crate::routes::api::{retry_run, RetryWhere};
    let (f, state) = setup().await;
    let now = chrono::Utc::now();
    let old = (now - chrono::Duration::hours(4)).to_rfc3339();
    let put = |id: &str, status: &str, local: &str, at: &str| {
        put_run(
            &f,
            id,
            status,
            &[
                ("repo", json!("larkspur/checkout")),
                ("ticket_source", json!("jira")),
                ("installation_id", json!(7)),
                ("local_state", json!(local)),
                ("local_fallback_at", json!(now.timestamp() + 7200)),
                ("updated_at", json!(at)),
            ],
        )
    };
    let press = || async {
        let r = retry_run(
            State(state.clone()),
            axum::Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Path("RUNR1".into()),
            Query(RetryWhere { run_where: None }),
        );
        let no = r.await.err()?;
        Some((no.run_id.unwrap_or_default(), no.why.unwrap_or_default()))
    };
    put("RUNR1", "failed", "", &old);
    let sent = f.store.sent().len();
    for (status, local, at, says) in [
        ("running", "", now.to_rfc3339(), "Another run works"),
        ("running", "limit", old.clone(), "Claude plan to reset"),
        ("needs_input", "", old.clone(), "Answer it, or close it"),
    ] {
        put("RUNR2", status, local, &at);
        let said = press().await;
        let (run, why) = said.clone().unwrap_or_default();
        assert_eq!(run, "RUNR2", "{status} {local}: {said:?}");
        assert!(why.contains(says), "{status} {local}: {why}");
    }
    assert_eq!(f.store.sent().len(), sent, "nothing started");
    // One that ended, or died long ago, stands in nobody's way.
    put("RUNR2", "running", "", &old);
    assert_eq!(press().await, None);
    assert_eq!(f.store.sent().len(), sent + 1);
}

/// A run that ended because nobody did what it waited for: Retry goes on with
/// the same run and what its machine sent, once.
#[tokio::test]
async fn retry_goes_on_with_a_run_that_waited_too_long() {
    use crate::routes::api::{retry_run, RetryWhere};
    let (f, state) = setup().await;
    let at = chrono::Utc::now().to_rfc3339();
    for (id, status, local, moves) in [
        ("RUNW1", "failed", "awaiting_start", 1),
        ("RUNW2", "failed", "held_files", 0),
        ("RUNW3", "completed", "awaiting_start", 1),
    ] {
        seed_run(&f, &state, id, id).await;
        let text = |v: &str| aws_sdk_dynamodb::types::AttributeValue::S(v.into());
        let sets = [
            ("status", text(status)),
            ("executor", text("local")),
            ("local_state", text(local)),
            ("local_checkpoint", text("the work")),
            ("local_wait_ended", text(&at)),
            ("error_message", text("waited")),
        ];
        tables(&state).set_run(TEAM, id, &sets).await.unwrap();
        let press = || {
            retry_run(
                State(state.clone()),
                axum::Extension(claims(PRIYA, "member", Some("priya-raman"))),
                Path(id.into()),
                Query(RetryWhere { run_where: None }),
            )
        };
        let before = f.store.sent().len();
        let said = press().await;
        assert!(said.is_ok(), "{id}: {:?}", said.err());
        let run = row(&f, id);
        assert_eq!(run["status"], "running", "{run}");
        assert_eq!(run["local_state"], local, "{run}");
        assert_eq!(run["local_checkpoint"], "the work", "{run}");
        assert!(run["error_message"].is_null(), "{run}");
        let sent = f.store.sent()[before..].to_vec();
        assert_eq!(sent.len(), moves, "{id}: {sent:?}");
        for m in sent {
            assert!(m.contains("override_cloud") && m.contains(id), "{m}");
        }
        assert!(press().await.is_err(), "{id}: it goes on already");
        assert_eq!(f.store.sent().len(), before + moves, "{id}");
    }
}

/// No machine is offered a run whose wait ended.
#[tokio::test]
async fn a_run_whose_wait_ended_is_offered_to_nobody() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUNW4", "SHOP-504").await;
    let text = |v: &str| aws_sdk_dynamodb::types::AttributeValue::S(v.into());
    let sets = [
        ("status", text("failed")),
        ("local_wait_ended", text("then")),
    ];
    tables(&state).set_run(TEAM, "RUNW4", &sets).await.unwrap();
    let (_, v) = poll(&state, &tok, beat()).await;
    let none = v["offers"].as_array().is_none_or(Vec::is_empty);
    assert!(none, "{v}");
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
    // Its page names no time at which the cloud takes it, and it holds its
    // ticket for 3 days.
    let run = row(&f, "RUNS3");
    assert_eq!(run["local_fallback_at"], 0, "{run}");
    let notes = run["progress_notes"].to_string();
    assert!(notes.contains("It waits up to 3 days"), "{notes}");
    assert_eq!(idle_in(&state, "RUNS3", 71).await, 0);
    assert_eq!(idle_in(&state, "RUNS3", 73).await, 73);
}

/// The machine sent work before its round was interrupted: a start there
/// begins the round again, so the page and the Activity say that only the
/// cloud goes on from that work.
#[tokio::test]
async fn an_interrupted_run_says_that_its_work_goes_on_in_the_cloud() {
    let (f, state) = setup().await;
    let me = || axum::Extension(claims(PRIYA, "member", Some("priya-raman")));
    let text = |v: &str| aws_sdk_dynamodb::types::AttributeValue::S(v.into());
    for (run, sent) in [("RUNI1", "the work"), ("RUNI2", "")] {
        let sets = [("local_checkpoint", text(sent))];
        let stopped = runner_api::run::Outcome::Stopped;
        let tok = ends(&f, &state, run, &sets, stopped, String::new()).await;
        let has = !sent.is_empty();
        let notes = row(&f, run)["progress_notes"].to_string();
        assert_eq!(notes.contains("from the work it sent"), has, "{notes}");
        let (s, v) =
            read(super::dash::run_local(State(state.clone()), me(), Path(run.into())).await).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        assert_eq!(v["work_sent"] == true, has, "{v}");
        let (_, v) = poll(&state, &tok, beat()).await;
        let offers = v["offers"].as_array().unwrap();
        let mine = offers.iter().find(|o| o["run_id"] == run).unwrap();
        let claim = super::runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path(run.into()),
            Json(ClaimRequest {
                offer_id: mine["offer_id"].as_str().unwrap().into(),
            }),
        );
        let (s, v) = read(claim.await).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        // It begins from the commit the round began from, and nothing in
        // what it gets names the work.
        assert_eq!(v["brief"]["base_sha"], super::tests::BASE, "{v}");
        assert!(!v.to_string().contains("the work"), "{v}");
    }
}

fn row(f: &fake_aws::Fake, run: &str) -> Value {
    let mut rows = f.store.rows("runs").into_iter();
    rows.find(|r| r["run_id"] == run).unwrap()
}

/// How long the run will count as idle in `hours` hours.
async fn idle_in(state: &std::sync::Arc<crate::AppState>, run: &str, hours: i64) -> i64 {
    let Ok(item) = super::dash::run_item(state, TEAM, run).await else {
        panic!("{run} is gone")
    };
    let then = chrono::Utc::now() + chrono::Duration::hours(hours) + chrono::Duration::minutes(1);
    common::local_runs::store::idle_hours(&item, then)
}

/// The run's first round, claimed by Priya's machine and ended so.
async fn ends(
    f: &fake_aws::Fake,
    state: &std::sync::Arc<crate::AppState>,
    run: &str,
    sets: &[(&str, aws_sdk_dynamodb::types::AttributeValue)],
    outcome: runner_api::run::Outcome,
    resets_at: String,
) -> String {
    let (tok, _, _) = enrol(state, "Priya's MacBook").await;
    seed_run(f, state, run, run).await;
    let t = tables(state);
    let mut w = t.work(TEAM, PRIYA, run).await.unwrap().unwrap();
    // The hand-off's own wait is nearly over.
    w.fallback_at = super::now() + 60;
    t.put_work(&w).await.unwrap();
    let (_, v) = poll(state, &tok, beat()).await;
    let offer_id = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    let claim = super::runner::claim(
        State(state.clone()),
        bearer(&tok),
        Path(run.into()),
        Json(ClaimRequest { offer_id }),
    );
    assert_eq!(read(claim.await).await.0, StatusCode::OK);
    t.set_run(TEAM, run, sets).await.unwrap();
    let done = super::runner::finish(
        State(state.clone()),
        bearer(&tok),
        Path(run.into()),
        Json(runner_api::run::FinishRequest {
            round: 1,
            epoch: 1,
            code: match outcome {
                runner_api::run::Outcome::Stopped => "R-INTERRUPTED".into(),
                _ => String::new(),
            },
            outcome,
            resets_at,
            readiness: None,
        }),
    );
    let (s, v) = read(done.await).await;
    assert_eq!((s, &v["next"]), (StatusCode::OK, &json!("waiting")), "{v}");
    tok
}

/// Its person chose to wait for their plan's reset: the cloud takes the run
/// only when no machine did after that, and the ticket is held until then.
#[tokio::test]
async fn a_run_at_its_plans_limit_waits_for_the_reset() {
    let (f, state) = setup().await;
    let resets = chrono::Utc::now() + chrono::Duration::hours(5);
    let limit = runner_api::run::Outcome::Limit;
    ends(&f, &state, "RUNL5", &[], limit, resets.to_rfc3339()).await;
    let work = tables(&state).work(TEAM, PRIYA, "RUNL5").await;
    let w = work.unwrap().unwrap();
    assert!(w.hold_until >= resets.timestamp(), "{w:?}");
    assert!(w.due_at() > w.hold_until, "the cloud comes after: {w:?}");
    assert_eq!(row(&f, "RUNL5")["local_fallback_at"], json!(w.due_at()));
    assert_eq!(idle_in(&state, "RUNL5", 5).await, 0);
    assert!(idle_in(&state, "RUNL5", 24 * 9).await > 2, "never for good");
}

/// A round that ended on its question waits as any run that asks: it can be
/// answered.
#[tokio::test]
async fn a_run_that_asked_on_a_machine_can_be_answered() {
    let (f, state) = setup().await;
    let asked =
        json!({"questions": [{"id": "q1", "question": "Which currency does the total use?"}]});
    let text = |v: &str| aws_sdk_dynamodb::types::AttributeValue::S(v.into());
    let sets = [
        ("questions", text(&asked.to_string())),
        ("local_handback", text("product_decision")),
        ("local_state", text("needs_answer")),
    ];
    let parked = runner_api::run::Outcome::Parked;
    ends(&f, &state, "RUNQ5", &sets, parked, String::new()).await;
    let run = row(&f, "RUNQ5");
    let status = run["status"].as_str().unwrap();
    let no = crate::routes::run_answer::not_answerable(status, true);
    assert_eq!(no, None, "{run}");
    assert_eq!(run["local_state"], "needs_answer");
    let on = run["waiting_on"].to_string();
    assert!(on.contains("Which currency"), "{on}");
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
