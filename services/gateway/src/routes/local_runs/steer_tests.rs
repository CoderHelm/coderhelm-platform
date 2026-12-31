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
        ..Default::default()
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

/// A row says since when its round waits, not since when its run is there,
/// and its place as the machine is offered them: what it can't take now has
/// none and holds nobody up.
#[tokio::test]
async fn a_waiting_run_says_since_when_and_its_place() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let t = tables(&state);
    let full = || runner_api::poll::PollRequest {
        free_slots: 0,
        ..beat()
    };
    poll(&state, &tok, full()).await;
    let ids = ["RUNA", "RUNB", "RUNC", "RUND", "RUNE"];
    for id in ids {
        seed_run(&f, &state, id, id).await;
        let sets = [
            ("executor", text("local")),
            ("local_state", text("queued")),
            ("runner_machine", text("Priya's MacBook")),
            ("created_at", text(&hence(-9))),
        ];
        t.set_run(TEAM, id, &sets).await.unwrap();
    }
    let made = |h: i64, of: &'static str| {
        let t = tables(&state);
        async move {
            let mut w = t.work(TEAM, PRIYA, of).await.unwrap().unwrap();
            w.created_at = hence(h);
            w
        }
    };
    let newer = made(-1, "RUNA").await;
    t.put_work(&newer).await.unwrap();
    let older = made(-2, "RUNB").await;
    t.put_work(&older).await.unwrap();
    // The newest of all, but on an open pull request.
    let mut fix = made(0, "RUNC").await;
    fix.follow_up = true;
    t.put_work(&fix).await.unwrap();
    // Older than the others: held back, and for another machine.
    let mut held = made(-5, "RUND").await;
    (held.fallback_at, held.hold_until) = (super::now() + 7200, super::now() + 3600);
    t.put_work(&held).await.unwrap();
    let mut there = made(-6, "RUNE").await;
    there.target_device = "dev_other".into();
    t.put_work(&there).await.unwrap();
    let r = rows(&state, &tok, &ids.join(","), false).await;
    let places: Vec<u64> = r.iter().map(|x| x["place"].as_u64().unwrap_or(0)).collect();
    assert_eq!(places, [3, 2, 1, 0, 0], "{r:?}");
    assert_eq!(r[0]["waits_since"], json!(newer.created_at));
    assert_eq!(r[4]["waits_since"], json!(there.created_at));
    assert_ne!(r[0]["waits_since"], r[0]["started_at"]);
    // With room it is offered them in just this order.
    let (_, v) = poll(&state, &tok, beat()).await;
    assert_eq!(v["offers"][0]["run_id"], "RUNC", "{v}");
    let r = rows(&state, &tok, "RUNA,RUNB,RUNC", false).await;
    let places: Vec<u64> = r.iter().map(|x| x["place"].as_u64().unwrap_or(0)).collect();
    assert_eq!(places, [2, 1, 0], "{r:?}");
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

/// The machine's beat reads the run between the cancel's two writes, the
/// status and the lease's epoch: the lease is given back all the same, since
/// the machine asks no more. A run that goes on again keeps its lease.
#[tokio::test]
async fn a_beat_in_the_middle_of_a_cancel_leaves_no_lease() {
    for (status, given_back) in [("cancelled", true), ("running", false)] {
        let (f, state) = setup().await;
        let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
        let c = super::runner::caller(&state, &bearer(&tok)).await.unwrap();
        let until = chrono::Utc::now().timestamp() + runner_api::LEASE_SECS;
        put_run(
            &f,
            "RUNS3",
            status,
            &[
                ("executor", json!("local")),
                ("cancel_asked_at", json!(until - runner_api::LEASE_SECS)),
                ("lease_holder", json!(c.holder())),
                ("lease_epoch", json!(2)),
                ("lease_until", json!(until)),
            ],
        );
        let read_before = common::local_runs::lease::Lease {
            epoch: 1,
            holder: c.holder(),
            until,
        };
        let t = tables(&state);
        super::runner::give_up(&state, &t, &c, "RUNS3", &read_before).await;
        let rec = t.run_local(TEAM, "RUNS3").await.unwrap().unwrap();
        assert_eq!(rec.lease.holder.is_empty(), given_back, "{:?}", rec.lease);
        let row = f.store.rows("runs");
        let row = row.iter().find(|r| r["run_id"] == "RUNS3").unwrap();
        let stopped = row.get("cancel_stopped_at").is_some_and(|v| !v.is_null());
        assert_eq!(stopped, given_back, "{row}");
    }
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
        let sets = [
            ("status", text(status)),
            ("executor", text("local")),
            ("local_state", text(local)),
            ("local_checkpoint", text("the work")),
            common::local_runs::sent::opened(&["the work", "older work"]),
            ("local_wait_ended", text(&at)),
            ("error_message", text("waited")),
            ("pr_outcome", text("")),
        ];
        tables(&state).set_run(TEAM, id, &sets).await.unwrap();
        let inc = aws_sdk_dynamodb::types::AttributeValue::M(Default::default());
        let sets = [("round_incomplete", inc)];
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
        let rec = tables(&state).run_local(TEAM, id).await.unwrap().unwrap();
        assert_eq!(rec.kept.open(), ["the work", "older work"], "{run}");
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

fn text(v: &str) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::S(v.into())
}

/// `hours` from now, as a run keeps a time.
fn hence(hours: i64) -> String {
    (chrono::Utc::now() + chrono::Duration::hours(hours)).to_rfc3339()
}

/// Retry doesn't go on with a run that waited too long once something else
/// did: a new run in its place, its round in the cloud, or its pull request's
/// end.
#[tokio::test]
async fn retry_leaves_a_wait_alone_that_is_over() {
    use crate::routes::api::{retry_run, RetryWhere};
    let (f, state) = setup().await;
    let put = |id: &str, status: &str, more: &[(&str, Value)]| {
        let mut all = vec![
            ("repo", json!("larkspur/checkout")),
            ("ticket_source", json!("jira")),
            ("installation_id", json!(7)),
            ("executor", json!("local")),
            ("local_state", json!("awaiting_start")),
            ("local_round", json!(1)),
            ("local_wait_ended", json!(hence(-1))),
        ];
        all.extend(more.iter().cloned());
        put_run(&f, id, status, &all);
    };
    let inc = ("round_incomplete", json!({"kind": "ci_fix"}));
    let closed = ("pr_outcome", json!("closed"));
    let pr = ("pr_number", json!(7));
    // An older gateway's Retry started another run and left the time on it.
    put("RUNO1", "retried", &[]);
    put("RUNO2", "completed", std::slice::from_ref(&pr));
    put(
        "RUNO3",
        "completed",
        &[pr.clone(), inc.clone(), closed.clone()],
    );
    put("RUNO4", "failed", &[pr, closed]);
    for (id, says) in [
        ("RUNO1", ""),
        ("RUNO2", ""),
        ("RUNO3", "pull request was closed"),
        ("RUNO4", "pull request was closed"),
    ] {
        let was = row(&f, id)["status"].clone();
        let r = retry_run(
            State(state.clone()),
            axum::Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Path(id.into()),
            Query(RetryWhere { run_where: None }),
        );
        let why = match r.await {
            Err(no) => no.why.unwrap_or_default(),
            Ok(_) => panic!("{id} went on: {}", row(&f, id)),
        };
        assert!(why.contains(says), "{id}: {why}");
        assert_eq!(row(&f, id)["status"], was, "{id}");
    }
    assert_eq!(f.store.sent().len(), 0);
}

/// No machine is offered a round its run ended with. One that a review or a
/// red check began since is offered, also before the run says so.
#[tokio::test]
async fn a_round_its_run_ended_with_is_offered_to_nobody() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let t = tables(&state);
    for (id, status, ended, follows, offered) in [
        ("RUNW4", "failed", "then", false, false),
        ("RUNW5", "completed", &*hence(1), true, false),
        ("RUNW6", "completed", &*hence(-1), true, true),
        // The cloud works on it since, for another comment.
        ("RUNW7", "running", &*hence(1), true, false),
        ("RUNW8", "failed", "", false, false),
        ("RUNW9", "failed", "", true, true),
        ("RUNX1", "retried", "", false, false),
        ("RUNX2", "retried", "", true, false),
    ] {
        seed_run(&f, &state, id, id).await;
        let mut w = t.work(TEAM, PRIYA, id).await.unwrap().unwrap();
        w.follow_up = follows;
        t.put_work(&w).await.unwrap();
        let sets = [
            ("status", text(status)),
            ("local_wait_ended", text(ended)),
            ("updated_at", text(&hence(1))),
        ];
        t.set_run(TEAM, id, &sets).await.unwrap();
        let (_, v) = poll(&state, &tok, beat()).await;
        let offers = v["offers"].as_array().cloned().unwrap_or_default();
        let got = offers.iter().any(|o| o["run_id"] == id);
        assert_eq!(got, offered, "{id} {status}: {v}");
        // Off the queue, what Retry goes on with stays on the run.
        let left = t.work(TEAM, PRIYA, id).await.unwrap();
        assert_eq!(left.is_some(), offered, "{id}");
        let kept = !row(&f, id)["local_ended_round"].is_null();
        assert_eq!(kept, ["RUNW5", "RUNW7"].contains(&id), "{id}");
        t.delete_work(TEAM, PRIYA, id).await.unwrap();
    }
    // One that a review began after Retry had started another run is.
    seed_run(&f, &state, "RUNX4", "SHOP-505").await;
    let mut w = t.work(TEAM, PRIYA, "RUNX4").await.unwrap().unwrap();
    (w.follow_up, w.since_retry) = (true, true);
    t.put_work(&w).await.unwrap();
    let sets = [("status", text("retried")), ("updated_at", text(&hence(1)))];
    t.set_run(TEAM, "RUNX4", &sets).await.unwrap();
    let (_, v) = poll(&state, &tok, beat()).await;
    assert_eq!(v["offers"][0]["run_id"], "RUNX4", "{v}");
    t.delete_work(TEAM, PRIYA, "RUNX4").await.unwrap();
    // Nor does one that was offered begin.
    seed_run(&f, &state, "RUNX3", "SHOP-504").await;
    let (_, v) = poll(&state, &tok, beat()).await;
    let offer_id = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    let sets = [("status", text("failed"))];
    t.set_run(TEAM, "RUNX3", &sets).await.unwrap();
    let claim = super::runner::claim(
        State(state.clone()),
        bearer(&tok),
        Path("RUNX3".into()),
        Json(ClaimRequest { offer_id }),
    );
    let (s, v) = read(claim.await).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
}

/// A round that was changed or replaced since it was read is neither offered,
/// taken nor removed as it was.
#[tokio::test]
async fn a_round_that_changed_since_it_was_read_is_left_alone() {
    use common::local_runs::store::Write;
    let (f, state) = setup().await;
    let t = tables(&state);
    seed_run(&f, &state, "RUNZ1", "SHOP-506").await;
    let read = || async { t.work(TEAM, PRIYA, "RUNZ1").await.unwrap().unwrap() };
    let was = read().await;
    let mut more = was.clone();
    more.triggers = vec!["review:2".into()];
    assert_eq!(t.renew_work(&more).await.unwrap(), Write::Done);
    let at = super::now();
    let offered = t.offer(&was, "dev-1", "O1", at + 60, at).await.unwrap();
    assert_eq!(offered, Write::Refused);
    let offered = t.offer(&read().await, "dev-1", "O1", at + 60, at).await;
    assert_eq!(offered.unwrap(), Write::Done);
    let taken = t.take_offer(&more, "dev-1", "O1", at).await.unwrap();
    assert_eq!(taken, Write::Refused);
    assert_eq!(t.renew_work(&more).await.unwrap(), Write::Refused);
    let replaced = t.replace_work(&more, Some(&was)).await.unwrap();
    assert_eq!(replaced, Write::Refused);
    assert_eq!(t.replace_work(&more, None).await.unwrap(), Write::Refused);
    assert_eq!(t.drop_work(&was).await.unwrap(), Write::Refused);
    let now = read().await;
    assert_eq!((now.state.as_str(), now.triggers.len()), ("offered", 1));
    assert_eq!(t.drop_work(&now).await.unwrap(), Write::Done);
    assert!(t.work(TEAM, PRIYA, "RUNZ1").await.unwrap().is_none());
}

/// A pull request closed and opened again holds nothing up any more.
#[tokio::test]
async fn a_pull_request_opened_again_is_not_over() {
    use crate::routes::github_webhook::open_again;
    let (f, state) = setup().await;
    for (id, repo, outcome) in [
        ("RUNY1", "larkspur/checkout", "closed"),
        ("RUNY2", "larkspur/billing", "merged"),
    ] {
        let more = [
            ("repo", json!(repo)),
            ("team_repo", json!(format!("{TEAM}#{repo}"))),
            ("pr_number", json!(7)),
            ("pr_outcome", json!(outcome)),
        ];
        put_run(&f, id, "completed", &more);
        let (owner, name) = repo.split_once('/').unwrap();
        let payload = json!({"repository": {"name": name, "owner": {"login": owner}},
            "pull_request": {"number": 7, "user": {"login": "coderhelm[bot]"}}});
        open_again(&state, TEAM, &payload).await;
    }
    assert!(row(&f, "RUNY1")["pr_outcome"].is_null());
    assert_eq!(row(&f, "RUNY2")["pr_outcome"], "merged");
}

/// A pull request that is merged or closed takes the round its run kept with
/// it: nobody goes on with that one any more.
#[tokio::test]
async fn a_merged_or_closed_pull_request_ends_the_round_its_run_kept() {
    use crate::routes::github_webhook::handle_pull_request;
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let t = tables(&state);
    for (id, number, merged) in [("RUNV1", 21, true), ("RUNV2", 22, false)] {
        seed_run(&f, &state, id, id).await;
        let mut w = t.work(TEAM, PRIYA, id).await.unwrap().unwrap();
        w.follow_up = true;
        t.put_work(&w).await.unwrap();
        let mut item = row(&f, id);
        for (k, v) in [
            ("status", json!("completed")),
            ("repo", json!("larkspur/checkout")),
            ("team_repo", json!(format!("{TEAM}#larkspur/checkout"))),
            ("pr_number", json!(number)),
            ("local_wait_ended", json!(hence(1))),
            ("updated_at", json!(hence(1))),
        ] {
            item[k] = v;
        }
        let item: Vec<_> = item.as_object().unwrap().iter().collect();
        let item: Vec<_> = item
            .iter()
            .map(|(k, v)| (k.as_str(), (*v).clone()))
            .collect();
        f.store.put("runs", &item);
        // The merged one also has work of its machine that is on no branch.
        if merged {
            let open = common::local_runs::sent::opened(&["the work"]);
            t.set_run(TEAM, id, &[open]).await.unwrap();
        }
        poll(&state, &tok, beat()).await;
        assert!(!row(&f, id)["local_ended_round"].is_null(), "{id} kept it");

        let payload = json!({"action": "closed", "sender": {"login": "priya-raman"},
            "repository": {"name": "checkout", "full_name": "larkspur/checkout",
                "owner": {"login": "larkspur"}},
            "pull_request": {"number": number, "merged": merged, "title": "Show the total",
                "user": {"login": "coderhelm[bot]"}, "head": {"ref": "coderhelm/shop-1"},
                "merged_at": merged.then(|| hence(0)), "closed_at": hence(0)}});
        handle_pull_request(&state, &payload, 42, TEAM, id)
            .await
            .unwrap();
        let after = row(&f, id);
        assert_eq!(
            after["pr_outcome"],
            if merged { "merged" } else { "closed" },
            "{id}"
        );
        assert!(after["local_ended_round"].is_null(), "{id}: {after}");
        let sent = f.store.sent();
        let told = |m: &String| m.contains("pull_closed") && m.contains(id);
        assert_eq!(sent.iter().any(told), merged, "{id}: {sent:?}");
    }
}

/// Whatever goes on with a run takes away that its wait ended.
#[tokio::test]
async fn a_run_that_goes_on_has_no_ended_wait() {
    use runner_api::machines::{Executor, LocalState, RouteReason};
    let (f, state) = setup().await;
    let t = tables(&state);
    let why = RouteReason::AssigneeRunner;
    for (n, to) in [
        Some((Executor::Local, Some(LocalState::Queued))),
        Some((Executor::Local, Some(LocalState::Checking))),
        Some((Executor::Cloud, None)),
        None,
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("RUNG{n}");
        seed_run(&f, &state, &id, &id).await;
        let sets = [("local_wait_ended", text(&hence(-1)))];
        t.set_run(TEAM, &id, &sets).await.unwrap();
        match to {
            Some((e, st)) => t.set_route(TEAM, &id, e, why, st).await.unwrap(),
            None => {
                let now = super::now();
                t.take_over(TEAM, &id, 0, "cloud:move", now, &[])
                    .await
                    .unwrap();
            }
        }
        assert!(row(&f, &id)["local_wait_ended"].is_null(), "{to:?}");
    }
}

/// Start gives the machine as long as any to take the round, and a run that
/// ended meanwhile isn't started.
#[tokio::test]
async fn a_start_counts_from_when_it_was_pressed() {
    let (f, state) = setup().await;
    let stopped = runner_api::run::Outcome::Stopped;
    ends(&f, &state, "RUNP1", &[], stopped, String::new()).await;
    let set = |k: &'static str, v: String| {
        let t = tables(&state);
        async move { t.set_run(TEAM, "RUNP1", &[(k, text(&v))]).await.unwrap() }
    };
    let press = || {
        let me = axum::Extension(claims(PRIYA, "member", Some("priya-raman")));
        super::dash::run_start(
            State(state.clone()),
            me,
            Path("RUNP1".into()),
            Default::default(),
        )
    };
    set("updated_at", hence(-71)).await;
    let (s, v) = read(press().await).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(idle_in(&state, "RUNP1", 5).await, 0, "{}", row(&f, "RUNP1"));
    set("status", "failed".into()).await;
    set("local_state", "awaiting_start".into()).await;
    let (s, v) = read(press().await).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
}

/// A round its person interrupted and left, on a machine that stays on: after
/// 3 days the machine is told to stop, sends what it has, and the run ends as
/// any that waited so long. Nothing stops one that is told something.
#[tokio::test]
async fn an_interrupted_round_ends_on_a_machine_that_stays_on() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUNH1", "SHOP-505").await;
    let t = tables(&state);
    let (_, v) = poll(&state, &tok, beat()).await;
    let offer_id = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    let claim = super::runner::claim(
        State(state.clone()),
        bearer(&tok),
        Path("RUNH1".into()),
        Json(ClaimRequest { offer_id }),
    );
    assert_eq!(read(claim.await).await.0, StatusCode::OK);
    let says = |interrupted: bool| {
        let mut b = beat();
        b.held = vec![HeldRun {
            run_id: "RUNH1".into(),
            round: 1,
            epoch: 1,
            acked_seq: 0,
            alive: true,
            interrupted,
        }];
        let (state, tok) = (state.clone(), tok.clone());
        async move {
            let (_, v) = poll(&state, &tok, b).await;
            v["leases"][0]["verdict"].clone()
        }
    };
    let since = || row(&f, "RUNH1")["local_interrupted_at"].as_i64();
    assert_eq!(says(true).await, "held");
    assert!(since().unwrap_or(0) > 0, "{}", row(&f, "RUNH1"));
    // Work it sends meanwhile doesn't start the wait again.
    let then = super::now() - 71 * 3600;
    let ago = |at: i64| aws_sdk_dynamodb::types::AttributeValue::N(at.to_string());
    let sets = [
        ("local_interrupted_at", ago(then)),
        ("local_state", text("running")),
    ];
    t.set_run(TEAM, "RUNH1", &sets).await.unwrap();
    assert_eq!(says(true).await, "held");
    assert_eq!(since(), Some(then));
    // Its person went on, and interrupted it again.
    assert_eq!(says(false).await, "held");
    assert_eq!(since(), Some(0));
    // Left for 3 days; something said to it is on its way first.
    let then = super::now() - 73 * 3600;
    let sets = [("local_interrupted_at", ago(then))];
    t.set_run(TEAM, "RUNH1", &sets).await.unwrap();
    let mut m = common::steer::Message {
        id: "M1".into(),
        route: "live".into(),
        text: "Go on, please.".into(),
        ..Default::default()
    };
    let keep = |m: &common::steer::Message| {
        let all = serde_json::to_string(std::slice::from_ref(m)).unwrap();
        let t = tables(&state);
        async move {
            let sets = [(common::steer::FIELD, text(&all))];
            t.set_run(TEAM, "RUNH1", &sets).await.unwrap()
        }
    };
    keep(&m).await;
    assert_eq!(says(true).await, "held");
    m.picked_at = hence(-80);
    keep(&m).await;
    assert_eq!(says(true).await, "stop");
    let done = super::runner::finish(
        State(state.clone()),
        bearer(&tok),
        Path("RUNH1".into()),
        Json(runner_api::run::FinishRequest {
            round: 1,
            epoch: 1,
            outcome: runner_api::run::Outcome::Stopped,
            code: "R-STOPPED".into(),
            resets_at: String::new(),
            readiness: None,
        }),
    );
    let (s, v) = read(done.await).await;
    assert_eq!((s, &v["next"]), (StatusCode::OK, &json!("waiting")), "{v}");
    let run = row(&f, "RUNH1");
    assert_eq!(run["local_state"], "awaiting_start", "{run}");
    assert_eq!(run["local_end_code"], "R-INTERRUPTED", "{run}");
    // The sweep counts from the interruption, so it ends it now.
    let at = chrono::DateTime::parse_from_rfc3339(run["updated_at"].as_str().unwrap());
    assert_eq!(at.unwrap().timestamp(), then, "{run}");
    let notes = run["progress_notes"].to_string();
    assert!(
        notes.contains("Nobody went on with it for 3 days"),
        "{notes}"
    );
}

/// Its person waits for their plan's reset, in a team that waits for no
/// machine: theirs still gets a moment to take it before the cloud does.
#[tokio::test]
async fn a_machine_gets_a_moment_after_the_reset() {
    let (f, state) = setup().await;
    let policy = runner_api::policy::LocalRunsPolicy {
        fallback: runner_api::policy::Fallback::CloudNow,
        ..Default::default()
    };
    let admin = axum::Extension(claims(super::tests::ADMIN, "admin", Some("dana-k")));
    let saved = super::dash::save_policy(State(state.clone()), admin, Json(policy)).await;
    assert_eq!(read(saved).await.0, StatusCode::OK);
    let limit = runner_api::run::Outcome::Limit;
    ends(&f, &state, "RUNL6", &[], limit, hence(5)).await;
    let work = tables(&state).work(TEAM, PRIYA, "RUNL6").await;
    let w = work.unwrap().unwrap();
    assert!(w.due_at() >= w.hold_until + 300, "{w:?}");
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

/// A round interrupted after it sent work, and that work.
async fn interrupted(
    f: &fake_aws::Fake,
    state: &std::sync::Arc<crate::AppState>,
    run: &str,
) -> (String, common::local_runs::store::Accepted) {
    use common::local_runs::store::{Accepted, AcceptedCommit, Tables};
    super::e2e::github();
    let file: runner_api::upload::FileChange = serde_json::from_value(json!({
        "path": "src/cart.ts", "mode": runner_api::upload::MODE_FILE, "content_b64": "bGltaXQK"
    }))
    .unwrap();
    let work = Accepted {
        base_sha: super::tests::BASE.into(),
        repo: super::tests::REPO.into(),
        installation_id: 7,
        person_id: PRIYA.into(),
        commits: vec![AcceptedCommit {
            message: format!("{run}: begin"),
            files: vec![file],
        }],
        ..Default::default()
    };
    let key = Tables::blob_key(TEAM, run, 1, "checkpoint");
    tables(state).put_blob(&key, &work).await.unwrap();
    let sets = [("local_checkpoint", text(&key))];
    let stopped = runner_api::run::Outcome::Stopped;
    let tok = ends(f, state, run, &sets, stopped, String::new()).await;
    (tok, work)
}

fn goes_on() -> runner_api::poll::PollRequest {
    runner_api::poll::PollRequest {
        can: vec![runner_api::goes_on::CAN_GO_ON.into()],
        ..beat()
    }
}

/// An interrupted round started again goes on from the work it sent: the
/// machine is told so with the offer, and gets it once it has the round.
#[tokio::test]
async fn a_round_started_again_goes_on_from_the_work_it_sent() {
    let (f, state) = setup().await;
    let (tok, work) = interrupted(&f, &state, "RUNI1").await;
    let ask = |epoch: u64| {
        super::goes_on::sent(
            State(state.clone()),
            bearer(&tok),
            Path("RUNI1".into()),
            Json(runner_api::goes_on::SentPost {
                round: 1,
                epoch,
                kept_at: "2026-12-24T09:30:00Z".into(),
            }),
        )
    };
    let (s, _) = read(ask(1).await).await;
    assert_ne!(s, StatusCode::OK, "nobody has the round");
    let (_, v) = poll(&state, &tok, goes_on()).await;
    let offer = &v["offers"][0];
    let claim = super::runner::claim(
        State(state.clone()),
        bearer(&tok),
        Path("RUNI1".into()),
        Json(ClaimRequest {
            offer_id: offer["offer_id"].as_str().unwrap().into(),
        }),
    );
    let (s, v) = read(claim.await).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert!(v["sent"].is_object(), "{v}");
    let epoch = v["epoch"].as_u64().unwrap();
    ask(epoch).await;
    let (s, v) = read(ask(epoch).await).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["base_sha"], work.base_sha.as_str());
    assert_eq!(v["commits"], json!(work.commits));
    let notes = row(&f, "RUNI1")["progress_notes"].to_string();
    assert!(
        notes.contains("Going on from the work sent before"),
        "{notes}"
    );
    // What the machine kept beside it is named once, however often it asks.
    let kept =
        "also keeps changes of this run from December 24, 09:30 UTC that may not have been sent";
    assert_eq!(notes.matches(kept).count(), 1, "{notes}");
}

/// A round that claimed the work sent before, to go on from it or to begin
/// again, ends before its machine sent anything, or its machine just stops.
/// That work is still the run's, and the next start goes on from it.
#[tokio::test]
async fn work_sent_before_outlives_a_round_that_sent_nothing() {
    use runner_api::run::Outcome;
    let ends: [(Option<Outcome>, &str); 9] = [
        (Some(Outcome::NotReady), "R-CLONE-FAILED"),
        (Some(Outcome::NotReady), "R-DISK"),
        (Some(Outcome::NotReady), "R-CLAUDE-MISSING"),
        (Some(Outcome::NotReady), "R-KEYSTORE"),
        (Some(Outcome::NotReady), "R-RUNNER-RESTARTED"),
        (Some(Outcome::Failed), "R-WORKTREE"),
        (Some(Outcome::Failed), "R-NO-CHANGES"),
        (Some(Outcome::Stopped), "R-INTERRUPTED"),
        (None, "the machine lost its power"),
    ];
    for (i, (outcome, code)) in ends.into_iter().enumerate() {
        for again in [false, true] {
            let run = format!("RUNE{i}{}", u8::from(again));
            let what = format!("{code}, again: {again}");
            let (f, state) = setup().await;
            let (tok, _) = interrupted(&f, &state, &run).await;
            let t = tables(&state);
            let sent = row(&f, &run)["local_checkpoint"].clone();
            let mut w = t.work(TEAM, PRIYA, &run).await.unwrap().unwrap();
            w.begin_again = again;
            t.put_work(&w).await.unwrap();
            let (_, v) = poll(&state, &tok, goes_on()).await;
            let offer_id = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
            let claim = super::runner::claim(
                State(state.clone()),
                bearer(&tok),
                Path(run.clone()),
                Json(ClaimRequest { offer_id }),
            );
            let (s, v) = read(claim.await).await;
            assert_eq!(s, StatusCode::OK, "{what}: {v}");
            assert_eq!(v["sent"].is_object(), !again, "{what}: {v}");
            let item = super::dash::run_item(&state, TEAM, &run).await;
            let Ok(item) = item else { panic!("{what}") };
            let rec = t.run_local(TEAM, &run).await.unwrap().unwrap();
            let its = super::handed::kept_here(&item, TEAM, &rec);
            assert_eq!(its, !again, "{what}: work of the round's own copy");
            if let Some(outcome) = outcome {
                let done = super::runner::finish(
                    State(state.clone()),
                    bearer(&tok),
                    Path(run.clone()),
                    Json(runner_api::run::FinishRequest {
                        round: 1,
                        epoch: v["epoch"].as_u64().unwrap(),
                        code: code.into(),
                        outcome,
                        resets_at: String::new(),
                        readiness: None,
                    }),
                );
                let (s, v) = read(done.await).await;
                assert_eq!(s, StatusCode::OK, "{what}: {v}");
            }
            assert_eq!(row(&f, &run)["local_checkpoint"], sent, "{what}");
            let rec = t.run_local(TEAM, &run).await.unwrap().unwrap();
            assert_eq!(json!(rec.sent_work()), sent, "{what}: it goes on from it");
        }
    }
}

/// A runner that can't go on from it never begins from nothing by itself.
/// Its person says that the round begins again, and the work stays.
#[tokio::test]
async fn an_older_runner_begins_again_only_when_its_person_says_so() {
    let (f, state) = setup().await;
    let (tok, work) = interrupted(&f, &state, "RUNI2").await;
    let me = || axum::Extension(claims(PRIYA, "member", Some("priya-raman")));
    let (_, v) = poll(&state, &tok, beat()).await;
    assert_eq!(v["offers"], json!([]), "{v}");
    let shown = super::dash::run_local(State(state.clone()), me(), Path("RUNI2".into())).await;
    let (_, v) = read(shown).await;
    assert_eq!(v["work_sent"], true, "{v}");
    let start = |begin_again| {
        super::dash::run_start(
            State(state.clone()),
            me(),
            Path("RUNI2".into()),
            axum::extract::Query(super::dash::StartHow { begin_again }),
        )
    };
    let (s, v) = read(start(false).await).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    for way in ["coderhelm update", "run it in the cloud", "begin again"] {
        assert!(v.to_string().contains(way), "{way}: {v}");
    }
    let (s, v) = read(start(true).await).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let (_, v) = poll(&state, &tok, beat()).await;
    let offer = &v["offers"][0];
    assert!(offer["sent"].is_null(), "{v}");
    let claim = super::runner::claim(
        State(state.clone()),
        bearer(&tok),
        Path("RUNI2".into()),
        Json(ClaimRequest {
            offer_id: offer["offer_id"].as_str().unwrap().into(),
        }),
    );
    let (s, v) = read(claim.await).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert!(v["sent"].is_null(), "{v}");
    let run = row(&f, "RUNI2");
    // It stays the run's until this machine sends something newer.
    assert_ne!(run["local_checkpoint"], "", "{run}");
    assert_eq!(run["local_began_without"], run["local_checkpoint"], "{run}");
    assert!(run["progress_notes"].to_string().contains("Begun again"));
    let kept = f.store.objects("set-aside-");
    assert_eq!(kept, vec![json!(work)]);
}

/// Work that clashes with newer commits goes on in the cloud, unless its
/// person keeps their runs on their machine or the team's tokens are used
/// up. Then the round waits, says why, and starts there only when its person
/// says that it begins again. In a fix round the cloud starts from the pull
/// request, and that is what its person reads.
#[tokio::test]
async fn work_that_doesnt_fit_goes_to_the_cloud_only_where_it_may() {
    use runner_api::policy::Fallback;
    let used_up = "monthly limit for new tokens is reached";
    let stay = "stay on the machine";
    for (run, off, limit, waits, fix) in [
        ("RUNW1", None, false, stay, false),
        ("RUNW2", Some(Fallback::Wait), false, stay, false),
        ("RUNW3", Some(Fallback::CloudNow), true, used_up, false),
        ("RUNW4", Some(Fallback::CloudNow), false, "", false),
        ("RUNW5", None, false, stay, true),
        ("RUNW6", Some(Fallback::CloudNow), false, "", true),
    ] {
        let (goes, not) = match fix {
            true => ("starts from the pull request", "goes on from that work"),
            false => ("goes on from that work", "starts from the pull request"),
        };
        let (f, state) = setup().await;
        let (tok, _) = interrupted(&f, &state, run).await;
        let t = tables(&state);
        if let Some(off) = off {
            let device = row(&f, run)["runner_device"].as_str().unwrap().to_string();
            let before = t.settings_of(TEAM, PRIYA).await.unwrap();
            let mut set = before.clone();
            set.machine_offline.insert(device, off);
            t.save_settings(TEAM, PRIYA, &set, before.version)
                .await
                .unwrap();
        }
        if limit {
            let month = chrono::Utc::now().format("%Y-%m").to_string();
            let used = [
                ("team_id", json!(TEAM)),
                ("period", json!(month)),
                ("total_tokens_in", json!(900)),
                ("total_tokens_out", json!(900)),
            ];
            f.store.put("analytics", &used);
            let max = [
                ("pk", json!(TEAM)),
                ("sk", json!(common::token_limits::SETTINGS_SK)),
                (common::token_limits::MAX_NEW_TOKENS, json!(100)),
            ];
            f.store.put("settings", &max);
        }
        let (_, v) = poll(&state, &tok, goes_on()).await;
        let offer_id = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
        let claim = super::runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path(run.into()),
            Json(ClaimRequest { offer_id }),
        );
        let (s, v) = read(claim.await).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        if fix {
            super::handed_tests::set(&state, run, "local_round_kind", "review_fix").await;
        }
        let done = super::runner::finish(
            State(state.clone()),
            bearer(&tok),
            Path(run.into()),
            Json(runner_api::run::FinishRequest {
                round: 1,
                epoch: v["epoch"].as_u64().unwrap(),
                code: runner_api::goes_on::CLASHES.into(),
                outcome: runner_api::run::Outcome::NotReady,
                resets_at: String::new(),
                readiness: None,
            }),
        );
        let (s, v) = read(done.await).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        let notes = row(&f, run)["progress_notes"].to_string();
        assert!(notes.contains("change the same lines"), "{notes}");
        assert_ne!(row(&f, run)["local_checkpoint"], "", "the work is kept");
        let start = |begin_again| {
            super::dash::run_start(
                State(state.clone()),
                axum::Extension(claims(PRIYA, "member", Some("priya-raman"))),
                Path(run.into()),
                axum::extract::Query(super::dash::StartHow { begin_again }),
            )
        };
        if waits.is_empty() {
            assert_eq!(v["next"], "cloud", "{run}: {v}");
            assert!(notes.contains("Moved to CoderHelm's cloud"), "{notes}");
            assert!(notes.contains("uses the team's tokens"), "{notes}");
            assert!(notes.contains(goes) && !notes.contains(not), "{notes}");
            continue;
        }
        assert_eq!(v["next"], "waiting", "{run}: {v}");
        assert!(notes.contains(waits), "{run}: {notes}");
        assert!(notes.contains("Run it in the cloud"), "{notes}");
        let me = axum::Extension(claims(PRIYA, "member", Some("priya-raman")));
        let page = super::dash::run_local(State(state.clone()), me, Path(run.into()));
        let (_, v) = read(page.await).await;
        assert!(
            v["stays_because"].as_str().unwrap().contains(waits),
            "{run}: {v}"
        );
        // The page shows until when in the reader's own time.
        assert_eq!(notes.contains("is reached until"), limit, "{notes}");
        let until = v["stays_until"].as_str().unwrap_or_default();
        let until = chrono::DateTime::parse_from_rfc3339(until);
        assert_eq!(until.is_ok_and(|u| u > chrono::Utc::now()), limit, "{v}");
        let (_, v) = poll(&state, &tok, goes_on()).await;
        assert_ne!(v["offers"][0]["approved"], true, "{v}");
        let (s, v) = read(start(false).await).await;
        assert_eq!(s, StatusCode::CONFLICT, "{v}");
        let said = v.to_string();
        assert!(said.contains("begin again"), "{said}");
        assert!(said.contains(goes) && !said.contains(not), "{said}");
        let (s, v) = read(start(true).await).await;
        assert_eq!(s, StatusCode::OK, "{v}");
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
        active: Some(active.to_string()),
        ..Default::default()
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

/// What a program reads of a run's talk: who wrote each message, whether it
/// was read, what was asked and answered, and why the run stopped.
#[tokio::test]
async fn a_conversation_says_what_was_read_asked_and_answered() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let asked = json!({"asked_at": "2026-12-18T14:01:00Z",
        "questions": [{"id": "q1", "question": "Which stores?"}]});
    let answers = json!([{"question_id": "q1", "question": "Which stores?",
        "answer": "Every store", "author": "Sam", "answered_at": "2026-12-18T14:05:00Z"}]);
    let more = [
        ("questions", json!(asked.to_string())),
        ("answers", json!(answers.to_string())),
        ("error_message", json!("The build broke.")),
    ];
    put_run(&f, "RUN1", "failed", &more);
    let table = &state.config.runs_table_name;
    let mut ids = Vec::new();
    for by in [PRIYA, SAM] {
        use common::steer::{Message, Route, Source};
        let mut m = Message::new(by, "", Source::Cli, "Keep it", Route::Live);
        m.key = "k1".into();
        let kept = common::steer::append(&state.dynamo, table, TEAM, "RUN1", &m).await;
        kept.unwrap();
        ids.push(m.id);
    }
    let by = "local:dev_1";
    common::steer::mark_taken(&state.dynamo, table, TEAM, "RUN1", &ids[1], by, "").await;
    let one = &ids[..1];
    common::steer::mark_read(&state.dynamo, table, TEAM, "RUN1", one, "").await;
    let r = steer::conversation(
        State(state.clone()),
        bearer(&tok),
        Path("RUN1".into()),
        Default::default(),
    );
    let (s, v) = read(r.await).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let m = &v["messages"];
    assert_eq!((&m[0]["mine"], &m[0]["read"]), (&json!(true), &json!(true)));
    assert!(!m[0]["read_at"].as_str().unwrap().is_empty());
    // Taken by the machine isn't read by Claude.
    assert!(
        m[1].get("mine").is_none() && m[1].get("read").is_none(),
        "{m}"
    );
    assert!(!v.to_string().contains("k1"), "{v}");
    assert_eq!(
        v["told"],
        json!([
            {"id": "asked-q1", "at": "2026-12-18T14:01:00Z", "kind": "question",
                "text": "Which stores?"},
            {"id": "answered-q1", "at": "2026-12-18T14:05:00Z", "kind": "answer",
                "by_name": "Sam", "text": "Every store"},
            {"id": "stopped", "kind": "error", "text": "The build broke."},
        ])
    );
}

/// A program that follows runs reads what each does now. That never counts as
/// the person being there, and the rows are otherwise the same.
#[tokio::test]
async fn a_program_reads_what_runs_do_now() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let passes = json!([{"pass": "plan", "started_at": "2026-12-18T14:01:00Z"}]);
    let mine = ("assignee_id", json!(PRIYA));
    let works = [
        mine.clone(),
        ("current_pass", json!("plan")),
        ("pass_history", passes),
        ("installation_id", json!(7)),
        // One that hasn't changed for hours counts as dead.
        ("updated_at", json!(chrono::Utc::now().to_rfc3339())),
    ];
    put_run(&f, "RUN1", "running", &works);
    put_run(&f, "RUN0", "failed", &[mine]);
    let list = |now: Option<&str>| Which {
        now: now.map(str::to_string),
        ..Default::default()
    };
    let ask = |which: Which| {
        let r = steer::team_runs(State(state.clone()), bearer(&tok), Query(which));
        async move { read(r.await).await.1["runs"].as_array().unwrap().clone() }
    };
    let row = |all: &[Value], id: &str| all.iter().find(|r| r["run_id"] == id).unwrap().clone();
    let with = ask(list(Some("1"))).await;
    let table = &state.config.settings_table_name;
    let seen = common::local_runs::seen::active_at(&state.dynamo, table, TEAM, PRIYA).await;
    assert_eq!(seen, 0, "a program asked, not the person");
    let live = &row(&with, "RUN1")["live"];
    assert_eq!(live["working"], true);
    assert_eq!(live["now"], "Writing the plan");
    assert_eq!(live["can"], json!(["say", "cancel"]));
    // Another run of its ticket works: a retry would be refused.
    assert_eq!(row(&with, "RUN0")["live"]["can"], json!(["say"]));
    let without = ask(list(None)).await;
    assert!(without.iter().all(|r| r.get("live").is_none()));
    let mut same = row(&with, "RUN1");
    same.as_object_mut().unwrap().remove("live");
    assert_eq!(same, row(&without, "RUN1"));

    // One in full, with its plan.
    let bucket = &state.config.bucket_name;
    let at = |name: &str| format!("teams/{TEAM}/runs/shop-1/openspec/{name}.md");
    let plan = b"- [ ] src/total.ts: add it\n- [ ] src/total.test.ts: test it\n";
    f.store.put_object(bucket, &at("tasks"), plan.to_vec());
    let title = b"# Proposal: Show the total\n".to_vec();
    f.store.put_object(bucket, &at("proposal"), title);
    let one = |id: &str| steer::now(State(state.clone()), bearer(&tok), Path(id.to_string()));
    let (s, v) = read(one("RUN1").await).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["spec"]["title"], "Show the total");
    assert_eq!(
        (&v["live"]["tasks_done"], &v["live"]["tasks_total"]),
        (&json!(0), &json!(2))
    );
    assert_eq!(v["tasks"][1]["state"], "next");
    assert_eq!(v["steps"][0]["state"], "now");
    assert_eq!(v["pull_requests"], json!([]));
    assert!(v.get("expected_end").is_none(), "nothing says when it ends");
    let (_, v) = read(one("RUN0").await).await;
    assert_eq!(v["live"]["can"], json!(["say"]), "{v}");
    assert_eq!(read(one("NOPE").await).await.0, StatusCode::NOT_FOUND);
    // A plan across repositories is the one it was made in has, whichever
    // repository the run is at.
    let other = |repo: &str, plan: &[u8]| {
        let key = format!("teams/{TEAM}/runs/shop-1/openspec/larkspur__{repo}/tasks.md");
        f.store.put_object(bucket, &key, plan.to_vec());
    };
    other(
        "checkout",
        b"## larkspur/checkout\n- [x] a\n## larkspur/mail\n- [ ] b\n- [ ] c\n",
    );
    other("mail", b"- [x] not the plan\n");
    let part = |repo: &str, tasks: u32| json!({"repo": repo, "tasks": tasks});
    let plan = json!({"plan_repo": "larkspur/checkout",
        "parts": [part("larkspur/checkout", 1), part("larkspur/mail", 2)]});
    let at = [
        ("assignee_id", json!(PRIYA)),
        ("repo", json!("larkspur/mail")),
        ("coded_with", json!("claude-opus-5-6")),
        ("plan_repos", json!(plan.to_string())),
    ];
    put_run(&f, "RUN2", "running", &at);
    let (_, v) = read(one("RUN2").await).await;
    let live = &v["live"];
    assert_eq!(
        (&live["tasks_done"], &live["tasks_total"]),
        (&json!(1), &json!(3)),
        "{v}"
    );
}

/// The round a machine took says what the run does. The run's record still
/// has the step it was in before, as the claim leaves it.
#[tokio::test]
async fn a_run_on_a_machine_says_its_step_and_tasks() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    f.store.put(
        "main",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("META")),
            ("github_install_id", json!(7)),
        ],
    );
    seed_run(&f, &state, "RUN1", "SHOP-1").await;
    let sets = [
        ("current_pass", text("plan")),
        ("planned_with", text("claude-sonnet-5-6")),
    ];
    tables(&state).set_run(TEAM, "RUN1", &sets).await.unwrap();
    let (_, v) = poll(&state, &tok, beat()).await;
    let offer_id = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    let claim = super::runner::claim(
        State(state.clone()),
        bearer(&tok),
        Path("RUN1".into()),
        Json(ClaimRequest { offer_id }),
    );
    let (s, v) = read(claim.await).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let look = || async {
        let r = steer::now(State(state.clone()), bearer(&tok), Path("RUN1".into())).await;
        let (s, v) = read(r).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        v
    };
    let v = look().await;
    let live = &v["live"];
    assert_eq!(
        (&live["working"], &live["now"]),
        (&json!(true), &json!("Writing the code")),
        "{v}"
    );
    assert!(
        live.get("model").is_none(),
        "the plan's model isn't its own"
    );
    assert_eq!(v["steps"][0]["title"], "Writing the code");
    assert_eq!(v["steps"][0]["state"], "now");
    assert_eq!(
        v["tasks"],
        json!([{"id": "t1", "title": "Total in the cart", "state": "next"}])
    );
    assert_eq!(v["live"]["tasks_total"], 1);
    // A round for a failing check: its run waits for the checks meanwhile.
    let sets = [
        ("status", text("awaiting_ci")),
        ("current_pass", text("awaiting_ci")),
        ("local_round_kind", text("ci_fix")),
    ];
    tables(&state).set_run(TEAM, "RUN1", &sets).await.unwrap();
    let v = look().await;
    assert_eq!(
        (&v["live"]["working"], &v["live"]["now"]),
        (&json!(true), &json!("Fixing the failing check")),
        "{v}"
    );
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

/// `words`, written before the run started, are on the run and in its brief.
/// `before`: another machine had the round with them.
async fn written_to(state: &crate::AppState, run: &str, words: &str, before: bool) {
    use common::steer::{Message, Route, Source};
    let t = tables(state);
    let mut m = Message::new(PRIYA, "Priya Raman", Source::Page, words, Route::Carried);
    let key = common::local_runs::store::Tables::blob_key(TEAM, run, 1, "brief");
    let mut brief: runner_api::run::Brief = t.blob(&key).await.unwrap().unwrap();
    let mut told = Vec::new();
    common::steer::give(&mut told, std::slice::from_ref(&m), false);
    brief.answers = told
        .into_iter()
        .map(|a| runner_api::run::Answered {
            question: a.question,
            answer: a.answer,
        })
        .collect();
    t.put_blob(&key, &brief).await.unwrap();
    if before {
        m.picked_at = "2026-12-27T14:00:00Z".into();
        m.picked_by = "local:other".into();
    }
    let kept = serde_json::to_string(&[m]).unwrap();
    let sets = [(common::steer::FIELD, text(&kept))];
    t.set_run(TEAM, run, &sets).await.unwrap();
}

/// A round starts again on a machine, from the work it sent before or without
/// it: what was written to the run is there both times, and so is that an
/// earlier round had it.
#[tokio::test]
async fn a_message_goes_along_with_and_without_the_sent_work() {
    for again in [false, true] {
        let run = format!("RUNV{}", u8::from(again));
        let (f, state) = setup().await;
        let (tok, _) = interrupted(&f, &state, &run).await;
        let words = "Use the Total component";
        written_to(&state, &run, words, true).await;
        let t = tables(&state);
        let mut w = t.work(TEAM, PRIYA, &run).await.unwrap().unwrap();
        w.begin_again = again;
        t.put_work(&w).await.unwrap();
        let (_, v) = poll(&state, &tok, goes_on()).await;
        let offer_id = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
        let claim = super::runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path(run.clone()),
            Json(ClaimRequest { offer_id }),
        );
        let (code, c) = read(claim.await).await;
        assert_eq!(code, StatusCode::OK, "{c}");
        assert_eq!(c["sent"].is_object(), !again, "{c}");
        let told = &c["brief"]["answers"][0];
        assert_eq!(told["answer"], words, "{c}");
        let said = told["question"].as_str().unwrap();
        assert!(said.contains("An earlier round was given it too"), "{said}");
        let runs = &state.config.runs_table_name;
        let kept = common::steer::read(&state.dynamo, runs, TEAM, &run).await;
        let kept = kept.unwrap().unwrap();
        assert!(kept.len() == 1 && kept[0].unread(), "{kept:?}");
    }
}

/// What a person wrote before the run started is in the machine's brief: the
/// claim notes that this machine has it, a brief taken once more says so,
/// and no beat gives it a second time.
#[tokio::test]
async fn a_claim_notes_what_was_written_before_the_run() {
    for before in [false, true] {
        let (f, state) = setup().await;
        let (tok, _, device) = enrol(&state, "Priya's MacBook").await;
        seed_run(&f, &state, "RUNW1", "SHOP-503").await;
        f.store.put(
            "main",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!("META")),
                ("github_install_id", json!(7)),
            ],
        );
        let words = "Use the Total component";
        written_to(&state, "RUNW1", words, before).await;

        let (_, v) = poll(&state, &tok, beat()).await;
        let offer = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
        let claim = super::runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path("RUNW1".into()),
            Json(ClaimRequest { offer_id: offer }),
        );
        let (code, c) = read(claim.await).await;
        assert_eq!(code, StatusCode::OK, "{c}");
        let told = &c["brief"]["answers"][0];
        assert_eq!(told["answer"], words, "{c}");
        let said = told["question"].as_str().unwrap();
        assert_eq!(said.contains("An earlier round was given it too"), before);
        let runs = &state.config.runs_table_name;
        let kept = common::steer::read(&state.dynamo, runs, TEAM, "RUNW1").await;
        let kept = kept.unwrap().unwrap();
        let by = match before {
            true => "local:other".to_string(),
            false => format!("local:{device}"),
        };
        assert_eq!(kept[0].picked_by, by);
        assert!(!kept[0].waiting() && kept[0].open());
        assert!(kept[0].unread(), "taking the round is no work yet");
    }
}

/// `coderhelm show` has what a run asked and `coderhelm answer` answers it
/// as the machine's person, for a run in the cloud and one on a machine:
/// the page's own path, once.
#[tokio::test]
async fn a_runs_questions_are_read_and_answered_from_the_terminal_once() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    f.store.put(
        "main",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("META")),
            ("github_install_id", json!(7)),
        ],
    );
    let asked = json!({"questions": [
        {"id": "q1", "question": "Which stores get the new total?", "why": "Each has its own page.",
         "suggestions": ["Online only", "Every store"], "changes": "One page or three.",
         "checked": ["pages/total.tsx is read by all three"], "evidence": ["pages/total.tsx:4"]},
        {"id": "q2", "question": "Is tax shown?"}
    ]});
    let set = |id: &str, status: &str, more: &[(&str, Value)]| {
        let mut all = vec![
            ("repo", json!("larkspur/checkout")),
            ("ticket_source", json!("jira")),
            ("ticket_body", json!("Show it.")),
            ("installation_id", json!(7)),
            ("assignee_id", json!(PRIYA)),
            ("questions", json!(asked.to_string())),
        ];
        all.extend(more.iter().cloned());
        put_run(&f, id, status, &all);
    };
    let answer = |id: &'static str, given: Value| {
        let (state, tok) = (state.clone(), tok.clone());
        async move {
            let post = serde_json::from_value(json!({ "answers": given })).unwrap();
            read(steer::answer(State(state), bearer(&tok), Path(id.into()), Json(post)).await).await
        }
    };
    let good = || json!([{"question_id": "q1", "answer": "Online only"}]);
    set("RUNQ1", "needs_input", &[]);
    set(
        "RUNQ2",
        "needs_input",
        &[
            ("executor", json!("local")),
            ("runner_machine", json!("Priya's MacBook")),
        ],
    );
    for id in ["RUNQ1", "RUNQ2"] {
        let q = rows(&state, &tok, id, false).await[0]["questions"].clone();
        assert_eq!(
            q[0],
            json!({"id": "q1", "question": "Which stores get the new total?",
                "why": "Each has its own page.", "suggestions": ["Online only", "Every store"],
                "changes": "One page or three.",
                "checked": ["pages/total.tsx is read by all three"]})
        );
        assert_eq!((&q[1]["why"], &q[1]["checked"]), (&json!(""), &json!([])));
        // Refused in words, and nothing goes on.
        for bad in [
            json!([]),
            json!([{"question_id": "q1", "answer": " "}]),
            json!([{"question_id": "q9", "answer": "Yes"}]),
        ] {
            let (s, v) = answer(id, bad).await;
            assert_eq!(s, StatusCode::BAD_REQUEST, "{v}");
            assert!(!v["message"].as_str().unwrap().is_empty());
        }
        let (s, v) = answer(id, good()).await;
        assert_eq!(
            (s, &v["status"]),
            (StatusCode::OK, &json!("continuing")),
            "{v}"
        );
        let next = v["run_id"].as_str().unwrap();
        assert!(!next.is_empty() && next != id);
        // Kept as this person's, and only once.
        let row = &rows(&state, &tok, id, false).await[0];
        assert_eq!(row["status"], "retried");
        assert!(row.get("questions").is_none(), "{row}");
        let (s, v) = answer(id, good()).await;
        assert_eq!(s, StatusCode::CONFLICT, "{v}");
    }
    // The new run of each gets the answer, and gets it once.
    let sent = f.store.sent();
    let given = sent.iter().filter(|m| m.contains("Online only")).count();
    assert_eq!(given, 2, "{sent:?}");
    // Their own access: a role that can't start work can't answer.
    set("RUNQ5", "needs_input", &[]);
    super::tests::member(&f, PRIYA, "viewer", Some("priya-raman"), "active");
    let (s, v) = answer("RUNQ5", good()).await;
    assert_eq!(s, StatusCode::FORBIDDEN, "{v}");
    super::tests::member(&f, PRIYA, "member", Some("priya-raman"), "active");
    // With a person, or no longer waiting: nothing to answer, and why.
    set(
        "RUNQ3",
        "needs_input",
        &[("local_state", json!("taken_over"))],
    );
    set("RUNQ4", "running", &[]);
    for id in ["RUNQ3", "RUNQ4"] {
        assert!(rows(&state, &tok, id, false).await[0]
            .get("questions")
            .is_none());
        let (s, v) = answer(id, good()).await;
        assert_eq!(s, StatusCode::CONFLICT, "{v}");
    }
    // Not 404: the command reads that as an older server.
    let (s, v) = answer("RUNNO", good()).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
}
