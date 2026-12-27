//! The person's own tickets and starting one with them (`tickets`), against
//! the AWS stand-in and the test process's GitHub stand-in. Invented data
//! only.

use std::collections::HashMap;
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use common::local_runs::store::Tables;
use common::mcp_remote::http::{Http, HttpError, HttpRequest, HttpResponse};
use common::messages::TicketMessage;
use common::one_run::{self, Claim};
use common::one_run_store::{ClaimTable, Taken};
use runner_api::handed::{HandedKind, HandedPost};
use runner_api::run::Brief;
use runner_api::tickets::{StartWithMe, TicketState};
use serde_json::{json, Value};

use super::tests::{bearer, enrol, enrol_as, member, read, setup, PRIYA, REPO, SAM, TEAM};
use super::tickets::{board_rows, issue_rows, no_jira, standing};
use super::{handed, steer, tables, tickets};
use crate::routes::team_jira;
use crate::{fake_aws, AppState};

/// A team with its repository, and a worker of this version.
async fn opened() -> (fake_aws::Fake, Arc<AppState>) {
    let (f, mut state) = setup().await;
    Arc::get_mut(&mut state)
        .expect("nobody else has the state")
        .config
        .worker_function_name = "worker".into();
    f.store
        .set_worker_takes(&[common::local_runs::given::TAKES, one_run::LEAVES_TO_PERSON]);
    ready(&f);
    (f, state)
}

fn ready(f: &fake_aws::Fake) {
    f.store.put(
        "main",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("META")),
            ("github_install_id", json!(7)),
        ],
    );
    f.store.put(
        "repos",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!(format!("REPO#{REPO}"))),
            ("repo_name", json!(REPO)),
            ("enabled", json!(true)),
            ("default_branch", json!("main")),
        ],
    );
}

async fn start(state: &Arc<AppState>, tok: &str, ticket: &str) -> (StatusCode, Value) {
    start_in(state, tok, ticket, "").await
}

async fn start_in(
    state: &Arc<AppState>,
    tok: &str,
    ticket: &str,
    repo: &str,
) -> (StatusCode, Value) {
    let ask = StartWithMe {
        ticket: ticket.into(),
        repo: repo.into(),
    };
    read(tickets::start(State(state.clone()), bearer(tok), Json(ask)).await).await
}

fn runs(f: &fake_aws::Fake) -> Vec<Value> {
    f.store.rows("runs")
}

#[tokio::test]
async fn a_ticket_started_by_a_person_is_theirs_and_nothing_runs() {
    let (f, state) = opened().await;
    let (tok, _, device) = enrol(&state, "Priya's MacBook").await;
    let sent = f.store.sent().len();
    let (s, v) = start(&state, &tok, "larkspur/checkout#7").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let run = v["run_id"].as_str().unwrap().to_string();
    assert_eq!(v["already"], false);
    assert_eq!(v["ticket"], "larkspur/checkout#7");
    // Nothing was queued: no round, no plan, no model.
    assert_eq!(f.store.sent().len(), sent, "{:?}", f.store.sent());

    let all = runs(&f);
    assert_eq!(all.len(), 1);
    let r = &all[0];
    for (k, want) in [
        ("run_id", run.as_str()),
        ("status", "needs_input"),
        ("executor", "local"),
        ("local_state", "taken_over"),
        ("local_taken_over_by", PRIYA),
        ("runner_device", device.as_str()),
        ("assignee_id", PRIYA),
        ("repo", REPO),
        ("ticket_id", "GH-7"),
        ("local_round_kind", "initial"),
        ("lease_holder", "person:USER#priya"),
    ] {
        assert_eq!(r[k].as_str(), Some(want), "{k}: {r}");
    }
    // The branch holds none of what a shell or a path would read in the
    // ticket's title.
    let branch = v["branch"].as_str().unwrap();
    assert_eq!(r["local_branch"], branch);
    assert!(common::git_conventions::is_valid_branch(branch), "{branch}");
    assert!(
        branch
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '/' | '.')),
        "{branch}"
    );
    // The page says who has it.
    assert!(
        r["waiting_on"].to_string().contains("is working on this"),
        "{r}"
    );

    // What the copy is made from, and what CoderHelm would go on from.
    assert_eq!(
        v["brief"]["ticket_title"],
        "Keep the postcode; $(touch /tmp/x) `id` ../../etc"
    );
    assert_eq!(v["brief"]["plan"], json!([]));
    assert_eq!(
        v["clone"]["url"],
        "https://github.com/larkspur/checkout.git"
    );
    let t = tables(&state);
    let brief: Brief = t
        .blob(&Tables::blob_key(TEAM, &run, 1, "brief"))
        .await
        .unwrap()
        .expect("the round's brief");
    assert_eq!(brief.base_sha, v["brief"]["base_sha"].as_str().unwrap());
    let kept: TicketMessage = t
        .blob(&Tables::blob_key(TEAM, &run, 0, "ticket"))
        .await
        .unwrap()
        .expect("the run's ticket");
    assert_eq!(kept.ticket_id, "GH-7");
    assert_eq!(kept.route_override.as_deref(), Some("cloud"));

    // A second window is given the same run, never a second one.
    let (s, again) = start(
        &state,
        &tok,
        "https://github.com/larkspur/checkout/issues/7",
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{again}");
    assert_eq!(again["already"], true);
    assert_eq!(again["run_id"], run.as_str());
    assert_eq!(again["brief"]["base_sha"], v["brief"]["base_sha"]);
    assert_eq!(again["branch"], v["branch"]);
    assert_eq!(runs(&f).len(), 1);

    // CoderHelm's own start of the ticket finds it held.
    let sk = one_run::claim_sk(&one_run::canonical(&kept.source, "GH-7", REPO, "", None));
    let claims = ClaimTable {
        dynamo: &state.dynamo,
        teams: &state.config.teams_table_name,
        runs: &state.config.runs_table_name,
    };
    let holder = claims.holder(TEAM, &sk).await.unwrap();
    assert_eq!(
        one_run::decide("RUNLATER", holder.as_ref()),
        Claim::Held(run.clone())
    );
    assert_eq!(
        claims.take(TEAM, &sk, "RUNLATER").await,
        Ok(Taken::Held(run))
    );
}

#[tokio::test]
async fn given_back_untouched_the_run_goes_to_coderhelm() {
    let (f, state) = opened().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let (s, v) = start(&state, &tok, "larkspur/checkout#8").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let run = v["run_id"].as_str().unwrap().to_string();
    let post = HandedPost {
        kind: HandedKind::GiveBack,
        round: 1,
        base_sha: v["brief"]["base_sha"].as_str().unwrap().into(),
        diff_hash: runner_api::upload::diff_hash(&[]),
        commits: vec![],
        pushed: None,
        note: String::new(),
        answers: None,
        from_branch: Some(true),
    };
    let sent = f.store.sent().len();
    let (s, a) = read(
        handed::handed(
            State(state.clone()),
            bearer(&tok),
            axum::extract::Path(run.clone()),
            Json(post),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{a}");
    assert_eq!(a["verdict"], "accepted", "{a}");
    let told = &f.store.sent()[sent..];
    assert!(
        told.iter()
            .any(|m| m.contains(&run) && m.contains("handed_back")),
        "{told:?}"
    );
}

/// The work goes on the run's own branch, named before anything was coded,
/// and CoderHelm goes on from there.
#[tokio::test]
async fn work_on_the_runs_branch_is_given_back() {
    let (f, state) = opened().await;
    let (tok, _, device) = enrol(&state, "Priya's MacBook").await;
    let (s, v) = start(&state, &tok, "larkspur/checkout#13").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let branch = v["branch"].as_str().unwrap().to_string();
    assert_eq!(v["push_to"], branch.as_str(), "{v}");
    let (_, again) = start(&state, &tok, "larkspur/checkout#13").await;
    assert_eq!(again["push_to"], branch.as_str(), "{again}");
    // Until a machine has the copy, any of theirs can make it.
    let (other, _, _) = enrol(&state, "Priya's studio").await;
    let (s, v2) = start(&state, &other, "larkspur/checkout#13").await;
    assert_eq!((s, &v2["already"]), (StatusCode::OK, &json!(true)), "{v2}");
    // Then the other makes no second one: that one couldn't go back.
    let mut row = runs(&f)[0].as_object().unwrap().clone();
    row.insert("local_handed_device".into(), json!(device));
    let row: Vec<(&str, Value)> = row.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
    f.store.put("runs", &row);
    let (s, v2) = start(&state, &other, "larkspur/checkout#13").await;
    assert_eq!(s, StatusCode::CONFLICT, "{v2}");
    assert!(v2["message"].as_str().unwrap().contains("Priya's MacBook"));
    let base = v["brief"]["base_sha"].as_str().unwrap();
    let head = super::e2e::github().push(&branch, base, "Keep the postcode");
    let run = v["run_id"].as_str().unwrap().to_string();
    let post = HandedPost {
        kind: HandedKind::GiveBack,
        round: 1,
        base_sha: base.into(),
        diff_hash: runner_api::upload::diff_hash(&[]),
        commits: vec![],
        pushed: Some(runner_api::handed::Pushed {
            repo: REPO.into(),
            branch: branch.clone(),
            head,
        }),
        note: "The form is done; the test is left.".into(),
        answers: None,
        from_branch: Some(true),
    };
    let sent = handed::handed(
        State(state.clone()),
        bearer(&tok),
        axum::extract::Path(run),
        Json(post),
    );
    let (s, a) = read(sent.await).await;
    assert_eq!(
        (s, &a["verdict"]),
        (StatusCode::OK, &json!("accepted")),
        "{a}"
    );
    assert_eq!(
        runs(&f)[0][common::local_runs::given::BRANCH],
        branch.as_str()
    );
}

/// The person opens their ticket while CoderHelm keeps half-done work of its
/// run. The machine that holds the copy says so, and asks for nothing on the
/// branch; what the copy lacks is asked about when it goes back.
#[tokio::test]
async fn a_ticket_opened_while_work_is_kept_is_asked_about_when_it_goes_back() {
    let (f, state) = opened().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let (s, v) = start(&state, &tok, "larkspur/checkout#14").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let run = v["run_id"].as_str().unwrap().to_string();
    let key = super::by_branch_tests::keep_half_done(&state, &run).await;
    let body = Some(Json(runner_api::handed::TakeoverPost {
        keeps_copy: true,
        from_branch: Some(false),
    }));
    let holds = handed::runner_takeover(
        State(state.clone()),
        bearer(&tok),
        axum::extract::Path(run.clone()),
        body,
    );
    let (s, a) = read(holds.await).await;
    assert_eq!(s, StatusCode::OK, "{a}");
    assert!(
        f.store.asked_to_put().is_empty(),
        "the copy is made already"
    );
    let base = v["brief"]["base_sha"].as_str().unwrap();
    let branch = v["branch"].as_str().unwrap();
    let head = super::e2e::github().push(branch, base, "Keep the postcode");
    let back = HandedPost {
        kind: HandedKind::GiveBack,
        round: 1,
        base_sha: base.into(),
        diff_hash: runner_api::upload::diff_hash(&[]),
        commits: vec![],
        pushed: Some(runner_api::handed::Pushed {
            repo: REPO.into(),
            branch: branch.into(),
            head,
        }),
        note: String::new(),
        answers: None,
        from_branch: Some(true),
    };
    let sent = handed::handed(
        State(state.clone()),
        bearer(&tok),
        axum::extract::Path(run),
        Json(back),
    );
    let (_, a) = read(sent.await).await;
    assert_eq!(a["notes"][0]["code"], "kept_work", "{a}");
    assert!(a.to_string().contains("was made without"), "{a}");
    assert_eq!(runs(&f)[0]["local_checkpoint"], json!(key));
}

/// The list offers a takeover exactly where the server takes one.
#[tokio::test]
async fn a_takeover_is_offered_only_where_the_server_allows_it() {
    let (f, state) = opened().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let run = |status: &str, executor: &str, local_state: &str, whose: &str| {
        json!({"status": status, "executor": executor, "local_state": local_state,
            common::local_runs::route::FIELD_ASSIGNEE: whose})
    };
    let mut offered = 0;
    let (ended, cloud) = ("This run has ended", "in CoderHelm's cloud");
    let refusals = [
        "",
        "",
        "",
        "is checking it now",
        "is checking its work",
        cloud,
        cloud,
        cloud,
        ended,
        "Only the person the run is assigned to",
    ];
    let cases = [
        // On her machine: working, asking, waiting to start.
        run("running", "local", "", PRIYA),
        run("needs_input", "local", "", PRIYA),
        run("queued", "local", "", PRIYA),
        // Its work is being checked.
        run("running", "local", "pushed", PRIYA),
        run("running", "local", "checking", PRIYA),
        // In CoderHelm's cloud, waiting for another change, a teammate's.
        run("running", "cloud", "", PRIYA),
        run("running", "", "", PRIYA),
        run("needs_input", "cloud", "", PRIYA),
        run("awaiting_change", "local", "", PRIYA),
        run("running", "local", "", SAM),
    ];
    for (n, fields) in cases.iter().enumerate() {
        let id = format!("RUN{n}");
        let mut row = vec![
            ("team_id", json!(TEAM)),
            ("run_id", json!(id)),
            ("ticket_id", json!("GH-8")),
            ("repo", json!(REPO)),
            ("updated_at", json!(chrono::Utc::now().to_rfc3339())),
        ];
        let more = fields.as_object().unwrap().iter();
        row.extend(more.map(|(k, v)| (k.as_str(), v.clone())));
        f.store.put("runs", &row);
        let item = state
            .dynamo
            .get_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", AttributeValue::S(TEAM.into()))
            .key("run_id", AttributeValue::S(id.clone()))
            .send()
            .await
            .unwrap()
            .item
            .unwrap();
        let at = standing(&[item], PRIYA, chrono::Utc::now());
        assert!(
            [TicketState::CoderHelm, TicketState::NeedsAnswer].contains(&at.state),
            "{fields}: {at:?}"
        );
        let take =
            handed::runner_takeover(State(state.clone()), bearer(&tok), Path(id), None).await;
        let (s, v) = read(take).await;
        assert_eq!(at.instead.is_empty(), s == StatusCode::OK, "{fields}: {v}");
        // The takeover says which part of the same rule refused it.
        let said = v["message"].as_str().unwrap_or("");
        assert!(said.contains(refusals[n]), "{fields}: {v}");
        assert_eq!(refusals[n].is_empty(), s == StatusCode::OK, "{fields}: {v}");
        offered += usize::from(at.instead.is_empty());
    }
    assert_eq!(offered, 3);
}

#[tokio::test]
async fn a_ticket_that_isnt_theirs_or_is_over_starts_nothing() {
    let (f, state) = opened().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    for (ticket, says) in [
        (
            "larkspur/checkout#9",
            "larkspur/checkout#9 is assigned to sam-okoro.",
        ),
        (
            "larkspur/checkout#10",
            "larkspur/checkout#10 is closed already.",
        ),
        (
            "a ticket in words",
            "Give a ticket: a GitHub issue, or a key such as WEB-42.",
        ),
    ] {
        let (s, v) = start(&state, &tok, ticket).await;
        assert_eq!(s, StatusCode::CONFLICT, "{ticket}: {v}");
        assert_eq!(v["message"], says, "{ticket}");
    }
    // One that belongs to a repository they can't write to.
    let (s, v) = start(&state, &tok, "larkspur/payments#7").await;
    assert!(s.is_client_error(), "{v}");
    assert!(runs(&f).is_empty());
    assert!(f
        .store
        .rows("teams")
        .iter()
        .all(|r| !r["sk"].as_str().unwrap_or("").starts_with("TICKET_RUN#")));
}

#[tokio::test]
async fn somebody_elses_run_of_the_ticket_is_named_and_kept() {
    let (f, state) = opened().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let now = chrono::Utc::now().to_rfc3339();
    let put = |fields: &[(&str, Value)]| {
        let mut item = vec![
            ("team_id", json!(TEAM)),
            ("run_id", json!("RUNSAM")),
            ("ticket_id", json!("GH-8")),
            ("repo", json!(REPO)),
            ("updated_at", json!(now)),
        ];
        item.extend(fields.iter().cloned());
        f.store.put("runs", &item);
    };
    put(&[
        ("status", json!("needs_input")),
        ("local_state", json!("taken_over")),
        ("local_taken_over_by", json!(SAM)),
    ]);
    let (s, v) = start(&state, &tok, "larkspur/checkout#8").await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_eq!(
        v["message"],
        "sam@larkspur.example is working on larkspur/checkout#8 already."
    );
    put(&[
        ("status", json!("running")),
        ("current_pass", json!("implement")),
    ]);
    let (s, v) = start(&state, &tok, "larkspur/checkout#8").await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_eq!(
        v["message"],
        "CoderHelm is on larkspur/checkout#8 already (coding). This run isn't on your machine. Close it on its page to do the ticket yourself."
    );
    // It waits for the plan: no takeover is offered, as none is allowed,
    // and nothing can be cancelled. Its page can close it.
    let next = "2027-01-01T00:00:00Z";
    let mut on = common::run_wait::WaitingOn::fixed("Wait", "", "");
    on.pause = Some(common::token_room::Pause::plan_limit(
        common::token_room::PLAN_RUNS,
        25,
        25,
        next,
    ));
    put(&[
        ("status", json!("needs_input")),
        ("waiting_on", json!(serde_json::to_string(&on).unwrap())),
        (common::local_runs::route::FIELD_ASSIGNEE, json!(PRIYA)),
    ]);
    let (s, v) = start(&state, &tok, "larkspur/checkout#8").await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_eq!(
        v["message"],
        "CoderHelm is on larkspur/checkout#8 already (waits, no runs left). Close it on its page to do the ticket yourself."
    );
    let run = || Path(runs(&f)[0]["run_id"].as_str().unwrap().to_string());
    let on = State(state.clone());
    let r = handed::runner_takeover(on, bearer(&tok), run(), None).await;
    let (s, v) = read(r).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    let (s, v) = read(steer::cancel(State(state.clone()), bearer(&tok), run()).await).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    put(&[
        ("status", json!("completed")),
        ("pr_number", json!(31)),
        (
            "pr_url",
            json!("https://github.com/larkspur/checkout/pull/31"),
        ),
    ]);
    let (s, v) = start(&state, &tok, "larkspur/checkout#8").await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert!(v["message"].as_str().unwrap().contains("#31"), "{v}");
    assert_eq!(runs(&f).len(), 1);
}

#[tokio::test]
async fn two_windows_at_once_make_one_run() {
    let (f, state) = opened().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let (a, b) = tokio::join!(
        start(&state, &tok, "larkspur/checkout#7"),
        start(&state, &tok, "larkspur/checkout#7")
    );
    let made = [&a, &b]
        .iter()
        .filter(|(s, v)| *s == StatusCode::OK && v["already"] == false)
        .count();
    assert_eq!(made, 1, "{a:?} {b:?}");
    assert_eq!(runs(&f).len(), 1);
    // The other one is given the first's run, or told where it is.
    for (s, v) in [&a, &b] {
        assert!(
            *s == StatusCode::OK || v["message"].as_str().unwrap().contains("another window"),
            "{v}"
        );
    }
}

/// Let go by the person who has it, the ticket is free: a teammate starts
/// it, and the branch they pushed stays. Nobody else can let it go.
#[tokio::test]
async fn a_ticket_that_is_let_go_is_free_for_a_teammate() {
    const LENA: &str = "USER#lena";
    let (f, state) = opened().await;
    member(&f, LENA, "member", Some(super::e2e::TEAMMATE), "active");
    let on = runner_api::machines::PersonSettings {
        on: true,
        ..Default::default()
    };
    tables(&state)
        .save_settings(TEAM, LENA, &on, 0)
        .await
        .unwrap();
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let (lena, _, _) = enrol_as(&state, "Lena's MacBook", LENA, super::e2e::TEAMMATE).await;
    let (s, v) = start(&state, &tok, "larkspur/checkout#11").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let run = v["run_id"].as_str().unwrap().to_string();
    let branch = v["branch"].as_str().unwrap().to_string();
    let base = v["brief"]["base_sha"].as_str().unwrap();
    super::e2e::github().push(&branch, base, "Half of it");

    let let_go = |tok: String| {
        let (state, run) = (State(state.clone()), Path(run.clone()));
        async move { read(steer::cancel(state, bearer(&tok), run).await).await }
    };
    let (s, v) = start(&state, &lena, "larkspur/checkout#11").await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    let (s, v) = let_go(lena.clone()).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert!(v["message"].as_str().unwrap().contains("Someone else"));
    // A write that fails is no answer about whose it is.
    f.store.fail_updates_of("runs", "status");
    let (s, v) = let_go(tok.clone()).await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE, "{v}");
    assert!(v["message"].as_str().unwrap().contains("Try again"));
    f.store.works_again();
    assert_eq!(runs(&f)[0]["status"], "needs_input");

    let (s, v) = let_go(tok.clone()).await;
    assert_eq!((s, &v["status"]), (StatusCode::OK, &json!("cancelled")));
    let gone = &runs(&f)[0];
    assert_eq!(gone["status"], "cancelled");
    assert_eq!(gone["local_branch"], branch.as_str());
    let kept = super::e2e::github().git(REPO, &["rev-parse", &format!("refs/heads/{branch}")]);
    assert!(kept.is_some(), "the pushed work stays");
    // Again changes nothing.
    let (s, v) = let_go(tok.clone()).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");

    let (s, v) = start(&state, &lena, "larkspur/checkout#11").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["already"], false);
    assert_ne!(v["run_id"], run.as_str());
    assert_ne!(v["branch"], branch.as_str(), "never the other's branch");
    let (s, v) = start(&state, &tok, "larkspur/checkout#11").await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
}

/// A machine without the copy makes it from what was pushed, not from where
/// the run began.
#[tokio::test]
async fn a_new_copy_starts_from_the_work_on_the_branch() {
    let (_f, state) = opened().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let (_, v) = start(&state, &tok, "larkspur/checkout#12").await;
    let base = v["brief"]["base_sha"].as_str().unwrap();
    let branch = v["branch"].as_str().unwrap();
    let (s, again) = start(&state, &tok, "larkspur/checkout#12").await;
    assert_eq!(
        (s, &again["brief"]["base_sha"]),
        (StatusCode::OK, &json!(base))
    );
    let head = super::e2e::github().push(branch, base, "Half of it");
    let (s, again) = start(&state, &tok, "larkspur/checkout#12").await;
    assert_eq!((s, &again["already"]), (StatusCode::OK, &json!(true)));
    assert_eq!(again["brief"]["base_sha"], head.as_str(), "{again}");
}

/// A worker from before would start a second run of the ticket and end the
/// person's: nobody is given one until the update is through.
#[tokio::test]
async fn during_an_update_nobody_is_given_a_ticket() {
    let (f, state) = opened().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    f.store
        .set_worker_takes(&[common::local_runs::given::TAKES]);
    let (s, v) = start(&state, &tok, "larkspur/checkout#8").await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert!(v["message"].as_str().unwrap().contains("being updated"));
    assert!(runs(&f).is_empty());
}

/// The team's tokens are used up: a ticket CoderHelm would work on doesn't
/// start, one the person works on themselves does.
#[tokio::test]
async fn a_used_up_token_limit_doesnt_stop_a_persons_own_work() {
    let (f, state) = opened().await;
    f.store.put(
        "settings",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!(common::token_limits::SETTINGS_SK)),
            (common::token_limits::MAX_NEW_TOKENS, json!(1000)),
        ],
    );
    f.store.put(
        "analytics",
        &[
            ("team_id", json!(TEAM)),
            (
                "period",
                json!(chrono::Utc::now().format("%Y-%m").to_string()),
            ),
            ("total_tokens_in", json!(5000)),
        ],
    );
    let kit = crate::routes::start_work::kit(&state, TEAM).await;
    let limits = common::start_work::limits(&kit.world(), TEAM).await;
    assert!(limits.is_err(), "the limit is reached for CoderHelm's work");
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let (s, v) = start(&state, &tok, "larkspur/checkout#8").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(runs(&f)[0]["status"], "needs_input");
}

/// The team's Jira app: one sprint, and a lookup by key, which gets no
/// answer for FERN-170.
struct Tracker;

#[async_trait::async_trait]
impl Http for Tracker {
    async fn send(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let ask: Value = serde_json::from_slice(&req.body.unwrap_or_default()).unwrap();
        let issues = json!([
            {"key": "FERN-141", "summary": "Email the receipt again", "assignee_id": HERS, "assignee": "Priya Raman", "status": "To do", "status_category": "new", "type": "Story", "description": "Send it once more from the order page."},
            {"key": "FERN-150", "summary": "Tidy the footer", "assignee_id": "", "assignee": "", "status": "To do", "status_category": "new"},
            {"key": "FERN-160", "summary": "Receipt in two languages", "assignee_id": "acct-sam-0002", "assignee": "Sam Okoro", "status": "To do", "status_category": "new"},
            {"key": "FERN-170", "summary": "Print the receipt", "assignee_id": HERS, "assignee": "Priya Raman", "status": "To do", "status_category": "new"},
            {"key": "FERN-9", "summary": "Old receipt text", "assignee_id": HERS, "assignee": "Priya Raman", "status": "Done", "status_category": "done"},
        ]);
        let mut answer = json!({"issues": issues});
        if ask["team_sprint"].is_object() {
            answer["team_sprint"] = json!({"found": true, "kind": "scrum"});
        } else {
            let keys = ask["keys"].clone();
            if keys == json!(["FERN-170"]) {
                return Ok(HttpResponse {
                    status: 503,
                    headers: Vec::new(),
                    body: Vec::new(),
                });
            }
            let asked = |i: &Value| keys.as_array().is_some_and(|k| k.contains(&i["key"]));
            answer["issues"] = issues
                .as_array()
                .unwrap()
                .iter()
                .filter(|i| asked(i))
                .cloned()
                .collect();
        }
        Ok(HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: serde_json::to_vec(&answer).unwrap(),
        })
    }
}

const HERS: &str = "acct-priya-0001";

/// A Jira with one project on. `proven`: Priya confirmed her account with a
/// code; else CoderHelm only knows her email there.
fn with_jira(f: &fake_aws::Fake, proven: bool) {
    team_jira::use_http(TEAM, Arc::new(Tracker));
    f.store.put(
        "jira-config",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("JIRA#config")),
            (
                "add_comment_url",
                json!("https://jira-app.example.com/comment"),
            ),
            (
                "get_issues_url",
                json!("https://jira-app.example.com/issues"),
            ),
            ("forge_secret", json!("s")),
            ("site_url", json!("https://fern.example.com")),
        ],
    );
    f.store.put(
        "jira-config",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("JIRA#PROJECT#FERN")),
            ("enabled", json!(true)),
        ],
    );
    let mut account = vec![
        ("pk", json!(TEAM)),
        ("sk", json!(format!("JIRAUSER#{HERS}"))),
        ("name", json!("Priya Raman")),
        ("email", json!("priya@larkspur.example")),
    ];
    if proven {
        account.push(("linked_user", json!("priya")));
        account.push(("link_method", json!("code")));
        f.store.put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!("FORYOU#JIRA#priya")),
                ("account_id", json!(HERS)),
                ("method", json!("code")),
            ],
        );
    }
    f.store.put("settings", &account);
}

async fn listed(state: &Arc<AppState>, tok: &str, word: &str) -> (Vec<(String, String)>, Value) {
    let q = Query(tickets::Search { q: word.into() });
    let (s, v) = read(tickets::list(State(state.clone()), bearer(tok), q).await).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let word = |t: &Value, k: &str| t[k].as_str().unwrap_or("").to_string();
    let rows = v["tickets"].as_array().unwrap().iter();
    let rows = rows.map(|t| (word(t, "key"), word(t, "state"))).collect();
    (rows, v)
}

fn pairs(want: &[(&str, &str)]) -> Vec<(String, String)> {
    want.iter()
        .map(|(k, s)| (k.to_string(), s.to_string()))
        .collect()
}

/// The whole list, from Jira and GitHub, on a test's own small stack.
#[tokio::test]
async fn the_list_is_read_from_both_trackers_and_follows_a_start() {
    let (f, state) = opened().await;
    with_jira(&f, true);
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let (rows, v) = listed(&state, &tok, "").await;
    let want = [
        ("FERN-141", "ready"),
        ("FERN-170", "ready"),
        ("FERN-150", "ready"),
        ("larkspur/checkout#7", "ready"),
    ];
    assert_eq!(rows, pairs(&want), "{v}");
    assert_eq!(
        (&v["failed"], &v["note"]),
        (&json!(false), &json!("")),
        "{v}"
    );
    assert_eq!(v["repos"], json!([REPO]));
    // A search finds what is somebody else's, and says so.
    let (rows, v) = listed(&state, &tok, "FERN-160").await;
    assert_eq!(rows, pairs(&[("FERN-160", "with_someone")]), "{v}");
    assert_eq!(v["tickets"][0]["who"], "Sam Okoro");
    let (s, v) = start(&state, &tok, "larkspur/checkout#7").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let (rows, v) = listed(&state, &tok, "").await;
    assert!(
        rows.contains(&("larkspur/checkout#7".into(), "with_you".into())),
        "{v}"
    );
}

#[tokio::test]
async fn a_jira_ticket_is_started_by_the_person_it_is_assigned_to() {
    let (f, state) = opened().await;
    with_jira(&f, true);
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    for (ticket, says) in [
        ("FERN-160", "FERN-160 is assigned to Sam Okoro."),
        ("FERN-9", "FERN-9 is finished in Jira already."),
        ("FERN-777", "CoderHelm couldn't read FERN-777 in Jira, so nothing was started. It may have moved to another project, or CoderHelm may not have access to it. Try again in a moment."),
    ] {
        let (s, v) = start_in(&state, &tok, ticket, REPO).await;
        assert_eq!((s, &v["message"]), (StatusCode::CONFLICT, &json!(says)));
    }
    assert!(runs(&f).is_empty());
    let (s, v) = start_in(&state, &tok, "FERN-141", REPO).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let r = &runs(&f)[0];
    for (k, want) in [
        ("ticket_id", "FERN-141"),
        ("ticket_source", "jira"),
        ("status", "needs_input"),
        ("local_taken_over_by", PRIYA),
        ("repo", REPO),
    ] {
        assert_eq!(r[k], want, "{k}");
    }
    let body = v["brief"]["ticket_body"].as_str().unwrap();
    assert!(body.contains("Send it once more"), "{body}");
}

/// The board CoderHelm keeps says the ticket is hers, but Jira doesn't
/// answer when she starts it: somebody else may have it by now.
#[tokio::test]
async fn a_ticket_jira_doesnt_answer_for_isnt_started_from_the_kept_board() {
    let (f, state) = opened().await;
    with_jira(&f, true);
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let (rows, v) = listed(&state, &tok, "").await;
    assert!(rows.contains(&("FERN-170".into(), "ready".into())), "{v}");
    let (s, v) = start_in(&state, &tok, "FERN-170", REPO).await;
    let says = "FERN-170 couldn't be read from Jira just now, so nothing was started. Try again in a moment.";
    assert_eq!((s, &v["message"]), (StatusCode::CONFLICT, &json!(says)));
    assert!(runs(&f).is_empty());
}

/// A match by email shows their tickets; it doesn't let them act as that
/// Jira account.
#[tokio::test]
async fn a_match_without_proof_lists_tickets_and_starts_none() {
    let (f, state) = opened().await;
    with_jira(&f, false);
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let (rows, v) = listed(&state, &tok, "").await;
    assert!(rows.contains(&("FERN-141".into(), "ready".into())), "{v}");
    let (s, v) = start_in(&state, &tok, "FERN-141", REPO).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    let says = v["message"].as_str().unwrap();
    assert!(says.contains("which Jira account is yours"), "{says}");
    assert!(runs(&f).is_empty());
}

fn run(fields: &[(&str, &str)]) -> HashMap<String, AttributeValue> {
    fields
        .iter()
        .map(|(k, v)| {
            let v = if *k == "pr_number" {
                AttributeValue::N(v.to_string())
            } else {
                AttributeValue::S(v.to_string())
            };
            (k.to_string(), v)
        })
        .collect()
}

#[test]
fn a_tickets_runs_say_where_it_stands() {
    let now = chrono::Utc::now();
    let at = now.to_rfc3339();
    let at = at.as_str();
    let state = |r: &[(&str, &str)]| standing(&[run(r)], PRIYA, now).state;
    assert_eq!(standing(&[], PRIYA, now).state, TicketState::Ready);
    let mine = [
        ("run_id", "R1"),
        ("status", "needs_input"),
        ("local_state", "taken_over"),
        ("local_taken_over_by", PRIYA),
        ("updated_at", "2026-01-01T00:00:00Z"),
    ];
    assert_eq!(state(&mine), TicketState::WithYou);
    let mut hers = mine;
    hers[3].1 = SAM;
    assert_eq!(state(&hers), TicketState::WithSomeone);
    // Cancelled: nobody has it.
    let mut over = mine;
    over[1].1 = "cancelled";
    assert_eq!(state(&over), TicketState::Ready);
    // Its pull request stays open, and nobody starts beside it until that
    // one is merged or closed.
    let mut over = over.to_vec();
    over.push(("pr_number", "31"));
    assert_eq!(state(&over), TicketState::PullRequest);
    over.push(("pr_outcome", "closed"));
    assert_eq!(state(&over), TicketState::Ready);
    assert_eq!(
        state(&[("run_id", "R1"), ("status", "running"), ("updated_at", at)]),
        TicketState::CoderHelm
    );
    assert_eq!(
        state(&[
            ("run_id", "R1"),
            ("status", "needs_input"),
            ("updated_at", at)
        ]),
        TicketState::NeedsAnswer
    );
    // One that waits for its machine works on the ticket for as long as it
    // may wait, though nothing changes on it.
    let old = (now - chrono::Duration::hours(4)).to_rfc3339();
    let waits = |status, state, left: i64, person| {
        let mut r = run(&[
            ("run_id", "R1"),
            ("status", status),
            ("local_state", state),
            ("runner_person", person),
            ("updated_at", old.as_str()),
        ]);
        let until = AttributeValue::N((now.timestamp() + left).to_string());
        r.insert("local_fallback_at".into(), until);
        let at = standing(&[r], PRIYA, now);
        (at.state, at.doing)
    };
    for (s, says) in [
        ("waiting_for_machine", "waits for your machine"),
        ("queued", "waits for your machine"),
        ("offered", "waits for your machine"),
        ("awaiting_start", "waits for you to start it"),
        ("limit", "waits for your Claude plan"),
    ] {
        assert_eq!(
            waits("running", s, 7200, PRIYA),
            (TicketState::CoderHelm, says.into()),
            "{s}"
        );
    }
    assert_eq!(
        waits("queued", "waiting_for_machine", 7200, SAM).1,
        "waits for a machine"
    );
    for (status, state, left) in [
        ("running", "waiting_for_machine", -3600),
        ("running", "running", 7200),
        ("failed", "waiting_for_machine", 7200),
    ] {
        let at = waits(status, state, left, PRIYA).0;
        assert_eq!(at, TicketState::Ready, "{status} {state} {left}");
    }
    // One that goes on by itself asks nobody anything: what it waits for.
    use common::token_room::{Pause, PLAN_BUILD_MINUTES, PLAN_RUNS};
    let next = "2027-01-01T00:00:00Z";
    for (pause, says) in [
        (
            Pause::plan_limit(PLAN_RUNS, 25, 25, next),
            "waits, no runs left",
        ),
        (
            Pause::plan_limit(PLAN_BUILD_MINUTES, 9, 9, next),
            "waits, no build minutes left",
        ),
        (Pause::no_model_key(), "waits for a model key"),
    ] {
        let mut on = common::run_wait::WaitingOn::fixed("Wait", "", "");
        on.pause = Some(pause);
        let on = serde_json::to_string(&on).unwrap();
        let paused = [
            ("run_id", "R1"),
            ("status", "needs_input"),
            ("waiting_on", on.as_str()),
        ];
        let at = standing(&[run(&paused)], PRIYA, now);
        let at = (at.state, at.doing.as_str());
        assert_eq!(at, (TicketState::CoderHelm, says));
    }
    let pr = [
        ("run_id", "R1"),
        ("status", "completed"),
        ("pr_number", "31"),
    ];
    assert_eq!(state(&pr), TicketState::PullRequest);
    // Only the newest run's pull request counts, and an older run a person
    // has comes before everything newer.
    let newer = run(&[("run_id", "R2"), ("status", "failed")]);
    assert_eq!(
        standing(&[run(&pr), newer.clone()], PRIYA, now).state,
        TicketState::Ready
    );
    assert_eq!(
        standing(&[newer, run(&mine)], PRIYA, now).state,
        TicketState::WithYou
    );
    // One that gave way never started: the ticket stands where the run that
    // had it stands. One that went on in a later run is no such run.
    let asks = [("run_id", "R1"), ("status", "needs_input")];
    let gave_way = |to| run(&[("run_id", "R2"), ("status", "retried"), ("retried_as", to)]);
    for (old, stands) in [
        (run(&pr), TicketState::PullRequest),
        (run(&asks), TicketState::NeedsAnswer),
    ] {
        let at = standing(&[old.clone(), gave_way("R1")], PRIYA, now);
        assert_eq!((at.state, at.run_id.as_str()), (stands, "R1"));
        let at = standing(&[old, gave_way("R3")], PRIYA, now);
        assert_eq!(at.state, TicketState::Ready);
    }
}

#[test]
fn the_list_has_their_tickets_then_nobodys_and_a_search_finds_the_rest() {
    let issues = [
        json!({"key": "FERN-141", "summary": "Email the receipt again", "assignee_id": "acct-priya", "status_category": "new", "blocked_by": ["FERN-140", "FERN-9", "OTHER-1"]}),
        json!({"key": "FERN-150", "summary": "Tidy the footer", "assignee_id": "", "status_category": "new"}),
        json!({"key": "FERN-140", "summary": "Show the pickup time", "assignee_id": "acct-priya", "status_category": "new"}),
        json!({"key": "FERN-9", "summary": "Old receipt text", "assignee_id": "acct-priya", "status_category": "done"}),
        json!({"key": "FERN-160", "summary": "Receipt in two languages", "assignee_id": "acct-sam", "assignee": "Sam Okoro", "status_category": "new"}),
    ];
    let site = "https://fern.example.com";
    let rows = board_rows(&issues, "acct-priya", site, "");
    let keys: Vec<&str> = rows.iter().map(|r| r.key.as_str()).collect();
    assert_eq!(keys, ["FERN-141", "FERN-140", "FERN-150"]);
    // Only what is known to be unfinished holds it.
    assert_eq!(rows[0].waits_for, ["FERN-140"]);
    assert!(rows[0].mine && !rows[2].mine);
    assert_eq!(rows[0].url, "https://fern.example.com/browse/FERN-141");

    let found = board_rows(&issues, "acct-priya", site, "receipt");
    let of = |k: &str| found.iter().find(|r| r.key == k).unwrap();
    assert_eq!(found.len(), 3);
    assert_eq!(of("FERN-9").state, TicketState::Done);
    assert_eq!(of("FERN-160").state, TicketState::WithSomeone);
    assert_eq!(of("FERN-160").who, "Sam Okoro");

    // Without a tracker: an admin gets the page, anybody else who to ask.
    assert!(no_jira(true).contains("/settings/integrations/jira"));
    let link = no_jira(true).split(' ').next_back().unwrap().to_string();
    assert!(
        common::local_runs::links::page_of(&link).is_some(),
        "{link}"
    );
    assert!(no_jira(false).ends_with("An admin connects it in Settings, Integrations."));

    let on = ["fernway/shop".to_string()];
    let items = [
        json!({"repository_url": "https://api.github.com/repos/Fernway/shop", "number": 41, "title": "Round prices", "html_url": "https://github.com/fernway/shop/issues/41"}),
        json!({"repository_url": "https://api.github.com/repos/else/where", "number": 1, "title": "No"}),
        json!({"repository_url": "https://api.github.com/repos/fernway/shop", "number": 42, "title": "A change", "pull_request": {}}),
    ];
    let rows = issue_rows(&items, &on, "");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key, "fernway/shop#41");
    assert_eq!(rows[0].repo, "fernway/shop");
}
