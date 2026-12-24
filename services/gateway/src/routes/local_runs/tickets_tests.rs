//! The person's own tickets and starting one with them (`tickets`), against
//! the AWS stand-in and the test process's GitHub stand-in. Invented data
//! only.

use std::collections::HashMap;
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::State;
use axum::http::StatusCode;
use axum::Json;
use common::local_runs::store::Tables;
use common::messages::TicketMessage;
use common::one_run::{self, Claim};
use common::one_run_store::{ClaimTable, Taken};
use runner_api::handed::{HandedKind, HandedPost};
use runner_api::run::Brief;
use runner_api::tickets::{StartWithMe, TicketState};
use serde_json::{json, Value};

use super::tests::{bearer, enrol, read, setup, PRIYA, REPO, SAM, TEAM};
use super::tickets::{board_rows, issue_rows, no_jira, standing};
use super::{handed, tables, tickets};
use crate::{fake_aws, AppState};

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
    let ask = StartWithMe {
        ticket: ticket.into(),
        repo: String::new(),
    };
    read(tickets::start(State(state.clone()), bearer(tok), Json(ask)).await).await
}

fn runs(f: &fake_aws::Fake) -> Vec<Value> {
    f.store.rows("runs")
}

#[tokio::test]
async fn a_ticket_started_by_a_person_is_theirs_and_nothing_runs() {
    let (f, state) = setup().await;
    ready(&f);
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
    let (f, state) = setup().await;
    ready(&f);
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
    let (f, mut state) = setup().await;
    Arc::get_mut(&mut state)
        .expect("nobody else has the state")
        .config
        .worker_function_name = "worker".into();
    f.store
        .set_worker_takes(&[common::local_runs::given::TAKES]);
    ready(&f);
    let (tok, _, device) = enrol(&state, "Priya's MacBook").await;
    let (s, v) = start(&state, &tok, "larkspur/checkout#8").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let branch = v["branch"].as_str().unwrap().to_string();
    assert_eq!(v["push_to"], branch.as_str(), "{v}");
    let (_, again) = start(&state, &tok, "larkspur/checkout#8").await;
    assert_eq!(again["push_to"], branch.as_str(), "{again}");
    // Until a machine has the copy, any of theirs can make it.
    let (other, _, _) = enrol(&state, "Priya's studio").await;
    let (s, v2) = start(&state, &other, "larkspur/checkout#8").await;
    assert_eq!((s, &v2["already"]), (StatusCode::OK, &json!(true)), "{v2}");
    // Then the other makes no second one: that one couldn't go back.
    let mut row = runs(&f)[0].as_object().unwrap().clone();
    row.insert("local_handed_device".into(), json!(device));
    let row: Vec<(&str, Value)> = row.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
    f.store.put("runs", &row);
    let (s, v2) = start(&state, &other, "larkspur/checkout#8").await;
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

#[tokio::test]
async fn a_ticket_that_isnt_theirs_or_is_over_starts_nothing() {
    let (f, state) = setup().await;
    ready(&f);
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
    let (f, state) = setup().await;
    ready(&f);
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
        "CoderHelm is on larkspur/checkout#8 already (coding). Take that run over to go on yourself."
    );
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
    let (f, state) = setup().await;
    ready(&f);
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
