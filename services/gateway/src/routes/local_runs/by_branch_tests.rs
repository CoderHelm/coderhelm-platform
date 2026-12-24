//! Giving a run back by its branch (`by_branch`), against the AWS stand-in
//! and the test process's GitHub stand-in, a real git repository. Invented
//! data only.

use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use common::local_runs::given;
use common::local_runs::store::Tables;
use common::local_runs::{Tick, TickMessage};
use common::messages::WorkerMessage;
use runner_api::handed::{HandedKind, HandedPost, Pushed};
use runner_api::machines::LocalState;
use serde_json::{json, Value};

use super::handed_tests::{claimed, nothing, post, run_item, send, set};
use super::tests::{bearer, claims, enrol, read, setup, PRIYA, REPO, SAM, TEAM};
use super::{handed, tables};
use crate::{fake_aws, AppState};

struct Own {
    f: fake_aws::Fake,
    state: Arc<AppState>,
    tok: String,
    run: &'static str,
    branch: String,
}

impl Own {
    /// Priya's machine codes the run's first round, and nothing is on the
    /// run's branch yet.
    async fn coding(run: &'static str) -> Own {
        let (f, mut state) = setup().await;
        Arc::get_mut(&mut state)
            .expect("nobody else has the state")
            .config
            .worker_function_name = "worker".into();
        f.store.set_worker_takes(&[given::TAKES]);
        let (tok, _) = claimed(&f, &state, run).await;
        let branch = format!("shop-500-{}", run.to_lowercase());
        set(&state, run, "local_branch", &branch).await;
        set(&state, run, "base_branch", "main").await;
        let key = Tables::blob_key(TEAM, run, 0, "ticket");
        let ticket = json!({"ticket_id": "SHOP-500"});
        tables(&state).put_blob(&key, &ticket).await.unwrap();
        Own {
            f,
            state,
            tok,
            run,
            branch,
        }
    }

    /// The same, taken over by Priya.
    async fn taken(run: &'static str) -> Own {
        let o = Own::coding(run).await;
        let v = o.take().await;
        assert_eq!(v["push_to"], json!(o.branch), "{v}");
        o
    }

    async fn take(&self) -> Value {
        let (s, v) = self.take_with(&self.tok).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        v
    }

    async fn take_with(&self, tok: &str) -> (StatusCode, Value) {
        let state = State(self.state.clone());
        read(handed::runner_takeover(state, bearer(tok), Path(self.run.into())).await).await
    }

    fn pushed(&self, head: &str) -> HandedPost {
        HandedPost {
            pushed: Some(Pushed {
                repo: REPO.into(),
                branch: self.branch.clone(),
                head: head.into(),
            }),
            ..nothing()
        }
    }

    async fn give(&self, p: HandedPost) -> (StatusCode, Value) {
        send(&self.state, &self.tok, self.run, p).await
    }

    async fn accepted(&self, p: HandedPost) {
        let (s, v) = self.give(p).await;
        assert_eq!(
            (s, &v["verdict"]),
            (StatusCode::OK, &json!("accepted")),
            "{v}"
        );
    }

    /// The give-back isn't taken: nothing starts and the run stays hers.
    async fn stays(&self, p: HandedPost, status: StatusCode) -> Value {
        let (s, v) = self.give(p).await;
        assert_eq!(s, status, "{v}");
        assert_ne!(v["verdict"], "accepted", "{v}");
        let rec = tables(&self.state).run_local(TEAM, self.run).await;
        assert_eq!(rec.unwrap().unwrap().state, Some(LocalState::TakenOver));
        assert_eq!(self.started(), 0);
        v
    }

    /// Given back on the run page.
    async fn page(&self) -> (StatusCode, Value) {
        let priya = claims(PRIYA, "member", Some("priya-raman"));
        let state = State(self.state.clone());
        read(handed::give_back(state, Extension(priya), Path(self.run.into())).await).await
    }

    /// How often the worker was told to go on.
    fn started(&self) -> usize {
        let ours = |m: &TickMessage| m.run_id == self.run && m.tick == Tick::GivenBack;
        let sent = self.f.store.sent();
        sent.iter()
            .filter(
                |b| matches!(serde_json::from_str(b), Ok(WorkerMessage::LocalTick(m)) if ours(&m)),
            )
            .count()
    }

    /// The worker went on with the run.
    async fn went_on(&self) {
        set(&self.state, self.run, given::BRANCH, "").await;
        set(&self.state, self.run, "executor", "cloud").await;
        set(&self.state, self.run, "local_state", "moved_to_cloud").await;
    }
}

#[tokio::test]
async fn a_first_round_given_back_by_branch_keeps_its_branch_to_go_on_from() {
    let o = Own::taken("BYB1").await;
    let gh = super::e2e::github();
    // The copy as it was at the takeover is sent, then she works on.
    let (_, v) = o.give(post(HandedKind::Copy, "src/cart.ts", "a\n")).await;
    assert_eq!(v["verdict"], "accepted", "{v}");
    let copy = run_item(&o.state, o.run).await["local_checkpoint"].clone();
    let head = gh.push(&o.branch, "", "Round the total");
    let note = "The rounding is done; the test is left.";
    o.accepted(HandedPost {
        note: note.into(),
        ..o.pushed(&head)
    })
    .await;
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run[given::BRANCH], json!(o.branch), "{run}");
    assert_eq!(run["local_state"], "running", "{run}");
    assert_eq!(
        run["local_checkpoint"], "",
        "the older copy isn't put on top"
    );
    let kept = tables(&o.state)
        .blob::<Value>(copy.as_str().unwrap())
        .await
        .unwrap();
    assert!(kept.is_some(), "what she sent stays stored");
    assert!(run["steer"].as_str().unwrap().contains(note), "{run}");
    assert_eq!(o.started(), 1);
}

#[tokio::test]
async fn a_newer_commit_on_the_branch_is_kept_and_a_missing_one_is_said() {
    let o = Own::taken("BYB2").await;
    let gh = super::e2e::github();
    let (repo_missing, other) = (o.pushed(&"a".repeat(40)), "The branch isn't there yet");
    let v = o.stays(repo_missing, StatusCode::OK).await;
    let why = v["notes"][0]["message"].as_str().unwrap().to_string();
    assert!(why.contains("isn't on"), "{other}: {why}");
    let head = gh.push(&o.branch, "", "Round the total");
    // The branch moved to something that doesn't hold her commit.
    gh.push(&o.branch, "", "Start over");
    o.stays(o.pushed(&head), StatusCode::OK).await;
    // Somebody committed on top of hers between the push and the read.
    let theirs = gh.push(&o.branch, &head, "Fix a word");
    o.accepted(o.pushed(&head)).await;
    let at = gh.push(&format!("{}-look", o.branch), &theirs, "x");
    assert_ne!(at, theirs, "the branch is only read");
}

#[tokio::test]
async fn what_cannot_be_read_leaves_the_run_with_its_person() {
    let o = Own::coding("BYB3").await;
    set(&o.state, o.run, "local_branch", "unreadable/shop-500").await;
    let v = o.take().await;
    assert_eq!(v["push_to"], "unreadable/shop-500", "{v}");
    let mut p = o.pushed(&"a".repeat(40));
    p.pushed.as_mut().unwrap().branch = "unreadable/shop-500".into();
    o.stays(p, StatusCode::SERVICE_UNAVAILABLE).await;
}

#[tokio::test]
async fn a_give_back_sent_twice_is_taken_twice_and_starts_once() {
    let o = Own::taken("BYB4").await;
    let gh = super::e2e::github();
    let head = gh.push(&o.branch, "", "Round the total");
    o.accepted(o.pushed(&head)).await;
    // Nothing went on yet: the worker is told again, and drops the second.
    o.accepted(o.pushed(&head)).await;
    assert_eq!(o.started(), 2);
    // Once it went on, with newer commits too, nothing more is sent.
    o.went_on().await;
    gh.push(&o.branch, &head, "CoderHelm goes on");
    o.accepted(o.pushed(&head)).await;
    assert_eq!(o.started(), 2);
    // Another head comes too late, and the copy stays.
    let late = gh.push(&format!("{}-late", o.branch), &head, "One more thing");
    let (s, v) = o.give(o.pushed(&late)).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert!(v.to_string().contains("already went on"), "{v}");
    assert_eq!(o.started(), 2);
}

#[tokio::test]
async fn an_ended_run_and_another_branch_are_not_taken() {
    let o = Own::taken("BYB5").await;
    let gh = super::e2e::github();
    let head = gh.push(&o.branch, "", "Round the total");
    for (repo, branch) in [
        (REPO, "somebody-elses"),
        (REPO, "main"),
        ("larkspur/payments", o.branch.as_str()),
    ] {
        let mut p = o.pushed(&head);
        p.pushed = Some(Pushed {
            repo: repo.into(),
            branch: branch.into(),
            head: head.clone(),
        });
        let v = o.stays(p, StatusCode::OK).await;
        assert!(v.to_string().contains("went somewhere else"), "{v}");
    }
    for ended in ["cancelled", "merged"] {
        set(&o.state, o.run, "status", ended).await;
        let v = o.stays(o.pushed(&head), StatusCode::OK).await;
        assert!(v.to_string().contains("has ended"), "{v}");
    }
}

/// A run a person started from their ticket and took over: no machine had a
/// round of it, and none keeps a copy.
async fn no_copy(run: &'static str) -> Own {
    let o = Own::coding(run).await;
    let branch = format!("shop-501-{}", run.to_lowercase());
    let run: &'static str = format!("{run}B").leak();
    let row = [
        ("team_id", json!(TEAM)),
        ("run_id", json!(run)),
        ("repo_owner", json!("larkspur")),
        ("repo_name", json!("checkout")),
        ("ticket_id", json!("SHOP-501")),
        ("installation_id", json!(7)),
        ("status", json!("running")),
        ("title", json!("Tax")),
        ("assignee_id", json!(PRIYA)),
        ("executor", json!("local")),
        ("base_branch", json!("main")),
        ("local_branch", json!(branch)),
    ];
    o.f.store.put("runs", &row);
    let key = Tables::blob_key(TEAM, run, 0, "ticket");
    let ticket = json!({"ticket_id": "SHOP-501"});
    tables(&o.state).put_blob(&key, &ticket).await.unwrap();
    let o = Own { run, branch, ..o };
    let v = o.take().await;
    let got = (&v["push_to"], &v["copy_on"], &v["no_push"]);
    assert_eq!(got, (&json!(o.branch), &json!(""), &Value::Null), "{v}");
    o
}

#[tokio::test]
async fn a_run_with_no_round_before_it_is_given_back_by_branch() {
    let o = no_copy("BYB6").await;
    let head = super::e2e::github().push(&o.branch, "", "Add the tax");
    o.accepted(HandedPost {
        round: 0,
        ..o.pushed(&head)
    })
    .await;
    assert_eq!(o.started(), 1);
}

/// Given back on the run page, with no copy anywhere: what was pushed to
/// the branch from elsewhere is what the run goes on from.
#[tokio::test]
async fn a_give_back_from_the_page_goes_on_from_what_was_pushed() {
    let o = no_copy("BYB10").await;
    super::e2e::github().push(&o.branch, "", "Add the tax");
    let (s, v) = o.page().await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert!(v["message"].as_str().unwrap().contains(&o.branch), "{v}");
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run[given::BRANCH], json!(o.branch), "{run}");
    assert_eq!(o.started(), 1);

    // Not read: the run stays theirs.
    let o = no_copy("BYB11").await;
    set(&o.state, o.run, "local_branch", "unreadable/shop-501").await;
    let (s, v) = o.page().await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE, "{v}");
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_state"], "taken_over", "{run}");
    assert_eq!(o.started(), 0);
}

/// The copy didn't change, but its branch did: pushed from elsewhere.
#[tokio::test]
async fn an_unchanged_copy_goes_on_from_what_was_pushed() {
    let o = Own::taken("BYB12").await;
    super::e2e::github().push(&o.branch, "", "Round the total");
    o.accepted(nothing()).await;
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run[given::BRANCH], json!(o.branch), "{run}");
    assert_eq!(o.started(), 1);
}

/// The copy's machine: while it is there the run is given back from it, and
/// one that was removed doesn't hold the run.
#[tokio::test]
async fn only_a_machine_that_is_still_there_keeps_the_run() {
    let o = Own::taken("BYB13").await;
    let head = super::e2e::github().push(&o.branch, "", "Round the total");
    let (_, _, other) = enrol(&o.state, "Priya's old laptop").await;
    set(&o.state, o.run, "local_handed_device", &other).await;
    let v = o.stays(o.pushed(&head), StatusCode::OK).await;
    assert!(v.to_string().contains("Priya's old laptop"), "{v}");
    assert_eq!(o.take().await["no_push"]["code"], "other_machine");
    let t = tables(&o.state);
    t.remove_device(TEAM, &other, "removed").await.unwrap();
    assert_eq!(o.take().await["push_to"], json!(o.branch));
    o.accepted(o.pushed(&head)).await;
}

/// The work landed and a step in the cloud checks it: nobody takes the run
/// over until that is done.
#[tokio::test]
async fn a_run_the_cloud_is_checking_is_not_taken_over() {
    let o = Own::coding("BYB14").await;
    set(&o.state, o.run, "local_state", "pushed").await;
    let (s, v) = o.take_with(&o.tok).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert!(v.to_string().contains("checking it now"), "{v}");
    set(&o.state, o.run, "status", "needs_input").await;
    o.take().await;
}

#[tokio::test]
async fn taking_over_again_answers_the_same_and_changes_nothing() {
    let o = Own::coding("BYB7").await;
    let first = o.take().await;
    assert_eq!(first["was_writing"], true, "{first}");
    let before = run_item(&o.state, o.run).await;
    let again = o.take().await;
    for k in [
        "run_id", "ticket", "repo", "branch", "base_sha", "push_to", "copy_on",
    ] {
        assert_eq!(again[k], first[k], "{k}");
    }
    assert_eq!(again["copy_on"], "Priya's MacBook", "{again}");
    assert_eq!(again["was_writing"], false, "{again}");
    // From the run page too.
    let priya = claims(PRIYA, "member", Some("priya-raman"));
    let page =
        super::session::takeover(State(o.state.clone()), Extension(priya), Path(o.run.into()));
    assert_eq!(read(page.await).await.0, StatusCode::OK);
    assert_eq!(run_item(&o.state, o.run).await, before);
}

#[tokio::test]
async fn nobody_else_takes_it_or_gives_it_back() {
    let o = Own::taken("BYB8").await;
    let head = super::e2e::github().push(&o.branch, "", "Round the total");
    let before = run_item(&o.state, o.run).await;
    // Another person of the team.
    let sam = claims(SAM, "member", Some("sam-lee"));
    let page = super::session::takeover(State(o.state.clone()), Extension(sam), Path(o.run.into()));
    assert_eq!(read(page.await).await.0, StatusCode::FORBIDDEN);
    set(&o.state, o.run, "local_taken_over_by", SAM).await;
    let (s, _) = o.take_with(&o.tok).await;
    assert_eq!(s, StatusCode::CONFLICT);
    let (s, _) = o.give(o.pushed(&head)).await;
    assert_eq!(s, StatusCode::CONFLICT);
    set(&o.state, o.run, "local_taken_over_by", PRIYA).await;
    // Another team.
    let mut other = claims(PRIYA, "member", Some("priya-raman"));
    other.team_id = "TEAM#fernway".into();
    let page =
        super::session::takeover(State(o.state.clone()), Extension(other), Path(o.run.into()));
    assert_eq!(read(page.await).await.0, StatusCode::NOT_FOUND);
    assert_eq!(run_item(&o.state, o.run).await, before);
    // A machine that was removed.
    let (tok, _, device) = enrol(&o.state, "Priya's old laptop").await;
    let t = tables(&o.state);
    let removed = t.remove_device(TEAM, &device, "removed").await;
    assert!(removed.is_ok());
    assert_eq!(o.take_with(&tok).await.0, StatusCode::UNAUTHORIZED);
    let (s, _) = send(&o.state, &tok, o.run, o.pushed(&head)).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
    assert_eq!(run_item(&o.state, o.run).await, before);
    assert_eq!(o.started(), 0);
}

/// No branch is named for work that couldn't go on from it.
#[tokio::test]
async fn a_run_that_cannot_go_on_from_a_branch_names_none() {
    let o = Own::taken("BYB9").await;
    let head = super::e2e::github().push(&o.branch, "", "Round the total");
    // The worker is of another version, or doesn't answer.
    o.f.store.set_worker_takes(&[]);
    let v = o.take().await;
    assert_eq!(
        (&v["push_to"], &v["no_push"]["code"]),
        (&json!(""), &json!("updating"))
    );
    o.stays(o.pushed(&head), StatusCode::OK).await;
    o.f.store.set_worker_takes(&[given::TAKES]);
    let branch = o.branch.as_str();
    for (field, to, back, code) in [
        (
            "run_repos",
            "larkspur/checkout,larkspur/payments",
            "",
            "several_repositories",
        ),
        ("local_round_kind", "plan", "initial", "planning"),
        ("local_branch", "main", branch, "no_branch"),
        ("local_branch", "x;id", branch, "no_branch"),
    ] {
        set(&o.state, o.run, field, to).await;
        let v = o.take().await;
        assert_eq!(
            (&v["push_to"], &v["no_push"]["code"]),
            (&json!(""), &json!(code))
        );
        assert!(!v["no_push"]["message"].as_str().unwrap().is_empty());
        o.stays(o.pushed(&head), StatusCode::OK).await;
        set(&o.state, o.run, field, back).await;
    }
    assert_eq!(o.take().await["push_to"], json!(o.branch));
}
