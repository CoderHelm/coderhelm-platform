//! Giving a run back by its branch (`by_branch`), against the AWS stand-in
//! and the test process's GitHub stand-in, a real git repository. Invented
//! data only.

use crate::behind::on_heap;
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use common::local_runs::given;
use common::local_runs::store::Tables;
use common::local_runs::{Tick, TickMessage};
use common::messages::WorkerMessage;
use runner_api::handed::{HandedKind, HandedPost, Pushed, TakeoverPost};
use runner_api::machines::LocalState;
use runner_api::run::RoundKind;
use serde_json::{json, Value};

use super::handed_tests::{claimed, nothing, post, run_item, send, set};
use super::tests::{bearer, beat, claims, enrol, poll, read, setup, PRIYA, REPO, SAM, TEAM};
use super::{handed, tables};
use crate::{fake_aws, AppState};

struct Own {
    f: fake_aws::Fake,
    state: Arc<AppState>,
    tok: String,
    device: String,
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
        let (tok, device) = on_heap(|| claimed(&f, &state, run)).await;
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
            device,
            run,
            branch,
        }
    }

    /// The same, taken over by Priya.
    async fn taken(run: &'static str) -> Own {
        let o = on_heap(|| Own::coding(run)).await;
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
        self.take_sending(tok, None).await
    }

    async fn take_sending(
        &self,
        tok: &str,
        body: Option<Json<TakeoverPost>>,
    ) -> (StatusCode, Value) {
        let (state, run) = (State(self.state.clone()), Path(self.run.to_string()));
        read(on_heap(|| handed::runner_takeover(state, bearer(tok), run, body)).await).await
    }

    /// From a machine that makes a copy for her.
    async fn take_keeping(&self, tok: &str) -> Value {
        self.take_making(tok, None).await
    }

    /// The same, from a runner that says whether it makes it from the branch.
    async fn take_making(&self, tok: &str, from_branch: Option<bool>) -> Value {
        let body = Some(Json(TakeoverPost {
            keeps_copy: true,
            from_branch,
        }));
        let (s, v) = self.take_sending(tok, body).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        v
    }

    /// Whose the run is, asked by her machine; asking changes nothing.
    async fn whose(&self) -> Value {
        let before = run_item(&self.state, self.run).await;
        let (state, run) = (State(self.state.clone()), Path(self.run.to_string()));
        let (s, v) =
            read(on_heap(|| handed::runner_whose(state, bearer(&self.tok), run)).await).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        assert_eq!(run_item(&self.state, self.run).await, before);
        v
    }

    fn pushed(&self, head: &str) -> HandedPost {
        HandedPost {
            pushed: Some(Pushed {
                repo: REPO.into(),
                branch: self.branch.clone(),
                head: head.into(),
            }),
            from_branch: Some(false),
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
        read(on_heap(|| handed::give_back(state, Extension(priya), Path(self.run.into()))).await)
            .await
    }

    /// Given back on the page, or from her copy with nothing changed in it.
    async fn page_or_untouched(&self, page: bool, round: u32) -> (StatusCode, Value) {
        if page {
            return self.page().await;
        }
        let p = HandedPost { round, ..nothing() };
        self.give(p).await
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
    // No such branch yet.
    let missing = o.pushed(&"a".repeat(40));
    let v = o.stays(missing, StatusCode::OK).await;
    let why = v["notes"][0]["message"].as_str().unwrap();
    assert!(why.contains("doesn't show your last commit"), "{why}");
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

/// GitHub may answer from just before a push: it is asked again before the
/// person hears that their commit isn't there.
#[tokio::test]
async fn a_commit_github_shows_a_moment_later_is_taken() {
    let gh = super::e2e::github();
    let at = |sha: &str| (200, json!({"object": {"sha": sha}}));
    // The branch as it was before the push, then no such branch.
    for (run, early) in [("BYB60", true), ("BYB61", false)] {
        let o = Own::taken(run).await;
        let before = gh.push(&o.branch, "", "Round the total");
        let head = gh.push(&o.branch, &before, "Round the tax too");
        let old = if early {
            at(&before)
        } else {
            (404, Value::Null)
        };
        let ask = format!("GET /repos/{REPO}/git/ref/heads/{}", o.branch);
        gh.says(&ask, vec![old.clone(), old, at(&head)]);
        o.accepted(o.pushed(&head)).await;
        assert_eq!(o.started(), 1);
    }
}

/// One that never shows is refused, and the run stays theirs.
#[tokio::test]
async fn a_commit_github_never_shows_is_not_taken() {
    let gh = super::e2e::github();
    let o = Own::taken("BYB62").await;
    let before = gh.push(&o.branch, "", "Round the total");
    let head = gh.push("shop-500-elsewhere", &before, "Round the tax too");
    let v = o.stays(o.pushed(&head), StatusCode::OK).await;
    assert!(
        v.to_string()
            .contains("GitHub doesn't show your last commit"),
        "{v}"
    );
}

/// A run closed while its person has it is theirs again once it's reopened:
/// nothing starts beside them, and they can give it back.
#[tokio::test]
async fn a_run_closed_and_reopened_is_still_its_persons() {
    use crate::routes::{api, run_close};
    let o = Own::taken("BYB63").await;
    let head = super::e2e::github().push(&o.branch, "", "Round the total");
    let sam = || Extension(claims(SAM, "member", Some("sam-lee")));
    let at = || (State(o.state.clone()), sam(), Path(o.run.to_string()));
    let sent = o.f.store.sent().len();

    let (state, who, run) = at();
    let closed = run_close::close_run(state, who, run, None).await.unwrap();
    assert_eq!(closed.0, StatusCode::OK, "{:?}", closed.1 .0);
    let v = o.stays(o.pushed(&head), StatusCode::OK).await;
    assert!(v.to_string().contains("has ended"), "{v}");

    let (state, who, run) = at();
    let (status, said) = run_close::reopen_run(state, who, run).await.unwrap();
    assert_eq!(status, StatusCode::OK, "{:?}", said.0);
    assert!(said.0["message"].as_str().unwrap().contains("still has it"));
    let item = run_item(&o.state, o.run).await;
    let text = |k: &str| item[k].as_str().unwrap().to_string();
    assert_eq!(text("status"), "needs_input");
    assert_eq!(text("local_state"), "taken_over");
    assert!(text("waiting_on").contains("took over"), "{item:?}");
    assert_eq!(o.whose().await["whose"], "yours");

    let (state, who, run) = at();
    let again = axum::extract::Query(api::RetryWhere { run_where: None });
    let retried = api::retry_run(state, who, run, again).await;
    assert_eq!(
        retried.err().map(|no| no.status),
        Some(StatusCode::CONFLICT)
    );
    assert_eq!(o.f.store.sent().len(), sent, "nothing started");

    o.accepted(o.pushed(&head)).await;
    assert_eq!(o.started(), 1);
}

/// Closing a run stops its pull request's gate; one the gate put in the merge
/// queue is looked at once more, and that look takes it out.
#[tokio::test]
async fn closing_a_run_sends_a_look_at_what_is_queued() {
    use crate::routes::run_close;
    for (run, queued) in [("BYQ1", true), ("BYQ2", false)] {
        let o = Own::taken(run).await;
        let url = format!("https://github.com/{REPO}/pull/7");
        set(&o.state, o.run, "pr_url", &url).await;
        let (owner, name) = REPO.split_once('/').unwrap();
        let mut gate = vec![
            ("pk", json!(TEAM)),
            ("sk", json!(common::merge_gate::record_sk(owner, name, 7))),
            ("state", json!("waiting_ci")),
            ("chain_id", json!("chain-1")),
            ("head_sha", json!("c0ffee")),
            ("base_branch", json!("main")),
            ("installation_id", json!(7)),
        ];
        if queued {
            gate.push(("queue_head", json!("c0ffee")));
        }
        let table = o.state.config.settings_table_name.clone();
        o.f.store.put(&table, &gate);
        let sent = o.f.store.sent().len();
        let who = Extension(claims(SAM, "member", Some("sam-lee")));
        let (state, at) = (State(o.state.clone()), Path(o.run.to_string()));
        let closed = run_close::close_run(state, who, at, None).await.unwrap();
        assert_eq!(closed.0, StatusCode::OK, "{:?}", closed.1 .0);
        let looks: Vec<_> = o.f.store.sent()[sent..]
            .iter()
            .filter_map(|b| match serde_json::from_str(b) {
                Ok(WorkerMessage::AwaitMerge(m)) => Some(m),
                _ => None,
            })
            .collect();
        assert_eq!(looks.len(), usize::from(queued), "{looks:?}");
        for m in looks {
            assert_eq!((m.pr_number, m.installation_id), (7, 7));
            assert_eq!(
                (m.head_sha.as_str(), m.base_branch.as_str()),
                ("c0ffee", "main")
            );
            assert!(m.chain_id.starts_with("stopped-"), "{m:?}");
        }
    }
}

/// How a ticket is started again on its run's page.
#[derive(Clone, Copy, Debug)]
enum Again {
    StartOver,
    Retry,
}

/// Its person lets the run go, and the ticket is started again.
async fn let_go_and_start_again(o: &Own, how: Again) {
    use crate::routes::api;
    // As every run's record has it.
    set(&o.state, o.run, "repo", REPO).await;
    let (state, run) = (State(o.state.clone()), Path(o.run.to_string()));
    let (s, v) = read(Box::pin(super::steer::cancel(state, bearer(&o.tok), run)).await).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let sent = o.f.store.sent().len();
    let who = Extension(claims(PRIYA, "member", Some("priya-raman")));
    let (state, run) = (State(o.state.clone()), Path(o.run.to_string()));
    // On the heap: a test's stack has little room beside these two.
    let refused = match how {
        Again::StartOver => Box::pin(api::reset_and_rerun(state, who, run)).await.err(),
        Again::Retry => {
            let at = axum::extract::Query(api::RetryWhere { run_where: None });
            Box::pin(api::retry_run(state, who, run, at)).await.err()
        }
    };
    assert_eq!(refused.map(|no| no.status), None, "{how:?}");
    assert_eq!(o.f.store.sent().len(), sent + 1, "{how:?}: a new run");
}

/// The old run stays as it was left, and nothing of it starts.
async fn stays_over(o: &Own) {
    assert_eq!(run_item(&o.state, o.run).await["status"], "retried");
    assert_eq!(o.started(), 0);
}

const STARTED_AGAIN: &str = "started again in a new run";

/// A run let go whose ticket was started again is over, whatever the machine
/// or the page asks: it never goes on beside the new one.
#[tokio::test]
async fn a_run_whose_ticket_was_started_again_is_not_given_back() {
    for (run, how) in [("BYB65", Again::StartOver), ("BYB66", Again::Retry)] {
        let o = Own::taken(run).await;
        let head = super::e2e::github().push(&o.branch, "", "Round the total");
        let_go_and_start_again(&o, how).await;

        let v = o.whose().await;
        assert_eq!(v["whose"], "ended", "{how:?}: {v}");
        assert!(v.to_string().contains(STARTED_AGAIN), "{how:?}: {v}");
        for p in [o.pushed(&head), nothing()] {
            let v = o.stays(p, StatusCode::OK).await.to_string();
            assert!(v.contains(STARTED_AGAIN), "{how:?}: {v}");
            assert!(v.contains("the copy on Priya's MacBook"), "{how:?}: {v}");
        }
        for (s, v) in [o.page().await, o.take_with(&o.tok).await] {
            assert_eq!(s, StatusCode::CONFLICT, "{how:?}: {v}");
            assert!(v.to_string().contains(STARTED_AGAIN), "{how:?}: {v}");
        }
        stays_over(&o).await;
    }
}

/// The ticket is started again between what the give-back read and what it
/// writes.
#[tokio::test]
async fn a_ticket_started_again_during_the_give_back_stops_it() {
    for (run, how) in [("BYB67", Again::StartOver), ("BYB68", Again::Retry)] {
        let o = Own::taken(run).await;
        let head = super::e2e::github().push(&o.branch, "", "Round the total");
        let stop = o.f.store.stop_update(&head);
        let giving = {
            let (state, tok, p) = (o.state.clone(), o.tok.clone(), o.pushed(&head));
            tokio::spawn(async move { send(&state, &tok, run, p).await })
        };
        stop.came.notified().await;
        let_go_and_start_again(&o, how).await;
        stop.go.notify_one();
        let (s, v) = giving.await.unwrap();
        assert_eq!(s, StatusCode::CONFLICT, "{how:?}: {v}");
        assert!(v.to_string().contains(STARTED_AGAIN), "{how:?}: {v}");
        stays_over(&o).await;
    }
}

/// The work CoderHelm keeps changes between what the give-back read and what
/// it writes: the run is still hers, and the next give-back is taken.
#[tokio::test]
async fn kept_work_that_changes_during_the_give_back_asks_for_another() {
    let o = Own::taken("BYB64").await;
    let head = super::e2e::github().push(&o.branch, "", "Round the total");
    let stop = o.f.store.stop_update(&head);
    let giving = {
        let (state, tok, p) = (o.state.clone(), o.tok.clone(), o.pushed(&head));
        let run = o.run;
        tokio::spawn(async move { send(&state, &tok, run, p).await })
    };
    stop.came.notified().await;
    // An earlier round's, so nothing is asked about it.
    let key = Tables::blob_key(TEAM, o.run, 0, "handed-copy");
    set(&o.state, o.run, "local_checkpoint", &key).await;
    stop.go.notify_one();
    let (s, v) = giving.await.unwrap();
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_eq!(v["code"], "invalid", "the runner shows the words: {v}");
    assert_eq!(
        v["message"], "Something changed just now. Give it back again.",
        "{v}"
    );
    assert_eq!(o.whose().await["whose"], "yours");
    assert_eq!(o.started(), 0);

    o.accepted(o.pushed(&head)).await;
    assert_eq!(o.started(), 1);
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
        "run_id", "ticket", "repo", "branch", "base_sha", "push_to", "copy_on", "taken_at",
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

/// A run that waited for an answer: no machine had a copy, and hers made one
/// from the branch. A round of its own and the round's base are not asked.
#[tokio::test]
async fn an_unchanged_copy_made_from_the_branch_is_taken_back() {
    let made = |o: &Own, head: &str| HandedPost {
        round: 7,
        base_sha: "c".repeat(40),
        ..o.pushed(head)
    };
    let o = no_copy("BYB15").await;
    let tip = super::e2e::github().push(&o.branch, "", "Add the tax");
    o.accepted(made(&o, &tip)).await;
    assert_eq!(o.started(), 1);

    let o = no_copy("BYB16").await;
    super::e2e::github().push(&o.branch, "", "Add the tax");
    let mut p = made(&o, "");
    p.pushed = None;
    o.accepted(p).await;
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run[given::BRANCH], json!(o.branch), "{run}");

    // Still planning, with no branch: it goes on planning.
    let o = no_copy("BYB17").await;
    set(&o.state, o.run, "local_round_kind", "plan").await;
    set(&o.state, o.run, "local_branch", "").await;
    let mut p = made(&o, "");
    p.pushed = None;
    o.accepted(p).await;
    let run = run_item(&o.state, o.run).await;
    assert_eq!(
        (&run["status"], &run[given::BRANCH]),
        (&json!("running"), &json!(""))
    );
    let moves = |b: &&String| matches!(serde_json::from_str(b), Ok(WorkerMessage::LocalTick(m)) if matches!(m.tick, Tick::ToCloud { .. }));
    assert_eq!(o.f.store.sent().iter().filter(moves).count(), 1);
}

/// The machine that takes over a run nobody has a copy of keeps it from
/// there. A runner that makes no copy isn't waited for.
#[tokio::test]
async fn the_machine_that_makes_a_copy_keeps_the_run() {
    let o = no_copy("BYB18").await;
    let kept = || async { run_item(&o.state, o.run).await["local_handed_device"].clone() };
    assert_eq!(kept().await, json!(""));
    let v = o.take_keeping(&o.tok).await;
    assert_eq!(kept().await, json!(o.device), "{v}");
    assert_eq!(v["was_writing"], false, "{v}");
    let (_, v) = o.page().await;
    assert_eq!(v["waiting_for"], "Priya's MacBook", "{v}");
    // Another machine of hers doesn't take that over while it is there.
    let (tok, _, laptop) = enrol(&o.state, "Priya's old laptop").await;
    let v = o.take_keeping(&tok).await;
    assert_eq!(v["no_push"]["code"], "other_machine", "{v}");
    assert_eq!(kept().await, json!(o.device));
    let t = tables(&o.state);
    t.remove_device(TEAM, &o.device, "removed").await.unwrap();
    let (s, v) = o.page().await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert!(v.to_string().contains("another machine of yours"), "{v}");
    let v = o.take_keeping(&tok).await;
    assert_eq!(v["push_to"], json!(o.branch), "{v}");
    assert_eq!(kept().await, json!(laptop));
    super::e2e::github().push(&o.branch, "", "Add the tax");
    let mut p = nothing();
    p.round = v["round"].as_u64().unwrap() as u32;
    let (s, v) = send(&o.state, &tok, o.run, p).await;
    assert_eq!(
        (s, &v["verdict"]),
        (StatusCode::OK, &json!("accepted")),
        "{v}"
    );
}

#[tokio::test]
async fn a_machine_can_ask_whose_the_run_is() {
    let o = Own::coding("BYB19").await;
    assert_eq!(o.whose().await["whose"], "not_taken");
    o.take().await;
    let v = o.whose().await;
    assert_eq!(
        (&v["whose"], &v["push_to"]),
        (&json!("yours"), &json!(o.branch)),
        "{v}"
    );
    o.f.store.set_worker_takes(&[]);
    let v = o.whose().await;
    assert_eq!(
        (&v["whose"], &v["no_push"]["code"]),
        (&json!("yours"), &json!("updating")),
        "{v}"
    );
    o.f.store.set_worker_takes(&[given::TAKES]);

    let head = super::e2e::github().push(&o.branch, "", "Round the total");
    o.accepted(o.pushed(&head)).await;
    let v = o.whose().await;
    assert_eq!(
        (&v["whose"], &v["push_to"]),
        (&json!("given_back"), &json!("")),
        "{v}"
    );
    // It went on, and works on another machine now: that round goes on.
    o.went_on().await;
    let (_, _, other) = enrol(&o.state, "Priya's old laptop").await;
    set(&o.state, o.run, "executor", "local").await;
    set(&o.state, o.run, "local_state", "running").await;
    set(&o.state, o.run, "lease_holder", &format!("local:{other}")).await;
    assert_eq!(o.whose().await["whose"], "given_back");

    set(&o.state, o.run, "local_state", "taken_over").await;
    set(&o.state, o.run, "local_taken_over_by", SAM).await;
    assert_eq!(o.whose().await["whose"], "someone_else");
    set(&o.state, o.run, "status", "merged").await;
    assert_eq!(o.whose().await["whose"], "ended");
}

/// During an update an unchanged copy isn't taken, and both the terminal and
/// the page that asked say why.
#[tokio::test]
async fn an_unchanged_copy_during_an_update_says_so() {
    let o = Own::taken("BYB20").await;
    super::e2e::github().push(&o.branch, "", "Round the total");
    o.f.store.set_worker_takes(&[]);
    set(&o.state, o.run, handed::ASKED, "now").await;
    let v = o.stays(nothing(), StatusCode::OK).await;
    let why = super::by_branch::UPDATING;
    assert_eq!(
        (&v["verdict"], &v["notes"][0]["message"]),
        (&json!("refused"), &json!(why)),
        "{v}"
    );
    let said = super::handed_tests::notes(&o.state, o.run).await;
    assert_eq!(said, [why]);
}

/// Her machine says that nothing of the run is on its disk: only then, and
/// only as the answer to the last press, "Give it back" on the page goes on
/// from the branch without asking that machine.
#[tokio::test]
async fn a_run_its_machine_has_nothing_of_goes_back_from_its_branch() {
    use runner_api::open_here::*;
    let o = Box::pin(Own::coding("BYB53")).await;
    super::e2e::github().push(&o.branch, "", "Add the tax");
    Box::pin(o.take()).await;
    let mut able = beat();
    able.can = vec![
        runner_api::handed::CAN_HAND_OVER.into(),
        CAN_OPEN_CLAUDE.into(),
        CAN_GIVE_BACK_BY_BRANCH.into(),
        CAN_OPEN_WITHOUT_COPY.into(),
    ];
    poll(&o.state, &o.tok, able.clone()).await;
    // Boxed: together they are more than a test's stack holds.
    let press = || {
        Box::pin(async {
            let c = claims(PRIYA, "member", None);
            let r =
                super::open_here::open(State(o.state.clone()), Extension(c), Path(o.run.into()));
            assert_eq!(r.await.status(), StatusCode::OK);
        })
    };
    // The press reaches the machine, which finds nothing.
    let told = || {
        Box::pin(async {
            press().await;
            let (_, v) = poll(&o.state, &o.tok, able.clone()).await;
            let ask = v["open"][0]["ask"].as_str();
            ask.unwrap_or_else(|| panic!("not told: {v}")).to_string()
        })
    };
    let says = |step: CopyStep, ask: &str| {
        let mut b = able.clone();
        b.copies = vec![CopyHere {
            run_id: o.run.into(),
            step,
            why: Some(NoWindow::Failed),
            failed: "GitHub can't be reached from there now.".into(),
            no_copy: ask.into(),
            ..Default::default()
        }];
        let o = &o;
        Box::pin(async move { poll(&o.state, &o.tok, b).await })
    };
    let look = || {
        Box::pin(async {
            let c = claims(PRIYA, "member", None);
            let v = super::dash::run_view(&o.state, &c, TEAM, o.run).await;
            serde_json::to_value(v.ok().unwrap()).unwrap()["claude"].clone()
        })
    };
    let offered = || async { look().await["no_copy"] == true };
    // Not offered, and pressed anyway it waits for the machine, as before.
    let waits = || {
        Box::pin(async {
            assert!(!offered().await);
            let (s, v) = Box::pin(o.page()).await;
            assert_ne!((s, &v["waiting_for"]), (StatusCode::OK, &json!("")), "{v}");
            assert_eq!(o.started(), 0);
            let run = run_item(&o.state, o.run).await;
            assert_eq!(run["local_state"], "taken_over", "{run}");
            set(&o.state, o.run, "local_give_back_at", "").await;
        })
    };

    // In no list, or in the list without the press's name, as an older
    // runner says it.
    let first = told().await;
    waits().await;
    says(CopyStep::NotOpened, "").await;
    waits().await;
    // Another machine of hers says it: this run's copy was never there.
    let (other, _, _) = enrol(&o.state, "Priya's Mac mini").await;
    let mut b = able.clone();
    b.copies = vec![CopyHere {
        run_id: o.run.into(),
        step: CopyStep::NotOpened,
        no_copy: first.clone(),
        ..Default::default()
    }];
    poll(&o.state, &other, b).await;
    waits().await;
    // An answer to another press, or while a window makes a copy.
    says(CopyStep::NotOpened, "2026-01-02T03:04:05Z").await;
    waits().await;
    says(CopyStep::Opening, &first).await;
    waits().await;
    says(CopyStep::NotOpened, &first).await;
    assert!(offered().await);
    // Work of the round that only the server has.
    let key = Tables::blob_key(TEAM, o.run, 1, "checkpoint");
    set(&o.state, o.run, "local_checkpoint", &key).await;
    waits().await;
    let kept = super::open_here::KEPT_WORK;
    assert_eq!(look().await["no_push"]["message"], kept);
    assert_eq!(Box::pin(o.page()).await.1["message"], kept);
    set(&o.state, o.run, "local_checkpoint", "").await;
    assert!(offered().await);
    // Pressed again: the old answer counts no more, not even for a give-back
    // that had read it already.
    press().await;
    let given = super::by_branch::Given::default();
    let on = |device: &str| super::open_here::NoCopy {
        told: first.clone(),
        device: device.into(),
    };
    let old = Some(on(&o.device));
    let rec = tables(&o.state).run_local(TEAM, o.run).await;
    let rec = rec.unwrap().unwrap();
    let r = handed::resume(&o.state, TEAM, &rec, &given, old.as_ref()).await;
    assert_eq!(r.unwrap_err().status(), StatusCode::CONFLICT);
    waits().await;
    // Nor the answer of a machine that keeps this run's copy no more.
    let ask = told().await;
    let other = Some(super::open_here::NoCopy {
        told: ask,
        device: "another".into(),
    });
    let r = handed::resume(&o.state, TEAM, &rec, &given, other.as_ref()).await;
    assert_eq!(r.unwrap_err().status(), StatusCode::CONFLICT);

    let ask = told().await;
    says(CopyStep::NotOpened, &ask).await;
    assert!(offered().await);
    let (s, v) = Box::pin(o.page()).await;
    assert_eq!((s, &v["waiting_for"]), (StatusCode::OK, &json!("")), "{v}");
    assert_eq!(o.started(), 1);
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_state"], "running", "{run}");
    assert_eq!(run[given::BRANCH], json!(o.branch), "{run}");

    // Taken over again: what the machine still says was about the takeover
    // before, and answers nothing in this one.
    set(&o.state, o.run, "status", "running").await;
    set(&o.state, o.run, "executor", "local").await;
    Box::pin(o.take()).await;
    set(&o.state, o.run, "local_handed_device", &o.device).await;
    says(CopyStep::NotOpened, &ask).await;
    assert!(!offered().await);
    let (_, v) = Box::pin(o.page()).await;
    assert_eq!(v["waiting_for"], "Priya's MacBook", "{v}");
    assert_eq!(o.started(), 1, "not again");
}

/// What the run page reads: the machine that keeps the copy by its name, and
/// nothing for a run that isn't taken over.
#[tokio::test]
async fn the_page_names_the_machine_that_keeps_the_copy() {
    let o = Own::taken("BYB21").await;
    let look = || async {
        let row = o
            .state
            .dynamo
            .get_item()
            .table_name(&o.state.config.runs_table_name);
        let row = row.key("team_id", AttributeValue::S(TEAM.into()));
        let row = row.key("run_id", AttributeValue::S(o.run.into()));
        let item = row.send().await.unwrap().item().cloned().unwrap();
        let rec = common::local_runs::store::RunRecord::from_item(&item);
        super::by_branch::branch_or_why(&o.state, TEAM, &rec, &item).await
    };
    let why = look().await.unwrap_err();
    assert_eq!(why.code, "other_machine");
    assert!(why.message.contains("Priya's MacBook"), "{}", why.message);
    let t = tables(&o.state);
    t.remove_device(TEAM, &o.device, "removed").await.unwrap();
    assert_eq!(look().await.unwrap(), o.branch);
    set(&o.state, o.run, "local_state", "running").await;
    assert_eq!(look().await.unwrap_err().code, "not_taken");
}

/// Taken over, closed and opened again on its page: the same takeover, so a
/// give back from the page asks the machine for the same copy. Once the run
/// went on and is taken over again, it is another one.
#[tokio::test]
async fn a_run_opened_again_is_the_same_takeover() {
    use crate::routes::run_close::{close_run, reopen_run};
    let o = Own::coding("BYB29").await;
    let at = o.take().await["taken_at"].clone();
    assert!(at.as_str().is_some_and(|a| !a.is_empty()), "{at}");
    assert_eq!(o.whose().await["taken_at"], at);
    let priya = || Extension(claims(PRIYA, "member", Some("priya-raman")));
    let run = || Path(o.run.to_string());
    let asks = || async {
        let beat = runner_api::poll::PollRequest {
            handed: vec![o.run.into()],
            ..super::tests::beat()
        };
        let (s, v) = super::tests::poll(&o.state, &o.tok, beat).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        v["give_back"].clone()
    };

    let r = close_run(State(o.state.clone()), priya(), run(), None).await;
    assert_eq!(r.unwrap().0, StatusCode::OK);
    let v = o.whose().await;
    assert_eq!((&v["whose"], &v["taken_at"]), (&json!("ended"), &at), "{v}");
    assert_eq!(o.page().await.0, StatusCode::CONFLICT);
    assert_eq!(asks().await, Value::Null, "nothing to give back");

    let r = reopen_run(State(o.state.clone()), priya(), run()).await;
    assert_eq!(r.unwrap().0, StatusCode::OK);
    let v = o.whose().await;
    assert_eq!((&v["whose"], &v["taken_at"]), (&json!("yours"), &at), "{v}");
    let (s, v) = o.page().await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(asks().await, json!([o.run]));
    assert_eq!(asks().await, Value::Null, "asked once");

    // It has nothing to send: the page, which asked, says why.
    let why = "The copy on this computer was given back before.";
    let mut p = nothing();
    p.kind = HandedKind::Stays;
    p.note = why.into();
    o.stays(p, StatusCode::OK).await;
    let notes = super::handed_tests::notes(&o.state, o.run).await;
    assert_eq!(notes.iter().filter(|n| n.contains(why)).count(), 1);

    // Another round of it, taken over at another time.
    o.went_on().await;
    set(&o.state, o.run, "status", "running").await;
    set(&o.state, o.run, "executor", "local").await;
    set(&o.state, o.run, "local_state", "running").await;
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    o.take().await;
    let v = o.whose().await;
    assert_eq!(v["whose"], "yours", "{v}");
    assert_ne!(v["taken_at"], at, "{v}");
}

/// A round that waits for her machine, which nobody claimed: the run's last
/// claimed round is an earlier one (`was`, its number and kind).
async fn waiting(o: &Own, round: u32, kind: RoundKind, was: (u32, &str)) {
    let t = tables(&o.state);
    let mut w = t.work(TEAM, PRIYA, o.run).await.unwrap().unwrap();
    (w.round, w.kind, w.state) = (round, Some(kind), "queued".into());
    w.device.clear();
    t.put_work(&w).await.unwrap();
    let text = |v: &str| AttributeValue::S(v.into());
    let sets = [
        ("lease_holder", text("")),
        ("lease_until", AttributeValue::N("0".into())),
        ("local_state", text("queued")),
        ("local_pr_branch", text(&o.branch)),
        ("local_round", AttributeValue::N(was.0.to_string())),
        ("local_round_kind", text(was.1)),
        ("status", text("awaiting_ci")),
    ];
    t.set_run(TEAM, o.run, &sets).await.unwrap();
}

/// Taken over while a fix round still waited for a machine: the run keeps
/// which round that was, so it goes on with what started it.
#[tokio::test]
async fn a_round_nobody_claimed_stays_the_runs_when_it_is_taken_over() {
    let rounds = [
        ("BYB30", 2, RoundKind::CiFix, (1, "initial")),
        ("BYB31", 3, RoundKind::HumanReview, (2, "ci_fix")),
        // Planned there, and its coding waits: it is past its plan.
        ("BYB32", 1, RoundKind::Initial, (0, "plan")),
    ];
    for (run, round, kind, was) in rounds {
        for on_the_page in [false, true] {
            let o = Own::coding(run).await;
            waiting(&o, round, kind, was).await;
            let v = match on_the_page {
                false => o.take_keeping(&o.tok).await,
                true => {
                    let priya = Extension(claims(PRIYA, "member", Some("priya-raman")));
                    let (state, id) = (State(o.state.clone()), Path(run.to_string()));
                    read(super::session::takeover(state, priya, id).await)
                        .await
                        .1
                }
            };
            assert_eq!(v["round"], json!(round), "{run}: {v}");
            // As everything that goes on with the run reads it.
            let t = tables(&o.state);
            let named = || async {
                let rec = t.run_local(TEAM, run).await.unwrap().unwrap();
                (rec.round, rec.kind)
            };
            assert_eq!(named().await, (round, kind), "{run}");
            let work = t.work(TEAM, PRIYA, run).await.unwrap();
            assert!(work.is_none(), "{run}: off the queue");
            super::e2e::github().push(&o.branch, "", "Add the tax");
            let (s, v) = o.page_or_untouched(on_the_page, round).await;
            assert_eq!(s, StatusCode::OK, "{run}: {v}");
            let after = run_item(&o.state, run).await;
            assert_eq!(after[given::BRANCH], json!(o.branch), "{run}: {after}");
            assert_eq!(named().await, (round, kind), "{run}");
            assert_eq!(o.started(), 1, "{run}: told once");
        }
    }
}

/// The takeover and the queue change together or not at all.
#[tokio::test]
async fn a_takeover_that_loses_its_write_leaves_the_round_waiting() {
    let o = Own::coding("BYB33").await;
    waiting(&o, 2, RoundKind::CiFix, (1, "initial")).await;
    let before = run_item(&o.state, o.run).await;
    o.f.store.cancel_transactions();
    let (s, v) = o.take_with(&o.tok).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_eq!(run_item(&o.state, o.run).await, before);
    let work = tables(&o.state).work(TEAM, PRIYA, o.run).await.unwrap();
    assert_eq!(work.map(|w| w.round), Some(2));
}

/// Something changes between what a takeover read and what it writes: it is
/// refused once, and the run is looked at again as it is then.
async fn taken_while(
    o: &Own,
    meanwhile: impl std::future::Future<Output = ()>,
) -> (StatusCode, Value) {
    taken_sending_while(o, None, meanwhile).await
}

/// The same, with what the runner sends along.
async fn taken_sending_while(
    o: &Own,
    body: Option<Json<TakeoverPost>>,
    meanwhile: impl std::future::Future<Output = ()>,
) -> (StatusCode, Value) {
    let stop = o.f.store.stop_update("taken_over");
    let taking = {
        let (state, tok) = (State(o.state.clone()), bearer(&o.tok));
        let run = Path(o.run.to_string());
        tokio::spawn(
            async move { read(handed::runner_takeover(state, tok, run, body).await).await },
        )
    };
    stop.came.notified().await;
    meanwhile.await;
    stop.go.notify_one();
    taking.await.unwrap()
}

/// Her machine said it had no copy, and she opens one there just as the run
/// goes back: she is told, and not that she has it.
#[tokio::test]
async fn a_run_that_goes_back_as_its_copy_is_made_is_not_hers() {
    let keeps = || {
        Some(Json(TakeoverPost {
            keeps_copy: true,
            from_branch: None,
        }))
    };
    let o = Box::pin(Own::taken("BYB54")).await;
    let answered = super::rfc(super::now());
    set(&o.state, o.run, "local_handed_device", &o.device).await;
    set(&o.state, o.run, "local_open_told", &answered).await;
    let (s, v) = taken_sending_while(&o, keeps(), o.went_on()).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    let said = v["message"].as_str().unwrap();
    assert!(said.contains("moved on just now"), "{v}");

    // An answer of the machine that keeps the copy is left to that one.
    let o = Box::pin(Own::taken("BYB55")).await;
    set(&o.state, o.run, "local_handed_device", &o.device).await;
    set(&o.state, o.run, "local_open_told", &answered).await;
    let (other, _, _) = enrol(&o.state, "Priya's Mac mini").await;
    let (s, v) = o.take_sending(&other, keeps()).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_open_told"], json!(answered), "{run}");
    assert_eq!(run["local_handed_device"], json!(o.device), "{run}");
}

/// Her machine finishes at that moment: its work is on its way to the branch
/// under the same epoch, and the takeover would have it refused.
#[tokio::test]
async fn a_round_that_finishes_while_it_is_taken_over_lands() {
    let o = Own::coding("BYB34").await;
    let t = tables(&o.state);
    let (s, v) = taken_while(&o, async {
        let text = |v: &str| AttributeValue::S(v.into());
        let sets = [
            ("lease_holder", text("")),
            ("local_state", text("checking")),
        ];
        t.set_run(TEAM, o.run, &sets).await.unwrap();
        t.delete_work(TEAM, PRIYA, o.run).await.unwrap();
    })
    .await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert!(v.to_string().contains("finished this round"), "{v}");
    let rec = t.run_local(TEAM, o.run).await.unwrap().unwrap();
    assert_eq!(rec.state, Some(LocalState::Checking));
}

/// The round is offered at that moment: it is taken all the same.
#[tokio::test]
async fn a_round_offered_while_it_is_taken_over_is_taken() {
    let o = Own::coding("BYB35").await;
    waiting(&o, 2, RoundKind::CiFix, (1, "initial")).await;
    let t = tables(&o.state);
    let (s, v) = taken_while(&o, async {
        let mut w = t.work(TEAM, PRIYA, o.run).await.unwrap().unwrap();
        (w.state, w.offer_id) = ("offered".into(), "offer-2".into());
        t.put_work(&w).await.unwrap();
    })
    .await;
    assert_eq!((s, &v["round"]), (StatusCode::OK, &json!(2)), "{v}");
    assert!(t.work(TEAM, PRIYA, o.run).await.unwrap().is_none());
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_round_kind"], json!("ci_fix"), "{run}");
}

// ── Half-done work CoderHelm keeps ─────────────────────────────────────

/// The round's last save, which isn't on the branch.
async fn half_done(o: &Own) -> String {
    keep_half_done(&o.state, o.run).await
}

/// The same for any run of the team's in its first round.
pub(super) async fn keep_half_done(state: &Arc<AppState>, run: &str) -> String {
    let commits = super::tests::commit("src/tax.ts", "half\n");
    let commits = commits
        .into_iter()
        .map(|c| common::local_runs::store::AcceptedCommit {
            message: c.message,
            files: c.files,
        })
        .collect();
    let kept = common::local_runs::store::Accepted {
        base_sha: nothing().base_sha,
        repo: REPO.into(),
        installation_id: 7,
        person_id: PRIYA.into(),
        commits,
        ..Default::default()
    };
    let key = Tables::blob_key(TEAM, run, 1, "checkpoint");
    tables(state).put_blob(&key, &kept).await.unwrap();
    set(state, run, "local_checkpoint", &key).await;
    key
}

/// The machine of the round is gone, and Priya takes the run over on another
/// one, whose copy is made from the branch.
async fn taken_elsewhere(o: &Own) -> String {
    let t = tables(&o.state);
    t.remove_device(TEAM, &o.device, "removed").await.unwrap();
    let (tok, _, laptop) = enrol(&o.state, "Priya's old laptop").await;
    let v = o.take_keeping(&tok).await;
    assert_eq!(v["push_to"], json!(o.branch), "{v}");
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_handed_device"], json!(laptop), "{run}");
    tok
}

/// The machine's finished work is on its way to the branch. "Open Claude"
/// waits for it. Once she took the run over, "Give it back" from a machine
/// with no copy keeps the work and says so, and a copy made there starts with
/// it.
#[tokio::test]
async fn finished_work_on_its_way_stays_through_open_and_give_back() {
    use runner_api::open_here::*;
    let o = Box::pin(Own::coding("BYB93")).await;
    let key = half_done(&o).await;
    let t = tables(&o.state);
    let rec = t.run_local(TEAM, o.run).await.unwrap().unwrap();
    let landing = common::local_runs::LandMessage {
        team_id: TEAM.into(),
        run_id: o.run.into(),
        round: rec.round,
        epoch: rec.lease.epoch,
        upload_key: key.clone(),
        regenerate: vec![],
        flags: vec![],
        cloud: String::new(),
        tries: 0,
    };
    let sets = common::local_runs::landing::keep(&landing, super::now());
    t.set_run(TEAM, o.run, &sets).await.unwrap();
    set(&o.state, o.run, "local_checkpoint", "").await;
    let mut able = beat();
    able.can = vec![
        runner_api::handed::CAN_HAND_OVER.into(),
        CAN_OPEN_CLAUDE.into(),
        CAN_GIVE_BACK_BY_BRANCH.into(),
        CAN_OPEN_WITHOUT_COPY.into(),
    ];
    let polls = |b: runner_api::poll::PollRequest| Box::pin(poll(&o.state, &o.tok, b));
    polls(able.clone()).await;
    let press = || {
        let c = claims(PRIYA, "member", None);
        let r = super::open_here::open(State(o.state.clone()), Extension(c), Path(o.run.into()));
        Box::pin(async { r.await.status() })
    };
    // The machine sent it and let the run go.
    set(&o.state, o.run, "local_state", "uploading").await;
    set(&o.state, o.run, "lease_holder", "").await;
    assert_eq!(press().await, StatusCode::CONFLICT);
    let now = t.run_local(TEAM, o.run).await.unwrap().unwrap();
    assert_eq!(now.landing.as_ref(), Some(&landing), "it still lands");

    // It holds the run still: she can take it over, with that work kept.
    set(&o.state, o.run, "local_state", "running").await;
    set(&o.state, o.run, "lease_holder", &rec.lease.holder).await;
    Box::pin(o.take()).await;
    set(&o.state, o.run, "local_handed_device", &o.device).await;
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_checkpoint"], json!(key), "{run}");
    assert_eq!(press().await, StatusCode::OK);
    let (_, v) = polls(able.clone()).await;
    let ask = v["open"][0]["ask"]
        .as_str()
        .expect("it is told")
        .to_string();
    let mut none = able.clone();
    none.copies = vec![CopyHere {
        run_id: o.run.into(),
        step: CopyStep::NotOpened,
        why: Some(NoWindow::Failed),
        no_copy: ask,
        ..Default::default()
    }];
    polls(none).await;
    let (s, v) = Box::pin(o.page()).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_eq!(v["message"], super::open_here::KEPT_WORK);
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_checkpoint"], json!(key), "{run}");
    assert_eq!(run["local_state"], "taken_over", "{run}");
    assert_eq!(o.started(), 0);

    // Her machine makes a copy from the branch: the work is on it first.
    o.f.store.set_puts_kept(fake_aws::Puts::Yes);
    Box::pin(o.take_making(&o.tok, Some(true))).await;
    let asked = o.f.store.asked_to_put();
    assert_eq!(asked.last().map(|a| &a["key"]), Some(&json!(key)));
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_checkpoint"], "", "it is on the branch: {run}");
    let head = super::e2e::github().push(&o.branch, "", "Add the tax");
    Box::pin(o.accepted(o.pushed(&head))).await;
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_landing"], "", "{run}");
    assert_eq!(o.started(), 1);
}

/// A copy made without the work CoderHelm keeps: it is never dropped without
/// a word.
#[tokio::test]
async fn half_done_work_a_copy_lacks_is_asked_about_before_it_is_left_out() {
    let o = Own::coding("BYB40").await;
    let key = half_done(&o).await;
    let tok = taken_elsewhere(&o).await;
    let head = super::e2e::github().push(&o.branch, "", "Add the tax");
    let (s, v) = send(&o.state, &tok, o.run, o.pushed(&head)).await;
    assert_eq!(
        (s, &v["verdict"]),
        (StatusCode::OK, &json!("refused")),
        "{v}"
    );
    let said = v["notes"][0]["message"].as_str().unwrap();
    assert!(
        said.contains("`src/tax.ts`") && said.contains("give the run back again"),
        "{said}"
    );
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_checkpoint"], json!(key), "{run}");
    assert_eq!(run["local_state"], "taken_over", "{run}");
    assert_eq!(o.started(), 0);
    // She was asked: the next one is her yes.
    let (_, v) = send(&o.state, &tok, o.run, o.pushed(&head)).await;
    assert_eq!(v["verdict"], "accepted", "{v}");
    assert_eq!(o.started(), 1);
}

/// The work goes on the branch before another machine makes its copy from it.
#[tokio::test]
async fn a_copy_made_from_the_branch_starts_with_the_half_done_work() {
    let o = Own::coding("BYB41").await;
    o.f.store.set_puts_kept(fake_aws::Puts::Yes);
    let key = half_done(&o).await;
    let tok = taken_elsewhere(&o).await;
    let asked = o.f.store.asked_to_put();
    assert_eq!(asked.len(), 1, "{asked:?}");
    assert_eq!(asked[0]["key"], json!(key));
    assert_eq!(asked[0]["branch"], json!(o.branch));
    assert_eq!(asked[0]["own"], true);
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_checkpoint"], "", "it is on the branch: {run}");
    let head = super::e2e::github().push(&o.branch, "", "Add the tax");
    let (_, v) = send(&o.state, &tok, o.run, o.pushed(&head)).await;
    assert_eq!(v["verdict"], "accepted", "{v}");
}

/// The machine sent its finished work a moment ago, and the run is taken over
/// on another one: the work goes on the branch before that copy is made. When
/// it can't, the run says that the copy was made without it.
#[tokio::test]
async fn a_copy_made_elsewhere_starts_with_the_work_just_sent() {
    for (run, puts) in [("BYB91", true), ("BYB92", false)] {
        let o = Own::coding(run).await;
        if puts {
            o.f.store.set_puts_kept(fake_aws::Puts::Yes);
        }
        let key = half_done(&o).await;
        set(&o.state, run, "local_checkpoint", "").await;
        let t = tables(&o.state);
        let rec = t.run_local(TEAM, run).await.unwrap().unwrap();
        let landing = common::local_runs::LandMessage {
            team_id: TEAM.into(),
            run_id: run.into(),
            round: rec.round,
            epoch: rec.lease.epoch,
            upload_key: key.clone(),
            regenerate: vec![],
            flags: vec![],
            cloud: String::new(),
            tries: 0,
        };
        let sets = common::local_runs::landing::keep(&landing, super::now());
        t.set_run(TEAM, run, &sets).await.unwrap();
        taken_elsewhere(&o).await;
        let asked = o.f.store.asked_to_put();
        assert_eq!(asked.len(), 1, "{run}: {asked:?}");
        assert_eq!(asked[0]["key"], json!(key), "{run}");
        assert_eq!(asked[0]["branch"], json!(o.branch), "{run}");
        let row = run_item(&o.state, run).await;
        let (kept, left_out) = if puts { ("", "") } else { (&*key, &*key) };
        assert_eq!(row["local_checkpoint"], json!(kept), "{run}: {row}");
        assert_eq!(row[given::KEPT_LEFT_OUT], json!(left_out), "{run}: {row}");
    }
}

/// The machine of the round has that work in its copy, unless it says that
/// its copy is gone.
#[tokio::test]
async fn the_rounds_own_copy_has_the_half_done_work() {
    let gh = super::e2e::github();
    let o = Own::coding("BYB42").await;
    half_done(&o).await;
    o.take_making(&o.tok, Some(false)).await;
    let head = gh.push(&o.branch, "", "Add the tax");
    o.accepted(o.pushed(&head)).await;
    assert!(o.f.store.asked_to_put().is_empty());

    let o = Own::coding("BYB43").await;
    half_done(&o).await;
    o.take_making(&o.tok, Some(true)).await;
    assert_eq!(o.f.store.asked_to_put().len(), 1);
    let head = gh.push(&o.branch, "", "Add the tax");
    // It can be put on a branch of its own by now.
    o.f.store.set_puts_kept(fake_aws::Puts::Yes);
    let v = o.stays(o.pushed(&head), StatusCode::OK).await;
    let aside = format!("{}-half-done", o.branch);
    assert!(v.to_string().contains(&aside), "{v}");
    let asked = o.f.store.asked_to_put();
    assert_eq!(asked[1]["branch"], json!(aside));
    assert_eq!(asked[1]["own"], false);
    o.accepted(o.pushed(&head)).await;
}

/// Asked anew in each takeover.
#[tokio::test]
async fn a_yes_counts_only_for_its_own_takeover() {
    let o = Own::coding("BYB44").await;
    set(&o.state, o.run, given::KEPT_TOLD, "earlier").await;
    set(&o.state, o.run, given::KEPT_LEFT_OUT, "earlier").await;
    o.take().await;
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run[given::KEPT_TOLD], "", "{run}");
    assert_eq!(run[given::KEPT_LEFT_OUT], "", "{run}");
}

/// An app that knows the question answers it by its mark: an answer that got
/// lost on its way there isn't a yes.
#[tokio::test]
async fn a_question_nobody_saw_is_asked_again() {
    let o = Own::coding("BYB45").await;
    half_done(&o).await;
    let tok = taken_elsewhere(&o).await;
    let head = super::e2e::github().push(&o.branch, "", "Add the tax");
    let give = |answers: &str| {
        let p = HandedPost {
            answers: Some(answers.into()),
            ..o.pushed(&head)
        };
        send(&o.state, &tok, o.run, p)
    };
    let (_, first) = give("").await;
    let mark = first["question"].as_str().unwrap().to_string();
    assert!(!mark.is_empty(), "{first}");
    for not_it in ["", "another"] {
        let (_, v) = give(not_it).await;
        assert_eq!(v["verdict"], "refused", "{v}");
        assert_eq!(v["question"], json!(mark), "the same question: {v}");
    }
    let (_, v) = give(&mark).await;
    assert_eq!(v["verdict"], "accepted", "{v}");
    assert_eq!(o.started(), 1);
}

/// The first machine only sleeps: its copy has the work, so nothing is put on
/// the branch for the other one, and nothing goes back from there.
#[tokio::test]
async fn a_machine_that_sleeps_keeps_its_copy_and_the_half_done_work() {
    let o = Own::coding("BYB46").await;
    o.f.store.set_puts_kept(fake_aws::Puts::Yes);
    let key = half_done(&o).await;
    let past = AttributeValue::N("1".into());
    let sets = [("lease_until", past)];
    tables(&o.state).set_run(TEAM, o.run, &sets).await.unwrap();
    let (tok, _, _) = enrol(&o.state, "Priya's old laptop").await;
    let v = o.take_making(&tok, Some(true)).await;
    assert_eq!(v["no_push"]["code"], "other_machine", "{v}");
    let head = super::e2e::github().push(&o.branch, "", "Add the tax");
    let (_, v) = send(&o.state, &tok, o.run, o.pushed(&head)).await;
    assert_eq!(v["verdict"], "refused", "{v}");
    assert!(o.f.store.asked_to_put().is_empty());
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_handed_device"], json!(o.device), "{run}");
    assert_eq!(run["local_checkpoint"], json!(key), "{run}");
    // It woke up, and gives its own copy back.
    o.accepted(o.pushed(&head)).await;
}

/// The worker is busy, or ends halfway: the person gets the run and their
/// copy all the same, soon, and is asked when they give it back.
#[tokio::test]
async fn a_worker_that_does_not_come_holds_nobody_up() {
    for (run, puts) in [
        ("BYB47", fake_aws::Puts::Late),
        ("BYB48", fake_aws::Puts::Dies),
    ] {
        let o = Own::coding(run).await;
        o.f.store.set_puts_kept(puts);
        let key = half_done(&o).await;
        let from = std::time::Instant::now();
        let tok = taken_elsewhere(&o).await;
        assert!(from.elapsed().as_secs() < 10, "{puts:?}");
        let row = run_item(&o.state, o.run).await;
        assert_eq!(row["local_checkpoint"], json!(key), "{puts:?}: {row}");
        let head = super::e2e::github().push(&o.branch, "", "Add the tax");
        let (_, v) = send(&o.state, &tok, o.run, o.pushed(&head)).await;
        assert_eq!(v["notes"][0]["code"], "kept_work", "{puts:?}: {v}");
        assert!(!v.to_string().contains("half-done`"), "not there: {v}");
    }
}

/// "Give it back" for a run its machine never named: the machine is asked to
/// look, and on a clear "nothing here" the run goes on by itself, however
/// long that machine slept.
#[tokio::test]
async fn a_run_nobody_has_a_copy_of_goes_back_by_itself() {
    use runner_api::open_here::*;
    let o = Box::pin(Own::coding("BYB49")).await;
    super::e2e::github().push(&o.branch, "", "Add the tax");
    Box::pin(o.take()).await;
    set(&o.state, o.run, "local_handed_device", &o.device).await;
    let mut able = beat();
    able.can = vec![
        runner_api::handed::CAN_HAND_OVER.into(),
        CAN_OPEN_CLAUDE.into(),
        CAN_GIVE_BACK_BY_BRANCH.into(),
        CAN_OPEN_WITHOUT_COPY.into(),
    ];
    let polls = |b: runner_api::poll::PollRequest| Box::pin(poll(&o.state, &o.tok, b));
    let answers = |failed: &str, none: &str| {
        let mut b = able.clone();
        b.copies = vec![CopyHere {
            run_id: o.run.into(),
            step: CopyStep::NotOpened,
            why: Some(NoWindow::Failed),
            failed: failed.into(),
            no_copy: none.into(),
            ..Default::default()
        }];
        b
    };
    let told = |v: &Value| {
        assert_eq!(v["open"][0]["look"], true, "it opens nothing: {v}");
        v["open"][0]["ask"].as_str().unwrap().to_string()
    };
    polls(able.clone()).await;
    let (_, v) = Box::pin(o.page()).await;
    assert_eq!(v["waiting_for"], "Priya's MacBook", "{v}");
    // It slept for an hour.
    let t = tables(&o.state);
    let d = t.device(TEAM, &o.device).await.unwrap().unwrap();
    let old = json!([{"run": o.run, "at": super::now() - 3600, "look": true}]).to_string();
    let w = t.swap_open_asks(TEAM, &o.device, &d.open_asks, &old).await;
    assert_eq!(w.unwrap(), common::local_runs::store::Write::Done);
    told(&polls(able.clone()).await.1);

    // Something is there that it can't send: said, and nothing goes on.
    polls(answers("Something of this run is on that computer.", "")).await;
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_state"], "taken_over", "{run}");
    assert_eq!(run["local_give_back_at"], "", "answered: {run}");
    assert_eq!(o.started(), 0);
    let look = || {
        Box::pin(async {
            let c = claims(PRIYA, "member", None);
            let v = super::dash::run_view(&o.state, &c, TEAM, o.run).await;
            serde_json::to_value(v.ok().unwrap()).unwrap()["claude"].clone()
        })
    };
    let v = look().await;
    assert_eq!(v["step"], "not_opened", "{v}");
    assert_eq!(v["failed"], "Something of this run is on that computer.");

    // Pressed again while it still says so: it looks again.
    let there = answers("Something of this run is on that computer.", "");
    Box::pin(o.page()).await;
    told(&polls(there.clone()).await.1);
    let (_, v) = polls(there).await;
    assert!(v.get("open").is_none(), "once: {v}");
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_give_back_at"], "", "answered: {run}");

    // "Open Claude" takes a give-back that got no answer off the run.
    polls(able.clone()).await;
    Box::pin(o.page()).await;
    let c = claims(PRIYA, "member", None);
    let r = super::open_here::open(State(o.state.clone()), Extension(c), Path(o.run.into()));
    assert_eq!(Box::pin(r).await.status(), StatusCode::OK);
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_give_back_at"], "", "{run}");
    let (_, v) = polls(able.clone()).await;
    assert!(v["open"][0].get("look").is_none(), "{v}");

    // Nothing of it is there.
    Box::pin(o.page()).await;
    let ask = told(&polls(able.clone()).await.1);
    polls(answers(
        "There is no copy of this run on that computer.",
        &ask,
    ))
    .await;
    assert_eq!(o.started(), 1);
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_state"], "running", "{run}");
    polls(answers("", &ask)).await;
    assert_eq!(o.started(), 1, "once");
}

/// The round ended just as its own machine took the run over, so that made
/// its copy from the branch: the give-back says so, although machine, round
/// and start are the same. One that doesn't say is asked too.
#[tokio::test]
async fn the_rounds_machine_says_how_its_copy_was_made() {
    for (run, from_branch, says) in [
        ("BYB51", Some(true), "was made without"),
        ("BYB52", None, "may not have"),
    ] {
        let o = Own::coding(run).await;
        let key = half_done(&o).await;
        o.take_making(&o.tok, Some(false)).await;
        let head = super::e2e::github().push(&o.branch, "", "Add the tax");
        let given = HandedPost {
            from_branch,
            ..o.pushed(&head)
        };
        let v = o.stays(given, StatusCode::OK).await;
        assert_eq!(v["notes"][0]["code"], "kept_work", "{v}");
        assert!(v.to_string().contains(says), "{v}");
        let row = run_item(&o.state, o.run).await;
        assert_eq!(row["local_checkpoint"], json!(key), "{row}");
    }
}

/// The machine finished and let the run go, and one file outside the plan
/// waits for Priya to keep or drop it. The key of the finished upload.
async fn files_wait(o: &Own) -> String {
    let commits = ["src/tax.ts", "notes.md"].into_iter().flat_map(|path| {
        let c = super::tests::commit(path, "done\n");
        c.into_iter()
            .map(|c| common::local_runs::store::AcceptedCommit {
                message: c.message,
                files: c.files,
            })
    });
    let kept = common::local_runs::store::Accepted {
        base_sha: nothing().base_sha,
        repo: REPO.into(),
        installation_id: 7,
        person_id: PRIYA.into(),
        commits: commits.collect(),
        ..Default::default()
    };
    let key = Tables::blob_key(TEAM, o.run, 1, "upload-1");
    tables(&o.state).put_blob(&key, &kept).await.unwrap();
    let gate = json!([{"code": "out_of_scope", "path": "notes.md", "message": "Not planned"}]);
    for (k, v) in [
        ("local_gate", gate.to_string().as_str()),
        ("local_held_upload", &key),
        ("local_state", "held_files"),
        ("lease_holder", ""),
    ] {
        set(&o.state, o.run, k, v).await;
    }
    key
}

/// Her word on `notes.md`, on the run's page.
async fn decide(state: &Arc<AppState>, run: &str, keep: bool) -> (StatusCode, Value) {
    let file = vec!["notes.md".to_string()];
    let (keep, drop) = if keep { (file, vec![]) } else { (vec![], file) };
    let priya = claims(PRIYA, "member", Some("priya-raman"));
    let body = Json(super::dash::HeldBody { keep, drop });
    let r = super::dash::run_held(
        State(state.clone()),
        Extension(priya),
        Path(run.into()),
        body,
    );
    read(Box::pin(r).await).await
}

/// Finished work waits for a word on its files: a takeover and "Open Claude"
/// say so and change nothing, and the word still counts.
#[tokio::test]
async fn files_to_decide_on_come_before_a_takeover() {
    let o = Own::coding("BYB94").await;
    let key = files_wait(&o).await;
    let (s, v) = o.take_with(&o.tok).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    let said = v["message"].as_str().unwrap();
    assert!(said.contains("which of them to keep"), "{v}");
    let priya = claims(PRIYA, "member", None);
    let run = (State(o.state.clone()), Path(o.run.to_string()));
    let opened = super::open_here::open(run.0, Extension(priya), run.1);
    let (s, v) = read(Box::pin(opened).await).await;
    assert_eq!(
        (s, v["message"].as_str().unwrap()),
        (StatusCode::CONFLICT, said)
    );
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_state"], "held_files", "{run}");
    assert_eq!(run["local_held_upload"], json!(key), "{run}");

    let (s, v) = decide(&o.state, o.run, false).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let rec = tables(&o.state).run_local(TEAM, o.run).await;
    let landing = rec.unwrap().unwrap().landing.expect("it lands now");
    let t = tables(&o.state);
    let work: Option<common::local_runs::store::Accepted> =
        t.blob(&landing.upload_key).await.unwrap();
    let files: Vec<_> = work
        .unwrap()
        .commits
        .into_iter()
        .flat_map(|c| c.files)
        .collect();
    let paths: Vec<_> = files.iter().map(|f| f.path.as_str()).collect();
    assert_eq!(paths, ["src/tax.ts"]);
}

/// Two words on the same files: the first one written counts, and the other
/// is told so. One for a run that moved on changes nothing either.
#[tokio::test]
async fn files_are_decided_on_once() {
    for moved in [false, true] {
        let o = Own::coding(if moved { "BYB95" } else { "BYB96" }).await;
        let key = files_wait(&o).await;
        let stop = o.f.store.stop_update("uploading");
        let late = {
            let (state, run) = (o.state.clone(), o.run);
            tokio::spawn(async move { Box::pin(decide(&state, run, true)).await })
        };
        stop.came.notified().await;
        if moved {
            set(&o.state, o.run, "local_state", "moved_to_cloud").await;
        } else {
            let (s, v) = decide(&o.state, o.run, false).await;
            assert_eq!(s, StatusCode::OK, "{v}");
        }
        let before = run_item(&o.state, o.run).await;
        stop.go.notify_one();
        let (s, v) = late.await.unwrap();
        assert_eq!(s, StatusCode::CONFLICT, "{v}");
        assert!(v["message"].as_str().unwrap().contains("already"), "{v}");
        assert_eq!(run_item(&o.state, o.run).await, before);
        let waits = if moved { json!(key) } else { json!("") };
        assert_eq!(before["local_held_upload"], waits, "{before}");
    }
}

/// Work kept between the look and the write of a give-back stops it: the run
/// stays hers, and nothing starts.
#[tokio::test]
async fn work_kept_while_a_run_goes_back_as_it_is_stays() {
    let o = no_copy("BYB97").await;
    super::e2e::github().push(&o.branch, "", "Add the tax");
    let read = o.f.store.stop_object_read("brief.json");
    let giving = {
        let priya = claims(PRIYA, "member", Some("priya-raman"));
        let (state, run) = (State(o.state.clone()), Path(o.run.to_string()));
        tokio::spawn(async move {
            let r = handed::give_back(state, Extension(priya), run);
            super::tests::read(Box::pin(r).await).await
        })
    };
    read.came.notified().await;
    let key = Tables::blob_key(TEAM, o.run, 0, "checkpoint");
    set(&o.state, o.run, "local_checkpoint", &key).await;
    read.go.notify_one();
    let (s, v) = giving.await.unwrap();
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run["local_state"], "taken_over", "{run}");
    assert_eq!(run["local_checkpoint"], json!(key), "{run}");
    assert_eq!(o.started(), 0);
}

/// Her session wrote for the run meanwhile (`session::send_evidence`).
async fn raise_epoch(o: &Own) {
    let t = tables(&o.state);
    let epoch = t.run_local(TEAM, o.run).await.unwrap().unwrap().lease.epoch + 1;
    let raised = [("lease_epoch", AttributeValue::N(epoch.to_string()))];
    t.set_run(TEAM, o.run, &raised).await.unwrap();
}

/// The queue refuses the move to the cloud: the files wait for her again,
/// unless the run went on meanwhile.
#[tokio::test]
async fn files_wait_again_when_the_move_was_not_sent() {
    for went_on in [false, true] {
        let o = Own::coding(if went_on { "BYB101" } else { "BYB102" }).await;
        let key = files_wait(&o).await;
        tables(&o.state).delete_blob(&key).await;
        o.f.store.refuse_sends(o.run);
        let first = o.f.store.stop_update(&key);
        let word = {
            let (state, run) = (o.state.clone(), o.run);
            tokio::spawn(async move { Box::pin(decide(&state, run, true)).await })
        };
        first.came.notified().await;
        let back = o.f.store.stop_update(&key);
        first.go.notify_one();
        back.came.notified().await;
        if went_on {
            set(&o.state, o.run, "local_state", "moved_to_cloud").await;
        } else {
            raise_epoch(&o).await;
        }
        back.go.notify_one();
        let (s, v) = word.await.unwrap();
        assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE, "{v}");
        let run = run_item(&o.state, o.run).await;
        let waits = if went_on { "" } else { key.as_str() };
        assert_eq!(run["local_held_upload"], json!(waits), "{run}");
    }
}

/// The ticket went on in another run, or the pull request merged, while the
/// files waited: a word on them, or a second press, starts nothing.
#[tokio::test]
async fn a_word_on_files_of_a_run_that_is_over_starts_nothing() {
    let o = Own::coding("BYB104").await;
    let key = files_wait(&o).await;
    let sent = o.f.store.sent().len();
    for status in ["retried", "merged", "archived"] {
        set(&o.state, o.run, "status", status).await;
        for upload in [key.as_str(), ""] {
            set(&o.state, o.run, "local_held_upload", upload).await;
            let before = run_item(&o.state, o.run).await;
            let (s, v) = decide(&o.state, o.run, true).await;
            assert_eq!(s, StatusCode::CONFLICT, "{status}: {v}");
            let said = v["message"].as_str().unwrap();
            assert!(said.contains("This run is over"), "{status}: {v}");
            assert_eq!(run_item(&o.state, o.run).await, before);
            assert_eq!(o.f.store.sent().len(), sent, "{status}");
        }
    }
}

/// The held work can't be read any more: whatever she says, the run goes to
/// the cloud, and she is told. Another press on a run that is still there
/// sends it once more, unless its work is landing.
#[tokio::test]
async fn a_word_on_work_that_is_gone_moves_the_run() {
    let o = Own::coding("BYB99").await;
    let key = files_wait(&o).await;
    tables(&o.state).delete_blob(&key).await;
    // No move names an epoch: her session may raise it before one is taken.
    let moves = || {
        let ours = |m: &TickMessage| {
            m.run_id == o.run && matches!(m.tick, Tick::ToCloud { epoch: None, .. })
        };
        let sent = o.f.store.sent();
        sent.iter()
            .filter(
                |b| matches!(serde_json::from_str(b), Ok(WorkerMessage::LocalTick(m)) if ours(&m)),
            )
            .count()
    };
    assert_eq!(moves(), 0);
    for press in 1..=2 {
        let (s, v) = decide(&o.state, o.run, true).await;
        assert_eq!(s, StatusCode::CONFLICT, "{v}");
        let said = v["message"].as_str().unwrap();
        assert!(said.contains("goes on in the cloud"), "{v}");
        assert_eq!(moves(), press);
        raise_epoch(&o).await;
    }

    let t = tables(&o.state);
    let rec = t.run_local(TEAM, o.run).await.unwrap().unwrap();
    let landing = common::local_runs::LandMessage {
        team_id: TEAM.into(),
        run_id: o.run.into(),
        round: rec.round,
        epoch: rec.lease.epoch,
        upload_key: key,
        regenerate: vec![],
        flags: vec![],
        cloud: String::new(),
        tries: 0,
    };
    let kept = common::local_runs::landing::keep(&landing, super::now());
    t.set_run(TEAM, o.run, &kept).await.unwrap();
    let (s, v) = decide(&o.state, o.run, true).await;
    assert_eq!((s, moves()), (StatusCode::CONFLICT, 2), "{v}");
    let said = v["message"].as_str().unwrap();
    assert!(said.contains("No files are waiting"), "{v}");
}

/// A run taken over while finished work waited for a word on its files says
/// so once when it is given back, by its branch or as it is. A second
/// takeover and give-back say nothing more.
#[tokio::test]
async fn a_run_given_back_says_once_which_work_is_not_part_of_it() {
    for (run, pushes) in [("BYB98", true), ("BYB100", false)] {
        let o = Own::taken(run).await;
        files_wait(&o).await;
        set(&o.state, o.run, "local_state", "taken_over").await;
        let said = || async {
            let all = super::handed_tests::notes(&o.state, o.run).await;
            all.iter()
                .filter(|n| n.contains("still waited for a word on files"))
                .count()
        };
        for time in 1..=2 {
            let head = super::e2e::github().push(&o.branch, "", "Add the tax");
            assert_eq!(said().await, time - 1);
            o.accepted(if pushes { o.pushed(&head) } else { nothing() })
                .await;
            assert_eq!((said().await, o.started()), (1, time));
            if time == 1 {
                set(&o.state, o.run, given::BRANCH, "").await;
                set(&o.state, o.run, "lease_holder", "").await;
                o.take().await;
            }
        }
    }
    // Nothing of its waited: nothing is said.
    let o = Own::taken("BYB103").await;
    let head = super::e2e::github().push(&o.branch, "", "Add the tax");
    o.accepted(o.pushed(&head)).await;
    let said = super::handed_tests::notes(&o.state, o.run).await;
    assert!(!said.concat().contains("waited for a word"), "{said:?}");
}

/// Priya's machine plans the run, and the offer named a branch for her work;
/// she took it over.
async fn planning(run: &'static str) -> Own {
    let mut o = Own::coding(run).await;
    set(&o.state, run, "local_round_kind", "plan").await;
    set(&o.state, run, "local_branch", "").await;
    o.branch = format!("shop-500-plan-{}", run.to_lowercase());
    set(&o.state, run, given::PLAN_BRANCH, &o.branch).await;
    let t = tables(&o.state);
    let (mut w, _) = t.work_as_kept(TEAM, PRIYA, run).await.unwrap().unwrap();
    w.kind = Some(RoundKind::Plan);
    t.put_work(&w).await.unwrap();
    let v = o.take().await;
    assert_eq!(
        (&v["push_to"], &v["no_push"]),
        (&json!(o.branch), &Value::Null)
    );
    o
}

/// A run taken over while it was planned goes back with her commits on the
/// branch the offer named, and on from there.
#[tokio::test]
async fn a_run_taken_over_while_planning_goes_back_with_its_work() {
    let o = planning("BYB105").await;
    let head = super::e2e::github().push(&o.branch, "", "Start on the note");
    o.accepted(o.pushed(&head)).await;
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run[given::BRANCH], json!(o.branch), "{run}");
    assert_eq!(run["status"], "running", "{run}");
    assert_eq!(o.started(), 1);
    // The answer was lost: the same again starts nothing new.
    o.went_on().await;
    o.accepted(o.pushed(&head)).await;
    assert_eq!(o.started(), 1);
}

/// With nothing changed there is no such branch: the planning goes on. What
/// was pushed there by hand is still gone on from.
#[tokio::test]
async fn an_unchanged_copy_of_a_run_that_was_planning_goes_back() {
    for (run, by_hand) in [("BYB106", false), ("BYB107", true)] {
        let o = planning(run).await;
        if by_hand {
            super::e2e::github().push(&o.branch, "", "Start on the note");
        }
        o.accepted(nothing()).await;
        let item = run_item(&o.state, o.run).await;
        let on = if by_hand { o.branch.as_str() } else { "" };
        assert_eq!(item[given::BRANCH], json!(on), "{item}");
        assert_eq!(o.started(), usize::from(by_hand));
        let moves = |b: &&String| matches!(serde_json::from_str(b), Ok(WorkerMessage::LocalTick(m)) if matches!(m.tick, Tick::ToCloud { .. }));
        let moved = o.f.store.sent().iter().filter(moves).count();
        assert_eq!(moved, usize::from(!by_hand));
    }
}

/// The ticket was closed while she had the run: nothing goes on with it, and
/// she is told where her work is.
#[tokio::test]
async fn a_planning_run_closed_meanwhile_is_not_taken_back() {
    let o = planning("BYB108").await;
    let head = super::e2e::github().push(&o.branch, "", "Start on the note");
    set(&o.state, o.run, "status", "closed").await;
    let v = o.stays(o.pushed(&head), StatusCode::OK).await;
    let why = v["notes"][0]["message"].as_str().unwrap();
    assert!(why.contains("This run has ended"), "{why}");
    assert!(why.contains("still in the copy"), "{why}");
}

/// Her machine is gone: the run stays hers, and another machine of hers goes
/// on from what is on the branch.
#[tokio::test]
async fn a_planning_run_whose_machine_is_gone_goes_back_from_another() {
    let o = planning("BYB109").await;
    set(&o.state, o.run, "local_handed_device", &o.device).await;
    let head = super::e2e::github().push(&o.branch, "", "Start on the note");
    let (tok, _, _) = enrol(&o.state, "Priya's old laptop").await;
    let t = tables(&o.state);
    t.remove_device(TEAM, &o.device, "removed").await.unwrap();
    let (s, v) = o.page().await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert!(v.to_string().contains("another machine of yours"), "{v}");
    let v = o.take_keeping(&tok).await;
    assert_eq!(v["push_to"], json!(o.branch), "{v}");
    let (s, v) = send(&o.state, &tok, o.run, o.pushed(&head)).await;
    let want = (StatusCode::OK, &json!("accepted"));
    assert_eq!((s, &v["verdict"]), want, "{v}");
    let run = run_item(&o.state, o.run).await;
    assert_eq!(run[given::BRANCH], json!(o.branch), "{run}");
}

/// Whether a run that is still planned takes changes back is said before she
/// takes it over: to her terminal, and to its page.
#[tokio::test]
async fn a_planning_run_says_first_when_changes_cant_go_back() {
    let o = Own::coding("BYB110").await;
    let row = || async {
        let which = super::steer::Which {
            ids: Some(o.run.into()),
            ..Default::default()
        };
        let asked = axum::extract::Query(which);
        let rows = super::steer::team_runs(State(o.state.clone()), bearer(&o.tok), asked);
        let (s, v) = read(rows.await).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        v["runs"][0].clone()
    };
    let says = || async {
        let row = row().await["no_push"].clone();
        let priya = claims(PRIYA, "member", None);
        let Ok(page) = super::dash::run_view(&o.state, &priya, TEAM, o.run).await else {
            panic!("the run page reads");
        };
        let page = serde_json::to_value(page).unwrap();
        assert_eq!(page["claude"]["no_push"], row, "{page}");
        row
    };
    // Coding: nothing to say beforehand.
    assert_eq!(says().await, Value::Null);
    assert_eq!(row().await["takes_back"], Value::Null);
    // Its plan waits for a machine: no round of the run's own yet.
    set(&o.state, o.run, "plan_state", "waiting").await;
    assert_eq!(row().await["no_push"]["code"], "planning");
    set(&o.state, o.run, "plan_state", "running").await;
    set(&o.state, o.run, "local_round_kind", "plan").await;
    let v = says().await;
    assert_eq!(v["code"], "planning", "{v}");
    assert!(v["message"]
        .as_str()
        .unwrap()
        .contains("can't take changes back"));
    assert_eq!(row().await["takes_back"], Value::Null);
    set(&o.state, o.run, given::PLAN_BRANCH, "shop-500-plan").await;
    assert_eq!(says().await, Value::Null);
    // A yes is said: a terminal doesn't guess it from a missing no.
    assert_eq!(row().await["takes_back"], true);
    set(&o.state, o.run, "run_repos", "larkspur/shop,larkspur/mail").await;
    assert_eq!(says().await["code"], "several_repositories");
    // The plan is there and the coding waits for a machine: that round isn't
    // a plan, whatever the round before it was.
    set(&o.state, o.run, "current_pass", "plan").await;
    set(&o.state, o.run, "local_state", "offered").await;
    set(&o.state, o.run, "plan_state", "done").await;
    assert_eq!(says().await, Value::Null);
    let r = row().await;
    assert_eq!(
        (&r["takes_back"], &r["step"]),
        (&Value::Null, &json!("implement")),
        "{r}"
    );
    // A plan that waits is still one: for a machine, for its person after it
    // was interrupted, and for the machine again once they press Start.
    for (plan, state) in [
        ("waiting", "offered"),
        ("running", "awaiting_start"),
        ("running", "queued"),
        ("running", "offered"),
    ] {
        set(&o.state, o.run, "plan_state", plan).await;
        set(&o.state, o.run, "local_state", state).await;
        assert_eq!(
            says().await["code"],
            "several_repositories",
            "{plan} {state}"
        );
        assert_eq!(row().await["step"], "plan", "{plan} {state}");
    }
    set(&o.state, o.run, "local_state", "running").await;
    assert_eq!(o.take().await["no_push"]["code"], "several_repositories");
}
