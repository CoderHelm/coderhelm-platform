//! A person's Retry of a run that ended, through the real handler against
//! the AWS stand-in (`crate::fake_aws`).
//!
//! The rule: Retry of a run the run guard stopped takes up that run (the
//! new run gets `resume_from`, so its first step loads the earlier plan and
//! keeps its branch) whatever the guard's sentence says; a run that stopped
//! while it was still planning starts over; and a retried run is not
//! retried twice.
//!
//! The guard's sentence once ended "Its plan is kept: a comment on the
//! ticket or Retry goes on from it". The word "plan" in it was read as "the
//! plan failed", so every Retry of such a run planned again from nothing.
//! Runs left failed with that sentence are still on record: this replays
//! their Retry as it is pressed.

use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    Extension,
};
use serde_json::{json, Value};

use crate::auth::jwt::{self, SignInProof};
use crate::fake_aws::{self, Fake};
use crate::middleware::auth::SESSION_TTL_SECS;
use crate::models::Claims;
use crate::routes::local_runs::e2e::github;
use crate::AppState;

const TEAM: &str = "TEAM#acme";
const RUN: &str = "01HZX3M5Q8R2T4V6W7Y9A1B2C3";
/// A later run of the same ticket.
const NEWER: &str = "01HZX3M5Q8R2T4V6W7Y9A1B2D4";
const BRANCH: &str = "coderhelm/gh-41-card-block";
/// The branch and pull request of a test that says what GitHub has: a
/// repository of its own, since the stand-in serves every test.
const PULL: &str = "/repos/acme/shop/pulls/52";
const REF: &str = "/repos/acme/shop/git/ref/heads/coderhelm/gh-41-card-block";
const GONE: &str = "/repos/acme/shop/git/refs/heads/coderhelm/gh-41-card-block";

/// The guard's old sentence, as a run stopped during an outage kept it.
const OLD_SENTENCE: &str = "CoderHelm stopped this run: 4 continuation(s) in a row finished no \
    further planned task (4 task(s) done at best), and no pull request was opened because no \
    branch held the work (CoderHelm's servers refused the request (HTTP 404) without saying why. \
    (broker_refused)). Its plan is kept: a comment on the ticket or Retry goes on from it.";

struct World {
    f: Fake,
    state: Arc<AppState>,
}

impl World {
    /// A team whose one run stopped in `pass`, as the guard's failed ending
    /// left its record.
    async fn with_run_stopped_in(pass: &str) -> World {
        // GitHub's stand-in: no branch and no pull request, until a test says.
        github();
        let f = fake_aws::start().await;
        let state = fake_aws::state_all_tables(&f.url);
        f.store.put(
            "runs",
            &[
                ("team_id", json!(TEAM)),
                ("run_id", json!(RUN)),
                ("status", json!("failed")),
                ("ticket_id", json!("GH-41")),
                ("ticket_source", json!("github")),
                ("title", json!("Add the card block")),
                ("repo", json!("acme/site")),
                ("installation_id", json!(4242)),
                ("issue_number", json!(41)),
                ("branch", json!("coderhelm/gh-41-card-block")),
                ("pr_number", json!(52)),
                ("current_pass", json!(pass)),
                ("failed_pass", json!(pass)),
                ("error_message", json!(OLD_SENTENCE)),
                ("error_detail", json!(OLD_SENTENCE)),
                (
                    common::run_recovery::FIELD_ERROR_KIND,
                    json!(common::run_ending::GUARD_STOP),
                ),
                ("guard_open", json!(true)),
                ("loop_stop_reason", json!("converged_with_open_items")),
            ],
        );
        World { f, state }
    }

    fn claims(&self) -> Claims {
        let t = jwt::create_session_token(
            "USER#dana",
            TEAM,
            "dana-ortiz@acme.example",
            "member",
            Some("dana-ortiz"),
            &SignInProof::new(false, "password"),
            &self.state.secrets.jwt_secret,
            SESSION_TTL_SECS,
        )
        .unwrap();
        jwt::validate_token(&t, &self.state.secrets.jwt_secret).unwrap()
    }

    async fn retry(&self) -> Result<String, StatusCode> {
        self.retry_to(None).await
    }

    /// Retry with a person's choice of where it runs (`?where=`).
    async fn retry_to(&self, to: Option<&str>) -> Result<String, StatusCode> {
        super::api::retry_run(
            State(self.state.clone()),
            Extension(self.claims()),
            Path(RUN.to_string()),
            axum::extract::Query(super::api::RetryWhere {
                run_where: to.map(str::to_string),
            }),
        )
        .await
        .map(|r| r.0.status)
        .map_err(|no| no.status)
    }

    /// Re-review, as the page presses it.
    async fn re_review(&self) -> Result<(), StatusCode> {
        let who = Extension(self.claims());
        let at = Path(RUN.to_string());
        let pressed = super::api::re_review_run(State(self.state.clone()), who, at).await;
        pressed.map(|_| ())
    }

    /// Start over, as the page presses it: the status and the answer.
    async fn start_over(&self) -> (StatusCode, Value) {
        let who = Extension(self.claims());
        let at = Path(RUN.to_string());
        let answer = super::api::reset_and_rerun(State(self.state.clone()), who, at).await;
        said(answer.into_response()).await
    }

    /// What GitHub has in `acme/shop` on the run's branch, with its pull request open
    /// (`open`) or without one: `commits` by (author, committer).
    fn on_github(&self, open: bool, commits: &[(&str, &str)]) {
        let gh = github();
        let by = |(author, committer): &(&str, &str)| {
            json!({"author": {"login": author}, "committer": {"login": committer},
                "commit": {"message": "Round the total"}})
        };
        let listed: Vec<Value> = commits.iter().map(by).collect();
        let pr = json!({"state": "open", "head": {"ref": BRANCH}, "base": {"ref": "main"}});
        let pr = if open { (200, pr) } else { (404, json!({})) };
        gh.says(&format!("GET {PULL}"), vec![pr]);
        gh.says(
            "GET /repos/acme/shop",
            vec![(200, json!({"default_branch": "main"}))],
        );
        gh.says(
            &format!("GET {REF}"),
            vec![(200, json!({"object": {"sha": "abc1"}}))],
        );
        let compared = json!({"total_commits": listed.len(), "commits": listed});
        gh.says(
            "GET /repos/acme/shop/compare/main...abc1",
            vec![(200, compared)],
        );
        gh.says(&format!("PATCH {PULL}"), vec![(200, json!({}))]);
        gh.says(&format!("DELETE {GONE}"), vec![(204, json!({}))]);
    }

    /// The one message the Retry queued, as the worker reads it.
    fn queued(&self) -> (Value, common::messages::TicketMessage) {
        let sent = self.f.store.sent();
        assert_eq!(sent.len(), 1, "{sent:?}");
        let raw: Value = serde_json::from_str(&sent[0]).unwrap();
        let ticket = match serde_json::from_str(&sent[0]).unwrap() {
            common::messages::WorkerMessage::Ticket(t) => t,
            other => panic!("not a ticket message: {other:?}"),
        };
        (raw, ticket)
    }

    async fn status(&self) -> String {
        self.state
            .dynamo
            .get_item()
            .table_name(&self.state.config.runs_table_name)
            .key("team_id", AttributeValue::S(TEAM.to_string()))
            .key("run_id", AttributeValue::S(RUN.to_string()))
            .send()
            .await
            .unwrap()
            .item()
            .and_then(|i| i.get("status"))
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    }
}

#[tokio::test]
async fn retry_of_a_run_the_guard_stopped_takes_up_its_plan_and_branch() {
    let w = World::with_run_stopped_in("review").await;
    assert_eq!(w.retry().await.as_deref(), Ok("retrying"));
    let (raw, ticket) = w.queued();
    assert_eq!(raw["type"], "ticket");
    // The new run is told which run it takes up: its first step loads that
    // run's plan and keeps its branch, and plans nothing again.
    assert_eq!(ticket.resume_from.as_deref(), Some(RUN));
    assert_eq!(ticket.ticket_id, "GH-41");
    assert_eq!(
        (ticket.repo_owner.as_str(), ticket.repo_name.as_str()),
        ("acme", "site")
    );
    assert_eq!(ticket.installation_id, 4242);
    assert_eq!(ticket.issue_number, 41);
    // It is a new run, never a step of the old one.
    assert!(ticket.continuation_run_id.is_none());
    assert_eq!(ticket.continuation, 0);
    // The old run is retried, and can't be retried twice.
    assert_eq!(w.status().await, "retried");
    assert_eq!(w.retry().await, Err(StatusCode::BAD_REQUEST));
    assert_eq!(w.f.store.sent().len(), 1, "a second run was queued");
}

/// A press of Re-review says nothing in words, so its message says that a
/// person asked: the fix loop always works on that.
#[tokio::test]
async fn a_re_review_says_that_a_person_asked() {
    let w = World::with_run_stopped_in("review").await;
    assert_eq!(w.re_review().await, Ok(()));
    let sent = w.f.store.sent();
    assert_eq!(sent.len(), 1, "{sent:?}");
    match serde_json::from_str(&sent[0]).unwrap() {
        common::messages::WorkerMessage::Feedback(m) => {
            assert!(m.by_person);
            assert!(m.review_body.is_empty() && m.comments.is_empty());
        }
        other => panic!("not a feedback message: {other:?}"),
    }
}

/// A run that ended with its CI fix held goes back to that round, and its
/// counts and the red that held it start again. A review round has none.
#[tokio::test]
async fn retry_of_a_held_ci_fix_starts_its_counts_again() {
    use common::run_round::{self, Incomplete, Kind, Round};
    for (kind, fresh) in [(Kind::CiFix, true), (Kind::ReviewFix, false)] {
        let w = World::with_run_stopped_in("review").await;
        let now = chrono::Utc::now();
        let mut round = Round::start(kind, 1, "abc", "Fix the failing test.", true, now);
        round.wip_branch = run_round::wip_branch(BRANCH);
        let held = Incomplete::held(&round, "`npm test` failed", &now.to_rfc3339());
        let text = |v: &str| AttributeValue::S(v.to_string());
        let three = AttributeValue::N("3".into());
        // What the ending left on the record.
        let left = [
            (run_round::INCOMPLETE_FIELD, held.to_attr()),
            ("ci_end", text("fix_held")),
            ("last_error_sig", text("total is 3")),
            ("ci_test_fixes", text("{}")),
            ("round_redrives", three.clone()),
            ("stall_count", three.clone()),
            ("auto_fix_pushes", three),
            ("last_fix_noop", AttributeValue::Bool(true)),
        ];
        super::local_runs::tables(&w.state)
            .set_run(TEAM, RUN, &left)
            .await
            .unwrap();
        assert_eq!(w.retry().await.as_deref(), Ok("resuming"));
        let row = w.f.store.rows("runs").remove(0);
        assert_eq!(row["status"], "awaiting_ci");
        assert_eq!(row[run_round::FIELD]["state"], "pending");
        assert_eq!(row[run_round::FIELD]["wip_branch"], round.wip_branch);
        assert!(row[run_round::INCOMPLETE_FIELD].is_null());
        assert_eq!(row[run_round::RETRY_RED_CI_FIELD].is_string(), fresh);
        for gone in run_round::RETRY_RED_CI_REMOVES {
            assert_eq!(row[gone].is_null(), fresh, "{gone}: {row}");
        }
        let counts = if fresh { (0, 0) } else { (3, 2) };
        assert_eq!(row["stall_count"], counts.0);
        assert_eq!(row["auto_fix_pushes"], counts.1);
        assert_eq!(row["last_fix_noop"], !fresh);
        let sent: Vec<Value> =
            w.f.store
                .sent()
                .iter()
                .map(|m| serde_json::from_str(m).unwrap())
                .collect();
        let goes_on = common::messages::ResumeMessage::of_retry(TEAM, RUN, 4242);
        assert_eq!(sent, vec![serde_json::to_value(goes_on).unwrap()]);
    }
}

/// A comment on an issue whose plan waits for a yes goes to the worker, which
/// says where to give it: a command to CoderHelm starts no run by itself.
#[tokio::test]
async fn a_comment_on_a_plan_that_waits_for_a_yes_is_read_first() {
    use super::ticket_comments::{on_github_issue_comment, on_plan_that_waits};
    let w = World::with_run_stopped_in("done").await;
    let said = |body: &str| {
        json!({
            "action": "created",
            "issue": {"number": 41, "title": "Add the card block", "body": "Show it."},
            "comment": {"id": 9, "body": body, "author_association": "MEMBER",
                "user": {"login": "dana-ortiz", "type": "User", "id": 5}},
            "repository": {"name": "site", "full_name": "acme/site",
                "owner": {"login": "acme"}},
        })
    };
    let command = said("@coderhelm go ahead");
    assert!(!on_plan_that_waits(&w.state, &command, 4242, TEAM).await);
    let asked = json!({"questions": [{"id": "q1", "question": common::foryou::PLAN_QUESTION}]});
    let wait = json!({"action": "Answer CoderHelm's question on the run page",
        "handback": "approval"});
    for (field, value) in [
        ("status", "needs_input".to_string()),
        (common::run_questions::FIELD_QUESTIONS, asked.to_string()),
        (common::run_wait::FIELD_WAITING_ON, wait.to_string()),
    ] {
        let set = [(field, AttributeValue::S(value))];
        let tables = super::local_runs::tables(&w.state);
        tables.set_run(TEAM, RUN, &set).await.unwrap();
    }
    assert!(on_plan_that_waits(&w.state, &command, 4242, TEAM).await);
    assert!(on_github_issue_comment(&w.state, &said("Go ahead"), 4242, TEAM).await);
    let sent = w.f.store.sent();
    assert_eq!(sent.len(), 2, "{sent:?}");
    for s in sent {
        let common::messages::WorkerMessage::JiraComment(m) = serde_json::from_str(&s).unwrap()
        else {
            panic!("a run was started: {s}");
        };
        assert_eq!((m.run_id.as_str(), m.resumes), (RUN, Some(false)));
        assert!(!s.contains("resume_from"), "{s}");
    }
}

#[tokio::test]
async fn retry_of_a_run_stopped_while_planning_starts_over() {
    let w = World::with_run_stopped_in("plan_review").await;
    assert_eq!(w.retry().await.as_deref(), Ok("retrying"));
    let (raw, ticket) = w.queued();
    // Nothing to take up: the new run plans, and the message says nothing
    // of the old run.
    assert_eq!(ticket.resume_from, None);
    assert!(raw.get("resume_from").is_none(), "{raw}");
    assert_eq!(w.status().await, "retried");
}

/// A Retry keeps the run's assignee (the assignee rule and "Where work
/// runs" read it), and carries the person's choice for this one retry.
#[tokio::test]
async fn retry_keeps_the_assignee_and_carries_a_choice_of_where() {
    let w = World::with_run_stopped_in("plan_review").await;
    w.f.store.put(
        "runs",
        &[
            ("team_id", json!(TEAM)),
            ("run_id", json!(RUN)),
            ("status", json!("failed")),
            ("ticket_id", json!("GH-41")),
            ("ticket_source", json!("github")),
            ("title", json!("Add the card block")),
            ("repo", json!("acme/site")),
            ("installation_id", json!(4242)),
            ("issue_number", json!(41)),
            ("current_pass", json!("plan_review")),
            ("assignee_id", json!("USER#dana")),
        ],
    );
    assert_eq!(w.retry_to(Some("cloud")).await.as_deref(), Ok("retrying"));
    let (_, ticket) = w.queued();
    assert_eq!(ticket.assignee_id.as_deref(), Some("USER#dana"));
    assert_eq!(ticket.route_override.as_deref(), Some("cloud"));
}

/// A machine nobody allowed team work on is refused, and nothing starts.
#[tokio::test]
async fn retry_to_a_machine_without_its_owners_consent_is_refused() {
    let w = World::with_run_stopped_in("plan_review").await;
    assert_eq!(
        w.retry_to(Some("machine:dev-nowhere")).await,
        Err(StatusCode::BAD_REQUEST)
    );
    assert!(w.f.store.sent().is_empty());
    assert_eq!(
        w.retry_to(Some("sideways")).await,
        Err(StatusCode::BAD_REQUEST)
    );
}

/// A run its person took over isn't retried beside them.
#[tokio::test]
async fn a_run_somebody_took_over_is_not_retried() {
    let w = World::with_run_stopped_in("implement").await;
    let mut run = w.f.store.rows("runs")[0].clone();
    run["status"] = json!("needs_input");
    run["local_state"] = json!("taken_over");
    let fields: Vec<(&str, Value)> = run
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.as_str(), v.clone()))
        .collect();
    w.f.store.put("runs", &fields);
    assert_eq!(w.retry().await, Err(StatusCode::CONFLICT));
    assert!(w.f.store.sent().is_empty());
    assert_eq!(w.status().await, "needs_input");
}

/// An answer as the page gets it.
async fn said(r: axum::response::Response) -> (StatusCode, Value) {
    let code = r.status();
    let body = axum::body::to_bytes(r.into_body(), 64 * 1024)
        .await
        .unwrap();
    (code, serde_json::from_slice(&body).unwrap_or_default())
}

/// A refused Retry and Start over say who has the run, and what to do first.
#[tokio::test]
async fn a_refusal_says_why() {
    let w = World::with_run_stopped_in("implement").await;
    let has = "Priya took this run over and works on it now. It goes on when they give it back.";
    let taken = [
        ("status", json!("needs_input")),
        ("local_state", json!("taken_over")),
        ("runner_person_name", json!("Priya")),
    ];
    change(&w, &taken);
    let retried = super::api::retry_run(
        State(w.state.clone()),
        Extension(w.claims()),
        Path(RUN.to_string()),
        axum::extract::Query(super::api::RetryWhere { run_where: None }),
    )
    .await;
    for (code, answer) in [said(retried.into_response()).await, w.start_over().await] {
        assert_eq!(code, StatusCode::CONFLICT);
        assert_eq!(answer, json!({"error": has, "code": "conflict"}));
    }
    change(&w, &[("local_state", json!(""))]);
    for (status, words) in [("running", "still working"), ("merged", "merged")] {
        change(&w, &[("status", json!(status))]);
        let (code, answer) = w.start_over().await;
        assert_eq!(code, StatusCode::CONFLICT);
        let why = answer["error"].as_str().unwrap();
        assert!(why.contains(words), "{why}");
    }
    let given = [
        ("status", json!("needs_input")),
        ("local_given_branch", json!(BRANCH)),
    ];
    change(&w, &given);
    let (_, answer) = w.start_over().await;
    let why = answer["error"].as_str().unwrap();
    assert!(why.starts_with("Somebody gave this run back"), "{why}");
}

/// Start over deletes the branch only when all that is on it is CoderHelm's:
/// a person's commits, too many to tell, an earlier run somebody took over,
/// a push meanwhile or GitHub not answering all leave it as it is, with its
/// pull request.
#[tokio::test]
async fn start_over_leaves_a_branch_with_a_persons_work() {
    const APP: &str = "coderhelm[bot]";
    let w = World::with_run_stopped_in("implement").await;
    change(&w, &[("repo", json!("acme/shop"))]);
    let gh = github();
    let asked = |what: &str| gh.was_asked(what);
    let untouched = || !asked(&format!("PATCH {PULL}")) && !asked(&format!("DELETE {GONE}"));
    let two = [(APP, APP), ("priya", "priya"), ("sam", "sam")];
    let many = vec![(APP, APP); 250];
    let on_their_machine = ("priya", APP);
    for (open, status, commits, says, instead) in [
        (
            true,
            "failed",
            &two[..],
            "holds work by priya and sam",
            "Retry goes on from it.",
        ),
        (
            true,
            "completed",
            &two[..2],
            "holds work by priya",
            "Comment on the pull request",
        ),
        (
            false,
            "failed",
            &two[..2],
            "holds work by priya",
            "Open a pull request from it",
        ),
        (
            true,
            "failed",
            &many[..],
            "has more commits than GitHub lists",
            "Retry goes on",
        ),
    ] {
        change(&w, &[("status", json!(status))]);
        w.on_github(open, commits);
        let (code, answer) = w.start_over().await;
        assert_eq!(code, StatusCode::CONFLICT);
        let why = answer["error"].as_str().unwrap();
        assert!(why.contains(says) && why.contains(instead), "{why}");
        assert_eq!(w.status().await, status);
        assert!(untouched(), "{why}");
    }
    change(&w, &[("status", json!("failed"))]);
    // An earlier run was taken over, and its changes landed as CoderHelm's.
    let earlier = |by: &str| {
        w.f.store.put(
            "runs",
            &[
                ("team_id", json!(TEAM)),
                ("run_id", json!("01HZX3M5Q8R2T4V6W7Y9A1B2A1")),
                ("status", json!("retried")),
                ("ticket_id", json!("GH-41")),
                ("ticket_source", json!("github")),
                ("repo", json!("acme/shop")),
                ("branch", json!(BRANCH)),
                ("local_taken_over_by", json!(by)),
                ("runner_person_name", json!("Ana")),
            ],
        );
    };
    w.on_github(true, &[(APP, APP), on_their_machine]);
    earlier("USER#ana");
    let (_, answer) = w.start_over().await;
    let why = answer["error"].as_str().unwrap();
    assert!(why.contains("holds work by Ana"), "{why}");
    earlier("");
    // GitHub doesn't answer, or doesn't list every commit.
    let compare = "GET /repos/acme/shop/compare/main...abc1";
    for no in [(502, json!({})), (200, json!({"status": "ahead"}))] {
        gh.says(compare, vec![no]);
        let (code, answer) = w.start_over().await;
        assert_eq!(code, StatusCode::BAD_GATEWAY);
        assert_eq!(answer["code"], "github_unread");
        assert_eq!(w.status().await, "failed");
    }
    // Somebody pushes between the look and the deletion.
    w.on_github(true, &[(APP, APP)]);
    let at = |sha: &str| (200, json!({"object": {"sha": sha}}));
    gh.says(&format!("GET {REF}"), vec![at("abc1"), at("abc2")]);
    let (code, answer) = w.start_over().await;
    assert_eq!(code, StatusCode::CONFLICT);
    let why = answer["error"].as_str().unwrap();
    assert!(why.starts_with("The branch changed on GitHub"), "{why}");
    assert_eq!(w.status().await, "failed");
    assert!(untouched());
    assert!(w.f.store.sent().is_empty());
    // GitHub closes or deletes nothing: it ends there, and can be tried again.
    let (patch, delete) = (format!("PATCH {PULL}"), format!("DELETE {GONE}"));
    for code in [403, 502] {
        w.on_github(true, &[(APP, APP)]);
        gh.says(&patch, vec![(code, json!({}))]);
        let (_, answer) = w.start_over().await;
        let why = answer["error"].as_str().unwrap();
        assert!(why.contains("didn't close pull request #52"), "{why}");
        assert_eq!(w.status().await, "failed");
    }
    assert!(!asked(&delete), "deleted under an open pull request");
    for code in [403, 502] {
        w.on_github(true, &[(APP, APP)]);
        gh.says(&delete, vec![(code, json!({}))]);
        let (_, answer) = w.start_over().await;
        let why = answer["error"].as_str().unwrap();
        assert!(why.contains(&format!("didn't delete `{BRANCH}`")), "{why}");
        assert!(why.contains("#52 is closed"), "{why}");
        assert_eq!(w.status().await, "failed");
        assert!(w.f.store.sent().is_empty());
    }
    // Closed by hand meanwhile: it isn't closed again, and the rest goes on.
    let mut pr = json!({"state": "open", "head": {"ref": BRANCH}, "base": {"ref": "main"}});
    for state in ["closed", "open"] {
        w.on_github(true, &[(APP, APP)]);
        gh.says(&patch, vec![(403, json!({}))]);
        gh.says(&delete, vec![(403, json!({}))]);
        pr["state"] = json!(state);
        gh.says(&format!("GET {PULL}"), vec![(200, pr.clone())]);
        let (_, answer) = w.start_over().await;
        let why = answer["error"].as_str().unwrap();
        let closes = why.contains("didn't close pull request");
        assert_eq!(closes, state == "open", "{why}");
    }
    // All CoderHelm's own, what it wrote on a person's machine too.
    w.on_github(true, &[(APP, APP), on_their_machine]);
    assert!(w.start_over().await.0.is_success());
    assert!(asked(&format!("PATCH {PULL}")) && asked(&format!("DELETE {GONE}")));
    assert_eq!(w.f.store.sent().len(), 1);
}

/// The run a Retry started isn't recorded yet, and may take the same branch:
/// nothing starts over until it is.
#[tokio::test]
async fn nothing_starts_over_before_the_new_run_is_recorded() {
    let w = World::with_run_stopped_in("implement").await;
    assert_eq!(w.retry().await.as_deref(), Ok("retrying"));
    let (code, answer) = w.start_over().await;
    assert_eq!(code, StatusCode::CONFLICT);
    let why = answer["error"].as_str().unwrap();
    assert!(why.starts_with("This ticket was tried again"), "{why}");
    assert_eq!(w.f.store.sent().len(), 1);
}

/// A row of the one run as it is now, changed by `with` and put back.
fn change(w: &World, with: &[(&str, Value)]) {
    let rows = w.f.store.rows("runs");
    let mut run = rows.into_iter().find(|r| r["run_id"] == RUN).unwrap();
    for (k, v) in with {
        run[*k] = v.clone();
    }
    let fields = run.as_object().unwrap().iter();
    let fields: Vec<(&str, Value)> = fields.map(|(k, v)| (k.as_str(), v.clone())).collect();
    w.f.store.put("runs", &fields);
}

/// Two presses at once: one new run.
#[tokio::test]
async fn two_presses_of_retry_queue_one_run() {
    let w = World::with_run_stopped_in("implement").await;
    w.f.store.hold_calls(20);
    let (a, b) = tokio::join!(w.retry(), w.retry());
    assert_eq!(
        [&a, &b].iter().filter(|r| r.is_ok()).count(),
        1,
        "{a:?} {b:?}"
    );
    assert_eq!(w.f.store.sent().len(), 1);
    assert_eq!(w.status().await, "retried");
}

/// Somebody takes the run over between Retry's read and its write: it stays
/// theirs, and no run starts beside them.
#[tokio::test]
async fn a_run_taken_over_while_retry_is_pressed_stays_its_persons() {
    let w = World::with_run_stopped_in("implement").await;
    let held = w.f.store.stop_update("retried");
    let taken = async {
        held.came.notified().await;
        change(
            &w,
            &[
                ("status", json!("needs_input")),
                ("local_state", json!("taken_over")),
            ],
        );
        held.go.notify_one();
    };
    let (retried, ()) = tokio::join!(w.retry(), taken);
    assert_eq!(retried, Err(StatusCode::CONFLICT));
    assert!(w.f.store.sent().is_empty());
    assert_eq!(w.status().await, "needs_input");
    // The same when only who has it changed.
    change(
        &w,
        &[("status", json!("failed")), ("local_state", json!(""))],
    );
    let held = w.f.store.stop_update("retried");
    let taken = async {
        held.came.notified().await;
        change(&w, &[("local_state", json!("taken_over"))]);
        held.go.notify_one();
    };
    let (retried, ()) = tokio::join!(w.retry(), taken);
    assert_eq!(retried, Err(StatusCode::CONFLICT));
    assert!(w.f.store.sent().is_empty());
}

/// A person has another run of the ticket: Retry of an older one starts
/// nothing. Once theirs is closed, it does.
#[tokio::test]
async fn retry_starts_nothing_beside_a_persons_run_of_the_ticket() {
    let w = World::with_run_stopped_in("implement").await;
    let theirs = |status: &str| {
        w.f.store.put(
            "runs",
            &[
                ("team_id", json!(TEAM)),
                ("run_id", json!(NEWER)),
                ("status", json!(status)),
                ("local_state", json!("taken_over")),
                ("ticket_id", json!("GH-41")),
                ("ticket_source", json!("github")),
                ("repo", json!("acme/site")),
            ],
        );
    };
    theirs("needs_input");
    assert_eq!(w.retry().await, Err(StatusCode::CONFLICT));
    assert!(w.f.store.sent().is_empty());
    theirs("closed");
    assert_eq!(w.retry().await.as_deref(), Ok("retrying"));
    // Closing lets go of a run: its own Retry starts too.
    change(
        &w,
        &[
            ("status", json!("closed")),
            ("local_state", json!("taken_over")),
        ],
    );
    assert_eq!(w.retry().await.as_deref(), Ok("retrying"));
    assert_eq!(w.f.store.sent().len(), 2);
}

/// Start over on an older run closes its pull request and deletes its branch,
/// which a person may be working on in a newer run of the ticket: refused
/// while they have it, also when that can't be read or they take the pressed
/// run over meanwhile.
#[tokio::test]
async fn an_older_run_is_not_started_over_beside_a_person() {
    let w = World::with_run_stopped_in("implement").await;
    let newer = |status: &str| {
        w.f.store.put(
            "runs",
            &[
                ("team_id", json!(TEAM)),
                ("run_id", json!(NEWER)),
                ("status", json!(status)),
                ("local_state", json!("taken_over")),
                ("ticket_id", json!("GH-41")),
                ("ticket_source", json!("github")),
                ("repo", json!("acme/site")),
                ("branch", json!("coderhelm/gh-41-card-block")),
            ],
        );
    };
    newer("needs_input");
    let (code, answer) = w.start_over().await;
    assert_eq!(code, StatusCode::CONFLICT);
    let why = "Somebody on the team is working on this ticket. Its run goes on when they give it \
        back.";
    assert_eq!(answer["error"], why);
    assert_eq!(answer["run_id"], NEWER);
    assert_eq!(w.status().await, "failed");
    newer("closed");
    w.f.store.fail_index("runs", "ticket-index");
    let unread = StatusCode::INTERNAL_SERVER_ERROR;
    assert_eq!(w.start_over().await.0, unread);
    assert_eq!(w.status().await, "failed");
    w.f.store.works_again();
    let held = w.f.store.stop_update("retried");
    let taken = async {
        held.came.notified().await;
        change(&w, &[("local_state", json!("taken_over"))]);
        held.go.notify_one();
    };
    let (started, ()) = tokio::join!(w.start_over(), taken);
    assert_eq!(started.0, StatusCode::CONFLICT);
    let why = started.1["error"].as_str().unwrap();
    assert!(why.starts_with("This run just changed."), "{why}");
    assert_eq!(w.status().await, "failed");
    assert!(w.f.store.sent().is_empty());
    change(&w, &[("local_state", json!(""))]);
    assert!(w.start_over().await.0.is_success());
    assert_eq!(w.status().await, "retried");
    assert_eq!(w.f.store.sent().len(), 1);
}

/// The ticket went on in a newer run: the branch of an older one may be that
/// run's too, so the older one isn't started over. One that ended with nothing
/// of a person on it is in nobody's way.
#[tokio::test]
async fn an_older_run_is_not_started_over_under_a_newer_one() {
    let w = World::with_run_stopped_in("implement").await;
    let newer = |status: &str, more: &[(&str, Value)]| {
        let mut row = vec![
            ("team_id", json!(TEAM)),
            ("run_id", json!(NEWER)),
            ("status", json!(status)),
            ("ticket_id", json!("GH-41")),
            ("ticket_source", json!("github")),
            ("repo", json!("acme/site")),
        ];
        row.extend(more.iter().cloned());
        w.f.store.put("runs", &row);
    };
    let ana = [("local_taken_over_by", json!("USER#ana"))];
    let given = [("local_given_branch", json!("coderhelm/gh-41-card-block"))];
    let kept = [("kept_branch", json!("coderhelm/gh-41-card-block"))];
    let looked = [("kept_branch", json!("-"))];
    let refused: [(&str, &[(&str, Value)]); 12] = [
        // Given back, and it goes on.
        ("running", &ana),
        ("queued", &[]),
        ("running", &[]),
        ("awaiting_ci", &[]),
        ("needs_input", &[]),
        ("completed", &[]),
        // Over, with a person's commits on the branch.
        ("failed", &ana),
        ("cancelled", &given),
        ("closed", &kept),
        ("retried", &ana),
        ("archived", &ana),
        ("merged", &[]),
    ];
    for (status, more) in refused {
        newer(status, more);
        let (code, answer) = w.start_over().await;
        assert_eq!(code, StatusCode::CONFLICT, "{status} {more:?}");
        let why = answer["error"].as_str().unwrap();
        assert!(why.starts_with("The ticket has a newer run"), "{why}");
        assert_eq!(answer["run_id"], NEWER);
        assert_eq!(w.status().await, "failed", "{status} {more:?}");
    }
    assert!(w.f.store.sent().is_empty());
    let free: [(&str, &[(&str, Value)]); 3] =
        [("failed", &looked), ("cancelled", &[]), ("closed", &[])];
    for (n, (status, more)) in free.into_iter().enumerate() {
        newer(status, more);
        change(&w, &[("status", json!("failed"))]);
        assert!(w.start_over().await.0.is_success(), "{status} {more:?}");
        assert_eq!(w.f.store.sent().len(), n + 1, "{status}");
    }
    // The same number in another repository is another issue.
    newer("running", &[("repo", json!("acme/other"))]);
    change(&w, &[("status", json!("failed"))]);
    assert!(w.start_over().await.0.is_success());
}

/// The queue refuses the message: the run is as it was, and Start over works
/// again.
#[tokio::test]
async fn a_start_over_the_queue_refused_can_be_pressed_again() {
    let w = World::with_run_stopped_in("implement").await;
    w.f.store.fail_sends();
    let refused = StatusCode::INTERNAL_SERVER_ERROR;
    assert_eq!(w.start_over().await.0, refused);
    assert_eq!(w.status().await, "failed");
    assert!(w.f.store.sent().is_empty());
    w.f.store.works_again();
    assert!(w.start_over().await.0.is_success());
    assert_eq!(w.status().await, "retried");
    assert_eq!(w.f.store.sent().len(), 1);
}

/// The ticket comes in again (an edit, a person's start) while a person has
/// its run: nothing starts, their run says so once, and the ticket is free
/// again when the run is given back, closed or cancelled.
#[tokio::test]
async fn a_ticket_whose_run_a_person_has_starts_nothing() {
    use super::trigger_gate::{gate_ticket_trigger, TicketGate};
    let w = World::with_run_stopped_in("implement").await;
    let taken = [
        ("status", json!("needs_input")),
        ("local_state", json!("taken_over")),
        ("runner_person_name", json!("Priya")),
        ("context_hash", json!("before")),
    ];
    change(&w, &taken);
    let gate = |explicit: bool| {
        let (state, repo) = (w.state.clone(), Some("acme/site"));
        async move {
            let hash = Some("after");
            gate_ticket_trigger(&state, TEAM, "GH-41", hash, explicit, false, repo, false).await
        }
    };
    for explicit in [false, true, false] {
        let TicketGate::WithPerson(why) = gate(explicit).await else {
            panic!("a run may start beside Priya");
        };
        assert!(why.starts_with("Priya is working on this ticket"), "{why}");
    }
    let run = &w.f.store.rows("runs")[0];
    assert_eq!(
        run["progress_notes"].as_array().map(Vec::len),
        Some(1),
        "{run}"
    );
    assert_eq!(run["status"], "needs_input");
    for over in [
        [
            ("status", json!("closed")),
            ("local_state", json!("taken_over")),
        ],
        [
            ("status", json!("cancelled")),
            ("local_state", json!("taken_over")),
        ],
        [("status", json!("needs_input")), ("local_state", json!(""))],
    ] {
        change(&w, &over);
        assert!(matches!(gate(false).await, TicketGate::Enqueue), "{over:?}");
    }
}

/// A later run that never started, because this one had the ticket, is in
/// nobody's way once this one ends: it starts over, or is opened again.
#[tokio::test]
async fn a_later_run_that_gave_way_counts_for_nothing() {
    let w = World::with_run_stopped_in("implement").await;
    let gave_way = [
        ("team_id", json!(TEAM)),
        ("run_id", json!(NEWER)),
        ("status", json!("retried")),
        ("retried_as", json!(RUN)),
        ("ticket_id", json!("GH-41")),
        ("ticket_source", json!("github")),
        ("repo", json!("acme/site")),
    ];
    w.f.store.put("runs", &gave_way);
    let closed = [
        ("status", json!("closed")),
        ("closed_from", json!("failed")),
    ];
    change(&w, &closed);
    let who = Extension(w.claims());
    let opened =
        super::run_close::reopen_run(State(w.state.clone()), who, Path(RUN.to_string())).await;
    assert_eq!(opened.unwrap().0, StatusCode::OK);
    // The one that never started names the run to go on with.
    let (state, who) = (State(w.state.clone()), Extension(w.claims()));
    let answer = super::api::reset_and_rerun(state, who, Path(NEWER.to_string())).await;
    let (code, answer) = said(answer.into_response()).await;
    assert_eq!(
        (code, &answer["run_id"]),
        (StatusCode::CONFLICT, &json!(RUN))
    );
    assert!(w.start_over().await.0.is_success());
    assert_eq!(w.f.store.sent().len(), 1);
}

/// A closed run whose ticket went on in a later one stays closed.
#[tokio::test]
async fn a_run_its_ticket_went_on_from_is_not_reopened() {
    let w = World::with_run_stopped_in("implement").await;
    change(
        &w,
        &[
            ("status", json!("closed")),
            ("closed_from", json!("failed")),
        ],
    );
    let later = "01HZX3M5Q8R2T4V6W7Y9A1B2D4";
    let row = |repo: &str| {
        w.f.store.put(
            "runs",
            &[
                ("team_id", json!(TEAM)),
                ("run_id", json!(later)),
                ("status", json!("running")),
                ("ticket_id", json!("GH-41")),
                ("ticket_source", json!("github")),
                ("repo", json!(repo)),
            ],
        );
    };
    let reopen = || {
        let who = Extension(w.claims());
        super::run_close::reopen_run(State(w.state.clone()), who, Path(RUN.to_string()))
    };
    row("acme/site");
    let (code, said) = reopen().await.unwrap();
    assert_eq!(code, StatusCode::CONFLICT);
    assert!(
        said.0["message"].as_str().unwrap().contains(later),
        "{:?}",
        said.0
    );
    assert_eq!(w.status().await, "closed");
    // The same number in another repository is another issue.
    row("acme/other");
    assert_eq!(reopen().await.unwrap().0, StatusCode::OK);
    assert_eq!(w.status().await, "failed");
}

/// The messages a Retry and an answer queue, kept in
/// `common/contract/queued_ticket` so the worker's tests start a run from
/// what is really sent (`replay_local`). UPDATE_QUEUED=1 writes them.
#[tokio::test]
async fn the_worker_is_tested_with_the_messages_queued_here() {
    const TEAM: &str = "TEAM#fernway";
    let f = fake_aws::start().await;
    let state = fake_aws::state_all_tables(&f.url);
    let put = |run: &str, status: &str, more: &[(&str, Value)]| {
        let mut row = vec![
            ("team_id", json!(TEAM)),
            ("run_id", json!(run)),
            ("status", json!(status)),
            ("ticket_id", json!("SHOP-42")),
            ("ticket_source", json!("jira")),
            ("title", json!("Add the gift note to the cart summary")),
            (
                "ticket_body",
                json!("Show the gift note under the item's name in the cart summary."),
            ),
            ("repo", json!("fernway/shop")),
            ("installation_id", json!(7)),
            ("assignee_id", json!("USER#ana")),
        ];
        row.extend(more.iter().cloned());
        f.store.put("runs", &row);
    };
    let t = jwt::create_session_token(
        "USER#ana",
        TEAM,
        "ana@fernway.example",
        "member",
        Some("ana-moreau"),
        &SignInProof::new(false, "password"),
        &state.secrets.jwt_secret,
        SESSION_TTL_SECS,
    )
    .unwrap();
    let claims = jwt::validate_token(&t, &state.secrets.jwt_secret).unwrap();
    // Its plan was what failed: Retry plans again.
    put(RUN, "failed", &[("current_pass", json!("plan"))]);
    let retried = super::api::retry_run(
        State(state.clone()),
        Extension(claims.clone()),
        Path(RUN.to_string()),
        axum::extract::Query(super::api::RetryWhere { run_where: None }),
    )
    .await
    .unwrap();
    assert_eq!(retried.0.status, "retrying");
    let asked = json!({
        "questions": [{"id": "q1", "question": "Should an empty note show?"}],
        "asked_at": "2030-01-01T00:00:00Z"
    });
    let asks = "01HZX3M5Q8R2T4V6W7Y9A1B2D4";
    put(
        asks,
        "needs_input",
        &[("questions", json!(asked.to_string()))],
    );
    let given = serde_json::from_value(json!({
        "answers": [{"question_id": "q1", "answer": "No, leave it out."}]
    }));
    super::run_answer::answer(&state, &claims, asks, given.unwrap())
        .await
        .map_err(|(c, why)| format!("{c} {:?}", why.0))
        .unwrap();
    let sent = f.store.sent();
    assert_eq!(sent.len(), 2, "{sent:?}");
    let dir = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../common/contract/queued_ticket"
    );
    for (name, body) in ["retry", "answer"].iter().zip(&sent) {
        let mut v: Value = serde_json::from_str(body).unwrap();
        // What differs each time.
        if v.get("new_run_id").is_some() {
            v["new_run_id"] = json!("01HZX3M5Q8R2T4V6W7Y9A1B2E5");
        }
        let answers = v.get_mut("answers").and_then(Value::as_array_mut);
        for a in answers.into_iter().flatten() {
            a["answered_at"] = json!("2030-01-01T00:00:00Z");
        }
        let text = serde_json::to_string_pretty(&v).unwrap() + "\n";
        let file = format!("{dir}/{name}.json");
        if std::env::var("UPDATE_QUEUED").is_ok_and(|v| v == "1") {
            std::fs::create_dir_all(dir).unwrap();
            std::fs::write(&file, &text).unwrap();
        }
        let kept = std::fs::read_to_string(&file).unwrap_or_default();
        assert_eq!(
            kept, text,
            "run UPDATE_QUEUED=1 cargo test -p gateway queued_here, and commit it"
        );
    }
}

/// Start over never deletes the repository's default branch, whatever is on
/// it.
#[tokio::test]
async fn start_over_never_deletes_the_default_branch() {
    let w = World::with_run_stopped_in("implement").await;
    let on_main = [
        ("repo", json!("acme/shop")),
        ("branch", json!("main")),
        ("status", json!("failed")),
    ];
    change(&w, &on_main);
    w.on_github(false, &[]);
    let gh = github();
    gh.says(
        "GET /repos/acme/shop/git/ref/heads/main",
        vec![(200, json!({"object": {"sha": "abc1"}}))],
    );
    let gone = "DELETE /repos/acme/shop/git/refs/heads/main";
    gh.says(gone, vec![(204, json!({}))]);
    let (code, answer) = w.start_over().await;
    assert_eq!(code, StatusCode::CONFLICT, "{answer}");
    let why = answer["error"].as_str().unwrap();
    assert!(why.contains("default branch"), "{why}");
    assert!(!gh.was_asked(gone));
}
