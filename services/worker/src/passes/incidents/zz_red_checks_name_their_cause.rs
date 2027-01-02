//! zz. A finished run's pull request can be red because of something outside
//! the code: a change somebody makes elsewhere, or a GitHub permission the
//! app lacks.
//!
//! Guarantee: everything that says where the pull request stands names that
//! cause and the one thing to do. It holds for the commit and the checks it
//! was read on and no others. The person is told once, no stall alert is
//! raised, and CoderHelm runs the check again itself without spending a fix
//! round when it fails the same way. A check that could deploy to production,
//! or doesn't say where it goes, is never started: the person is told that it
//! is theirs to run after the change.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use aws_sdk_dynamodb::types::AttributeValue;
use common::messages::FeedbackMessage;
use serde_json::{json, Value};

use super::fixture::fn_src;
use crate::passes::feedback;
use crate::passes::outside_wait::note;
use crate::passes::own_problems::{blocked_delta, person_wait, pr_open, stall};
use crate::passes::pr_watch::{self, candidate_of, Candidate};
use crate::replay_local::{self, deep};
use crate::WorkerState;
use common::merge_standing::{decide, examples, Facts, Standing};
use common::outside_cause::{Kept, CODE, FIELD};
use common::red_reach::{run_note, Reach, CI_END_OUTSIDE};

const HEAD: &str = "f3a9c0de11112222333344445555666677778888";
const NOW: &str = "2030-11-20T12:00:00Z";
const QUIET: &str = "2030-11-18T09:00:00Z";

fn reach() -> Reach {
    Reach::Outside {
        what: "keep `panel` in the CDN cache key".into(),
        place: "the fernway-infra repository".into(),
    }
}

fn kept() -> Kept {
    let mut k = Kept::of(&reach(), "E2E", "Error: 2 tabs expected", HEAD, QUIET).unwrap();
    k.cause.checks = vec!["e2e / tabs".into()];
    k
}

fn run(ci_end: &str, record: &str) -> HashMap<String, AttributeValue> {
    let s = |v: &str| AttributeValue::S(v.into());
    let n = |v: &str| AttributeValue::N(v.into());
    let mut i = HashMap::from([
        ("team_id".to_string(), s("TEAM#fernway")),
        ("run_id".to_string(), s("R1")),
        ("status".to_string(), s("completed")),
        ("repo".to_string(), s("fernway/shop")),
        ("pr_number".to_string(), n("42")),
        ("installation_id".to_string(), n("7")),
        ("ci_end".to_string(), s(ci_end)),
        ("ci_cause".to_string(), s(&run_note(&reach(), "E2E", false))),
        ("watch_ci_head".to_string(), s(HEAD)),
    ]);
    if !record.is_empty() {
        i.insert(FIELD.to_string(), s(record));
    }
    i
}

fn standing(c: &Candidate, head: &str, failing: &[&str]) -> Standing {
    decide(
        "fernway/shop",
        &Facts {
            head: head.into(),
            failing: failing.iter().map(|f| f.to_string()).collect(),
            outside: c.outside.clone().map(|k| k.cause),
            ci_ended: c.marks.ci_head == head,
            auto_merge: true,
            ..Default::default()
        },
    )
}

#[test]
fn the_runs_record_gives_the_cause_for_its_commit_and_checks_only() {
    let c = candidate_of(&run(CI_END_OUTSIDE, &kept().to_json())).unwrap();
    let s = standing(&c, HEAD, &["e2e / tabs"]);
    assert_eq!(s.code, CODE);
    assert!(s.needs_person);
    assert!(s.text.contains("keep `panel` in the CDN cache key"));
    assert!(s.text.contains("the fernway-infra repository"));
    // Another check is red too, or a new commit: read as any other red.
    for (head, failing) in [
        (HEAD, vec!["e2e / tabs", "unit"]),
        ("c0ffee0000000000", vec!["e2e / tabs"]),
    ] {
        assert_eq!(standing(&c, head, &failing).code, "checks_failing");
    }
    // Green: nothing of it is left.
    assert_ne!(standing(&c, HEAD, &[]).code, CODE);
    // Retry takes the ending off, and the reading with it.
    let c = candidate_of(&run("", &kept().to_json())).unwrap();
    assert_eq!(standing(&c, HEAD, &["e2e / tabs"]).code, "checks_failing");
    // A run that ended before the record was kept still says its cause.
    let c = candidate_of(&run(CI_END_OUTSIDE, "")).unwrap();
    let cause = c.outside.unwrap().cause;
    assert_eq!((cause.head.as_str(), cause.check.as_str()), (HEAD, "E2E"));
}

#[test]
fn the_person_is_told_once_and_no_stall_is_raised() {
    let c = candidate_of(&run(CI_END_OUTSIDE, &kept().to_json())).unwrap();
    let s = standing(&c, HEAD, &["e2e / tabs"]);
    let said = note(&s, "pat-fernway").unwrap();
    assert!(
        said.starts_with("@pat-fernway, `E2E` waits on a change"),
        "{said}"
    );
    assert!(said.contains("Make that change there"), "{said}");
    assert!(!crate::passes::ownership::hands_back_without_reason(&said));
    // The stall detector names the person on the page, and alerts nobody.
    let who = person_wait(Some(&s)).unwrap();
    let st = stall(true, QUIET, "", "", Some(&who), NOW).unwrap();
    assert!(st.person.is_some() && !st.diagnosis.contains("alerted"));
    assert!(stall(
        true,
        QUIET,
        &st.seen_value(NOW),
        "",
        Some(&who),
        "2030-12-20T12:00:00Z"
    )
    .is_none());
    // Told by the cause, not by the commit: a new head with it is silent.
    let mut moved = kept();
    moved.cause.head = "c0ffee".into();
    assert_eq!(moved.cause.key(), kept().cause.key());
    let tend = fn_src(
        include_str!("../outside_wait.rs"),
        "\npub(crate) async fn tend(",
    );
    assert!(tend.contains("claim(state, c, TOLD_FIELD, &key)"));
}

/// Every standing through the stall detector and the time it counts as
/// blocked: a wait on a person never alerts, the rest stay CoderHelm's.
#[test]
fn every_standing_reaches_the_stall_detector_on_purpose() {
    let mut blocked: Vec<String> = Vec::new();
    for s in examples() {
        let open = pr_open("completed", Some(&s));
        assert_eq!(open, !matches!(s.code.as_str(), "merged" | "closed"));
        let who = person_wait(Some(&s));
        assert_eq!(who.is_some(), s.needs_person, "{}", s.code);
        if let Some(st) = stall(open, QUIET, "", "x", who.as_deref(), NOW) {
            assert_eq!(st.person.is_some(), s.needs_person, "{}", s.code);
        }
        assert_eq!(note(&s, "").is_some(), s.code == CODE && s.needs_person);
        if blocked_delta(&s.to_json(), "2030-11-20T11:45:00Z", NOW) > 0
            && !blocked.contains(&s.code)
        {
            blocked.push(s.code);
        }
    }
    blocked.sort();
    assert_eq!(
        blocked,
        [
            "auto_merge_off",
            "checks_failing",
            CODE,
            "conflict",
            "conflict_refused",
            "draft",
            "needs_person_approval",
            "plan_needs_access",
            "repo_requires_person_review",
            "review_changes_requested",
        ]
    );
}

/// The reading is kept where the run ends, before its ending is written.
#[test]
fn the_reading_is_kept_where_the_run_ends() {
    let finish = fn_src(include_str!("../resume.rs"), "\nasync fn finish_reach(");
    let keep = finish.find("outside_wait::keep(").unwrap();
    assert!(keep < finish.find("complete_run_with_status(").unwrap());
}

// ── Through the watch and the fix loop, on a stand-in GitHub ───────────

const TEAM: &str = "TEAM#fernway";
const RUN: &str = "01KTESTOUTSIDECAUSE0000000";
const MOVED: &str = "c0ffee0011112222333344445555666677778888";
const BASE: &str = "b1b2b3b4b5b6b7b8b9b0b1b2b3b4b5b6b7b8b9b0";
const FAILS: &str = "Error: 2 tabs expected, 1 shown";
const TESTS: &str = "name: E2E\non: pull_request\njobs:\n  tabs:\n    steps:\n      - uses: actions/checkout@v4\n      - run: npm run e2e\n";
const OUT: &str =
    "  out:\n    needs: tabs\n    environment: production\n    steps:\n      - run: make out\n";
const REPORT: &str = "name: Report\non:\n  workflow_run:\n    workflows: [E2E]\njobs:\n  report:\n    steps:\n      - run: node report.js\n";

/// GitHub as the watch finds it: pull request 42, red on its one check.
struct World {
    /// This stand-in's own: what is read of a repository is remembered by
    /// its name.
    repo: String,
    /// The check's workflow file; `None`: GitHub doesn't give it.
    flow: Option<String>,
    /// The default branch's other workflow files.
    others: Vec<(&'static str, String)>,
    /// What the pull request is, and what it becomes once the other
    /// workflows were read: right before a re-run.
    pull: Value,
    then: Option<Value>,
    log: String,
    /// GitHub has a production deployment of the check's run.
    deployed: bool,
    event: &'static str,
    /// The comment as it stands, and each text it was given.
    comments: Vec<String>,
    told: Vec<String>,
    asked: Vec<String>,
}

fn pull(head: &str, state: &str, merged: bool) -> Value {
    json!({"number": 42, "title": "Show the tabs", "state": state, "merged": merged, "draft": false,
           "mergeable_state": "unstable", "user": {"login": "coderhelm[bot]", "type": "Bot"},
           "body": "",
           "head": {"sha": head, "ref": "coderhelm/tabs"},
           "base": {"ref": "main", "sha": BASE}})
}

/// What a sent comment shows, without CoderHelm's own marker.
fn body_of(sent: &[u8]) -> String {
    let sent: Value = serde_json::from_slice(sent).unwrap_or(Value::Null);
    sent["body"].as_str().unwrap_or("").to_string()
}

fn answer(w: &mut World, method: &str, path: &str, sent: &[u8]) -> (u16, Value) {
    let p = path.split('?').next().unwrap_or(path);
    w.asked.push(format!("{method} {p}"));
    if p.ends_with("/access_tokens") {
        let at = (chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
        return (201, json!({"token": "t", "expires_at": at}));
    }
    let job = format!(
        "https://github.com/fernway/{}/actions/runs/7/job/70",
        w.repo
    );
    let file = |t: &str| {
        use base64::Engine;
        let b = base64::engine::general_purpose::STANDARD.encode(t);
        json!({"type": "file", "encoding": "base64", "content": b, "sha": "f1", "size": t.len()})
    };
    let rest: Vec<&str> = p
        .trim_start_matches('/')
        .splitn(4, '/')
        .nth(3)
        .unwrap_or("")
        .split('/')
        .collect();
    match (method, rest.as_slice()) {
        ("GET", [""]) => (200, json!({"default_branch": "main"})),
        ("GET", ["pulls", "42"]) => (200, w.pull.clone()),
        ("GET", ["pulls", "42", ..]) => (200, json!([])),
        ("GET", ["git", "ref", "heads", "main"]) => (200, json!({"object": {"sha": BASE}})),
        ("GET", ["commits", "main" | BASE, "check-runs"]) => {
            (200, json!({"total_count": 0, "check_runs": []}))
        }
        ("GET", ["commits", .., "check-runs"]) => (
            200,
            json!({"total_count": 1, "check_runs": [
                {"id": 70, "name": "tabs", "status": "completed", "conclusion": "failure",
                 "started_at": "2030-01-01T00:00:00Z", "completed_at": "2030-01-01T00:05:00Z",
                 "html_url": job,
                 "details_url": job,
                 "app": {"slug": "github-actions", "id": 15368}, "output": {}}]}),
        ),
        ("GET", ["actions", "runs"]) => (
            200,
            json!({"workflow_runs": [
                {"id": 7, "name": "E2E", "event": w.event, "path": ".github/workflows/e2e.yml",
                 "head_sha": HEAD, "head_branch": "coderhelm/tabs", "status": "completed",
                 "conclusion": "failure"}]}),
        ),
        ("GET", ["actions", "runs", "7", "jobs"]) => (
            200,
            json!({"total_count": 1, "jobs": [
                {"id": 70, "name": "tabs", "run_attempt": 1, "status": "completed",
                 "conclusion": "failure",
                 "steps": [{"name": "Run npm run e2e", "number": 2, "conclusion": "failure"}]}]}),
        ),
        ("GET", ["actions", "jobs", "70", "logs"]) => (200, json!(w.log)),
        ("POST", ["actions", "runs", _, "rerun-failed-jobs"]) => (201, json!({})),
        ("GET", ["contents", ".github", "workflows"]) => {
            if let Some(then) = w.then.take() {
                w.pull = then;
            }
            let names = w.others.iter().map(|(f, _)| *f);
            let all: Vec<Value> = names
                .map(|f| json!({"name": f, "type": "file", "path": format!(".github/workflows/{f}")}))
                .collect();
            (200, json!(all))
        }
        ("GET", ["contents", ".github", "workflows", "e2e.yml"]) => match &w.flow {
            Some(f) => (200, file(f)),
            None => (500, json!({"message": "Server Error"})),
        },
        ("GET", ["contents", ".github", "workflows", f]) => {
            match w.others.iter().find(|(n, _)| n == f) {
                Some((_, yaml)) => (200, file(yaml)),
                None => (404, json!({"message": "Not Found"})),
            }
        }
        ("GET", ["deployments"]) if w.deployed => (
            200,
            json!([{"id": 5, "environment": "production", "sha": HEAD}]),
        ),
        ("GET", ["deployments", "5", "statuses"]) => (
            200,
            json!([{"state": "success", "environment": "production",
                    "log_url": job}]),
        ),
        ("GET", ["deployments"]) => (200, json!([])),
        ("GET", ["issues", "42", "comments"]) => {
            let all: Vec<Value> = w
                .comments
                .iter()
                .enumerate()
                .map(|(i, b)| {
                    json!({"id": i + 1, "body": b, "created_at": "2030-01-01T00:00:00Z",
                           "updated_at": "2030-01-01T00:00:00Z",
                           "user": {"login": "coderhelm[bot]", "type": "Bot"}})
                })
                .collect();
            (200, json!(all))
        }
        ("POST", ["issues", "42", "comments"]) => {
            let text = body_of(sent);
            w.comments.push(text.clone());
            w.told.push(text);
            (201, json!({"id": w.comments.len()}))
        }
        ("PATCH", ["issues", "comments", id]) => {
            let (i, text) = (id.parse::<usize>().unwrap(), body_of(sent));
            w.comments[i - 1] = text.clone();
            w.told.push(text);
            (200, json!({"id": i}))
        }
        _ => (404, json!({"message": "Not Found"})),
    }
}

struct Shop {
    aws: crate::fake_aws::Fake,
    state: WorkerState,
    world: Arc<Mutex<World>>,
}

impl Shop {
    /// A finished run whose reading was kept five hours ago.
    async fn new(flow: &str) -> Shop {
        let aws = crate::fake_aws::start().await;
        static NAMED: AtomicUsize = AtomicUsize::new(0);
        let repo = format!("shop-{}", NAMED.fetch_add(1, Ordering::Relaxed));
        let world = Arc::new(Mutex::new(World {
            repo: repo.clone(),
            flow: Some(flow.into()),
            others: vec![("report.yml", REPORT.into())],
            pull: pull(HEAD, "open", false),
            then: None,
            log: format!("2030-01-01T00:04:00.0000000Z {FAILS}\n"),
            deployed: false,
            event: "pull_request",
            comments: vec![],
            told: vec![],
            asked: vec![],
        }));
        let there = world.clone();
        let http = replay_local::github(Arc::new(move |method, path, sent| {
            answer(&mut there.lock().unwrap(), method, path, sent)
        }))
        .await;
        let state =
            crate::fake_aws_state::state_with(&aws.url, http, &replay_local::self_signed().0);
        let reply = |_: &Value| replay_local::streamed("Nothing to change.");
        replay_local::serve_model("replay-outside", Arc::new(reply)).await;
        aws.store.put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!("SETTINGS#MODEL_PROVIDER")),
                ("api_key", json!("replay-outside")),
            ],
        );
        let now = chrono::Utc::now();
        let read = (now - chrono::Duration::hours(5)).to_rfc3339();
        let k = Kept::of(&reach(), "E2E", FAILS, HEAD, &read).unwrap();
        aws.store.put(
            "runs",
            &[
                ("team_id", json!(TEAM)),
                ("run_id", json!(RUN)),
                ("status", json!("completed")),
                ("ticket_id", json!("SHOP-7")),
                ("title", json!("Show the tabs")),
                ("repo", json!(format!("fernway/{repo}"))),
                ("branch", json!("coderhelm/tabs")),
                ("base_branch", json!("main")),
                ("pr_number", json!(42)),
                (
                    "pr_url",
                    json!(format!("https://github.com/fernway/{repo}/pull/42")),
                ),
                ("installation_id", json!(7)),
                ("ci_end", json!(CI_END_OUTSIDE)),
                ("ci_cause", json!(run_note(&reach(), "E2E", false))),
                ("watch_ci_head", json!(HEAD)),
                (FIELD, json!(k.to_json())),
                ("created_at", json!(read)),
                ("updated_at", json!(now.to_rfc3339())),
            ],
        );
        Shop { aws, state, world }
    }

    fn w(&self) -> std::sync::MutexGuard<'_, World> {
        self.world.lock().unwrap()
    }

    fn row(&self) -> Value {
        let rows = self.aws.store.rows("runs");
        let row = rows.into_iter().find(|r| r["run_id"] == json!(RUN));
        row.expect("the run")
    }

    fn kept(&self) -> Kept {
        Kept::from_json(self.row()[FIELD].as_str().unwrap()).unwrap()
    }

    fn standing(&self) -> Standing {
        let s = self.row()[common::merge_standing::FIELD].clone();
        Standing::from_json(s.as_str().unwrap_or("")).expect("a standing")
    }

    /// The run as a sweep reads it.
    async fn read(&self) -> Candidate {
        let s = |v: &str| AttributeValue::S(v.into());
        let got = self
            .state
            .dynamo
            .get_item()
            .table_name("runs")
            .key("team_id", s(TEAM))
            .key("run_id", s(RUN))
            .send()
            .await
            .unwrap();
        candidate_of(&got.item.unwrap()).unwrap()
    }

    async fn look_at(&self, c: &Candidate) {
        let github = pr_watch::client(&self.state, 7).unwrap();
        Box::pin(pr_watch::look(&self.state, &github, c)).await;
    }

    async fn look(&self) {
        let c = self.read().await;
        self.look_at(&c).await;
    }

    fn asked(&self, end: &str) -> usize {
        self.w().asked.iter().filter(|a| a.ends_with(end)).count()
    }

    fn reruns(&self) -> usize {
        self.asked("rerun-failed-jobs")
    }

    /// Each text the person was told, as GitHub shows it.
    fn told(&self) -> Vec<String> {
        let shown = |t: &String| t.split("<!--").next().unwrap_or("").to_string();
        self.w().told.iter().map(shown).collect()
    }

    /// Three looks start nothing, and the person is told it is theirs.
    async fn is_held_back(&self, why: &str) {
        for _ in 0..3 {
            self.look().await;
        }
        assert_eq!(self.reruns(), 0, "{why}");
        let s = self.standing();
        assert_eq!(s.code, CODE, "{why}");
        assert!(s.needs_person);
        assert!(!s.outside.as_ref().unwrap().starts_again, "{why}");
        assert!(s.next.contains(why), "{}", s.next);
        let todo = "Make that change there, then run the check again on GitHub.";
        assert!(s.next.contains(todo), "{}", s.next);
        let told = self.told();
        assert_eq!(told.len(), 1, "told once: {told:#?}");
        // The whole of it, not cut.
        assert!(told[0].contains(todo) && told[0].contains(why), "{told:#?}");
        assert_eq!(self.kept().reruns, 0, "no turn is spent");
        // Once for good: taken off the pull request, it is not said again.
        self.w().comments.clear();
        self.look().await;
        assert_eq!(self.told().len(), 1, "{why}");
    }

    /// The checks' event, as the fix loop gets it.
    async fn ci_failed(&self) {
        let msg = FeedbackMessage {
            team_id: TEAM.into(),
            run_id: RUN.into(),
            installation_id: 7,
            repo_owner: "fernway".into(),
            repo_name: self.w().repo.clone(),
            pr_number: 42,
            ..Default::default()
        };
        // What comes of a round that did begin is not this test's.
        let ended = Box::pin(feedback::run(&self.state, msg)).await;
        let read = self.asked("actions/jobs/70/logs");
        assert_eq!(read, 1, "{ended:?}: {:#?}", self.w().asked);
    }
}

#[test]
fn an_ordinary_test_workflow_is_started_once() {
    deep(|| async {
        let p = Shop::new(TESTS).await;
        // The first look reads which checks it is about, and where they go.
        p.look().await;
        assert_eq!(p.kept().runs, [7]);
        assert_eq!(p.reruns(), 0);
        let s = p.standing();
        assert_eq!(s.code, CODE);
        assert!(s.outside.as_ref().unwrap().starts_again, "{}", s.next);
        assert!(s.next.contains("runs the check again by itself"));
        // Two looks that read the same record: one starts it.
        let c = p.read().await;
        p.look_at(&c).await;
        p.look_at(&c).await;
        assert_eq!(p.reruns(), 1);
        p.look().await;
        assert_eq!((p.reruns(), p.kept().reruns), (1, 1));
        let told = p.told();
        assert_eq!(told.len(), 1, "{told:#?}");
        assert!(told[0].contains("goes on when it passes."), "{told:#?}");
    });
}

#[test]
fn a_check_that_could_reach_production_is_never_started() {
    deep(|| async {
        let p = Shop::new(&format!("{TESTS}{OUT}")).await;
        p.is_held_back("could deploy to production (`out`)").await;
        // The failed job's own place.
        let own = TESTS.replace("  tabs:\n", "  tabs:\n    environment: production\n");
        let p = Shop::new(&own).await;
        p.is_held_back("could deploy to production (`tabs`)").await;
        // One that waits on it and doesn't say where it goes.
        let quiet = OUT
            .replace("out:", "promote:")
            .replace("    environment: production\n", "");
        let p = Shop::new(&format!("{TESTS}{quiet}")).await;
        p.is_held_back("promote doesn't say where it deploys").await;
        // GitHub's record knows a production the file doesn't name.
        let p = Shop::new(TESTS).await;
        p.w().deployed = true;
        p.is_held_back("could deploy to production (`E2E`)").await;
    });
}

#[test]
fn production_chained_after_the_check_holds_it_back() {
    deep(|| async {
        let p = Shop::new(TESTS).await;
        let after = REPORT.replace("  report:\n", "  live-site:\n    environment: production\n");
        p.w().others = vec![("after.yml", after)];
        p.is_held_back("could deploy to production (`live-site`)")
            .await;
    });
}

#[test]
fn a_workflow_file_that_cant_be_read_holds_the_check_back() {
    deep(|| async {
        let p = Shop::new(TESTS).await;
        p.w().flow = None;
        p.is_held_back("workflow file can't be read").await;
        let p = Shop::new("jobs: [").await;
        p.is_held_back("its workflow file doesn't say").await;
        let p = Shop::new(TESTS).await;
        p.w().others = vec![("after.yml", "on: [push\n".into())];
        p.is_held_back("after.yml can't be read").await;
        // An event that runs another branch's file.
        let p = Shop::new(TESTS).await;
        p.w().event = "pull_request_target";
        p.is_held_back("another branch's workflow file").await;
    });
}

/// A change to the workflows after the answer was shown is read before the
/// call, and the person is told that the check is theirs now.
#[test]
fn where_it_goes_is_read_again_right_before_the_call() {
    deep(|| async {
        let p = Shop::new(TESTS).await;
        p.look().await;
        assert!(p.standing().outside.unwrap().starts_again);
        let after = REPORT.replace("  report:\n", "  live-site:\n    environment: production\n");
        p.w().others = vec![("after.yml", after)];
        p.look().await;
        p.look().await;
        assert_eq!((p.reruns(), p.kept().reruns), (0, 0));
        assert!(!p.standing().outside.unwrap().starts_again);
        let told = p.told();
        assert_eq!(told.len(), 2, "{told:#?}");
        assert!(told[1].contains("could deploy to production"), "{told:#?}");
    });
}

#[test]
fn nothing_starts_once_the_head_moved_or_the_pull_request_is_over() {
    deep(|| async {
        for then in [
            pull(MOVED, "open", false),
            pull(HEAD, "closed", true),
            pull(HEAD, "closed", false),
        ] {
            let p = Shop::new(TESTS).await;
            p.look().await;
            p.w().then = Some(then.clone());
            p.look().await;
            assert_eq!(p.reruns(), 0, "{then}");
            assert!(p.w().then.is_none(), "it got as far as the call");
            assert_eq!(p.kept().reruns, 0, "the turn is given back");
            p.look().await;
            assert_eq!(p.reruns(), 0, "{then}");
        }
    });
}

#[test]
fn the_same_failure_spends_no_fix_round_and_another_ends_the_reading() {
    deep(|| async {
        let p = Shop::new(TESTS).await;
        p.look().await;
        p.ci_failed().await;
        let row = p.row();
        assert!(row["auto_fix_pushes"].is_null(), "{row:#}");
        assert!(!p.kept().over);
        p.look().await;
        assert_eq!(p.standing().code, CODE);

        let p = Shop::new(TESTS).await;
        p.look().await;
        p.w().log = "2030-01-01T02:04:00.0000000Z Error: cannot find module cart\n".into();
        p.ci_failed().await;
        let row = p.row();
        assert_eq!(row["auto_fix_pushes"], json!(1), "{row:#}");
        assert!(p.kept().over);
        p.look().await;
        assert_ne!(p.standing().code, CODE);
    });
}
