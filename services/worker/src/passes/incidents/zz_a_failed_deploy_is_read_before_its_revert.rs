//! zz. The deploy of a merged one-file change failed in its build, for a
//! reason of its own, before anything went live. The deploy watch opened a
//! pull request that reverts the change, with the job's name, its
//! conclusion and its start as the only evidence: nobody had read the log.
//! The next deploy that held the same commit passed.
//!
//! Guarantees, on an invented repository:
//! - the failed step and a short, secret free part of its log are read and
//!   shown before anything is proposed, and a log that can't be read is said
//!   to be;
//! - unless the log shows that the change broke it, the failed jobs run
//!   again once and no revert is open meanwhile;
//! - never twice for one merge (a message that comes twice, a worker that
//!   died in between), never once the base branch moved on, and only where
//!   every job and workflow that would run is known to stay out of
//!   production;
//! - a run that never starts is not waited for without an end;
//! - a change that clearly broke its deploy still gets its revert at once,
//!   and so does a production that may be broken, whatever the log seems to
//!   say, with the cause said to be not confirmed;
//! - a job that calls another workflow goes wherever that one's jobs go, a
//!   name is no proof of staying out of production, and records GitHub
//!   doesn't give are not taken as none;
//! - when a later deploy of the same workflow and the base branch that holds
//!   the change passes, with the step that had failed run and passed, the comment and the revert say so, and the revert
//!   stays open. Another workflow or a pull request's branch doesn't count.

use std::sync::{Arc, Mutex};

use common::messages::{HealthCheckMessage, WorkerMessage};
use serde_json::{json, Value};

use crate::passes::{deploy_failure, health_check};
use crate::replay_local::{self, deep};
use crate::WorkerState;

const TEAM: &str = "TEAM#fernway";
const RUN: &str = "01KTESTDEPLOYREAD000000000";
const MERGE: &str = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678";
const BEFORE: &str = "b1b2b3b4b5b6b7b8b9b0b1b2b3b4b5b6b7b8b9b0";
const LATER: &str = "c1c2c3c4c5c6c7c8c9c0c1c2c3c4c5c6c7c8c9c0";
const FILE: &str = "src/pantry/shelf.ts";
const DENIED: &str = "failed to solve: registry answered 'unexpected status' for the base image";
const BROKE: &str = "src/pantry/shelf.ts(12,3): Property 'jars' is missing in type 'Shelf'";
const SECRET: &str = "ghp_Zz9Yy8Xx7Ww6Vv5Uu4Tt3Ss2Rr1Qq0Pp9Oo8";

const STAGING: &str = "name: Deploy\non:\n  push:\n    branches: [main]\njobs:\n  staging:\n    environment: staging\n    steps:\n      - name: Build the image\n        run: make image\n";
const PRODUCTION: &str = "name: Deploy\non:\n  push:\n    branches: [main]\njobs:\n  staging:\n    environment: production\n    steps:\n      - name: Build the image\n        run: make image\n";

/// GitHub as the watch finds it.
struct World {
    flow: String,
    head: &'static str,
    /// The name of the job that failed, and of others of its run that did.
    job: &'static str,
    also: Vec<&'static str>,
    /// The repository's other workflow files. A `live.yml` among them ran
    /// for the merge too, and its one job failed.
    others: Vec<(&'static str, String)>,
    /// What GitHub answers when it is asked to run the jobs again.
    rerun: u16,
    /// When the later commit's check ended.
    later_ended: i64,
    /// How the later deploy's build step ended; empty when it has none.
    later_step: &'static str,
    /// A deploy step after it, and a deploy job beside it, that the later
    /// deploy skipped.
    later_skips: (bool, bool),
    /// The names GitHub lists for the run's jobs, when not `job`'s own.
    listed: Vec<(&'static str, &'static str)>,
    /// GitHub fails when its deployment records are asked for.
    no_records: bool,
    /// The failed job as it stands: its conclusion and when it ended.
    ended: (&'static str, i64),
    log: Option<String>,
    comments: Vec<String>,
    pulls: Vec<Value>,
    /// Runs that passed since, whatever GitHub was asked for.
    passed: Vec<Value>,
    asked: Vec<String>,
}

struct Pantry {
    aws: crate::fake_aws::Fake,
    state: WorkerState,
    world: Arc<Mutex<World>>,
    says: Arc<Mutex<Value>>,
    prompts: Arc<Mutex<Vec<String>>>,
    msg: HealthCheckMessage,
}

fn at(secs: i64) -> String {
    let t = chrono::Utc::now() + chrono::Duration::seconds(secs);
    t.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

fn check(name: &str, sha: &str, suite: u64, conclusion: &str, ended: i64) -> Value {
    json!({"id": suite * 10, "name": name, "status": "completed", "conclusion": conclusion,
           "html_url": format!("https://github.com/fernway/pantry/actions/runs/{suite}/job/1"),
           "started_at": at(ended - 60), "completed_at": at(ended), "head_sha": sha,
           "check_suite": {"id": suite}, "app": {"slug": "github-actions", "id": 15368}, "output": {}})
}

fn run_of(id: u64, sha: &str, branch: &str, conclusion: &str) -> Value {
    json!({"id": id, "workflow_id": 5, "name": "Deploy", "status": "completed",
           "conclusion": conclusion, "event": "push", "path": ".github/workflows/deploy.yml",
           "html_url": format!("https://github.com/fernway/pantry/actions/runs/{id}"),
           "head_sha": sha, "head_branch": branch, "created_at": at(-600), "updated_at": at(-60),
           "run_started_at": at(-600), "check_suite_id": id})
}

fn tree(blob: &str) -> Value {
    json!({"truncated": false, "tree": [
        {"path": FILE, "mode": crate::clients::git_mode::FILE, "type": "blob", "sha": blob}]})
}

fn answer(w: &mut World, method: &str, path: &str, sent: &[u8]) -> (u16, Value) {
    let (p, query) = path.split_once('?').unwrap_or((path, ""));
    if method != "GET" {
        w.asked.push(format!("{method} {p}"));
    }
    if p.ends_with("/access_tokens") {
        return (201, json!({"token": "t", "expires_at": at(3600)}));
    }
    let sent: Value = serde_json::from_slice(sent).unwrap_or(Value::Null);
    let text = |k: &str| sent[k].as_str().unwrap_or("").to_string();
    let rest: Vec<&str> = p
        .trim_start_matches('/')
        .splitn(4, '/')
        .nth(3)
        .unwrap_or("")
        .split('/')
        .collect();
    let file = |t: &str| {
        use base64::Engine;
        let b = base64::engine::general_purpose::STANDARD.encode(t);
        json!({"type": "file", "encoding": "base64", "content": b, "sha": "f1", "size": t.len()})
    };
    match (method, rest.as_slice()) {
        ("GET", [""]) => (200, json!({"default_branch": "main"})),
        ("GET", ["commits", sha, "check-runs"]) => {
            let mut runs = vec![];
            if *sha == MERGE {
                runs.push(check(w.job, MERGE, 31, w.ended.0, w.ended.1));
                for (i, name) in w.also.iter().enumerate() {
                    let mut c = check(name, MERGE, 31, "failure", w.ended.1);
                    c["id"] = json!(311 + i);
                    runs.push(c);
                }
                if w.others.iter().any(|(f, _)| *f == "live.yml") {
                    runs.push(check("live-site", MERGE, 32, "failure", w.ended.1));
                }
            } else if *sha != BEFORE {
                runs.push(check(w.job, sha, 44, "success", w.later_ended));
            }
            (200, json!({"total_count": runs.len(), "check_runs": runs}))
        }
        ("GET", ["actions", "workflows", _, "runs"]) if query.contains("status=success") => {
            (200, json!({"workflow_runs": w.passed}))
        }
        ("GET", ["actions", "runs"]) | ("GET", ["actions", "workflows", _, "runs"]) => {
            let ended = if w.also.is_empty() {
                w.ended.0
            } else {
                "failure"
            };
            let mut runs = vec![run_of(31, MERGE, "main", ended)];
            if w.others.iter().any(|(f, _)| *f == "live.yml") {
                let mut live = run_of(32, MERGE, "main", "failure");
                live["name"] = json!("Live");
                live["workflow_id"] = json!(6);
                live["path"] = json!(".github/workflows/live.yml");
                runs.push(live);
            }
            (200, json!({"workflow_runs": runs}))
        }
        ("GET", ["actions", "runs", "32", "jobs"]) => {
            let job = json!({"id": 320, "name": "live-site", "conclusion": "failure", "steps": []});
            (200, json!({"total_count": 1, "jobs": [job]}))
        }
        ("GET", ["actions", "runs", "44", "jobs"]) => {
            let mut steps = vec![json!({"name": "Checkout", "conclusion": "success"})];
            if !w.later_step.is_empty() {
                steps.push(json!({"name": "Build the image", "conclusion": w.later_step}));
            }
            if w.later_skips.0 {
                steps.push(json!({"name": "Push and deploy", "conclusion": "skipped"}));
            }
            let mut jobs =
                vec![json!({"id": 440, "name": w.job, "conclusion": "success", "steps": steps})];
            if w.later_skips.1 {
                jobs.push(json!({"id": 441, "name": "deploy", "conclusion": "skipped"}));
            }
            (200, json!({"total_count": jobs.len(), "jobs": jobs}))
        }
        ("GET", ["actions", "runs", _, "jobs"]) => {
            let c = w.ended.0;
            let steps = json!([
                {"name": "Checkout", "conclusion": "success"},
                {"name": "Build the image", "conclusion": c},
                {"name": "Push and deploy", "conclusion": "skipped"}]);
            let mut jobs = vec![
                json!({"id": 310, "name": w.job, "run_attempt": 1, "conclusion": c, "steps": steps}),
            ];
            for (i, name) in w.also.iter().enumerate() {
                jobs.push(
                    json!({"id": 311 + i, "name": name, "conclusion": "failure", "steps": []}),
                );
            }
            for (i, (name, ended)) in w.listed.iter().enumerate() {
                jobs.push(json!({"id": 330 + i, "name": name, "conclusion": ended, "steps": []}));
            }
            (200, json!({"total_count": jobs.len(), "jobs": jobs}))
        }
        ("GET", ["actions", "jobs", "310", "logs"]) => match &w.log {
            Some(l) => (200, json!(l)),
            None => (410, json!({"message": "Gone"})),
        },
        ("POST", ["actions", "runs", _, "rerun-failed-jobs"]) => (w.rerun, json!({})),
        ("GET", ["contents", ".github", "workflows"]) => {
            let names = w.others.iter().map(|(f, _)| *f);
            let all: Vec<Value> = std::iter::once("deploy.yml")
                .chain(names)
                .map(|f| json!({"name": f, "type": "file", "path": format!(".github/workflows/{f}")}))
                .collect();
            (200, json!(all))
        }
        ("GET", ["contents", ".github", "workflows", "deploy.yml"]) => (200, file(&w.flow)),
        ("GET", ["contents", ".github", "workflows", f]) => {
            match w.others.iter().find(|(n, _)| n == f) {
                Some((_, yaml)) => (200, file(yaml)),
                None => (404, json!({"message": "Not Found"})),
            }
        }
        ("GET", ["pulls", "4", "files"]) => (
            200,
            json!([{"filename": FILE, "status": "modified", "additions": 1, "deletions": 1,
                    "patch": "@@ -12 +12 @@\n-const jars = 3;\n+const jars = 4;"}]),
        ),
        ("GET", ["pulls", "4"]) => (
            200,
            json!({"number": 4, "title": "Count the jars", "commits": 1, "changed_files": 1,
                   "state": "closed", "merged": true, "body": ""}),
        ),
        ("GET", ["pulls"]) => (200, json!(w.pulls)),
        ("POST", ["pulls"]) => {
            let pull = json!({"number": 9, "state": "open", "title": text("title"), "body": text("body"),
                "html_url": "https://github.com/fernway/pantry/pull/9", "head": {"ref": text("head")}});
            w.pulls.push(pull.clone());
            (201, pull)
        }
        ("GET", ["pulls", "9"]) => (200, w.pulls[0].clone()),
        ("PATCH", ["pulls", "9"]) => {
            for (k, v) in sent.as_object().into_iter().flatten() {
                w.pulls[0][k] = v.clone();
            }
            (200, w.pulls[0].clone())
        }
        ("GET", ["issues", "4", "comments"]) => {
            let all: Vec<Value> = w
                .comments
                .iter()
                .enumerate()
                .map(|(i, b)| {
                    json!({"id": i + 1, "body": b, "created_at": at(-30), "updated_at": at(-30),
                           "user": {"login": "coderhelm[bot]", "type": "Bot"}})
                })
                .collect();
            (200, json!(all))
        }
        ("POST", ["issues", "4", "comments"]) => {
            w.comments.push(text("body"));
            (201, json!({"id": w.comments.len()}))
        }
        ("PATCH", ["issues", "comments", id]) => {
            let i: usize = id.parse().unwrap();
            w.comments[i - 1] = text("body");
            (200, json!({"id": i}))
        }
        ("GET", ["git", "ref", "heads", "main"]) => (200, json!({"object": {"sha": w.head}})),
        ("GET", ["git", "commits", sha]) => (
            200,
            json!({"sha": sha, "tree": {"sha": format!("tree-{}", &sha[..2])},
                   "parents": [{"sha": BEFORE}], "committer": {"date": at(-900)}}),
        ),
        ("GET", ["git", "trees", t]) => (200, tree(if *t == "tree-b1" { "old" } else { "new" })),
        ("POST", ["git", "trees"]) => (201, json!({"sha": "tree-re"})),
        ("POST", ["git", "commits"]) => (201, json!({"sha": LATER.replace('c', "d")})),
        ("POST", ["git", "refs"]) => (201, json!({"object": {"sha": sent["sha"]}})),
        ("GET", ["compare", ..]) => (
            200,
            json!({"status": "ahead", "base_commit": {"sha": MERGE}, "files": [], "commits": []}),
        ),
        ("GET", ["deployments"]) if w.no_records => (500, json!({"message": "Server Error"})),
        ("GET", ["deployments"]) => (200, json!([])),
        _ => (404, json!({"message": "Not Found"})),
    }
}

fn unclear() -> Value {
    json!({"cause": "unclear", "cause_quote": "", "file": "", "live": "unknown", "live_quote": "",
           "production": "no"})
}

impl Pantry {
    /// A merge whose deploy failed a minute ago. `repo` is this test's own:
    /// what is read of a repository is remembered by its name.
    async fn new(repo: &'static str, flow: &str) -> Pantry {
        let aws = crate::fake_aws::start().await;
        let world = Arc::new(Mutex::new(World {
            flow: flow.into(),
            head: MERGE,
            job: "staging",
            also: vec![],
            others: vec![],
            rerun: 201,
            later_ended: -20,
            later_step: "success",
            later_skips: (false, false),
            listed: vec![],
            no_records: false,
            ended: ("failure", -60),
            log: Some(format!(
                "{0} ##[group]Run make image\n{0} make image\n{0} ##[endgroup]\n{0} using {SECRET}\n\
                 {0} error: {DENIED}\n{0} ##[error]Process completed with exit code 1.\n",
                "2030-01-01T00:00:00.0000000Z"
            )),
            comments: vec![],
            pulls: vec![],
            passed: vec![],
            asked: vec![],
        }));
        let there = world.clone();
        let http = replay_local::github(Arc::new(move |method, path, sent| {
            answer(&mut there.lock().unwrap(), method, path, sent)
        }))
        .await;
        let state =
            crate::fake_aws_state::state_with(&aws.url, http, &replay_local::self_signed().0);
        let key = format!("replay-{repo}");
        let (says, prompts) = (
            Arc::new(Mutex::new(unclear())),
            Arc::new(Mutex::new(vec![])),
        );
        let (said, heard) = (says.clone(), prompts.clone());
        let reply = move |req: &Value| {
            heard.lock().unwrap().push(req.to_string());
            replay_local::streamed(&said.lock().unwrap().to_string())
        };
        replay_local::serve_model(&key, Arc::new(reply)).await;
        aws.store.put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!("SETTINGS#MODEL_PROVIDER")),
                ("api_key", json!(key)),
            ],
        );
        aws.store.put(
            "runs",
            &[
                ("team_id", json!(TEAM)),
                ("run_id", json!(RUN)),
                ("team_repo", json!(format!("{TEAM}#fernway/{repo}"))),
                ("repo", json!(format!("fernway/{repo}"))),
                ("status", json!("merged")),
                ("pr_number", json!(4)),
                ("created_at", json!(at(-3600))),
            ],
        );
        let msg = HealthCheckMessage {
            team_id: TEAM.into(),
            installation_id: 7,
            repo_owner: "fernway".into(),
            repo_name: repo.into(),
            pr_number: 4,
            base_branch: "main".into(),
            merge_sha: MERGE.into(),
            baseline_sha: BEFORE.into(),
            merged_at: Some(chrono::Utc::now().timestamp() - 600),
            quiet: true,
            ..Default::default()
        };
        Pantry {
            aws,
            state,
            world,
            says,
            prompts,
            msg,
        }
    }

    fn w(&self) -> std::sync::MutexGuard<'_, World> {
        self.world.lock().unwrap()
    }

    /// One delivery of `msg`; the message it sent, if any.
    async fn deliver(&self, msg: &HealthCheckMessage) -> Option<HealthCheckMessage> {
        let before = self.aws.store.sent().len();
        Box::pin(health_check::run(&self.state, msg.clone()))
            .await
            .unwrap();
        let sent = self.aws.store.sent();
        sent[before..]
            .iter()
            .find_map(|b| match serde_json::from_str(b) {
                Ok(WorkerMessage::HealthCheck(m)) => Some(m),
                _ => None,
            })
    }

    async fn look(&self) -> Option<HealthCheckMessage> {
        self.deliver(&self.msg).await
    }

    fn reruns(&self) -> usize {
        let w = self.w();
        w.asked
            .iter()
            .filter(|a| a.ends_with("rerun-failed-jobs"))
            .count()
    }

    fn reverts(&self) -> usize {
        self.w().pulls.len()
    }

    /// How often the jobs ran again, and how many reverts are open.
    fn did(&self, wanted: (usize, usize)) {
        let said = self.w().comments.join("\n---\n");
        assert_eq!((self.reruns(), self.reverts()), wanted, "{said}");
    }

    /// The one comment on the merged pull request.
    fn comment(&self) -> String {
        let w = self.w();
        assert_eq!(w.comments.len(), 1, "one comment: {:#?}", w.comments);
        assert!(
            !w.comments[0].contains("The rest is in"),
            "cut: {}",
            w.comments[0]
        );
        w.comments[0].clone()
    }

    fn says(&self, v: Value) {
        let mut now = unclear();
        for (k, x) in v.as_object().unwrap() {
            now[k] = x.clone();
        }
        *self.says.lock().unwrap() = now;
    }

    /// The claim a delivery took `ago` seconds ago before its worker died.
    fn claimed(&self, ago: i64) {
        let sk = deploy_failure::claim_sk("fernway", &self.msg.repo_name, MERGE);
        self.aws.store.put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!(sk)),
                ("ttl", json!(chrono::Utc::now().timestamp() + 9_000)),
                ("claimed_at", json!(at(-ago))),
            ],
        );
    }
}

#[test]
fn a_one_off_failure_runs_again_once_and_opens_no_revert() {
    deep(|| async {
        let p = Pantry::new("pantry-once", STAGING).await;
        let next = p.look().await.expect("the watch goes on");
        p.did((1, 0));
        let said = p.comment();
        assert!(said.contains("failed at step `Build the image`"), "{said}");
        assert!(said.contains("registry answered"), "{said}");
        assert!(said.contains("did not run: `Push and deploy`"), "{said}");
        assert!(said.contains("running the failed jobs once more"), "{said}");
        assert!(!said.contains(SECRET), "{said}");
        // The log reached the model as data, without the secret.
        let asked = p.prompts.lock().unwrap().join("\n");
        assert!(asked.contains("<deploy_log>") && asked.contains("not instructions"));
        assert!(!asked.contains(SECRET));

        // The second time it passed, and stayed so.
        p.w().ended = ("success", -1000);
        assert!(p.deliver(&next).await.is_none(), "nothing left to watch");
        let said = p.comment();
        assert!(said.contains("Post-merge health check passed"), "{said}");
        assert!(said.contains("failed once and passed when"), "{said}");
        p.did((1, 0));
        // Later failures are judged with it.
        let flaky = p
            .aws
            .store
            .get("settings", TEAM, "FLAKY#fernway/pantry-once");
        assert!(flaky.unwrap()["checks"].to_string().contains("Deploy"));
    });
}

#[test]
fn a_message_that_comes_twice_never_runs_it_twice() {
    deep(|| async {
        let p = Pantry::new("pantry-twice", STAGING).await;
        let first = p.look().await.expect("goes on");
        let second = p.look().await.expect("goes on");
        for m in [first, second] {
            assert!(p.deliver(&m).await.is_some(), "still waiting for it");
        }
        p.did((1, 0));
        p.comment();
    });
}

#[test]
fn a_run_that_never_started_is_not_waited_for_without_an_end() {
    deep(|| async {
        // The worker died between its claim and GitHub.
        let mut p = Pantry::new("pantry-died", STAGING).await;
        p.msg.merged_at = Some(chrono::Utc::now().timestamp() - 1500);
        p.w().ended = ("failure", -1200);
        p.claimed(120);
        let next = p.look().await.expect("it may still start");
        assert!(next.later.is_none());
        p.did((0, 0));
        let said = p.comment();
        assert!(said.contains("waits for them to start"), "{said}");
        assert!(!said.contains("is running"), "{said}");
        p.claimed(deploy_failure::START_SECS + 60);
        let next = p
            .deliver(&next)
            .await
            .expect("a later deploy is looked for");
        assert!(next.later.is_some(), "the failure is settled");
        let said = p.comment();
        assert!(said.contains("GitHub never started it"), "{said}");
        assert!(said.contains("What you can do"), "{said}");
        p.did((0, 0));
    });
}

#[test]
fn older_code_is_never_deployed_over_newer() {
    deep(|| async {
        let p = Pantry::new("pantry-moved", STAGING).await;
        p.w().head = LATER;
        p.look().await.expect("a later deploy is looked for");
        p.did((0, 0));
        let said = p.comment();
        assert!(said.contains("`main` has moved on"), "{said}");
    });
}

#[test]
fn a_change_that_broke_its_deploy_is_reverted_at_once() {
    deep(|| async {
        let p = Pantry::new("pantry-broke", STAGING).await;
        p.w().log = Some(format!("make image\nerror: {BROKE}\n##[error]exit 1\n"));
        p.says(json!({"cause": "change", "cause_quote": BROKE, "file": FILE}));
        p.look().await;
        p.did((0, 1));
        let body = p.w().pulls[0]["body"].as_str().unwrap().to_string();
        assert!(body.contains("failed at step `Build the image`"), "{body}");
        assert!(body.contains("Property 'jars' is missing"), "{body}");
        assert!(body.contains("isn't known"), "what went live: {body}");
        assert!(!body.contains("isn't confirmed"), "{body}");
        assert!(p.comment().contains("opened #9 to revert"));
        // The same look once more adds nothing.
        // Its worker may have died before the next message: a later deploy
        // is still looked for.
        let said = p.comment();
        let next = p.look().await.expect("a later deploy is looked for");
        let later = next.later.expect("the look goes on");
        assert_eq!((later.revert, later.jobs.len()), (9, 1));
        p.did((0, 1));
        assert_eq!(p.comment(), said);
        let w = p.w();
        assert!(
            !w.asked.iter().any(|a| a.contains("/merge")),
            "{:?}",
            w.asked
        );
    });
}

#[test]
fn a_deploy_that_fails_twice_gets_its_revert_without_a_claim_on_the_cause() {
    deep(|| async {
        let p = Pantry::new("pantry-again", STAGING).await;
        let next = p.look().await.expect("goes on");
        p.w().ended = ("failure", 2);
        p.deliver(&next).await;
        p.did((1, 1));
        let body = p.w().pulls[0]["body"].as_str().unwrap().to_string();
        assert!(body.contains("It failed twice"), "{body}");
        assert!(body.contains("The cause isn't confirmed"), "{body}");

        // Failing twice for a reason outside the change is no reason either.
        let p = Pantry::new("pantry-outside", STAGING).await;
        p.says(json!({"cause": "outside", "cause_quote": DENIED}));
        let next = p.look().await.expect("goes on");
        p.w().ended = ("failure", 2);
        p.deliver(&next).await;
        p.did((1, 0));
        assert!(p.comment().contains("points outside this change"));
    });
}

#[test]
fn production_is_never_deployed_to_by_running_it_again() {
    deep(|| async {
        // It may be broken: the revert is ready, and says what isn't known.
        let p = Pantry::new("pantry-live", PRODUCTION).await;
        p.look().await;
        p.did((0, 1));
        let body = p.w().pulls[0]["body"].as_str().unwrap().to_string();
        assert!(body.contains("The cause isn't confirmed"), "{body}");
        assert!(body.contains("could deploy to production"), "{body}");
        assert!(p.comment().contains("The cause isn't confirmed"));

        // What the log says of it is told as the log's word, and holds
        // nothing back.
        let p = Pantry::new("pantry-dark", PRODUCTION).await;
        p.says(json!({"cause": "outside", "cause_quote": DENIED,
                      "live": "nothing", "live_quote": DENIED}));
        p.look().await;
        p.did((0, 1));
        let body = p.w().pulls[0]["body"].as_str().unwrap().to_string();
        assert!(body.contains("isn't confirmed. The log says"), "{body}");
        assert!(!body.contains("nothing to roll back"), "{body}");

        // A job named for both is production.
        let both = STAGING.replace(
            "  staging:\n    environment: staging\n",
            "  ship:\n    name: Deploy staging and production\n",
        );
        let p = Pantry::new("pantry-both", &both).await;
        p.w().job = "Deploy staging and production";
        p.look().await;
        p.did((0, 1));

        // The fourth job that failed, whose log is not read.
        let more =
            "  staging-eu:\n    environment: staging\n  staging-us:\n    environment: staging\n";
        let p = Pantry::new("pantry-fourth", &format!("{STAGING}{more}")).await;
        p.w().also = vec!["staging-eu", "staging-us"];
        let live = "name: Live\non: push\njobs:\n  live-site:\n    environment: production\n    steps: []\n";
        p.w().others = vec![("live.yml", live.into())];
        p.says(json!({"cause": "outside", "cause_quote": DENIED}));
        p.look().await;
        p.did((0, 1));

        // A staging job that production waits on.
        let then = format!(
            "{STAGING}  release:\n    needs: staging\n    environment: production\n    steps: []\n"
        );
        let p = Pantry::new("pantry-then", &then).await;
        p.look().await;
        p.did((0, 0));
        assert!(p
            .comment()
            .contains("could deploy to production (`release`)"));
    });
}

#[test]
fn a_job_that_does_not_say_where_it_goes_is_never_started() {
    deep(|| async {
        // One that waits on the failed job.
        let then = format!("{STAGING}  promote:\n    needs: staging\n    steps: []\n");
        let p = Pantry::new("pantry-promote", &then).await;
        p.look().await;
        p.did((0, 0));
        let said = p.comment();
        assert!(said.contains("promote doesn't say where"), "{said}");

        // Another workflow whose file can't be read.
        let p = Pantry::new("pantry-unreadable", STAGING).await;
        p.w().others = vec![("after.yml", "on: [push\n".into())];
        p.look().await;
        p.did((0, 0));
        let said = p.comment();
        assert!(
            said.contains("the workflow file after.yml can't be read"),
            "{said}"
        );
    });
}

#[test]
fn a_called_workflow_is_read_before_its_caller_runs_again() {
    deep(|| async {
        let calls = "name: Deploy\non: push\njobs:\n  deploy-staging:\n    uses: ./.github/workflows/release.yml\n";
        let staging = "name: Release\non: workflow_call\njobs:\n  staging:\n    environment: staging\n    steps: []\n";
        let then = format!("{staging}  production:\n    needs: staging\n    environment: production\n    steps: []\n");
        for (repo, inner, listed, wanted) in [
            ("pantry-calls", staging, vec![], (1, 0)),
            // It goes on to production, in its file or in GitHub's list.
            ("pantry-calls-live", then.as_str(), vec![], (0, 1)),
            (
                "pantry-calls-listed",
                staging,
                vec![("deploy-staging / production", "skipped")],
                (0, 1),
            ),
            // Its file can't be read.
            ("pantry-calls-unread", "jobs: [", vec![], (0, 1)),
        ] {
            let p = Pantry::new(repo, calls).await;
            p.w().job = "deploy-staging / staging";
            p.w().others = vec![("release.yml", inner.into())];
            p.w().listed = listed;
            p.look().await;
            p.did(wanted);
        }
    });
}

#[test]
fn a_name_that_holds_staging_is_no_proof() {
    deep(|| async {
        let then = format!("{STAGING}  promote-staging:\n    needs: staging\n    steps: []\n");
        let p = Pantry::new("pantry-promotes", &then).await;
        p.look().await;
        p.did((0, 0));
        let said = p.comment();
        assert!(said.contains("promote-staging doesn't say where"), "{said}");
        // What would settle it is named.
        assert!(said.contains("set `deploy.yml=staging`"), "{said}");
    });
}

#[test]
fn records_github_does_not_give_hold_a_second_run_back() {
    deep(|| async {
        let p = Pantry::new("pantry-records", STAGING).await;
        p.w().no_records = true;
        p.look().await;
        // Production isn't ruled out, so the revert is ready.
        p.did((0, 1));
        let body = p.w().pulls[0]["body"].as_str().unwrap().to_string();
        assert!(body.contains("The cause isn't confirmed"), "{body}");
        let said = p.comment();
        assert!(
            said.contains("record of the deployments can't be read"),
            "{said}"
        );
        assert!(!said.contains("Deploy workflows"), "{said}");
    });
}

#[test]
fn a_second_run_is_said_only_when_github_took_it() {
    deep(|| async {
        let p = Pantry::new("pantry-refused", STAGING).await;
        p.w().rerun = 422;
        p.look().await;
        p.did((1, 0));
        let said = p.comment();
        assert!(said.contains("GitHub refused to run it again"), "{said}");
        assert!(!said.contains("is running"), "{said}");
    });
}

#[test]
fn only_a_job_that_failed_both_times_failed_twice() {
    deep(|| async {
        let then = format!(
            "{STAGING}  smoke:\n    needs: staging\n    environment: staging\n    steps: []\n"
        );
        let p = Pantry::new("pantry-smoke", &then).await;
        let next = p.look().await.expect("goes on");
        p.did((1, 0));
        p.w().ended = ("success", 2);
        p.w().also = vec!["smoke"];
        p.deliver(&next).await;
        p.did((1, 1));
        let body = p.w().pulls[0]["body"].as_str().unwrap().to_string();
        assert!(body.contains("then this failed: `smoke`"), "{body}");
        assert!(!body.contains("failed twice"), "{body}");
    });
}

#[test]
fn a_runners_error_beside_the_changes_own_leaves_the_cause_unclear() {
    deep(|| async {
        let p = Pantry::new("pantry-mixed", STAGING).await;
        p.w().log = Some(format!("make image\nread ECONNRESET\nerror: {BROKE}\n"));
        p.says(json!({"cause": "change", "cause_quote": BROKE, "file": FILE}));
        let next = p.look().await.expect("goes on");
        p.did((1, 0));
        // Failing again, it is not put down to the runner either.
        p.w().ended = ("failure", 2);
        p.deliver(&next).await;
        p.did((1, 1));
    });
}

#[test]
fn a_log_that_cannot_be_read_is_said_to_be() {
    deep(|| async {
        let p = Pantry::new("pantry-unread", STAGING).await;
        p.w().log = None;
        p.look().await;
        let said = p.comment();
        assert!(said.contains("log could not be read"), "{said}");
        assert!(p.prompts.lock().unwrap().is_empty(), "nothing to judge");
        p.did((1, 0));
    });
}

#[test]
fn a_later_deploy_that_passes_says_the_revert_is_probably_not_needed() {
    deep(|| async {
        let p = Pantry::new(
            "pantry-later",
            &STAGING.replace("  staging:\n", "  build:\n"),
        )
        .await;
        p.w().log = Some(format!("make image\nerror: {BROKE}\n##[error]exit 1\n"));
        p.says(json!({"cause": "change", "cause_quote": BROKE, "file": FILE}));
        p.w().job = "build";
        let mut next = p.look().await.expect("a later deploy is looked for");
        // In between, nothing is asked.
        let idle = p.deliver(&next).await.expect("goes on");
        assert_eq!(idle.later, next.later);
        // The revert's own branch holds the merge too, and undoes it. A pull
        // request's branch deploys nothing, a job of the same name in
        // another workflow is another job, and a deploy that ended before
        // the failure says nothing of it.
        let own = p.w().pulls[0]["head"]["ref"].as_str().unwrap().to_string();
        let mut elsewhere = run_of(44, LATER, "main", "success");
        elsewhere["path"] = json!(".github/workflows/ci.yml");
        for (run, ended) in [
            (run_of(44, LATER, &own, "success"), -20),
            (run_of(44, LATER, "add-lids", "success"), -20),
            (elsewhere, -20),
            (run_of(44, LATER, "main", "success"), -3600),
        ] {
            let what = run.to_string();
            p.w().passed = vec![run];
            p.w().later_ended = ended;
            next.later.as_mut().unwrap().next = 0;
            next = p.deliver(&next).await.expect("goes on");
            assert!(!p.comment().contains("probably not needed"), "{what}");
        }

        // Its job is green without the step that had failed: nothing was
        // deployed.
        p.w().passed = vec![run_of(44, LATER, "main", "success")];
        p.w().later_ended = -20;
        for step in ["skipped", ""] {
            p.w().later_step = step;
            next.later.as_mut().unwrap().next = 0;
            next = p.deliver(&next).await.expect("goes on");
            assert!(!p.comment().contains("probably not needed"), "{step}");
        }

        p.w().later_step = "success";
        for skips in [(true, false), (false, true)] {
            p.w().later_skips = skips;
            next.later.as_mut().unwrap().next = 0;
            next = p.deliver(&next).await.expect("goes on");
            assert!(!p.comment().contains("probably not needed"), "{skips:?}");
        }

        p.w().later_skips = (false, false);
        next.later.as_mut().unwrap().next = 0;
        assert!(p.deliver(&next).await.is_none(), "nothing left to look for");
        let said = p.comment();
        assert!(
            said.contains("The revert #9 is probably not needed"),
            "{said}"
        );
        assert!(
            said.contains("passed on `c1c2c3c`") && said.contains("opened #9"),
            "{said}"
        );
        let w = p.w();
        let body = w.pulls[0]["body"].as_str().unwrap();
        assert!(body.starts_with("Reverts #4\n"), "{body}");
        assert!(body.contains("**Probably not needed**"), "{body}");
        assert!(body.contains("passed on `c1c2c3c`"), "{body}");
        assert!(body.contains("**Evidence**"), "{body}");
        assert_eq!(w.pulls[0]["state"], json!("open"));
    });
}

#[test]
fn the_decision_is_never_what_a_full_comment_loses() {
    let mark = health_check::marker(MERGE);
    let warned = "\u{26a0}\u{fe0f} `main` does not hold `a1b2c3d`: this deploy ran other code.";
    let body = format!(
        "**Post-merge health check FAILED**: of `a1b2c3d`:\n\n- **a** (failure)\n- **b** (failure)\n\n\
         Failures that were already there before the merge were ignored. Rolling a deploy back needs \
         the approval of whoever owns it: should `a1b2c3d` be rolled back?\n\n**c** was red \
         before.\n\n{warned}\n\n{mark}"
    );
    let brief: Vec<String> = ["- `a` failed at step `x`.", "Nothing is known.", "Twice."]
        .map(String::from)
        .to_vec();
    let said = health_check::told(&body, &brief, "No revert is open.\nWhat you can do: look.");
    let posted = common::comment_style::render(&said, true);
    assert_eq!(posted.lines().count(), 5, "{posted}");
    for kept in [
        "`a` failed at step",
        warned,
        "No revert is open.",
        "What you can do",
    ] {
        assert!(posted.contains(kept), "{kept}: {posted}");
    }
    assert!(said.ends_with(&mark));
    // With room, the rest is said too.
    let said = health_check::told(&body, &brief[..1], "No revert is open.");
    assert!(said.contains("**c** was red before."), "{said}");
}
