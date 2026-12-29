//! zz. A person merged a pull request while its run's last step still
//! worked. The merge was written on the run, and then the step
//! wrote "waiting for CI" over it. A late check result of the branch then
//! resumed the run: the branch was gone, so neither its head nor its checks
//! could be read, fix rounds started from the event alone, and the run ended
//! failed on red checks though its pull request had merged.
//!
//! Guarantees, on an invented repository:
//! - a step writes no working, waiting or done status over a merge, unless
//!   the run has another pull request or a repository of its plan to finish;
//! - before a fix round starts, the pull request itself is asked: a merged
//!   one ends its run as merged, a closed one gets no round until it is open
//!   again and leaves the run's status alone, and a read that fails is never
//!   taken for a merge;
//! - an open pull request's failure still gets its fix rounds
//!   (`zz_b_retry_puts_the_fix_back` replays a whole one);
//! - a run already marked failed that way becomes merged at the next sweep.

use std::sync::{Arc, Mutex};

use common::messages::ResumeMessage;
use common::run_status as st;
use serde_json::{json, Value};

use crate::passes::{feedback, pr_watch, pull_ended, resume, run_guard};
use crate::replay_git::Git;
use crate::replay_local::{self, deep};
use crate::WorkerState;

const TEAM: &str = "TEAM#fernway";
const RUN: &str = "01KTESTMERGEDRUN0000000000";
const BRANCH: &str = "coderhelm/shop-52-wishlist";

struct Shop {
    aws: crate::fake_aws::Fake,
    state: WorkerState,
    /// What GitHub was asked.
    asked: Arc<Mutex<Vec<String>>>,
}

/// GitHub answers `pull` (a status and the pull request) for number 4 of
/// `fernway/<repo>`; the branch and everything on it is gone.
async fn shop(repo: &'static str, pull: (u16, Value), status: &str) -> Shop {
    let aws = crate::fake_aws::start().await;
    let asked: Arc<Mutex<Vec<String>>> = Default::default();
    let heard = asked.clone();
    let http = replay_local::github(Arc::new(move |method, path, _| {
        heard.lock().unwrap().push(format!("{method} {path}"));
        let path = path.split('?').next().unwrap_or(path);
        if path.ends_with("/access_tokens") {
            let at = (chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
            return (201, json!({"token": "t", "expires_at": at}));
        }
        if path == format!("/repos/fernway/{repo}/pulls/4") {
            return pull.clone();
        }
        if path == format!("/repos/fernway/{repo}/pulls") {
            return (200, json!([]));
        }
        (404, json!({"message": "Not Found"}))
    }))
    .await;
    let state = crate::fake_aws_state::state_with(&aws.url, http, &replay_local::self_signed().0);
    let now = chrono::Utc::now().to_rfc3339();
    aws.store.put(
        "runs",
        &[
            ("team_id", json!(TEAM)),
            ("run_id", json!(RUN)),
            ("status", json!(status)),
            ("ticket_id", json!("SHOP-52")),
            ("title", json!("Add a wishlist")),
            ("repo", json!(format!("fernway/{repo}"))),
            ("branch", json!(BRANCH)),
            ("base_branch", json!("main")),
            ("installation_id", json!(7)),
            ("pr_number", json!(4)),
            (
                "pr_url",
                json!(format!("https://github.com/fernway/{repo}/pull/4")),
            ),
            ("created_at", json!(now)),
            ("updated_at", json!(now)),
        ],
    );
    Shop { aws, state, asked }
}

impl Shop {
    fn row(&self) -> Value {
        let rows = self.aws.store.rows("runs");
        rows.into_iter()
            .find(|r| r["run_id"] == json!(RUN))
            .unwrap_or(Value::Null)
    }

    fn set(&self, fields: &[(&str, Value)]) {
        let mut row = self.row();
        for (k, v) in fields {
            row[*k] = v.clone();
        }
        let item: Vec<(&str, Value)> = row
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.as_str(), v.clone()))
            .collect();
        self.aws.store.put("runs", &item);
    }

    /// A check of the branch failed, and its event arrives.
    async fn a_check_fails_late(&self) {
        let now = chrono::Utc::now();
        self.aws.store.put(
            "events",
            &[
                ("pk", json!(common::run_events::pk(RUN))),
                (
                    "sk",
                    json!(format!(
                        "EVENT#{}#ci_failed",
                        now.format("%Y%m%dT%H%M%S%.3fZ")
                    )),
                ),
                ("team_id", json!(TEAM)),
                ("event_type", json!("ci_failed")),
                ("processed", json!(false)),
                (
                    "payload",
                    json!(
                        json!({"workflow_name": "Checks", "run_id": 31, "conclusion": "failure"})
                            .to_string()
                    ),
                ),
            ],
        );
        let msg = ResumeMessage {
            team_id: TEAM.into(),
            run_id: RUN.into(),
            installation_id: 7,
            ..Default::default()
        };
        Box::pin(resume::run(&self.state, msg)).await.unwrap();
    }

    fn resumes(&self) -> usize {
        let sent = self.aws.store.sent();
        sent.iter()
            .filter(|b| b.contains("\"resume\"") && b.contains(RUN))
            .count()
    }
}

fn merged() -> (u16, Value) {
    (
        200,
        json!({"number": 4, "state": "closed", "merged": true,
               "merged_at": "2030-01-02T00:00:00Z", "created_at": "2030-01-01T00:00:00Z",
               "merged_by": {"login": "bo-lindqvist"}, "head": {"ref": BRANCH, "sha": "a1"},
               "base": {"ref": "main", "sha": "b1"}}),
    )
}

#[test]
fn a_step_still_at_work_writes_nothing_over_the_merge() {
    deep(|| async {
        let s = shop("shop-a", merged(), st::MERGED).await;
        let waits = || async {
            run_guard::pr_wait_update(&s.state.dynamo, "runs", (TEAM, RUN), "2030-01-02T00:01:00Z")
                .send()
                .await
        };
        let refused = waits().await.expect_err("the merge stays");
        assert!(common::run_fail::is_condition_failed(&refused));
        assert_eq!(s.row()["status"], json!(st::MERGED));
        // One of several pull requests merged: the others are still its work.
        let two = json!([
            "https://github.com/fernway/shop-a/pull/4",
            "https://github.com/fernway/mail/pull/2"
        ]);
        s.set(&[("pr_urls", two)]);
        waits().await.expect("the run goes on with the other");
        assert_eq!(s.row()["status"], json!(st::AWAITING_CI));
        // So does one whose plan still owes a repository.
        s.set(&[
            ("status", json!(st::MERGED)),
            ("pr_urls", json!([])),
            ("plan_owed", json!(1)),
        ]);
        waits().await.expect("the run builds what it owes");
    });
}

/// The steps that end in a wait for CI carry that condition.
#[test]
fn every_wait_for_ci_holds_the_condition() {
    for (file, src) in [
        ("mod.rs", include_str!("../mod.rs")),
        ("resume.rs", include_str!("../resume.rs")),
        ("feedback.rs", include_str!("../feedback.rs")),
        ("stop_pr.rs", include_str!("../stop_pr.rs")),
        ("run_guard.rs", include_str!("../run_guard.rs")),
    ] {
        for (at, _) in src.match_indices("Working::AwaitingCi") {
            let from = src[..at].rfind(".update_item()");
            let Some(from) = from.filter(|f| at - f < 4000) else {
                continue;
            };
            let write = src[from..].split(".send()").next().unwrap();
            assert!(
                write.contains(".condition_expression("),
                "{file}: a wait for CI is written whatever the run's status is:\n{write}"
            );
        }
    }
}

#[test]
fn a_late_red_check_of_a_merged_pull_request_starts_no_round() {
    deep(|| async {
        let s = shop("shop-b", merged(), st::AWAITING_CI).await;
        s.a_check_fails_late().await;
        let row = s.row();
        assert_eq!(row["status"], json!(st::MERGED), "{row:#}");
        assert!(row["error_message"].is_null(), "{row:#}");
        assert_eq!(s.resumes(), 0, "{:?}", s.aws.store.sent());
    });
}

/// A round parked for a fresh step is a round too.
#[test]
fn a_parked_round_of_a_merged_pull_request_is_dropped() {
    deep(|| async {
        let s = shop("shop-c", merged(), st::AWAITING_CI).await;
        let parked = common::run_round::Round::start(
            common::run_round::Kind::CiFix,
            2,
            "a1",
            "CI failed",
            true,
            chrono::Utc::now(),
        )
        .parked(false);
        crate::passes::round::record(&s.state, TEAM, RUN, &parked).await;
        assert!(!s.row()[common::run_round::FIELD].is_null());
        s.a_check_fails_late().await;
        let row = s.row();
        assert_eq!(row["status"], json!(st::MERGED), "{row:#}");
        assert!(row[common::run_round::FIELD].is_null(), "{row:#}");
    });
}

#[test]
fn a_closed_pull_request_gets_no_round_until_it_is_open_again() {
    deep(|| async {
        let mut git = Git::named("shop-d");
        git.coderhelm_writes(
            BRANCH,
            ("src/wishlist.ts", "export const limit = 60;\n"),
            "SHOP-52: Wishlist",
        );
        git.pull = Some(crate::replay_git::Pull {
            title: "Wishlist".into(),
            body: String::new(),
            branch: BRANCH.into(),
            draft: false,
            merged: false,
        });
        git.ci = Some("failure");
        let git = Arc::new(Mutex::new(git));
        let closed = Arc::new(Mutex::new(true));
        let (repo, shut) = (git.clone(), closed.clone());
        let mut s = shop(
            "shop-d",
            (404, json!({"message": "Not Found"})),
            st::AWAITING_CI,
        )
        .await;
        let http = replay_local::github(Arc::new(move |method, path, sent| {
            let (status, mut said) = repo.lock().unwrap().answer(method, path, sent);
            let shut = *shut.lock().unwrap();
            let p = path.split('?').next().unwrap_or(path);
            if shut && method == "GET" && p == "/repos/fernway/shop-d/pulls" {
                said = json!([]);
            }
            if shut && method == "GET" && p == "/repos/fernway/shop-d/pulls/1" {
                said["state"] = json!("closed");
            }
            (status, said)
        }))
        .await;
        s.state =
            crate::fake_aws_state::state_with(&s.aws.url, http, &replay_local::self_signed().0);
        let key = "replay-shop-d";
        replay_local::serve_model(key, Arc::new(|_: &Value| replay_local::streamed("{}"))).await;
        s.aws.store.put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!("SETTINGS#MODEL_PROVIDER")),
                ("api_key", json!(key)),
            ],
        );
        // Work a person's machine wrote: its round is parked for a step of
        // its own, so the test sees it start and no more.
        s.set(&[
            ("pr_number", json!(1)),
            ("pr_url", json!("https://github.com/fernway/shop-d/pull/1")),
            ("local_written_by", json!("Bo Lindqvist")),
        ]);

        s.a_check_fails_late().await;
        let row = s.row();
        assert_eq!(row["status"], json!(st::AWAITING_CI), "{row:#}");
        assert!(row["error_message"].is_null(), "{row:#}");
        assert!(row[common::run_round::FIELD].is_null(), "{row:#}");

        *closed.lock().unwrap() = false;
        s.a_check_fails_late().await;
        let row = s.row();
        assert!(!row[common::run_round::FIELD].is_null(), "{row:#}");
        assert_eq!(row["status"], json!(st::AWAITING_CI), "{row:#}");
    });
}

/// A merge that couldn't be written on the run is tried again.
#[test]
fn a_merge_the_record_did_not_take_is_looked_at_again() {
    deep(|| async {
        let s = shop("shop-h", merged(), st::AWAITING_CI).await;
        let ending = common::run_round::INCOMPLETE_FIELD;
        s.aws.store.fail_updates_of("runs", ending);
        s.a_check_fails_late().await;
        let row = s.row();
        assert_eq!(row["status"], json!(st::AWAITING_CI), "{row:#}");
        assert!(row[common::run_round::FIELD].is_null(), "{row:#}");
        assert_eq!(s.resumes(), 1, "{:?}", s.aws.store.sent());
        s.aws.store.works_again();
        s.a_check_fails_late().await;
        assert_eq!(s.row()["status"], json!(st::MERGED));
        assert_eq!(s.resumes(), 1);
    });
}

/// So is the wait after a branch update, unless the run has ended.
#[test]
fn a_branch_update_the_record_did_not_take_is_looked_at_again() {
    deep(|| async {
        let s = shop("shop-i", merged(), st::RUNNING).await;
        let msg = common::messages::FeedbackMessage {
            team_id: TEAM.into(),
            run_id: RUN.into(),
            installation_id: 7,
            ..Default::default()
        };
        s.aws.store.fail_updates_of("runs", "status");
        feedback::wait_for_ci_again(&s.state, &msg).await;
        assert_eq!(s.resumes(), 1, "{:?}", s.aws.store.sent());
        s.aws.store.works_again();
        s.set(&[("status", json!(st::MERGED))]);
        feedback::wait_for_ci_again(&s.state, &msg).await;
        assert_eq!(s.resumes(), 1, "the run ended");
        assert_eq!(s.row()["status"], json!(st::MERGED));
    });
}

#[test]
fn a_pull_request_that_cannot_be_read_is_never_taken_for_merged() {
    deep(|| async {
        let s = shop(
            "shop-e",
            (404, json!({"message": "Not Found"})),
            st::AWAITING_CI,
        )
        .await;
        s.a_check_fails_late().await;
        // Nothing is decided: it looks again, and no round has started.
        let row = s.row();
        assert_eq!(row["status"], json!(st::AWAITING_CI), "{row:#}");
        assert_eq!(s.resumes(), 1, "{:?}", s.aws.store.sent());
    });
}

#[test]
fn an_open_pull_request_keeps_its_fix_rounds() {
    deep(|| async {
        let open = json!({"number": 4, "state": "open", "merged": false, "merged_at": null,
            "head": {"ref": BRANCH, "sha": "a1"}, "base": {"ref": "main", "sha": "b1"}});
        let s = shop("shop-f", (200, open), st::AWAITING_CI).await;
        let item = s
            .state
            .dynamo
            .get_item()
            .table_name("runs")
            .key("team_id", crate::passes::attr_s(TEAM))
            .key("run_id", crate::passes::attr_s(RUN))
            .send()
            .await
            .unwrap()
            .item
            .unwrap();
        let msg = ResumeMessage {
            team_id: TEAM.into(),
            run_id: RUN.into(),
            installation_id: 7,
            ..Default::default()
        };
        let now = pull_ended::settle(&s.state, &msg, &item).await;
        assert_eq!(now, pull_ended::Pull::Open);
        assert_eq!(s.row()["status"], json!(st::AWAITING_CI));
        assert!(s
            .asked
            .lock()
            .unwrap()
            .iter()
            .any(|a| a.ends_with("/pulls/4")));
    });
}

#[test]
fn a_run_failed_that_way_is_merged_at_the_next_sweep() {
    deep(|| async {
        let s = shop("shop-g", merged(), st::FAILED).await;
        let red = [
            ("error_kind", json!("red_ci")),
            (
                "error_message",
                json!("CI is failing: the check still fails"),
            ),
        ];
        s.set(&red);
        let candidate = || async {
            let item = s
                .state
                .dynamo
                .get_item()
                .table_name("runs")
                .key("team_id", crate::passes::attr_s(TEAM))
                .key("run_id", crate::passes::attr_s(RUN))
                .send()
                .await
                .unwrap()
                .item
                .unwrap();
            pr_watch::candidate_of(&item).unwrap()
        };
        // Its pull request isn't merged: it did fail.
        assert!(!candidate().await.merged_red);
        s.set(&[("pr_outcome", json!("closed"))]);
        assert!(!candidate().await.merged_red);
        s.set(&[("pr_outcome", json!("merged"))]);
        let c = candidate().await;
        assert!(c.merged_red);
        assert!(pr_watch::settle_merged(&s.state, &c).await);
        let row = s.row();
        assert_eq!(row["status"], json!(st::MERGED), "{row:#}");
        assert!(row["error_message"].is_null() && row["error_kind"].is_null());
        // Failed on something else, or with another pull request still red:
        // it stays failed.
        s.set(&[
            ("status", json!(st::FAILED)),
            ("error_kind", json!("guard")),
        ]);
        assert!(!candidate().await.merged_red);
        let two = json!([
            "https://github.com/fernway/shop-g/pull/4",
            "https://github.com/fernway/mail/pull/2"
        ]);
        s.set(&[("error_kind", json!("red_ci")), ("pr_urls", two)]);
        assert!(!candidate().await.merged_red);
    });
    // The sweep reads them, whether or not their deploy is followed already.
    let f = pr_watch::SWEEP_FILTER;
    assert!(
        f.contains("#s = :failed AND pr_outcome = :merged AND error_kind = :red"),
        "{f}"
    );
}
