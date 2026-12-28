//! A run that comes to the cloud while the team's token limit is used up
//! waits for the limit, with everything it has, and goes on by itself.

use super::*;
use crate::passes::local_run::tick;
use crate::passes::run_wake::wake_limit_waits;
use crate::passes::{feedback, resume};
use common::usage::FixedLimit;

const REFUSED: &str = "Monthly new tokens limit reached (5000 of 1000). New model calls are \
    stopped until the month turns or an admin raises the limit in Settings, Token limits.";
const PATH: &str = "src/cart/half.ts";
const HALF: &str = "export const half = 1;\n";

/// What each model call asks first, in a test that runs in its own process.
fn calls_ask() -> Arc<FixedLimit> {
    let l = Arc::new(FixedLimit::default());
    common::usage::set_limit_check(l.clone());
    l
}

fn refuses(calls: &FixedLimit, on: bool) {
    *calls.reason.lock().unwrap() = on.then(|| REFUSED.to_string());
}

/// Runs `test` for all of `ways`, and names those that failed.
fn each<const N: usize>(ways: [&'static str; N], test: impl Fn(&'static str)) {
    let fails = |way: &&'static str| {
        let t = std::panic::AssertUnwindSafe(|| test(way));
        std::panic::catch_unwind(t).is_err()
    };
    let failed: Vec<_> = ways.into_iter().filter(fails).collect();
    assert!(failed.is_empty(), "failed: {failed:?}");
}

impl Replay {
    /// The team's monthly limit is `max` new tokens, and 5,000 are used.
    fn limit_is(&self, max: u64) {
        let row = [
            ("pk", json!(TEAM)),
            ("sk", json!(common::token_limits::SETTINGS_SK)),
            (common::token_limits::MAX_NEW_TOKENS, json!(max)),
        ];
        self.aws.store.put("settings", &row);
        let month = chrono::Utc::now().format("%Y-%m").to_string();
        let used = [
            ("team_id", json!(TEAM)),
            ("period", json!(month)),
            ("total_tokens_in", json!(5000)),
        ];
        self.aws.store.put("analytics", &used);
    }

    /// The run waits for the limit, says so and until when, and the sweep
    /// leaves it as it is.
    async fn waits_for_the_limit(&self) {
        let story = self.whole_story();
        let row = self.row();
        assert_eq!(row["status"], json!("needs_input"), "{story}");
        let line = row["error_message"].as_str().unwrap_or("");
        assert!(line.contains("token limit is used up"), "{line}\n{story}");
        assert!(line.contains("Resumes by itself on"), "{line}");
        let from = self.aws.store.sent().len();
        assert_eq!(wake_limit_waits(&self.state).await, 0, "{story}");
        assert_eq!(self.aws.store.sent().len(), from, "{story}");
        assert_eq!(self.row()["status"], json!("needs_input"));
    }

    /// The limit is raised, and two wakes come at once and one after them:
    /// the run is woken once.
    async fn the_limit_is_raised(&self) {
        self.limit_is(1_000_000);
        let (a, b) = tokio::join!(wake_limit_waits(&self.state), wake_limit_waits(&self.state));
        let c = wake_limit_waits(&self.state).await;
        assert_eq!(a + b + c, 1, "{}", self.whole_story());
    }

    /// A machine takes the plan round and ends it.
    async fn a_machine_has_planned(&self) {
        let (t, now) = (self.tables(), chrono::Utc::now().timestamp());
        let kind = RoundKind::Plan;
        let lease = t.claim_lease(TEAM, &self.run, "device:mbp", PLAN_ROUND, kind, now, &[]);
        let epoch = lease.await.unwrap().expect("the plan waits").epoch;
        let over = t.release(TEAM, &self.run, "device:mbp", epoch, &[]).await;
        assert_eq!(over.unwrap(), common::local_runs::store::Write::Done);
    }

    async fn delivers(&self, m: common::messages::FeedbackMessage) {
        // As `handle_message_inner` runs it.
        let started = crate::passes::plan_continue::step_began();
        if let Err(e) = Box::pin(feedback::run(&self.state, m.clone())).await {
            let waits = feedback::wait_for_limit(&self.state, &m, &*e, &started).await;
            assert!(waits, "{e}\n{}", self.whole_story());
        }
    }

    async fn resumes(&self) {
        let WorkerMessage::Resume(m) = self.resume() else {
            unreachable!()
        };
        if let Err(e) = Box::pin(resume::run(&self.state, m)).await {
            panic!("the resume failed: {e}\n{}", self.whole_story());
        }
    }
}

/// However the code round comes to the cloud (asked for on the page or by the
/// API, the wait for a sleeping machine that is over, a landing that didn't
/// work, a give back), the run waits for the limit and goes on once, from the
/// work there is.
#[test]
fn a_run_that_comes_to_the_cloud_waits_for_the_limit() {
    each(["asked", "asleep", "landing", "given back"], |way| {
        deep(move || async move {
            let mut r = Replay::new().await;
            let mut kept = false;
            if way == "given back" {
                r.persons_own_given_back().await;
                kept = true;
            } else {
                r.reach_the_code().await;
            }
            if way == "landing" {
                r.machine_sends(1, NOTED, Some(all_passed())).await;
                kept = true;
            }
            r.limit_is(1000);
            r.taken = r.aws.store.sent().len();
            let asked = r.steps().len();
            match way {
                "asked" => tick::run(&r.state, r.moves()).await.unwrap(),
                "landing" => {
                    let why = RouteReason::RunnerNotReady;
                    tick::to_cloud(&r.state, TEAM, &r.run, why, Some(&r.landing())).await;
                }
                "given back" => tick::run(&r.state, r.given()).await.unwrap(),
                _ => {
                    // Past the longest a team can hold a run for a machine.
                    let long_ago = chrono::Utc::now().timestamp() - 100 * 3600;
                    let kind = RoundKind::Initial;
                    let t = r.tables();
                    let mut has = t.work(TEAM, ANA, &r.run).await.unwrap().unwrap();
                    has.state = "claimed".into();
                    t.put_work(&has).await.unwrap();
                    let lease = t.claim_lease(TEAM, &r.run, "device:mbp", 1, kind, long_ago, &[]);
                    let epoch = lease.await.unwrap().expect("the round is free").epoch;
                    let check = common::local_runs::TickMessage {
                        tick: common::local_runs::Tick::Check { epoch },
                        ..r.given()
                    };
                    tick::run(&r.state, check).await.unwrap();
                }
            }
            r.go_on().await;
            r.waits_for_the_limit().await;
            let story = r.whole_story();
            assert_eq!(r.row()["executor"], json!("cloud"), "{way}: {story}");
            assert_eq!(r.steps().len(), asked, "{way}: a model was asked: {story}");
            let there = r.branch_file("src/cart/summary.ts");
            assert_eq!(there.as_deref() == Some(NOTED), kept, "{way}: {story}");

            let from = r.aws.store.sent().len();
            r.the_limit_is_raised().await;
            r.taken = from;
            assert_eq!(r.steps_queued(), 1, "{way}: {}", r.whole_story());
            let next = r.next();
            r.step(next).await;
            let story = r.whole_story();
            assert!(r.steps().len() > asked, "{way}: {story}");
            assert_ne!(r.row()["status"], json!("needs_input"), "{way}: {story}");
            let there = r.branch_file("src/cart/summary.ts");
            assert_eq!(there.as_deref() == Some(NOTED), kept, "{way}: {story}");
            assert!(r.branches().len() < 2, "{way}: {story}");
        });
    });
}

/// The plan comes to the cloud as well: with nothing sent it is planned after
/// the wake. A plan that a machine finished is coded there, whatever the limit.
#[test]
fn a_plan_that_comes_to_the_cloud_waits_for_the_limit() {
    for planned in [false, true] {
        deep(move || async move {
            let mut r = Replay::new().await;
            r.ready_machine().await;
            r.step(r.ticket(Some(ANA))).await;
            r.limit_is(1000);
            r.a_machine_has_planned().await;
            let asked = r.steps().len();
            let (plan, why) = match planned {
                true => (good_plan(), RouteReason::AssigneeRunner),
                false => (String::new(), RouteReason::AssigneeOfflineWaited),
            };
            let next = r.machine_ends_plan(&plan, why).await;
            r.step(next).await;
            assert_eq!(r.steps().len(), asked, "{}", r.whole_story());
            if planned {
                assert!(r.brief(1).await.is_some(), "{}", r.whole_story());
                return;
            }
            r.waits_for_the_limit().await;
            r.taken = r.aws.store.sent().len();
            r.the_limit_is_raised().await;
            assert_eq!(r.steps_queued(), 1, "{}", r.whole_story());
            let next = r.next();
            r.step(next).await;
            let steps = r.steps()[asked..].to_vec();
            assert!(steps.contains(&"plan"), "{steps:?}\n{}", r.whole_story());
        });
    }
}

/// A machine plans, and the code is the cloud's by a person's choice: the run
/// waits before its code is begun, and goes on from the machine's plan.
#[test]
fn a_machines_plan_waits_for_the_limit_before_the_cloud_codes_it() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.ready_machine().await;
        r.step(r.ticket(Some(ANA))).await;
        r.a_machine_has_planned().await;
        let cloud = [("route_choice", text("cloud"))];
        r.tables().set_run(TEAM, &r.run, &cloud).await.unwrap();
        r.limit_is(1000);
        let asked = r.steps().len();
        let why = RouteReason::AssigneeRunner;
        let next = r.machine_ends_plan(&good_plan(), why).await;
        r.step(next).await;
        assert_eq!(r.steps().len(), asked, "{}", r.whole_story());
        r.waits_for_the_limit().await;
        assert_eq!(r.row()["executor"], json!("cloud"), "{}", r.whole_story());

        r.taken = r.aws.store.sent().len();
        r.the_limit_is_raised().await;
        assert_eq!(r.steps_queued(), 1, "{}", r.whole_story());
        let next = r.next();
        r.step(next).await;
        let (steps, story) = (r.steps()[asked..].to_vec(), r.whole_story());
        assert!(!steps.is_empty(), "{story}");
        assert!(!steps.contains(&"plan"), "planned again: {steps:?} {story}");
        assert_ne!(r.row()["status"], json!("needs_input"), "{story}");
    });
}

/// Limits that are raised and used up again pause the run again, from the same
/// place, and no pause counts as a step without progress.
#[test]
fn a_run_waits_each_time_the_limit_is_used_up() {
    deep(|| async {
        let mut r = Replay::new().await;
        r.reach_the_code().await;
        r.limit_is(1000);
        r.taken = r.aws.store.sent().len();
        tick::run(&r.state, r.moves()).await.unwrap();
        r.go_on().await;
        for _ in 0..4 {
            r.waits_for_the_limit().await;
            r.the_limit_is_raised().await;
            r.limit_is(1000);
            r.go_on().await;
            // As when that wake is long over.
            let long_ago = [("token_woken_at", text("2026-01-01T00:00:00+00:00"))];
            r.tables().set_run(TEAM, &r.run, &long_ago).await.unwrap();
        }
        r.waits_for_the_limit().await;
        r.taken = r.aws.store.sent().len();
        r.the_limit_is_raised().await;
        let (next, asked) = (r.next(), r.steps().len());
        r.step(next).await;
        assert!(r.steps().len() > asked, "{}", r.whole_story());
        assert_ne!(r.row()["status"], json!("needs_input"));
    });
}

/// A comment on the pull request while the limit is used up: the run waits
/// with it, says so once on the ticket, and a second comment joins it. After
/// the wake both are worked on, before the checks are looked at.
#[test]
fn comments_wait_for_the_limit_with_the_run() {
    if alone("limit::comments_wait_for_the_limit_with_the_run") {
        comments_wait("awaiting_ci");
    }
}

/// The same on a run that had ended with its pull request open.
#[test]
fn comments_on_a_completed_run_wait_for_the_limit_with_it() {
    if alone("limit::comments_on_a_completed_run_wait_for_the_limit_with_it") {
        comments_wait("completed");
    }
}

/// In a process of its own: the worker keeps what it read of a ticket's
/// thread for a while, and every replay has the same ticket.
fn comments_wait(status: &'static str) {
    deep(move || async move {
        let r = Replay::first_round_landed().await;
        r.has_a_pull_request().await;
        let sets = [
            ("status", text(status)),
            ("local_follow_choice", text("cloud")),
            ("ticket_source", text("github")),
            (
                "issue_number",
                aws_sdk_dynamodb::types::AttributeValue::N("7".into()),
            ),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        r.limit_is(1000);
        for id in [2, 3, 2] {
            r.delivers(comment_on(&r, id)).await;
        }
        r.waits_for_the_limit().await;
        let story = r.whole_story();
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        assert_eq!(r.branches(), [branch], "{story}");
        let said = r.git.lock().unwrap().said.clone();
        let told = said.iter().filter(|s| s.contains("token limit")).count();
        assert_eq!(told, 1, "{said:#?}");
        let told = said.iter().find(|s| s.contains("token limit")).unwrap();
        let words = "**CoderHelm is waiting:** this month's token limit is used up. \
                It goes on by itself on ";
        assert!(told.contains(words), "{told}");
        assert!(!told.contains("couldn't finish"), "{told}");

        let from = r.aws.store.sent().len();
        r.the_limit_is_raised().await;
        let story = r.whole_story();
        assert_eq!(reviews_sent(&r, from), [2, 3], "{status}: {story}");
        assert_eq!(r.rounds_sent(from), 3, "one look at the checks: {story}");
        assert_eq!(r.row()["status"], json!("awaiting_ci"), "{story}");
        assert_eq!(r.row()["local_follow_next"], json!(""), "{story}");
        // They work now, and nothing waits.
        r.delivers(comment_on(&r, 2)).await;
        let story = r.whole_story();
        assert_ne!(r.row()["status"], json!("needs_input"), "{story}");
        assert_eq!(r.row()["local_follow_next"], json!(""), "{story}");
    });
}

/// A comment while a step of the run works leaves that step alone.
#[test]
fn a_comment_beside_a_working_step_waits_for_it() {
    deep(|| async {
        let r = Replay::first_round_landed().await;
        r.has_a_pull_request().await;
        r.limit_is(1000);
        let sets = [
            ("status", text("running")),
            ("local_follow_choice", text("cloud")),
        ];
        r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
        let from = r.aws.store.sent().len();
        r.delivers(comment_on(&r, 2)).await;
        let story = r.whole_story();
        assert_eq!(r.row()["status"], json!("running"), "{story}");
        let waits = r.row()["local_follow_next"].to_string();
        assert!(waits.contains("Say it shorter."), "{waits}");
        assert_eq!(r.looks_queued(from), 1, "{story}");
    });
}

/// The limit is reached in the middle of a comment's round: what the round
/// saved stays, and the round goes on from it.
#[test]
fn a_comments_round_goes_on_from_its_work_after_the_limit() {
    if !alone("limit::a_comments_round_goes_on_from_its_work_after_the_limit") {
        return;
    }
    let calls = calls_ask();
    deep(move || async move {
        let r = Replay::half_a_fix_was_sent(RoundKind::HumanReview, PATH, HALF).await;
        let from = r.aws.store.sent().len();
        let epoch = r.row()["lease_epoch"].as_u64().unwrap();
        tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
        assert_eq!(reviews_sent(&r, from), [2], "{}", r.whole_story());
        let cloud = [
            ("status", text("awaiting_ci")),
            ("local_follow_choice", text("cloud")),
        ];
        r.tables().set_run(TEAM, &r.run, &cloud).await.unwrap();
        // The month's count comes a moment after the call it refuses.
        refuses(&calls, true);
        r.delivers(comment_on(&r, 2)).await;
        r.limit_is(1000);
        r.waits_for_the_limit().await;
        let wip = common::run_round::wip_branch(r.row()["branch"].as_str().unwrap());
        let story = r.whole_story();
        assert_eq!(r.holds(&wip, PATH).as_deref(), Some(HALF), "{story}");

        refuses(&calls, false);
        let from = r.aws.store.sent().len();
        r.the_limit_is_raised().await;
        let sent = r.aws.store.sent()[from..].to_vec();
        let back = sent.iter().find_map(|b| match serde_json::from_str(b) {
            Ok(WorkerMessage::Feedback(m)) => Some(m),
            _ => None,
        });
        let back = back.unwrap_or_else(|| panic!("{}", r.whole_story()));
        assert!(back.round_attempt > 0, "it goes on: {}", r.whole_story());
        r.delivers(back).await;
        let story = r.whole_story();
        let asked = r.steps();
        assert!(!asked.is_empty(), "{story}");
        let branch = r.row()["branch"].as_str().unwrap().to_string();
        let there = r.holds(&branch, PATH).or_else(|| r.holds(&wip, PATH));
        assert_eq!(there.as_deref(), Some(HALF), "{story}");
    });
}

/// A CI fix and a review fix keep the work their machine sent while the run
/// waits for the limit, and go on from it.
#[test]
fn a_fix_keeps_its_work_while_the_run_waits_for_the_limit() {
    if !alone("limit::a_fix_keeps_its_work_while_the_run_waits_for_the_limit") {
        return;
    }
    let calls = calls_ask();
    for kind in [RoundKind::CiFix, RoundKind::ReviewFix] {
        let calls = calls.clone();
        deep(move || async move {
            let r = Replay::half_a_fix_was_sent(kind, PATH, HALF).await;
            let epoch = r.row()["lease_epoch"].as_u64().unwrap();
            tick::run(&r.state, r.moves_at(epoch)).await.unwrap();
            let sets = [("status", text("awaiting_ci"))];
            r.tables().set_run(TEAM, &r.run, &sets).await.unwrap();
            let wip = common::run_round::wip_branch(r.row()["branch"].as_str().unwrap());
            r.limit_is(1000);
            refuses(&calls, true);
            // Twice: a limit that is raised and used up again.
            for _ in 0..2 {
                r.resumes().await;
                r.waits_for_the_limit().await;
                let story = r.whole_story();
                assert_eq!(
                    r.holds(&wip, PATH).as_deref(),
                    Some(HALF),
                    "{kind:?} {story}"
                );
                let round = r.row()["round"].clone();
                assert_eq!(round["wip_branch"], json!(wip), "{kind:?} {story}");
                let long_ago = [("token_woken_at", text("2026-01-01T00:00:00+00:00"))];
                r.the_limit_is_raised().await;
                r.limit_is(1000);
                r.tables().set_run(TEAM, &r.run, &long_ago).await.unwrap();
            }
            refuses(&calls, false);
            r.limit_is(1_000_000);
            let asked = r.steps().len();
            r.resumes().await;
            let story = r.whole_story();
            assert!(r.steps().len() > asked, "{kind:?} {story}");
            let branch = r.row()["branch"].as_str().unwrap().to_string();
            let there = r.holds(&branch, PATH).or_else(|| r.holds(&wip, PATH));
            assert_eq!(there.as_deref(), Some(HALF), "{kind:?} {story}");
        });
    }
}

/// A run that its person closes or takes over while it waits isn't woken, and
/// what was said on it stays with it.
#[test]
fn a_waiting_run_that_is_closed_or_taken_over_isnt_woken() {
    deep(|| async {
        for taken in [false, true] {
            let r = Replay::first_round_landed().await;
            r.has_a_pull_request().await;
            let cloud = [("local_follow_choice", text("cloud"))];
            r.tables().set_run(TEAM, &r.run, &cloud).await.unwrap();
            r.limit_is(1000);
            r.delivers(comment_on(&r, 2)).await;
            r.waits_for_the_limit().await;
            let sets = match taken {
                true => ("local_state", text("taken_over")),
                false => ("status", text("cancelled")),
            };
            r.tables().set_run(TEAM, &r.run, &[sets]).await.unwrap();
            let (from, status) = (r.aws.store.sent().len(), r.row()["status"].clone());
            r.limit_is(1_000_000);
            assert_eq!(wake_limit_waits(&r.state).await, 0);
            // A comment that comes now doesn't wake it either.
            r.delivers(comment_on(&r, 3)).await;
            let story = r.whole_story();
            assert_eq!(r.aws.store.sent().len(), from, "{story}");
            assert_eq!(r.row()["status"], status, "{story}");
            let waits = r.row()["local_follow_next"].to_string();
            assert!(waits.contains("Say it shorter."), "{waits}");
        }
    });
}
