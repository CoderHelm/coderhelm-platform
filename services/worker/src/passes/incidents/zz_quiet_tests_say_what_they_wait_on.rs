//! zz. A test fix run on a storefront's checkout spent most of an hour of
//! worker time and many sandbox build minutes producing nothing. Every
//! check build installed the dependencies, then printed nothing until it
//! was killed: a test waited on a payment host the sandbox network
//! refuses, and the refusal only printed after the command ended, which it
//! never did. The test bug step ran its check with no deadline, so a build
//! started with two minutes of the step left; the step ended, the build
//! ran on to CodeBuild's own limit with nobody to read it, and the next
//! step did the same.
//!
//! Guarantee: every check build has the step's real deadline (the type
//! has no "none"), so none starts without the time to finish. A command
//! that prints nothing and uses no CPU for the quiet limit says what it
//! waits on (the refused hosts, streamed as they happen, its last output,
//! its process tree) and stops; the run page says plainly "the tests
//! waited on <host>, which the sandbox can't reach", and the step goes on
//! with the change marked not verified. The same stop twice in a run is
//! not tried a third time: it is the named blocker. When the step stops at
//! its time limit, the sandbox builds it started stop with it.

use crate::clients::sandbox::{
    self, blocked_by, counted, outcome_from_log, quiet_report, step_deadline, RecordChange,
    StallKind,
};
use std::time::{Duration, Instant};

/// The storefront's payment sandbox, which the team's network list leaves
/// out.
const PAY_HOST: &str = "api.fernway-pay.example";
const OLD: &str = "killed (exit 124: out of memory or a timeout)";

/// The checkout tests' build log as the sandbox prints it under the quiet
/// watch: the install, the suite starting, the refused host streamed as the
/// proxy refused it, then three quiet minutes and the watch's report.
fn checkout_log() -> String {
    format!(
        "[Container] 2026/12/18 15:02:11.120 Running command set +e\n\
         ===CODERHELM_CHECKS_START===\n\
         v20.20.2\n\
         Lockfile is up to date, resolution step is skipped\n\
         Done in 41.2s\n\
         > fernway-shop@1.4.0 test /tmp/src/fernway-shop\n\
         > vitest run src/checkout\n\
         CODERHELM_EGRESS_BLOCKED {PAY_HOST}\n\
         ===CODERHELM_QUIET secs=180===\n\
         CODERHELM_QUIET_HOST {PAY_HOST}\n\
         CODERHELM_QUIET_LAST > vitest run src/checkout\n\
         CODERHELM_QUIET_PROC 88 bash -c pnpm test\n\
         CODERHELM_QUIET_PROC   97 node node_modules/.bin/vitest run src/checkout\n\
         ===CODERHELM_QUIET_END===\n\
         ===CODERHELM_CHECKS_END exit=124===\n\
         [Container] 2026/12/18 15:06:40.551 Phase complete: BUILD State: SUCCEEDED\n"
    )
}

fn client_parts() -> (
    aws_sdk_codebuild::Client,
    aws_sdk_s3::Client,
    aws_sdk_cloudwatchlogs::Client,
) {
    (
        aws_sdk_codebuild::Client::from_conf(
            aws_sdk_codebuild::Config::builder()
                .behavior_version(aws_sdk_codebuild::config::BehaviorVersion::latest())
                .build(),
        ),
        aws_sdk_s3::Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                .build(),
        ),
        aws_sdk_cloudwatchlogs::Client::from_conf(
            aws_sdk_cloudwatchlogs::Config::builder()
                .behavior_version(aws_sdk_cloudwatchlogs::config::BehaviorVersion::latest())
                .build(),
        ),
    )
}

#[tokio::test]
async fn no_check_build_starts_with_two_minutes_of_the_step_left() {
    let (c, s3, logs) = client_parts();
    let sb = sandbox::SandboxClient::new(&c, &s3, &logs, "sandbox-bucket", "sandbox");
    // The invocation has two minutes left; the test bug step gives no
    // deadline of its own.
    common::model_stream::with_deadline(
        tokio::time::Instant::now() + Duration::from_secs(120),
        async {
            let deadline = step_deadline(None);
            assert!(deadline <= Instant::now() + Duration::from_secs(121));
            assert!(!sb.has_time(None));
            // run_checks takes the deadline itself: without the time it
            // says so and starts nothing.
            let o = sb
                .run_checks(
                    &sandbox::source_key("run-fernway", "c0ffee"),
                    "pnpm test",
                    None,
                    None,
                    deadline,
                )
                .await
                .unwrap();
            assert!(!o.ran && !o.broken);
            assert!(o.reason.contains("not enough time left"), "{}", o.reason);
        },
    )
    .await;
}

#[test]
fn every_check_caller_passes_the_steps_deadline() {
    // The callers that once passed no deadline now pass the step's.
    for (name, src) in [
        ("test_bug", include_str!("../test_bug.rs")),
        ("proof_routes", include_str!("../proof_routes.rs")),
        ("ci_repro", include_str!("../ci_repro.rs")),
        ("stop_gate", include_str!("../stop_gate.rs")),
        ("test_fix", include_str!("../test_fix.rs")),
        ("feature", include_str!("../feature/mod.rs")),
        ("review_agent", include_str!("../review_agent.rs")),
        ("local_run/land", include_str!("../local_run/land.rs")),
    ] {
        let at = src.find(".run_checks(").unwrap_or_else(|| panic!("{name}"));
        let call = &src[at..at + src[at..].find(".await").unwrap()];
        assert!(call.contains("step_deadline("), "{name}: {call}");
    }
}

#[test]
fn quiet_checkout_tests_name_the_host_they_waited_on() {
    let mut end = super::fixture::Ending::default();
    let log = checkout_log();
    let stall = quiet_report(&log).expect("the watch's report is read");
    assert_eq!(stall.kind, StallKind::Quiet);
    assert_eq!(stall.hosts, vec![PAY_HOST]);
    let o = outcome_from_log(&log, "SUCCEEDED", &[]);
    // Not verified, never a red check: the step goes on.
    assert!(!o.ran && !o.passed);
    let line = o.page_line().expect("the run page hears it");
    end.said(&line);
    end.said(&o.reason);
    assert!(end.says(&format!(
        "The tests waited on {PAY_HOST}, which the sandbox can't reach."
    )));
    assert!(end.says("marked not verified"));
    assert!(end.says(&format!("add {PAY_HOST} to")));
    end.never_says(OLD);
}

#[test]
fn the_same_quiet_stop_twice_is_a_named_blocker_not_a_third_build() {
    let mut end = super::fixture::Ending::default();
    let stop = || outcome_from_log(&checkout_log(), "SUCCEEDED", &[]);
    let (first, o1) = counted(None, stop(), "a");
    assert!(o1.blocker.is_none());
    let RecordChange::Keep(r1) = first else {
        panic!("{first:?}")
    };
    // The next step of the run (another invocation) reads the same record.
    let (second, o2) = counted(Some(r1), stop(), "b");
    let RecordChange::Keep(r2) = second else {
        panic!("{second:?}")
    };
    assert!(o2.blocker.is_some());
    let third = blocked_by(Some(r2), "c").expect("no third build");
    assert!(!third.ran);
    end.said(third.page_line().unwrap());
    assert!(end.says(&format!("Blocked: The tests waited on {PAY_HOST}")));
    assert!(end.says("doesn't run it a third time"));
    end.never_says(OLD);
}

#[test]
fn the_steps_builds_stop_with_it_and_the_next_step_starts_fresh() {
    let orchestration = include_str!("../mod.rs");
    let at = orchestration
        .find("Err(_elapsed) => {")
        .expect("the time limit arm");
    let arm = &orchestration[at..at + 2500];
    let stop = arm
        .find("stop_in_flight(state)")
        .expect("the time limit stops the step's builds");
    // Before the run continues in a fresh step.
    assert!(stop < arm.find("try_auto_continue(").unwrap());
    // Each event forgets the builds earlier events left for their next
    // step, and tracks its own.
    assert!(include_str!("../../main.rs").contains("clients::sandbox::new_invocation();"));
    let client = include_str!("../../clients/sandbox.rs");
    assert!(client.contains("track(&build_id, None);"));
    // A build a stopped step left behind is never waited on: the step that
    // resumes starts a fresh one, or reads the finished result.
    assert!(client.contains("if self.was_stopped(&w.build_id).await"));
    // Every check build runs under the quiet watch.
    assert!(client.contains("\"QUIET_WATCH_B64\""));
    let spec = include_str!("../../../../../infra/lib/worker-stack.ts");
    assert!(spec.contains("python3 /tmp/quiet_watch.py; CODE=$?"));
}
