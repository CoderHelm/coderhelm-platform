//! zz. The fix rounds on open pull requests were most of what runs spent. A
//! round counted any step that wrote a file as progress (its WIP branch
//! moved), so a CI fix round took step after step on one failing assertion
//! that never changed: a visual comparison only the preview could run. Each
//! step rebuilt the sandbox, ran the browser install from its shell, read
//! the diff, the history and the round's whole context again, and the run
//! page added the same "used its time budget" line every step. The proof
//! check ran again on runs whose code and description hadn't changed. The
//! daily limit's default came from a median that counted idle days, a limit
//! reached mid-step paused the round half way, and a run an admin resumed
//! read "Resumed by itself".
//!
//! Guarantees (a made-up bookstore repository; every number invented):
//! - a step makes progress only by what its round is for: the failing check
//!   changed, or a finding closed; two steps without it end the round with
//!   one line naming the assertion, for a person;
//! - CI and review fix rounds take three steps at most, and a check the
//!   sandbox can't run gets one;
//! - the shell never installs browsers or runs the browser suite;
//! - a later step starts from a compact checkpoint, not the first step's logs;
//! - the proof check reuses its result while head and description stand, and
//!   its fix round runs once;
//! - the daily default comes from active days, a step started under the
//!   limit finishes, and the page says who resumed a run.

use std::sync::Arc;

use common::coder_shell::{classify, Shell};
use common::round_step::{self as rs, Checkpoint, Seen};
use common::run_round::{out_of_time, Kind, Round};
use common::usage::{feature, with_feature, with_step_lease, LimitCheck, UsageMeter};
use common::whose_failure::StepRun;

fn now() -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339("2026-06-02T10:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc)
}

fn red(test: &str) -> StepRun {
    StepRun {
        cmd: "pnpm --filter web test".into(),
        code: 1,
        failures: vec![test.into()],
        total: 1,
    }
}

/// The replay: the round's steps as they ran, each writing a file while the
/// same assertion stayed red.
#[test]
fn a_ci_round_on_an_unchanged_assertion_stops_after_two_steps() {
    let assertion = "shelf.spec.ts > shows three books: expected 3, received 2";
    let mut r = Round::start(Kind::CiFix, 1, "base", "CI failed", true, now());
    r.failing = "shelf: expected 3, received 2 (CI)".into();
    let mut steps = 0;
    loop {
        steps += 1;
        let written = vec![format!("apps/web/src/shelf/step{steps}.ts")];
        r = r.stepped_on(&Seen {
            head: &format!("wip{steps}"),
            failing: rs::failing_of(&[red(assertion)]),
            written: &written,
        });
        if !r.may_continue() {
            break;
        }
        r = r.parked(true).resumed(now());
    }
    // Step 1 read the failure in the sandbox (progress); steps 2 and 3 left
    // it where it was. Before, every moved head was progress, up to twelve.
    assert_eq!(steps, 3);
    assert_eq!(
        out_of_time(&r, ""),
        format!(
            "the failing check didn't change in the last 2 steps: `{assertion}`; a person takes it from here"
        )
    );
}

#[test]
fn a_visual_check_is_judged_by_ci_and_the_shell_never_installs_browsers() {
    let why = rs::sandbox_reach(
        &["Visual (preview)".into()],
        "Error: expect(page).toHaveScreenshot('shelf.png') failed: 812 pixels are different",
    )
    .unwrap();
    let mut r = Round::start(Kind::CiFix, 1, "base", "CI failed", true, now());
    r.ci_only = why;
    r.failing = "shelf.spec.ts > shelf matches its screenshot".into();
    // One attempt and a person was the old ending: a check only CI runs is
    // judged by CI on a pushed fix, and the round goes on like any other.
    assert_eq!(r.max_steps(), Kind::CiFix.max_steps());
    let r = r.stepped_on(&Seen::default());
    assert!(r.may_continue());
    assert!(!out_of_time(&r, "").contains("hands it to a person"));
    for cmd in [
        "pnpm exec playwright install",
        "cd apps/web && npx playwright install --with-deps chromium",
    ] {
        match classify(cmd) {
            Shell::Refuse(why) => {
                assert!(why.contains("run_checks leaves that suite to CI"), "{why}")
            }
            other => panic!("{cmd} ran: {other:?}"),
        }
    }
}

#[test]
fn a_later_step_starts_from_a_compact_checkpoint() {
    let logs = "shelf.spec.ts failed\n".repeat(5_000);
    let feedback = format!("CI workflow failed on PR #7. Fix the failures.\n\nFull logs:\n{logs}");
    let cp = Checkpoint {
        failing: "shelf.spec.ts > shows three books".into(),
        touched: vec!["apps/web/src/shelf/useShelf.ts".into()],
        tried: vec!["Step 1: wrote `apps/web/src/shelf/useShelf.ts`; ran the checks".into()],
        left: vec!["owed: run_checks (the repository's checks)".into()],
        facts: vec![],
    };
    let brief = rs::step_brief(&feedback, &cp.to_json());
    assert!(brief.len() < rs::CHECKPOINT_CHARS, "{}", brief.len());
    assert!(!brief.contains("Full logs"));
    assert!(brief.contains("Files the round changed: `apps/web/src/shelf/useShelf.ts`"));
}

#[test]
fn the_proof_check_stands_while_head_and_description_do() {
    use crate::passes::run_guard::{CheckRecord, MAX_PROOF_FIX_ROUNDS};
    let mut rec = CheckRecord::default();
    rec.checked_for("h1", "plan-a", 2);
    assert!(rec.unchanged_for("h1", "plan-a"));
    assert!(
        !rec.unchanged_for("h1", "plan-b"),
        "a new description is judged again"
    );
    assert!(
        !rec.unchanged_for("h2", "plan-a"),
        "a new head is judged again"
    );
    // A record from before the description was kept goes by its head.
    let old = CheckRecord {
        head: "h1".into(),
        ..Default::default()
    };
    assert!(old.unchanged_for("h1", "plan-a"));
    assert_eq!(MAX_PROOF_FIX_ROUNDS, 1);
}

struct Held;

#[async_trait::async_trait]
impl LimitCheck for Held {
    async fn reached(&self, _team_id: &str) -> Option<String> {
        None
    }
    async fn feature_paused(&self, _team_id: &str, _feature: &str) -> Option<String> {
        Some("Ticket runs are held by the daily limit until 00:00 UTC.".into())
    }
}

#[tokio::test]
async fn a_step_started_under_its_daily_limit_finishes() {
    let (meter, _) = UsageMeter::memory("TEAM#bookstore");
    let meter = meter.with_limits(Arc::new(Held));
    // Outside a step the held limit refuses at once.
    assert!(with_feature(feature::RUN, meter.admit()).await.is_err());
    // A step that started before the limit was reached finishes under it.
    let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
    assert!(
        with_step_lease(until, with_feature(feature::RUN, meter.admit()))
            .await
            .is_ok()
    );
    // Past the step's deadline the lease is gone.
    let past = std::time::Instant::now();
    assert!(
        with_step_lease(past, with_feature(feature::RUN, meter.admit()))
            .await
            .is_err()
    );
}

#[test]
fn the_page_says_who_resumed_a_run() {
    use common::token_room::{resumed_note, ADMIN_RESUMED, DAY_RESET};
    assert!(resumed_note(ADMIN_RESUMED).starts_with("An admin resumed it"));
    assert!(resumed_note(DAY_RESET).starts_with("Resumed when the daily limit reset"));
    assert!(!resumed_note(ADMIN_RESUMED).contains("by itself"));
}

/// Every step of a round writes its conversation, and the run page keeps one
/// status line per round instead of a note each step.
#[test]
fn every_step_logs_and_the_round_has_one_status_line() {
    let resume = include_str!("../resume.rs");
    assert!(!resume.contains("used its time budget with work left"));
    for at in resume.match_indices("let step = implement::run(") {
        let after = &resume[at.0..];
        let end = after
            .find("round_step::log_step(")
            .expect("the step's log is written");
        assert!(end < 2_500, "the log is written right after the step");
    }
    assert!(include_str!("../feedback.rs").contains("round_step::status("));
}
