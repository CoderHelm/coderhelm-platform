//! zz. A round fixing CI lost its fix, its next step found nothing to change,
//! and the run ended as done with CI still red. On the way there, a step that
//! broke had taken the branch with the work along, and the steps after it were
//! never told what held the fix: that stood after CI's logs, and was cut off
//! with them.
//!
//! Guarantee, replayed from the queue message on (an invented storefront;
//! nothing from a real run): a round that changed nothing while CI is red goes
//! back to the checks, and the next one is told to take another way. When that
//! changes nothing either, the run says what fails and is never called done. A
//! step that breaks leaves the work it saved to the next one. Every step is
//! told what was said after the logs. A fix whose checks turn red in the
//! round's last step gets one more step that starts from that red.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use common::round_step::Checkpoint;
use common::run_round;
use common::whose_failure::StepRun;
use serde_json::{json, Value};

use super::zz_b_retry_puts_the_fix_back::{writes_code, Shop, Step, BRANCH, REPO};
use super::zz_e_a_held_fix_is_checked_first::{
    before_the_push, ended_held, looks, not_on_the_pull_request, shop_with, uses_its_attempts,
    CART, FIX, RED,
};
use crate::passes::checks::CheckKind;
use crate::passes::held_fix::{held_first, to_record, HeldFix, Waiting, FIELD};
use crate::passes::proof::{SandboxRecord, StepSeen};
use crate::replay_local::{asks_for_tools, deep, streamed};

/// A round waits for its next step, `attempt`, with `feedback` and what holds
/// its fix.
fn parks(r: &Shop, attempt: u32, feedback: &str, held: &HeldFix) {
    let now = chrono::Utc::now();
    let base = r.git.lock().unwrap().head();
    let stands = Checkpoint {
        tried: vec!["Step 1: read the cart".into()],
        ..Default::default()
    };
    r.waits(json!({
        // Every CI fix round starts with this on the record.
        "ci_last": "failed",
        (FIELD): to_record(held),
        (run_round::FIELD): {
            "kind": "ci_fix", "number": 1, "attempt": attempt, "state": "pending",
            "started_at": now.to_rfc3339(),
            "deadline_at": (now + chrono::Duration::hours(1)).to_rfc3339(),
            "base_sha": base, "wip_branch": run_round::wip_branch(BRANCH), "scoped": true,
            "checkpoint": stands.to_json(), "feedback": feedback}}));
}

/// The branch of the round's fix, as GitHub has it.
fn wip_head(r: &Shop) -> String {
    let at = format!("{REPO}/git/refs/heads/{}", run_round::wip_branch(BRANCH));
    let at = r.git.lock().unwrap().answer("GET", &at, b"").1;
    at["object"]["sha"].as_str().unwrap().to_string()
}

/// How many steps put a coding model to work, also after the branch moved.
fn starts(r: &Shop) -> usize {
    let steps = r.steps.lock().unwrap();
    let new = |s: &&Step| {
        let Step::Model(asked) = s else { return false };
        let req: Value = serde_json::from_str(asked).unwrap();
        let said = req["messages"].as_array().unwrap();
        writes_code(&req) && said.iter().all(|m| m["role"] != "assistant")
    };
    steps.iter().filter(new).count()
}

fn row(r: &Shop) -> Value {
    r.aws.store.rows("runs").remove(0)
}

fn writes_the_fix() -> String {
    asks_for_tools(&[
        (
            "write_file",
            json!({"path": CART, "content": FIX, "message": "List the names",
                   "reason": "The test asks for the names."}),
        ),
        ("run_checks", json!({})),
    ])
}

#[test]
fn a_round_that_changed_nothing_is_no_end() {
    deep(|| async {
        let mut r = shop_with(false, Arc::new(AtomicBool::new(false))).await;
        parks(&r, 2, "Fix the failing test.", &HeldFix::default());
        // It finds the fix only when it is told to work another way.
        *r.coder.lock().unwrap() = Some(Box::new(|req| {
            let said = req["messages"].to_string();
            if said.contains("tool_result") {
                return streamed("The cart lists its lines by name.");
            }
            if !said.contains("Do not repeat their approach") {
                return streamed("I found nothing to change.");
            }
            writes_the_fix()
        }));
        r.time_passes();
        r.resume(r.look()).await;
        assert_eq!(row(&r)["status"], "awaiting_ci", "{}", r.story());
        r.go_on(6).await;
        assert!(
            before_the_push(&r).1,
            "no other way was taken\n{}",
            r.story()
        );
        let on = r.git.lock().unwrap().read(BRANCH, CART);
        assert_eq!(on.as_deref(), Some(FIX));
    });
}

#[test]
fn rounds_that_keep_changing_nothing_end_with_what_fails() {
    deep(|| async {
        let mut r = shop_with(false, Arc::new(AtomicBool::new(false))).await;
        parks(&r, 2, "Fix the failing test.", &HeldFix::default());
        *r.coder.lock().unwrap() = Some(Box::new(|_| streamed("I found nothing to change.")));
        looks(&mut r).await;
        r.go_on(12).await;
        assert!(starts(&r) > 1, "nothing else was tried\n{}", r.story());
        let row = row(&r);
        assert_eq!(row["status"], "failed", "{}", r.story());
        let why = row["error_message"].as_str().unwrap();
        assert!(
            why.contains("CI is failing") && why.contains("e2e"),
            "{why}"
        );
        // Nothing more comes of it, so the pull request is no draft that waits
        // for more: it is open for review with the red check named on it.
        let git = r.git.lock().unwrap();
        let pull = git.pull.as_ref().unwrap();
        assert!(!pull.draft, "{}", pull.body);
        for said in ["CI is failing", "`e2e`"] {
            assert!(pull.body.contains(said), "{said}: {}", pull.body);
        }
    });
}

/// Every attempt writes its fix and then breaks: the next one goes on from
/// what is on the branch, and so does the round after them.
#[test]
fn a_step_that_breaks_leaves_its_work() {
    deep(|| async {
        let mut r = shop_with(false, Arc::new(AtomicBool::new(false))).await;
        let breaks = Arc::new(AtomicBool::new(true));
        let broken = breaks.clone();
        *r.coder.lock().unwrap() = Some(Box::new(move |req| {
            if !req["messages"].to_string().contains("tool_result") {
                return writes_the_fix();
            }
            let said = streamed("The cart lists its lines by name.");
            if broken.load(Ordering::SeqCst) {
                return said.replace("end_turn", "refusal");
            }
            said
        }));
        uses_its_attempts(&mut r).await;
        not_on_the_pull_request(&r);
        let wip = run_round::wip_branch(BRANCH);
        let on = r.git.lock().unwrap().read(&wip, CART);
        assert_eq!(on.as_deref(), Some(FIX), "{}", r.story());
        let (asked, _) = before_the_push(&r);
        let next = asked
            .iter()
            .find(|a| a.contains("This is CI fix attempt 2"))
            .unwrap_or_else(|| panic!("no second attempt\n{}", r.story()));
        assert!(next.contains("is on this branch and was not pushed"));
        assert!(!next.contains("No earlier attempt put a change"));
        breaks.store(false, Ordering::SeqCst);
        looks(&mut r).await;
        let on = r.git.lock().unwrap().read(BRANCH, CART);
        assert_eq!(on.as_deref(), Some(FIX), "it never landed\n{}", r.story());
    });
}

/// The fix on the round's branch, red on `RED`.
fn red_on(head: String) -> HeldFix {
    let tests = StepSeen {
        kinds: vec![CheckKind::Tests],
        run: StepRun {
            cmd: "npm test".into(),
            code: 1,
            failures: vec![RED.into()],
            ..Default::default()
        },
    };
    HeldFix {
        repo: "fernway/shop".into(),
        why: "`npm test` failed on it".into(),
        failures: vec![RED.into()],
        same: 1,
        again_head: head.clone(),
        red_on: Some(Waiting {
            head,
            sandbox: SandboxRecord {
                ran: vec![CheckKind::Tests],
                steps: vec![tests],
                ..Default::default()
            },
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[test]
fn a_later_step_is_told_the_red_that_stands_after_the_logs() {
    deep(|| async {
        let mut r = shop_with(true, Arc::new(AtomicBool::new(true))).await;
        *r.coder.lock().unwrap() = Some(Box::new(|_| streamed("I found nothing to change.")));
        let held = red_on(wip_head(&r));
        let logs = run_round::logs_part(&"a line of the log\n".repeat(500));
        let said = "\n\nPR review comments:\nKeep the name of the total.";
        let feedback = held_first(&format!("Fix the failing test.{logs}{said}"), &held);
        parks(&r, 2, &feedback, &held);
        looks(&mut r).await;
        let (asked, _) = before_the_push(&r);
        let first = asked.first().expect("nobody worked on it");
        for told in [
            RED,
            "Call run_checks before you change anything",
            "Keep the name of the total.",
        ] {
            assert!(first.contains(told), "{told}: {first}");
        }
        assert!(!first.contains("a line of the log"));
    });
}

#[test]
fn a_red_in_the_last_step_gets_a_step_that_sees_it() {
    deep(|| async {
        let mut r = shop_with(true, Arc::new(AtomicBool::new(true))).await;
        *r.coder.lock().unwrap() = Some(Box::new(|_| streamed("I found nothing to change.")));
        // Its checks run first, with no model asked, in the last step it has.
        let held = HeldFix {
            repo: "fernway/shop".into(),
            why: "its checks hadn't run on its last edit".into(),
            recheck: Some(String::new()),
            ..Default::default()
        };
        parks(
            &r,
            2 * run_round::CI_FIX_MAX_STEPS,
            "Fix the failing test.",
            &held,
        );
        looks(&mut r).await;
        r.go_on(8).await;
        let (asked, _) = before_the_push(&r);
        let first = asked
            .first()
            .unwrap_or_else(|| panic!("given up unseen\n{}", r.story()));
        assert!(first.contains(RED), "{first}");
        // Once: nothing came of it, and the round ends with its fix kept.
        assert_eq!(starts(&r), 1, "{}", r.story());
        not_on_the_pull_request(&r);
        ended_held(&r);
    });
}

/// A step wrote its fix, saw its checks fail and broke before anything was
/// kept of that. The next one says it is done and runs nothing: the fix is
/// checked by code, never pushed as one no sandbox could check. So on every
/// way the next step comes: the next attempt, the run's next look, and the
/// next step of a parked round.
#[test]
fn work_without_a_result_is_never_pushed_unchecked() {
    for way in ["attempt", "look", "parked"] {
        deep(move || async move {
            let red = Arc::new(AtomicBool::new(true));
            let mut r = shop_with(way == "parked", red).await;
            let breaks = Arc::new(AtomicBool::new(true));
            let broken = breaks.clone();
            *r.coder.lock().unwrap() = Some(Box::new(move |req| {
                if !broken.load(Ordering::SeqCst) {
                    return streamed("The cart lists its lines by name.");
                }
                if !req["messages"].to_string().contains("tool_result") {
                    return writes_the_fix();
                }
                if way == "attempt" {
                    broken.store(false, Ordering::SeqCst);
                }
                streamed("Done.").replace("end_turn", "refusal")
            }));
            if way == "look" {
                uses_its_attempts(&mut r).await;
            }
            if way == "parked" {
                parks(&r, 2, "Fix the failing test.", &HeldFix::default());
            }
            if way != "attempt" {
                breaks.store(false, Ordering::SeqCst);
            }
            looks(&mut r).await;
            r.go_on(4).await;
            not_on_the_pull_request(&r);
            assert!(!r.aws.store.builds().is_empty(), "{way}: nothing ran");
            let wip = run_round::wip_branch(BRANCH);
            let on = r.git.lock().unwrap().read(&wip, CART);
            assert_eq!(on.as_deref(), Some(FIX), "{way}: {}", r.story());
        });
    }
}

/// The same with checks that pass: they are all it waited for.
#[test]
fn work_without_a_result_lands_once_its_checks_pass() {
    deep(|| async {
        let mut r = shop_with(true, Arc::new(AtomicBool::new(false))).await;
        *r.coder.lock().unwrap() = Some(Box::new(|_| streamed("It is done.")));
        parks(&r, 2, "Fix the failing test.", &HeldFix::default());
        looks(&mut r).await;
        assert!(!r.aws.store.builds().is_empty(), "its checks never ran");
        let on = r.git.lock().unwrap().read(BRANCH, CART);
        assert_eq!(on.as_deref(), Some(FIX), "{}", r.story());
    });
}

/// The round's last look breaks: the fix is held as before it, for what held
/// it, and no landing is blamed.
#[test]
fn a_last_look_that_breaks_ends_as_held() {
    deep(|| async {
        let r = shop_with(true, Arc::new(AtomicBool::new(true))).await;
        *r.coder.lock().unwrap() = Some(Box::new(|_| {
            streamed("Done.").replace("end_turn", "refusal")
        }));
        let mut held = red_on(wip_head(&r));
        assert!(held.last_look());
        parks(
            &r,
            2 * run_round::CI_FIX_MAX_STEPS + 1,
            "Fix the failing test.",
            &held,
        );
        r.time_passes();
        r.resume(r.look()).await;
        assert_eq!(starts(&r), 1, "{}", r.story());
        not_on_the_pull_request(&r);
        let (row, _) = ended_held(&r);
        assert_ne!(row["status"], "completed", "{}", r.story());
        let said = row[run_round::INCOMPLETE_FIELD].to_string();
        assert!(said.contains("`npm test` failed on it"), "{said}");
        assert!(!said.contains("couldn't land"), "{said}");
    });
}

/// The last step mends what the fix was held on and its checks pass, but
/// GitHub refuses the landing. What held the code before it is no reason any
/// more: the fault is, and the run takes its one further try.
#[test]
fn a_mended_fix_whose_landing_failed_is_not_held_on_its_old_red() {
    deep(|| async {
        let red = Arc::new(AtomicBool::new(true));
        let mut r = shop_with(true, red.clone()).await;
        const MENDED: &str =
            "export const summary = (c: Cart) => c.lines.map((l) => l.name.trim());\n";
        *r.coder.lock().unwrap() = Some(Box::new(move |req| {
            if req["messages"].to_string().contains("tool_result") {
                return streamed("The cart lists its lines by name.");
            }
            red.store(false, Ordering::SeqCst);
            asks_for_tools(&[
                (
                    "write_file",
                    json!({"path": CART, "content": MENDED, "message": "Trim the names",
                           "reason": "The test asks for the names."}),
                ),
                ("run_checks", json!({})),
            ])
        }));
        parks(
            &r,
            2 * run_round::CI_FIX_MAX_STEPS,
            "Fix the failing test.",
            &red_on(wip_head(&r)),
        );
        let lands = format!("/git/refs/heads/{BRANCH}");
        r.git.lock().unwrap().refuses = Some(Box::leak(lands.into_boxed_str()));
        r.time_passes();
        r.resume(r.look()).await;
        not_on_the_pull_request(&r);
        let wip = run_round::wip_branch(BRANCH);
        let on = r.git.lock().unwrap().read(&wip, CART);
        assert_eq!(on.as_deref(), Some(MENDED), "{}", r.story());
        // The run goes on, so what stopped the round is in its notes.
        let said = r.story();
        assert!(said.contains("couldn't land on the pull request"), "{said}");
        assert!(!said.contains("`npm test` failed on it"), "{said}");
        let row = row(&r);
        assert_eq!(row["red_redrives"], json!(1), "{said}");
        assert_eq!(row["status"], "awaiting_ci", "{said}");
        // GitHub takes it again: that one try lands what was kept.
        r.git.lock().unwrap().refuses = None;
        r.go_on(8).await;
        let on = r.git.lock().unwrap().read(BRANCH, CART);
        assert_eq!(on.as_deref(), Some(MENDED), "never landed\n{}", r.story());
    });
}

/// Nothing but its checks holds the fix, and the last step breaks before
/// they run: that is what the run says.
#[test]
fn a_fix_that_only_waits_for_its_checks_ends_as_held() {
    deep(|| async {
        let r = shop_with(true, Arc::new(AtomicBool::new(false))).await;
        *r.coder.lock().unwrap() = Some(Box::new(|_| {
            streamed("Done.").replace("end_turn", "refusal")
        }));
        let held = HeldFix {
            repo: "fernway/shop".into(),
            ..Default::default()
        };
        parks(
            &r,
            2 * run_round::CI_FIX_MAX_STEPS,
            "Fix the failing test.",
            &held,
        );
        r.time_passes();
        r.resume(r.look()).await;
        not_on_the_pull_request(&r);
        let (row, _) = ended_held(&r);
        let said = row[run_round::INCOMPLETE_FIELD].to_string();
        assert!(said.contains("its checks haven't run yet"), "{said}");
    });
}

/// What held a fix holds the code it was seen on, and no other.
#[test]
fn a_reason_holds_only_the_code_it_was_seen_on() {
    let fix = red_on("abc".into());
    assert_eq!(
        fix.holds_at("abc").as_deref(),
        Some("`npm test` failed on it")
    );
    assert_eq!(fix.holds_at("def"), None);
    assert_eq!(fix.holds_at(""), None);
    // A result that passed and only waits to be pushed holds nothing.
    let green = Waiting {
        head: "def".into(),
        ..Default::default()
    };
    assert_eq!(fix.clone().owe_push(green.clone()).holds_at("def"), None);
    let owed = fix.owe_checks("its checks had no time", green);
    assert_eq!(
        owed.holds_at("def").as_deref(),
        Some("its checks had no time")
    );
}

/// One look past the round's steps, and none for what held it twice.
#[test]
fn the_last_look_is_one() {
    let mut fix = red_on("abc".into());
    assert!(fix.last_look() && !fix.last_look());
    let mut next = fix.clone().begin("fernway/shop", &[], "", &[], true);
    assert!(next.last_look(), "a new round has its own");
    assert!(fix.clone().retried().last_look());
    fix = red_on("abc".into()).held("`npm test` failed on it", &[RED.into()], None);
    assert!(!fix.last_look());
}

/// The first step of a round that is cut off by its time leaves what it owes
/// and what it settled to the next one, as the later steps do.
#[test]
fn a_first_step_cut_off_by_time_leaves_what_it_owes() {
    let src = include_str!("../resume.rs");
    let cut = src.find("Out of its budget with work left").unwrap();
    let cut = &src[cut..];
    let parked = cut.find("park_round(").unwrap();
    for left in [
        "owed_first(&ci_round.feedback, &result.owed)",
        "run_round::settled_first(",
    ] {
        assert!(cut.find(left).unwrap() < parked, "{left}");
    }
}
