//! zz. A CI fix was written and its checks were cut off by the step's time.
//! A fix had one step for its checks alone, counted for the whole run. That
//! step was used on an earlier edit, so the finished fix stayed on its work
//! branch and the run ended red. Retry kept the count, so each Retry ended
//! the same way.
//!
//! Guarantee: the step for the checks belongs to the code it checks. Newer
//! edits get their own, after a Retry too, and also on a run recorded before
//! the count had a head. When the checks don't finish in a step of their
//! own, the fix is pushed with an `Unverified:` line and CI decides, unless
//! one of them had already failed.

use crate::passes::checks::{CheckKind, Step};
use crate::passes::held_fix::{HeldFix, Waiting};
use crate::passes::proof::{SandboxRecord, StepSeen};
use crate::passes::push_checks::{after_own_step, decide, red_before_stop, Gate};
use crate::passes::round::{time_up, Ended, TimeUp};

const OWED: &str = "its checks hadn't run on its last edit";

fn on(head: &str) -> Waiting {
    Waiting {
        head: head.into(),
        ..Default::default()
    }
}

fn ended(held: &HeldFix, head: &str) -> TimeUp {
    time_up(&Ended {
        files: vec!["src/cart/total.test.ts".into()],
        owed: vec!["run_checks (the repository's checks)".into()],
        by_itself: true,
        check_left: held.check_left(head),
        ..Default::default()
    })
}

#[test]
fn newer_edits_get_a_check_step_of_their_own() {
    let held = HeldFix::default().owe_checks(OWED, on("first"));
    // The same code had its step.
    assert!(matches!(ended(&held, "first"), TimeUp::Keep(_)));
    // The round went on and wrote again, in this run or after a Retry.
    assert_eq!(ended(&held, "second"), TimeUp::Check);
    let held = held.held(OWED, &[], None).owe_checks(OWED, on("second"));
    assert_eq!((held.check_steps, held.check_head.as_str()), (1, "second"));
    assert!(matches!(ended(&held, "second"), TimeUp::Keep(_)));
    assert_eq!(ended(&held, "third"), TimeUp::Check);
}

#[test]
fn a_run_recorded_before_goes_on_after_retry() {
    let old: HeldFix = serde_json::from_str(
        r#"{"repo":"acme/shop","why":"its checks hadn't run on its last edit","same":1,"checks_owed":false,"check_steps":1}"#,
    )
    .unwrap();
    assert_eq!(ended(&old, "after-retry"), TimeUp::Check);
}

#[test]
fn checks_that_never_finish_dont_keep_a_fix_from_ci() {
    let files = vec!["src/cart/total.test.ts".to_string()];
    let cut = SandboxRecord {
        refused_for_time: true,
        ..Default::default()
    };
    // Before its own step the fix waits for its checks.
    assert!(matches!(decide(&cut, &[], &files), Gate::Hold(_)));
    let Gate::Push(Some(line)) = decide(&after_own_step(cut), &[], &files) else {
        panic!("CI decides on a fix the sandbox had no time for");
    };
    assert!(line.starts_with("Unverified:"), "{line}");
    assert!(line.contains("step of their own"), "{line}");
    // A red result still holds it, and a finished run is left as it is.
    let red = SandboxRecord {
        ran: vec![CheckKind::Tests],
        steps: vec![StepSeen {
            kinds: vec![CheckKind::Tests],
            run: common::whose_failure::StepRun {
                cmd: "pnpm test".into(),
                code: 1,
                ..Default::default()
            },
        }],
        refused_for_time: true,
        ..Default::default()
    };
    assert!(matches!(
        decide(&after_own_step(red), &[], &files),
        Gate::Hold(_)
    ));
    let green = SandboxRecord {
        ran: vec![CheckKind::Tests],
        passed: vec![CheckKind::Tests],
        ..Default::default()
    };
    assert_eq!(after_own_step(green.clone()), green);
}

fn steps() -> Vec<Step> {
    [
        (
            CheckKind::Tests,
            "echo ' FAIL  src/cart/total.test.ts > adds up'; exit 1",
        ),
        (CheckKind::Typecheck, "sleep 60"),
    ]
    .into_iter()
    .map(|(k, cmd)| Step {
        kinds: vec![k],
        cmd: cmd.into(),
        scope: None,
    })
    .collect()
}

/// The check script itself, stopped while its second step runs.
#[test]
fn a_step_that_failed_before_the_stop_still_holds_the_fix() {
    use std::io::{BufRead, BufReader};
    let steps = steps();
    let mut sh = std::process::Command::new("bash")
        .arg("-c")
        .arg(crate::passes::checks::script_apart(&steps))
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("bash runs");
    let mut said = String::new();
    for line in BufReader::new(sh.stdout.take().unwrap()).lines() {
        let line = line.unwrap();
        said.push_str(&format!("{line}\n"));
        if line == "CODERHELM_SO_FAR_END" {
            break;
        }
    }
    sh.kill().unwrap();
    sh.wait().unwrap();
    let files = vec!["src/cart/total.test.ts".to_string()];
    let mut o = crate::clients::sandbox::outcome_from_log("", "STOPPED", &[]);
    o.finished = crate::passes::checks::so_far(&format!("noise\n{said}"));
    let plan = crate::passes::review_verify::Plan::default();
    let (mut record, lines) = red_before_stop(&plan, &steps, &files, &o).expect("a red step");
    assert!(lines[0].contains("FAIL (exit 1)"), "{lines:?}");
    assert!(lines[1].contains("no result"), "{lines:?}");
    // Its failures are named, so they can be compared with the code before.
    assert_eq!(
        record.holding()[0].run.failures,
        vec!["src/cart/total.test.ts > adds up"]
    );
    record.refused_for_time = true;
    let after = after_own_step(record);
    assert!(matches!(decide(&after, &[], &files), Gate::Hold(_)));
    // Only green before the stop: no result on the code.
    o.finished = "CODERHELM_STEP 1 0".into();
    assert!(red_before_stop(&plan, &steps, &files, &o).is_none());
}

/// Two builds cut off on the same code, a step red in the second. The next
/// look at that code starts no build, and the red step still counts.
#[test]
fn a_red_step_stands_when_the_same_code_is_not_checked_again() {
    use crate::clients::sandbox::{blocked_by, counted, outcome_from_log, RecordChange};
    use crate::clients::sandbox::{stall_from_log, StallKind};
    let steps = steps();
    let files = vec!["src/cart/total.test.ts".to_string()];
    let plan = crate::passes::review_verify::Plan::default();
    let red = "CODERHELM_STEP 1 1\nCODERHELM_SO_FAR 1 1 tests\nFAIL src/cart/total.test.ts > adds up\nCODERHELM_SO_FAR_END\n";
    let cut = |log: &str| {
        let mut o = outcome_from_log("", "STOPPED", &[]);
        o.broken = false;
        o.stall = Some(stall_from_log(StallKind::Deadline, log));
        o.finished = crate::passes::checks::so_far(log);
        o
    };
    let (RecordChange::Keep(first), _) = counted(None, cut(""), "fix") else {
        panic!("kept")
    };
    let (RecordChange::Keep(second), o) = counted(Some(first), cut(red), "fix") else {
        panic!("kept")
    };
    assert!(red_before_stop(&plan, &steps, &files, &o).is_some());
    let again = blocked_by(Some(second.clone()), "fix").expect("no third build");
    let (record, _) = red_before_stop(&plan, &steps, &files, &again).expect("still red");
    assert!(matches!(
        decide(&after_own_step(record), &[], &files),
        Gate::Hold(_)
    ));
    assert!(blocked_by(Some(second), "newer fix").is_none());
}

/// A step red on this code in the coder's own check. The step for the checks
/// alone gives no result: its build never starts, is cut off before anything
/// ends, or breaks. The red step holds the fix all the same, and says nothing
/// about newer code.
#[test]
fn a_red_step_stands_when_the_check_step_gives_no_result() {
    use crate::clients::sandbox::source_key;
    use crate::passes::push_checks::red_stands;
    let steps = steps();
    let files = vec!["src/cart/total.test.ts".to_string()];
    let plan = crate::passes::review_verify::Plan::default();
    let mut o = crate::clients::sandbox::outcome_from_log("", "STOPPED", &[]);
    o.finished = "CODERHELM_STEP 1 1".into();
    let (mut was, _) = red_before_stop(&plan, &steps, &files, &o).expect("a red step");
    was.refused_for_time = true;
    was.on = source_key("run", "fix");
    let owed = |not_started| {
        after_own_step(SandboxRecord {
            refused_for_time: true,
            not_started,
            ..Default::default()
        })
    };
    let broken = SandboxRecord {
        failure: Some("the build printed no result".into()),
        ..Default::default()
    };
    for now in [owed(true), owed(false), broken] {
        assert!(matches!(decide(&now, &[], &files), Gate::Push(_)));
        let (held, stands) = red_stands(now.clone(), &was, &source_key("run", "fix"));
        assert!(stands);
        assert!(matches!(decide(&held, &[], &files), Gate::Hold(_)));
        let (newer, stands) = red_stands(now.clone(), &was, &source_key("run", "newer"));
        assert!(!stands);
        assert_eq!(newer, now);
    }
    // A result on the code replaces the earlier one.
    let green = SandboxRecord {
        ran: vec![CheckKind::Tests],
        passed: vec![CheckKind::Tests],
        ..Default::default()
    };
    let (now, stands) = red_stands(green.clone(), &was, &source_key("run", "fix"));
    assert!(!stands && now == green);
}

/// A build cut off before anything ended keeps what an earlier one had
/// finished on the same code.
#[test]
fn an_empty_stop_keeps_what_had_finished() {
    use crate::clients::sandbox::{counted, outcome_from_log, RecordChange};
    use crate::clients::sandbox::{stall_from_log, StallKind};
    let cut = |finished: &str| {
        let mut o = outcome_from_log("", "STOPPED", &[]);
        o.broken = false;
        o.stall = Some(stall_from_log(StallKind::Deadline, ""));
        o.finished = finished.into();
        o
    };
    let red = "CODERHELM_STEP 1 1";
    let (RecordChange::Keep(first), _) = counted(None, cut(red), "fix") else {
        panic!("kept")
    };
    let (RecordChange::Keep(same), _) = counted(Some(first.clone()), cut(""), "fix") else {
        panic!("kept")
    };
    assert_eq!(same.finished, red);
    let (RecordChange::Keep(newer), _) = counted(Some(first), cut(""), "newer fix") else {
        panic!("kept")
    };
    assert_eq!(newer.finished, "");
}

/// A finished run says a failed step's output once.
#[test]
fn a_finished_run_says_a_failure_once() {
    let steps = vec![Step {
        kinds: vec![CheckKind::Tests],
        cmd: "echo 'config not found'; exit 2".into(),
        scope: None,
    }];
    let out = std::process::Command::new("bash")
        .arg("-c")
        .arg(crate::passes::checks::script_apart(&steps))
        .output()
        .expect("bash runs");
    let out = String::from_utf8_lossy(&out.stdout).to_string();
    let said = crate::passes::checks::said_once(&out);
    assert_eq!(out.matches("config not found").count(), 2, "{out}");
    assert_eq!(said.matches("config not found").count(), 1, "{said}");
    assert_eq!(crate::passes::checks::step_results(&said, 1), vec![Some(2)]);
}

#[test]
fn checks_that_never_started_are_said_as_that() {
    let none = SandboxRecord {
        refused_for_time: true,
        not_started: true,
        ..Default::default()
    };
    let why = after_own_step(none).failure.unwrap();
    assert!(why.contains("couldn't be started"), "{why}");
}

#[test]
fn retry_starts_the_counts_again_and_keeps_the_fix() {
    let red = vec!["total is 3".to_string()];
    let held = HeldFix::default()
        .owe_checks(OWED, on("first"))
        .held("the tests fail", &red, None)
        .held("the tests fail", &red, None);
    assert!(held.stuck());
    let again = held.retried();
    assert_eq!(again.why, "the tests fail");
    assert!(again.check_left("first"));
    assert!(!again.held("the tests fail", &red, None).stuck());
}

#[test]
fn the_check_step_and_the_round_use_both() {
    let step = include_str!("../implement.rs");
    assert!(step.contains("push_checks::after_own_step(sandbox)"));
    assert!(step.contains("push_checks::red_stands(sandbox, &waiting.sandbox, &source)"));
    assert_eq!(step.matches(".on = source.clone();").count(), 3);
    let round = include_str!("../resume.rs");
    assert!(round.contains("held.check_left(&head)"));
    assert!(round.contains("&held.retried()"));
}
