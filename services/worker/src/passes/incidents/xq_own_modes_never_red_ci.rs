//! xq. A front-end fix's pull request also listed three shell scripts of
//! the repository's CI as files it changed (a cleanup script, a stub
//! command its tests put on the path, and the test that runs it). Merging
//! the base into the branch had dropped their executable bit, before file
//! modes were kept (`xl`). The pull request's script tests failed while
//! the base stayed green on them. The fix rounds ran `chmod +x` in the
//! sandbox, called `restore_file` on the scripts again and again, and
//! deleted and wrote them again in a batch write: none of it reached the
//! mode, since the sandbox works on a copy and the restore wrote every file
//! plain. After five rounds the run ended failed on red CI and was handed
//! to a person, for a cause CoderHelm made itself.
//!
//! Why: `restore_file` took the bytes from the ref and the mode from the
//! branch, which had already lost it; no tool set a mode at all; nothing
//! compared the pull request's modes with the base when its checks were red
//! and the base's green; and the repair sweep of `xl` compared each
//! CoderHelm commit with its parent only, where a delete and a write again
//! show no drop, read runs through the description catch-up's picks (which
//! skip runs in flight and every run whose description was rebuilt), and
//! never set a failed run going again.
//!
//! Guarantee: a red check that is green on the base first gets the mode
//! diagnosis: every file the pull request changes is compared with the
//! merge base, and an executable, link or submodule CoderHelm's commits
//! turned into a plain file is put back in one commit with no model round.
//! What can't be put back yet is CoderHelm's own problem, alerted and
//! tried again, never a hand-off. `restore_file` restores the mode with
//! the bytes; `set_mode` sets a file's executable bit as a commit and
//! refuses links and submodules; a sandbox `chmod` says it never reaches
//! the commit. The repair sweep compares with the base too, reads runs of
//! every status a pull request can still be open under (failed first), and
//! resumes a run that ended on red CI once its modes are back.

use std::collections::{HashMap, HashSet};

use super::fixture::fn_src;
use crate::clients::git_mode::{self, Want, EXECUTABLE, FILE, SUBMODULE, SYMLINK};
use crate::clients::github::GitEntry;
use crate::passes::mode_repair::{self, ModeFix};

const CLEANUP: &str = "ops/ci/cleanup-env.sh";
const STUB: &str = "ops/ci/test/bin/cloudctl";
const SPEC: &str = "ops/ci/test/cleanup-env.test.sh";
const PAGE: &str = "web/src/pages/plans.tsx";

fn entry(mode: &str, sha: &str) -> GitEntry {
    GitEntry {
        mode: mode.to_string(),
        kind: "blob".to_string(),
        sha: sha.to_string(),
    }
}

fn tree(entries: &[(&str, GitEntry)]) -> HashMap<String, GitEntry> {
    entries
        .iter()
        .map(|(p, e)| (p.to_string(), e.clone()))
        .collect()
}

const RESUME: &str = include_str!("../resume.rs");
const REPAIR: &str = include_str!("../mode_repair.rs");

/// The replay: the merge base had the three scripts executable; a merge
/// commit dropped the bit, a fix round deleted the scripts and the next
/// wrote them again as plain files. Commit by commit, the delete and the
/// write show no drop; against the base, all three are plain files that
/// were executables, and the diagnosis puts each back in one commit.
#[test]
fn a_red_check_from_dropped_modes_is_fixed_by_a_mode_commit_not_handed_off() {
    // Commit by commit: a delete (the path gone after it) and a write again
    // (the path new before it) are no drop.
    let deleted = (
        "d1".to_string(),
        true,
        tree(&[(CLEANUP, entry(EXECUTABLE, "a1"))]),
        HashMap::new(),
    );
    let rewritten = (
        "d2".to_string(),
        true,
        HashMap::new(),
        tree(&[(CLEANUP, entry(FILE, "a1"))]),
    );
    assert!(mode_repair::drops_of(&[deleted, rewritten]).is_empty());

    // Against the merge base: the whole cause.
    let base = tree(&[
        (CLEANUP, entry(EXECUTABLE, "a1")),
        (STUB, entry(EXECUTABLE, "b1")),
        (SPEC, entry(EXECUTABLE, "c1")),
        (PAGE, entry(FILE, "p1")),
    ]);
    let head = tree(&[
        (CLEANUP, entry(FILE, "a1")),
        (STUB, entry(FILE, "b1")),
        (SPEC, entry(FILE, "c1")),
        (PAGE, entry(FILE, "p2")),
    ]);
    let changed: Vec<String> = [CLEANUP, STUB, SPEC, PAGE].map(String::from).to_vec();
    let r = mode_repair::base_plan(&changed, &base, &head, &HashSet::new());
    assert!(r.left.is_empty(), "{:?}", r.left);
    let restored: Vec<(&str, &str, &str)> = r
        .restored
        .iter()
        .map(|(p, e)| (p.as_str(), e.mode.as_str(), e.sha.as_str()))
        .collect();
    assert_eq!(
        restored,
        vec![
            (CLEANUP, EXECUTABLE, "a1"),
            (STUB, EXECUTABLE, "b1"),
            (SPEC, EXECUTABLE, "c1"),
        ]
    );
    // One commit, named, with nothing but modes in it.
    let message = git_mode::restore_message(&r.restored);
    assert!(message.starts_with(git_mode::RESTORE_MESSAGE), "{message}");
    let line = mode_repair::page_line(&mode_repair::Repaired {
        commit: Some("0123456789".into()),
        ..r.clone()
    })
    .unwrap();
    assert!(
        line.contains(CLEANUP) && line.contains("an executable file"),
        "{line}"
    );

    // A second look at the repaired head finds nothing.
    let fixed: HashMap<String, GitEntry> = r.restored.iter().cloned().collect();
    let mut after = head.clone();
    after.extend(fixed);
    assert_eq!(
        mode_repair::base_plan(&changed, &base, &after, &HashSet::new()),
        mode_repair::Repaired::default()
    );

    // In the CI loop: a red check green on the base gets the diagnosis
    // before the content-gap read and the stall check spend anything, and
    // the hand-off itself asks it first.
    let run = fn_src(RESUME, "pub async fn run(");
    let diag = run
        .find("mode_cause(")
        .expect("the CI loop runs the diagnosis");
    assert!(
        run.find("failing_wf.iter().any(|c| !on_base.contains(c))")
            .unwrap()
            < diag
    );
    assert!(diag < run.find("check_and_record_stall(").unwrap());
    let hand_off = fn_src(RESUME, "async fn hand_off_red_ci(");
    assert!(
        hand_off.find("mode_cause(").unwrap() < hand_off.find("record_ci_outcome(").unwrap(),
        "the hand-off asks the diagnosis before it records anything"
    );
    // What the diagnosis does: a commit and a wait on CI, or CoderHelm's
    // own problem tried again; never a failed run.
    // `mode_cause` acts on the diagnosis `read_modes` makes (the one
    // the multi-repository loop shares).
    let cause = format!(
        "{}{}",
        fn_src(RESUME, "async fn mode_cause("),
        fn_src(RESUME, "async fn read_modes(")
    );
    for part in [
        "mr::on_red(",
        "own_problems::record(",
        "set_run_awaiting_ci(",
        "send_delayed_resume(",
    ] {
        assert!(cause.contains(part), "{part}");
    }
    for never in ["Stop::RedCi", "finish_", "FAILED", "wait_on_person"] {
        assert!(!cause.contains(never), "{never}");
    }
    let on_red = fn_src(REPAIR, "pub async fn on_red(");
    assert!(on_red.contains("write_restore("));
    assert!(matches!(ModeFix::Nothing, ModeFix::Nothing));
}

/// A path a person changed on the branch is theirs: left, with why. A path
/// the head made executable, or one the base never had, is no drop.
#[test]
fn a_persons_change_is_left_and_new_modes_are_not_drops() {
    let base = tree(&[(CLEANUP, entry(EXECUTABLE, "a1"))]);
    let head = tree(&[(CLEANUP, entry(FILE, "a2"))]);
    let people: HashSet<String> = [CLEANUP.to_string()].into();
    let r = mode_repair::base_plan(&[CLEANUP.to_string()], &base, &head, &people);
    assert!(r.restored.is_empty());
    assert!(
        r.left[0].contains("a person's commit changed it"),
        "{:?}",
        r.left
    );

    assert_eq!(
        git_mode::against_base(
            PAGE,
            Some(&entry(FILE, "p1")),
            Some(&entry(EXECUTABLE, "p1")),
            false
        ),
        git_mode::Repair::Fine
    );
    assert_eq!(
        git_mode::against_base(PAGE, None, Some(&entry(FILE, "p1")), false),
        git_mode::Repair::Fine
    );
    // A link the head turned into a file comes back as the base has it.
    let link = entry(SYMLINK, "l1");
    assert_eq!(
        git_mode::against_base("ops/current", Some(&link), Some(&entry(FILE, "l9")), false),
        git_mode::Repair::Restore(link)
    );
}

/// `restore_file` restores the mode with the bytes: an executable comes
/// back executable, and a link whose text came back exactly is a link
/// again. Both executors' restores call it.
#[test]
fn restore_file_keeps_the_mode_of_the_ref_it_restores_from() {
    let plain = entry(FILE, "a1");
    let at_base = entry(EXECUTABLE, "a1");
    assert_eq!(
        git_mode::mode_move(CLEANUP, Some(&plain), Want::Like(Some(&at_base)), true),
        Ok(Some(entry(EXECUTABLE, "a1")))
    );
    // Already right: nothing to commit.
    assert_eq!(
        git_mode::mode_move(CLEANUP, Some(&at_base), Want::Like(Some(&at_base)), true),
        Ok(None)
    );
    let link = entry(SYMLINK, "l1");
    assert_eq!(
        git_mode::mode_move(
            "ops/current",
            Some(&entry(FILE, "l1")),
            Want::Like(Some(&link)),
            true
        ),
        Ok(Some(link.clone()))
    );
    assert!(git_mode::mode_move(
        "ops/current",
        Some(&entry(FILE, "l2")),
        Want::Like(Some(&link)),
        true
    )
    .is_err());

    for (name, src) in [
        ("implement.rs", include_str!("../implement.rs")),
        ("feedback.rs", include_str!("../feedback.rs")),
    ] {
        let at = src.find("\"restore_file\" => {").expect(name);
        let arm = &src[at..at
            + src[at..]
                .find("super::mode_repair::SET_MODE =>")
                .expect(name)];
        assert!(arm.contains("mode_repair::restore_mode("), "{name}");
        assert!(
            src.contains("super::mode_repair::set_mode_tool()"),
            "{name}"
        );
    }
}

/// `set_mode` sets a file's executable bit and nothing else: a symbolic
/// link or a submodule is refused, on the branch or at the ref. A sandbox
/// `chmod` says it never reaches the commit and names `set_mode`.
#[test]
fn set_mode_refuses_links_and_chmod_points_to_it() {
    let link = entry(SYMLINK, "l1");
    let why =
        git_mode::mode_move("ops/current", Some(&link), Want::Executable(true), false).unwrap_err();
    assert!(why.contains("a symbolic link"), "{why}");
    let sub = GitEntry {
        mode: SUBMODULE.to_string(),
        kind: "commit".to_string(),
        sha: "s1".to_string(),
    };
    assert!(
        git_mode::mode_move("vendor/kit", Some(&sub), Want::Executable(false), false)
            .unwrap_err()
            .contains("a submodule")
    );
    // A file is never made a link by a mode, outside a restore.
    assert!(git_mode::mode_move(
        "ops/current",
        Some(&entry(FILE, "l1")),
        Want::Like(Some(&link)),
        false
    )
    .is_err());
    assert_eq!(
        git_mode::mode_move(
            CLEANUP,
            Some(&entry(FILE, "a1")),
            Want::Executable(true),
            false
        ),
        Ok(Some(entry(EXECUTABLE, "a1")))
    );

    let tool = mode_repair::set_mode_tool();
    assert_eq!(tool.name, "set_mode");
    assert!(tool.description.contains("does NOT reach the commit"));
    assert_eq!(
        common::tool_registry::builtin("set_mode"),
        Some(common::tool_registry::Risk::Write)
    );
    match common::coder_shell::classify(&format!("chmod +x {CLEANUP}")) {
        common::coder_shell::Shell::Refuse(why) => {
            assert!(
                why.contains("doesn't reach the commit") && why.contains("set_mode"),
                "{why}"
            )
        }
        other => panic!("{other:?}"),
    }
}

/// The repair sweep reads failed runs (failed first) and runs in flight,
/// never a run a person ended, a merged, retried or archived one; it no
/// longer takes the description catch-up's picks, reads every pull request
/// once more for the base comparison, and resumes a run that ended on red
/// CI once its modes are back.
#[test]
fn the_sweep_reaches_failed_runs_and_resumes_them() {
    use common::run_status as rs;
    for s in [
        rs::FAILED,
        rs::RUNNING,
        rs::AWAITING_CI,
        rs::COMPLETED,
        rs::NEEDS_INPUT,
    ] {
        assert!(mode_repair::reads(s), "{s}");
    }
    for s in [
        rs::CANCELLED,
        rs::CLOSED,
        rs::MERGED,
        rs::RETRIED,
        rs::ARCHIVED,
    ] {
        assert!(!mode_repair::reads(s), "{s}");
    }
    let sweep = fn_src(REPAIR, "pub async fn sweep(");
    assert!(sweep.contains("picks(all, PER_TEAM, MAX_PRS)"));
    assert!(!sweep.contains("catch_up_picks"));
    assert!(sweep.contains("resume_after_mode_repair("));
    assert_eq!(mode_repair::VERSION, "2");
    let one = fn_src(REPAIR, "pub async fn repair_one(");
    assert!(
        one.contains("against_base("),
        "the sweep compares with the base too"
    );
    let resume = fn_src(RESUME, "pub(crate) async fn resume_after_mode_repair(");
    assert!(resume.contains("#s = :failed AND #k = :red"));
    assert!(resume.contains("AWAITING_CI"));
    assert!(resume.contains("send_resume_message("));
}

/// A repair that can't be put back is tried again only while the tries
/// make progress: after three tries in a row with nothing more put back it
/// stops retrying, its own problem recorded once with why, and the run
/// waits on CI. It is never handed to a person. A raced sweep gives its
/// claim back so the pull request is read again.
#[test]
fn a_stuck_repair_retries_while_it_makes_progress_then_stops() {
    use mode_repair::{stuck_step, StuckStep, MAX_STUCK_TRIES};
    let three: Vec<String> = [CLEANUP, STUB, SPEC].map(String::from).to_vec();
    let why = || "the branch moved while it was being put back".to_string();
    let mut prev = None;
    for n in 1..=MAX_STUCK_TRIES {
        match stuck_step(prev.as_ref(), three.clone(), why()) {
            StuckStep::Retry(s) => {
                assert_eq!(s.tries, n);
                prev = Some(s);
            }
            other => panic!("try {n}: {other:?}"),
        }
    }
    let stopped = match stuck_step(prev.as_ref(), three.clone(), why()) {
        StuckStep::Stop { state, first } => {
            assert!(first && state.stopped);
            assert_eq!(state.why, why());
            state
        }
        other => panic!("{other:?}"),
    };
    // Recorded once: a later look stops again without a second record.
    match stuck_step(Some(&stopped), three.clone(), why()) {
        StuckStep::Stop { first, .. } => assert!(!first),
        other => panic!("{other:?}"),
    }
    // Progress (fewer paths left) starts the count again.
    match stuck_step(Some(&stopped), vec![SPEC.to_string()], why()) {
        StuckStep::Retry(s) => assert_eq!(s.tries, 1),
        other => panic!("{other:?}"),
    }

    assert!(fn_src(RESUME, "async fn read_modes(").contains("mr::stuck_step("));
    assert!(fn_src(RESUME, "async fn mode_cause(")
        .contains("if read == ModeRead::Retry && matches!(waiting, Ok(true))"));
    let sweep = fn_src(REPAIR, "pub async fn sweep(");
    let raced = sweep.find("if r.raced {").expect("a raced repair");
    assert!(sweep[raced..].find("release(state, &c)").unwrap() < 200);
}
