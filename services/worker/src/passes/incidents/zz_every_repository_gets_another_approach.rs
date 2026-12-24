//! zz. A plan had work in two repositories and one task in the second
//! resisted. A run with one repository changes its approach after a step
//! that changed nothing; this one asked for the same thing in the same way
//! at each step until the run guard ended the run.
//!
//! Guarantee: each repository climbs the supervisor's ladder by its own
//! branch, before the run guard's limit; a task that resists is deferred in
//! its own repository's part of the plan; a repository where nothing could
//! be built is left out and the others ship.

use common::plan_repos::{Next, PlanRepos, LEFT_OUT};

use super::fixture::fn_src;
use crate::passes::supervisor::{next_rung, Rung};
use crate::passes::{plan_coverage, run_guard, steps};

const PLAN: &str = "## fernway/shop\n\n- [ ] [modify] `src/note.ts`: show the gift note\n\n\
     ## fernway/mail\n\n- [ ] [modify] `src/note.ts`: print the gift note\n";

#[test]
fn a_stuck_repository_climbs_the_ladder_before_the_guard_stops_the_run() {
    // Every step finds the branch where the step before it did.
    let mark = steps::progress_mark("c0ffee", "repository");
    let (mut kept, mut stalled) = (None::<String>, 0);
    let mut rungs = Vec::new();
    let mut guard = run_guard::GuardState::default();
    while guard.trip().is_none() {
        stalled = steps::stalled_after(kept.as_deref(), &mark, stalled);
        kept = Some(mark.clone());
        rungs.push(next_rung(stalled, true));
        guard.on_continuation_to(0.1, &run_guard::Target::default());
    }
    assert_eq!(
        rungs[..6],
        [
            Rung::Continue,
            Rung::Narrow,
            Rung::SwitchTools,
            Rung::Resplit,
            Rung::Escalate,
            Rung::Defer
        ]
    );
}

#[test]
fn a_task_is_deferred_in_its_own_repository_only() {
    let defer = [(
        "src/note.ts".to_string(),
        "deferred: this task resisted 5 different approaches".to_string(),
    )];
    let out = plan_coverage::with_deferred_in(PLAN, "fernway/mail", &defer);
    let repos = crate::passes::plan::repo_tasks_of(&out);
    assert_eq!(repos.len(), 2, "{out}");
    let shop = plan_coverage::plan_tasks(&repos[0].tasks);
    let mail = plan_coverage::plan_tasks(&repos[1].tasks);
    assert!(!shop[0].optional, "still to build: {out}");
    assert!(mail[0].optional, "settled with its reason: {out}");
    assert!(repos[1].tasks.contains("resisted 5 different approaches"));
}

#[test]
fn a_repository_left_out_never_holds_the_others() {
    let mut plan = PlanRepos::of_tasks("fernway/shop", PLAN).unwrap();
    plan.part_mut("fernway/mail").unwrap().held = LEFT_OUT.into();
    assert_eq!(plan.next(), Next::Build(vec!["fernway/shop".into()]));
    let plan = plan.with_prs([("fernway/shop", 7)]);
    assert_eq!(plan.next(), Next::Done);
}

#[test]
fn the_pipeline_takes_the_repositorys_own_rung() {
    let src = include_str!("../mod.rs");
    let pipeline = fn_src(src, "\nasync fn run_repo_pipeline(");
    assert!(
        !pipeline.contains("supervisor::Rung::Continue"),
        "the coder is told the step's own approach"
    );
    let at = src.find("let piped = run_repo_pipeline(").unwrap();
    let before = &src[..at];
    let from = before.rfind("for (mut repo_task, repo_branch)").unwrap();
    assert!(before[from..].contains("repo_stall("));
    // An outage takes the try back before the run waits.
    let after = &src[at..];
    let back = after.find("stall.take_back(").unwrap();
    assert!(back < after.find("whole_run = Some(e);").unwrap());
}
