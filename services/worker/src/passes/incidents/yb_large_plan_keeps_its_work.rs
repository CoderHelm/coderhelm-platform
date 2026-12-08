//! yb. A large ticket planned 21 tasks in one repository ("acme/api": a
//! scheduled job, its specs, a deploy workflow and a guide) and a part in a
//! second one ("acme/infra") whose tasks named no file.
//!
//! - Planning ran out of time once and went on in a fresh step; its plan
//!   check left 12 open gaps, and the stop rules held three of the
//!   planner's questions back (each already said which default it built).
//! - Step 3 built 15 of the 21 tasks on `coderhelm/acme-7-api` and ran out
//!   of time; the 15 files were copied to a WIP branch and the plan still
//!   owed the repository, so a fresh step was queued.
//! - Step 4 started the repository's branch again: with no pull request on
//!   it, that reset it to its base and dropped the 15 files. Its own
//!   checkpoint said "implemented", so its coder was skipped, and the step
//!   ended "the coder made no write to the branch". The infra part's coder
//!   then ran with nothing to build ("its plan names no file to change").
//! - The final plan's planning state was never cleared in a multi-repository
//!   run, so every later step compared "revision 2, 12 gaps" with itself
//!   and counted a planning stall, although step 3 had built 15 tasks. Two
//!   such steps stopped the run with "steps 3 and 4 made no progress in
//!   planning"; the error was unclassified, so it was retried three times
//!   unchanged, each failing the same way at once.
//! - The run guard never heard of the 15 tasks (a multi-repository run
//!   reported none), counted seven continuations "with no progress", and
//!   said it "shipped what is done on the pull request" while no pull
//!   request existed. The run ended failed, saying it "goes on by itself",
//!   and never did.
//!
//! Guarantees: a final plan is never a planning step; planning that truly
//! stalls builds the plan in hand with its gaps as assumptions; a later
//! step of the run keeps the repository branch it started and its coder is
//! told the tasks left; a repository with no planned file is left out; the
//! multi-repository plan's task count is the run guard's progress; a stall
//! is classified and changes where the run resumes, never retried as is;
//! and a guard stop opens its draft from the repository's branch, never
//! claiming one it didn't open.

use crate::passes::plan::RepoTasks;
use crate::passes::plan_coverage::{self, PlanChanges};
use crate::passes::run_guard::{self, GuardState, Progress};
use crate::passes::steps::{self, PlanState};
use crate::passes::{keeps_repo_branch, repos_with_planned_files, skips_coder};
use common::run_recovery::{self as rr, Kind, Ledger, Next, Repair, Strategy};

/// The plan's 21 tasks in acme/api.
fn api_tasks() -> String {
    let mut lines = vec!["- [ ] package.json: add the job's dependencies".to_string()];
    for f in [
        "types",
        "log",
        "config",
        "source-a",
        "source-b",
        "status-client",
        "store",
    ] {
        lines.push(format!(
            "- [ ] src/jobs/sync/{f}.ts: [create] the {f} module"
        ));
        lines.push(format!(
            "- [ ] src/jobs/sync/{f}.spec.ts: [create] its tests"
        ));
    }
    lines.push("- [ ] src/jobs/sync/reconcile.ts: [create] the reconcile step".into());
    lines.push("- [ ] src/jobs/sync/index.ts: [create] the handler".into());
    lines.push("- [ ] src/jobs/sync/reconcile.spec.ts: [create] its tests".into());
    lines.push("- [ ] src/jobs/sync/index.spec.ts: [create] its tests".into());
    lines.push("- [ ] .github/workflows/deploy-sync.yml: [create] the deploy workflow".into());
    lines.push("- [ ] AGENTS.md: describe the job".into());
    lines.join("\n")
}

/// What step 3 built: the first 15 tasks' files.
fn built_in_step_three() -> Vec<String> {
    plan_coverage::plan_tasks(&api_tasks())
        .into_iter()
        .take(15)
        .map(|t| t.path)
        .collect()
}

fn the_stall() -> &'static str {
    "Stopped: steps 3 and 4 made no progress in planning. The plan stayed at revision 2 with \
     12 open gaps in acme/api."
}

#[test]
fn the_plan_is_twenty_one_tasks_and_step_three_built_fifteen() {
    let tasks = plan_coverage::plan_tasks(&api_tasks());
    assert_eq!(tasks.len(), 21);
    let cov = PlanChanges {
        own: built_in_step_three(),
        on_base: vec![],
    }
    .coverage(&tasks);
    assert_eq!(cov.done.len(), 15);
    assert_eq!(cov.required_missing().len(), 6);
    // What the next step's coder is told: exactly the six left, with the
    // fifteen done named so nothing is built twice.
    let said = plan_coverage::round_feedback(&cov);
    assert!(said.contains("`src/jobs/sync/reconcile.ts`"), "{said}");
    assert!(said.contains("`AGENTS.md`"), "{said}");
    assert!(said.contains("- [x] `src/jobs/sync/types.ts`"), "{said}");
}

/// The plan at revision 2 with 12 open gaps, as the run left it.
fn plan_at_revision_two() -> PlanState {
    let mut p = PlanState::new("acme", "api", "main");
    p.planned(&vec!["an open gap".to_string(); 12]);
    p.planned(&vec!["an open gap".to_string(); 12]);
    p
}

#[test]
fn planning_never_stops_a_run_that_has_a_plan() {
    // A final plan (its checks done): steps 4 and 5 build its tasks and
    // the plan doesn't move by design. They are not planning steps.
    let mut fin = plan_at_revision_two();
    fin.checked = true;
    let mark = fin.mark();
    let s4 = steps::plan_stalled_after(Some(&mark), &fin, 0);
    let s5 = steps::plan_stalled_after(Some(&mark), &fin, s4);
    assert_eq!((s4, s5), (0, 0), "a final plan's steps are not planning");

    // Planning that truly stalls changes approach, never the same step
    // again: the plan is made final as it stands and built, its gaps
    // going to the pull request.
    let mut open = plan_at_revision_two();
    let mark = open.mark();
    assert!(steps::stops_for_stall(steps::plan_stalled_after(
        Some(&mark),
        &open,
        1
    )));
    let note = steps::settle_plan_stall(&mut open).expect("a plan in hand is built");
    assert!(open.checked);
    assert!(note.contains("revision 2"), "{note}");
    assert!(note.contains("12 open gap(s)"), "{note}");
    assert!(note.contains("assumptions"), "{note}");
    // Only a run with no plan at all stops.
    let mut none = PlanState::new("acme", "api", "main");
    assert!(steps::settle_plan_stall(&mut none).is_none());

    // The step start skips a final plan and settles a stalled one.
    let src = include_str!("../mod.rs");
    let at = src.find("let plan_resume = if msg.same_run() {").unwrap();
    let block = &src[at..at + 2500];
    assert!(block.contains("&& !p.checked"));
    assert!(block.contains("let Some(note) = steps::settle_plan_stall(ps) else {"));
}

#[test]
fn a_later_step_keeps_the_repository_branch_this_run_started() {
    // Step 4 of the same run, its own checkpoint naming the branch.
    assert!(keeps_repo_branch(true, Some("implement"), true));
    // A step that ran out of time while building (no "implement" yet).
    assert!(keeps_repo_branch(true, Some("implement_started"), true));
    // A first start, another run's leftover, or a branch that is gone
    // starts the branch as before (a leftover is reset to its base).
    assert!(!keeps_repo_branch(true, None, true));
    assert!(!keeps_repo_branch(false, Some("implement"), true));
    assert!(!keeps_repo_branch(true, Some("implement"), false));

    let src = include_str!("../mod.rs");
    let at = src.find("\nasync fn run_repo_pipeline(").unwrap();
    let body = &src[at..at + src[at..].find("\n}\n").unwrap()];
    // Only GitHub saying the branch is gone counts: a lookup that fails for
    // a while never resets it.
    assert!(body.contains("!recover::branch_missing(github, repo_owner, repo_name, branch_name)"));
    // `start_branch` (which resets a branch with no pull request) runs only
    // when the branch is not kept, and the start is recorded at once.
    let kept = body.find("if kept_own {").unwrap();
    let reset = body.find(".start_branch(").unwrap();
    let started = body.find("\"implement_started\",").unwrap();
    assert!(kept < reset && reset < started);
    // The coder is skipped only when the kept branch does every task; else
    // it is told the tasks left and gets the step for them.
    assert!(
        body.contains("if skips_coder(implemented_before, kept_own, resume_feedback.is_some()) {")
    );
    assert!(body.contains("resume_feedback.as_deref(),"));
}

#[test]
fn a_branch_started_again_runs_its_coder_whatever_its_checkpoint_says() {
    // Step 3 recorded "implement"; by step 4 the branch was gone, so it
    // was started again from its base, empty. The checkpoint's word is no
    // work: the coder runs, with every task.
    let implemented_before = true;
    let kept_own = keeps_repo_branch(true, Some("implement"), false);
    assert!(!kept_own);
    assert!(!skips_coder(implemented_before, kept_own, false));
    // A kept branch the plan check finds complete is the only skip.
    assert!(skips_coder(true, true, false));
    // A kept branch with tasks left builds them.
    assert!(!skips_coder(true, true, true));
    // No earlier work: the coder always runs.
    assert!(!skips_coder(false, true, false));
    assert!(!skips_coder(false, false, false));
}

#[test]
fn a_repository_whose_part_names_no_file_is_left_out() {
    let parts = vec![
        RepoTasks {
            owner: "acme".into(),
            name: "api".into(),
            tasks: api_tasks(),
        },
        RepoTasks {
            owner: "acme".into(),
            name: "infra".into(),
            tasks: "- [ ] Add the job's environment variables to the function module\n\
                    - [ ] Turn dry run off in staging once the first runs look right"
                .into(),
        },
    ];
    let (kept, dropped) = repos_with_planned_files(parts);
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].name, "api");
    assert_eq!(dropped.len(), 1);
    assert_eq!(dropped[0].repo, "acme/infra");
    let note = dropped[0].note();
    assert!(note.contains("names no file to change"), "{note}");
    assert!(note.contains("environment variables"), "{note}");
    // With no repository naming a file, nothing is left out: the plan goes
    // on as a whole, never with every part dropped.
    let none = vec![
        RepoTasks {
            owner: "acme".into(),
            name: "api".into(),
            tasks: "- [ ] Decide the retry policy with the team".into(),
        },
        RepoTasks {
            owner: "acme".into(),
            name: "infra".into(),
            tasks: "- [ ] Add the job's environment variables".into(),
        },
    ];
    let (kept, dropped) = repos_with_planned_files(none);
    assert_eq!((kept.len(), dropped.len()), (2, 0));
    // The pipeline drops them before any step is spent on them.
    let src = include_str!("../mod.rs");
    let drop_at = src
        .find("repos_with_planned_files(std::mem::take(")
        .unwrap();
    let multi = src
        .find("\"Multi-repo plan detected, running per-repo pipeline\"")
        .unwrap();
    assert!(drop_at < multi);
}

#[test]
fn the_plans_task_count_is_the_run_guards_progress() {
    // Steps 2 to 8 as the guard saw them, with step 3's 15 tasks reported.
    let mut g = GuardState::default();
    g.on_continuation_to(1.0, &run_guard::Target::default());
    g.on_continuation_to(1.0, &run_guard::Target::default());
    assert!(
        g.apply(&Progress::TasksDone(15)),
        "15 tasks built is progress"
    );
    assert_eq!(g.continuations, 0);
    for _ in 0..4 {
        g.on_continuation_to(1.0, &run_guard::Target::default());
    }
    assert!(g.trip().is_none(), "the run keeps building");
    // The multi-repository loop reports the whole plan's count after each
    // repository, before any hand-off; the single-repository report stays
    // its own.
    let src = include_str!("../mod.rs");
    let at = src.find("let piped = run_repo_pipeline(").unwrap();
    let loop_body = &src[at..at + 2500];
    assert!(loop_body.contains("repo_tasks_done("));
    assert!(loop_body.contains("Progress::TasksDone(plan_repos.counts().0 as usize)"));
    // The single-repository stall ladder never measures (and defers tasks
    // by) a run branch that holds none of a multi-repository plan's work.
    assert!(src.contains(
        "if msg.continuation > 0 && step_state.mark_step != step && plan_result.repo_tasks.is_empty() {"
    ));
}

#[test]
fn a_stall_is_classified_and_changes_where_the_run_resumes() {
    let c = rr::classify(the_stall());
    assert_eq!(c.kind, Kind::Repairable, "never an unknown error");
    assert_eq!(c.repair, Some(Repair::Stalled));
    assert!(
        c.plain
            .starts_with("The run's steps stopped making progress"),
        "{}",
        c.plain
    );
    // First: the resume point changes (never the same step again).
    let mark = rr::progress_mark("plan", "|plan:r2:g12");
    let mut ledger = Ledger::default();
    assert_eq!(
        rr::next(&c, &ledger, &mark),
        Next::Repair {
            repair: Repair::Stalled,
            strategy: Strategy::RestartFromPlan
        }
    );
    // Met again unmoved: CoderHelm's own problem, parked, never a person's.
    ledger.record(&c, "restart_from_plan", &mark, "2026-01-05T10:00:00Z");
    assert_eq!(rr::next(&c, &ledger, &mark), Next::Park);
    assert!(matches!(rr::ending(the_stall()), rr::Ending::Parked(_)));
    // Only the steps' own stop is a stall: the words inside another error
    // (a cause, a quoted output) never are.
    let other =
        rr::classify("the sandbox exited 1: the job log says the importer made no progress in 60s");
    assert_ne!(other.repair, Some(Repair::Stalled));
    // The repair clears the resume point the stalled steps kept meeting.
    let src = include_str!("../recover.rs");
    let at = src.find("(Repair::Stalled, _) => {").unwrap();
    assert!(src[at..at + 400].contains("store.back_to_plan().await;"));
}

#[test]
fn a_guard_stop_opens_its_draft_from_the_repositorys_branch() {
    // A multi-repository run's own checkpoint has no branch; the run
    // repository's checkpoint has the work.
    assert_eq!(
        run_guard::stop_branch(Some(""), Some("coderhelm/acme-7-api")),
        Some("coderhelm/acme-7-api")
    );
    assert_eq!(
        run_guard::stop_branch(Some("coderhelm/acme-7"), Some("coderhelm/acme-7-api")),
        Some("coderhelm/acme-7")
    );
    assert_eq!(run_guard::stop_branch(None, None), None);
    // With nothing to open, the run page never says it shipped.
    let g = GuardState {
        continuations: 7,
        tasks_done: 15,
        ..Default::default()
    };
    let said = run_guard::unshipped_reason(
        run_guard::CONTINUATIONS,
        &g,
        &crate::passes::stop_pr::OpenError::NoBranch,
        0,
    );
    assert!(!said.contains("shipped"), "{said}");
    assert!(said.contains("no pull request was opened"), "{said}");
    assert!(said.contains("15 task(s) done"), "{said}");
    // When recovery can't queue the next step because the guard fired, the
    // guard's ending applies, never a plain failure.
    let src = include_str!("../mod.rs");
    let at = src.find("recover::AfterError::NotHandled => {").unwrap();
    let after = &src[at..at + 1200];
    assert!(after.contains("not_handled = true;"));
    assert!(after.contains("run_guard::end_if_stopped("));
}
