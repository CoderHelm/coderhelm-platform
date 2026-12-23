//! zz. A plan across two repositories gave the second one tasks without
//! naming a file. That repository was left out of the run, and only a line
//! on the run page said so. Before that, its coder ran with nothing to
//! build and the run ended with no pull request at all.
//!
//! Guarantee: the planner is asked once, for that repository only. It names
//! the files, which are built like any other, or a plain reason why nothing
//! changes there, which the pull request and the ticket carry. With neither,
//! the pull request says at its top that the repository isn't finished. The
//! other repository never waits for it.

use std::collections::{BTreeMap, BTreeSet};

use common::plan_repos::{count_tasks, elsewhere_section, Next, Part, PlanRepos};
use serde_json::json;

use crate::passes::completeness::{siblings_section, Sibling};
use crate::passes::plan::{repo_tasks_of, PlanResult, RepoTasks};
use crate::passes::plan_coverage::{plan_tasks, PlanChanges};
use crate::passes::repo_part::{self, Answer};
use crate::passes::run_guard::{GuardState, Progress};
use crate::passes::{keeps_repo_branch, repos_with_planned_files, skips_coder};

const MAIL: &str = "fernway/mail";
const INFRA: &str = "fernway/infra";

/// Twelve files in the mail service, and an infrastructure part that names
/// none.
fn plan_md() -> String {
    let mail: Vec<String> = (1..=12)
        .map(|n| format!("- [ ] src/digest/part{n}.ts: [create] part {n} of the digest job"))
        .collect();
    format!(
        "# Tasks\n\n## {MAIL}\n{}\n\n## {INFRA}\n- [ ] Give the digest job its schedule\n- [ ] Let \
         the job read the orders table\n",
        mail.join("\n")
    )
}

fn plan() -> PlanResult {
    PlanResult {
        proposal: "Send a digest of open orders every morning.".into(),
        design: String::new(),
        tasks: plan_md(),
        spec: String::new(),
        repo_tasks: repo_tasks_of(&plan_md()),
        fix: None,
    }
}

fn infra_files() -> Vec<String> {
    ["jobs/schedules.tf", "jobs/roles.tf", "README.md"]
        .map(String::from)
        .to_vec()
}

/// What `repo_part::settle` writes for `answer`.
fn answered(answer: &Answer) -> PlanResult {
    let mut p = plan();
    for rt in p.repo_tasks.iter_mut() {
        if repo_part::needs_files(rt) {
            rt.tasks = repo_part::settled(&rt.tasks, answer);
        }
    }
    p.tasks = repo_part::tasks_md(&p.tasks, &p.repo_tasks);
    repo_part::nothing_anywhere(&mut p);
    p
}

fn named() -> Answer {
    repo_part::parse(
        &json!({"answer": "files", "reason": "", "files": [
            {"path": "jobs/schedules.tf", "new": false, "change": "Run the digest job at 7:00"},
            {"path": "jobs/digest_role.tf", "new": true, "change": "Let it read the orders table"},
            {"path": "jobs/guessed.tf", "new": false, "change": "A file that isn't there"}
        ]}),
        &infra_files(),
    )
}

#[test]
fn the_planner_is_asked_once_and_its_files_are_built() {
    let asked: Vec<String> = plan()
        .repo_tasks
        .iter()
        .filter(|rt| repo_part::needs_files(rt))
        .map(|rt| format!("{}/{}", rt.owner, rt.name))
        .collect();
    assert_eq!(
        asked,
        [INFRA],
        "only the part without a file is asked about"
    );
    let p = answered(&named());
    // A later step reads the plan back: the files are there, and nothing is
    // asked again.
    let parts = repo_tasks_of(&p.tasks);
    assert!(p.tasks.starts_with("# Tasks\n"));
    assert!(!parts.iter().any(repo_part::needs_files));
    let infra: Vec<String> = plan_tasks(&parts[1].tasks)
        .into_iter()
        .map(|t| t.path)
        .collect();
    assert_eq!(infra, ["jobs/schedules.tf", "jobs/digest_role.tf"]);
    assert!(parts[1]
        .tasks
        .contains("- Give the digest job its schedule"));
    assert_eq!(repos_with_planned_files(parts).0.len(), 2);
    assert_eq!(repo_part::ticket_note(&p.repo_tasks), "");
}

#[test]
fn a_repository_that_needs_no_change_is_left_out_with_its_reason() {
    let why = "The scheduler already starts every job in the mail service.";
    let answer = repo_part::parse(
        &json!({"answer": "nothing", "files": [], "reason": why}),
        &infra_files(),
    );
    let p = answered(&answer);
    let parts = repo_tasks_of(&p.tasks);
    assert!(!parts.iter().any(repo_part::needs_files));
    let unchanged = repo_part::unchanged(&parts);
    assert_eq!(unchanged, [(INFRA.to_string(), why.to_string())]);
    assert!(repo_part::unnamed(&parts).is_empty());
    let (kept, dropped) = repos_with_planned_files(parts.clone());
    assert_eq!((kept.len(), dropped.len()), (1, 1));
    // The pull request and the ticket say why.
    let pr = siblings_section(
        &[Sibling {
            repo: MAIL.into(),
            number: 4,
        }],
        0,
        &unchanged,
    );
    assert!(pr.contains(why) && pr.contains(INFRA), "{pr}");
    assert!(repo_part::ticket_note(&parts).contains(why));
}

#[test]
fn a_repository_still_without_files_is_named_as_not_finished() {
    let answer = repo_part::parse(
        &json!({"answer": "files", "reason": "", "files": [
            {"path": "jobs/guessed.tf", "new": false, "change": "A file that isn't there"}]}),
        &infra_files(),
    );
    assert_eq!(answer, Answer::Unclear);
    let p = answered(&answer);
    let parts = repo_tasks_of(&p.tasks);
    assert!(!parts.iter().any(repo_part::needs_files), "asked once");
    let open = repo_part::unnamed(&parts);
    assert_eq!(open.len(), 1);
    let top = elsewhere_section(&open);
    assert!(top.contains(INFRA) && top.contains("schedule"), "{top}");
    // The other repository is built meanwhile.
    let (kept, _) = repos_with_planned_files(parts);
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].name, "mail");
}

#[test]
fn a_plan_with_nothing_to_change_anywhere_ends_as_one() {
    let mut p = plan();
    for rt in p.repo_tasks.iter_mut() {
        rt.tasks = repo_part::settled("- [ ] Look", &Answer::Nothing("It is there.".into()));
    }
    repo_part::nothing_anywhere(&mut p);
    assert!(p.tasks.starts_with(crate::passes::no_change::SENTINEL));
    assert!(p.repo_tasks.is_empty());
}

#[test]
fn the_question_comes_before_the_work_is_handed_out() {
    let src = include_str!("../mod.rs");
    let ask = src.find("repo_part::settle(").unwrap();
    let done = src.find("// --- Check: already done? ---").unwrap();
    let place = src.find("// --- Where the run goes:").unwrap();
    assert!(ask < done && done < place);
    assert!(src.contains("infra_repo::write_elsewhere(&github, &siblings, &unnamed_repos)"));
}

/// How a step treated a repository's branch and its coder.
#[derive(Clone, Copy, PartialEq)]
enum Rules {
    /// The branch is started again each step, and the checkpoint alone
    /// decides that its coder is skipped.
    Before,
    Now,
}

/// A run, step by step: each repository's branch as the files on it, and a
/// coder that writes at most `ROOM` files a step.
#[derive(Default)]
struct Run {
    branches: BTreeMap<String, BTreeSet<String>>,
    checkpoints: BTreeMap<String, String>,
    prs: Vec<(String, u64)>,
    guard: GuardState,
    steps: u32,
    dropped_work: bool,
}

const ROOM: usize = 8;

impl Run {
    /// One step. True when the plan still owes a repository.
    fn step(&mut self, md: &str, rules: Rules) -> bool {
        self.steps += 1;
        let (parts, _) = repos_with_planned_files(repo_tasks_of(md));
        let mut room = ROOM;
        let mut done_all = 0;
        let full = |rt: &RepoTasks| format!("{}/{}", rt.owner, rt.name);
        for rt in &parts {
            let repo = full(rt);
            let tasks = plan_tasks(&rt.tasks);
            let checkpoint = self.checkpoints.get(&repo).cloned();
            let kept = rules == Rules::Now
                && keeps_repo_branch(
                    self.steps > 1,
                    checkpoint.as_deref(),
                    self.branches.contains_key(&repo),
                );
            if !kept {
                let old = self.branches.insert(repo.clone(), BTreeSet::new());
                self.dropped_work |= old.is_some_and(|f| !f.is_empty());
            }
            let branch = self.branches.get_mut(&repo).unwrap();
            let coverage = |b: &BTreeSet<String>| {
                PlanChanges {
                    own: b.iter().cloned().collect(),
                    on_base: vec![],
                }
                .coverage(&tasks)
            };
            let left = !coverage(branch).required_missing().is_empty();
            let implemented = checkpoint.as_deref() == Some("implement");
            let skip = match rules {
                Rules::Before => implemented,
                Rules::Now => skips_coder(implemented, kept, left),
            };
            if !skip {
                let missing: Vec<String> = coverage(branch)
                    .required_missing()
                    .iter()
                    .take(room)
                    .map(|t| t.path.clone())
                    .collect();
                room -= missing.len();
                branch.extend(missing);
                self.checkpoints.insert(repo.clone(), "implement".into());
            }
            let cov = coverage(branch);
            done_all += cov.done.len();
            if !tasks.is_empty()
                && cov.required_missing().is_empty()
                && !self.prs.iter().any(|(r, _)| *r == repo)
            {
                self.prs.push((repo, self.prs.len() as u64 + 1));
            }
        }
        self.guard.on_continuation_to(1.0, &Default::default());
        self.guard.apply(&Progress::TasksDone(done_all));
        let plan = PlanRepos {
            plan_repo: MAIL.into(),
            parts: parts
                .iter()
                .map(|rt| Part {
                    repo: full(rt),
                    tasks: count_tasks(&rt.tasks).1,
                    ..Default::default()
                })
                .collect(),
        }
        .with_prs(self.prs.iter().map(|(r, n)| (r.as_str(), *n)));
        matches!(plan.next(), Next::Build(_))
    }
}

/// The whole way of such a run: files built, tasks left at the plan check,
/// the branch started again, the coder skipped. It ended there; now the
/// work stays and both repositories get their pull request.
#[test]
fn the_run_that_lost_its_files_ends_with_pull_requests_now() {
    let mut before = Run::default();
    while before.step(&plan_md(), Rules::Before) && before.steps < 6 {}
    assert!(before.dropped_work, "the files of step 1 were dropped");
    assert!(before.prs.is_empty(), "{:?}", before.prs);
    assert_eq!(before.steps, 6, "it would go on without an end");

    let md = answered(&named()).tasks;
    let mut now = Run::default();
    while now.step(&md, Rules::Now) && now.steps < 6 {}
    assert!(!now.dropped_work);
    let repos: Vec<&str> = now.prs.iter().map(|(r, _)| r.as_str()).collect();
    assert_eq!(repos, [MAIL, INFRA]);
    assert!(now.steps <= 3, "{} steps", now.steps);
    assert!(now.guard.trip().is_none());
}
