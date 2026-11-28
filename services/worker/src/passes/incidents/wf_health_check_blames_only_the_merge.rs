//! wf. The post-merge health check called failures NEW that were older
//! than the merge, and opened revert pull requests for them that people
//! closed. It read its baseline (the checks failing "before the merge")
//! from the base branch by name, after the merge: by then the branch's head
//! was the merge itself, so the baseline held the merge's own early results
//! and never the commit before it. A staging end-to-end job that fails on
//! many pushes to main was reported as new on merge after merge, and a
//! merge whose own staging run had already failed when a late watch started
//! was called green. The auto merge also watched and tagged the pull
//! request's head, which a squash merge never puts on the base branch. The
//! check called a deploy healthy when the default branch did not hold the
//! deployed commit. And a release record whose staging run went red kept
//! saying production was pending after the release tag shipped the merge.
//!
//! Guarantees: the baseline is read from the merge commit's first parent,
//! and the auto merge releases and watches the commit GitHub made for the
//! merge. A job red on the parent, red on the run of its workflow just
//! before this one, red anywhere in its recent record, or passed again by a
//! later run on the branch is not blamed on the merge: the comment names it
//! in one line with why. Only a failure that is new, attributable and
//! confirmed (it failed on this merge's commit only) is red with a revert;
//! one whose record could not be read is red without a revert, and says
//! so. A deployed commit the default branch does not hold is never called
//! healthy and is said on every verdict. A merged production tag deploy
//! held by a failed earlier step looks for the release tag that holds the
//! merge and follows that tag's deploy to its outcome.

use std::collections::HashSet;

use crate::passes::health_check::{
    self, blame, old_failures, record_window, render_with, settle, Blame, Job, Notes, Record,
    Verdict, WfRun, Why,
};
use crate::passes::release_plan::{self, Env, On, Status, Step};
use crate::passes::release_run::{self, Next};

const MERGE: &str = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678";
const PARENT: &str = "0f1e2d3c4b5a69788796a5b4c3d2e1f001234567";
const HEALTH: &str = include_str!("../health_check.rs");
const ACTIONS: &str = include_str!("../review_actions.rs");
const RELEASE: &str = include_str!("../release_run.rs");

fn body(src: &'static str, sig: &str) -> &'static str {
    let start = src.find(sig).unwrap_or_else(|| panic!("{sig}"));
    let rest = &src[start..];
    &rest[..rest.find("\n}\n").map(|i| i + 3).unwrap_or(rest.len())]
}

fn e2e() -> Job {
    Job {
        name: "E2E after staging deploy".into(),
        status: "completed".into(),
        conclusion: "failure".into(),
        url: "https://github.com/acme/acme-web/actions/runs/9/job/2".into(),
        suite_id: 9,
        head_sha: MERGE.into(),
        ..Default::default()
    }
}

fn record(before: &[bool], passed_later: Option<&str>) -> Record {
    Record {
        before: before
            .iter()
            .enumerate()
            .map(|(i, f)| (format!("c{i}00000000"), *f))
            .collect(),
        passed_later: passed_later.map(str::to_string),
        on: "`main`".into(),
    }
}

#[test]
fn a_job_that_fails_on_main_without_the_merge_is_named_not_blamed() {
    // Green on the run just before, red on 3 of the 10 before that.
    let r = record(
        &[
            false, true, false, false, true, false, false, true, false, false,
        ],
        None,
    );
    let b = blame(Some(&r));
    assert_eq!(
        b,
        Blame::Not(Why::Flaky {
            failed: 3,
            of: 10,
            on: "`main`".into()
        })
    );
    let s = settle(Verdict::Failed(vec![e2e()]), vec![], vec![(e2e(), b)]);
    assert!(s.confirmed.is_empty(), "no revert for a flaky job");
    let Verdict::NotBlamed(ref excused) = s.verdict else {
        panic!("{:?}", s.verdict)
    };
    assert_eq!(excused.len(), 1);
    let said = render_with(MERGE, &s.verdict, &[], &s.notes);
    assert!(
        said.starts_with("🟡 **Post-merge health check: nothing failed because of this merge**")
    );
    assert!(said.contains(
        "Failed, but not blamed on this merge: [**E2E after staging deploy**](https://github.com/acme/acme-web/actions/runs/9/job/2) (it failed on 3 of the 10 runs before this one on `main`)."
    ));
    assert!(!said.contains("FAILED") && !said.contains("NEW"));
    assert!(!said.contains("rolled back"));
    assert!(said.ends_with(&health_check::marker(MERGE)));
    // A quiet watch (CoderHelm's own merge) says nothing and opens nothing.
    assert!(!health_check::speaks(true, Some(&s.verdict)));
}

#[test]
fn red_on_the_last_deploy_or_passed_again_later_is_not_the_merges() {
    assert_eq!(
        blame(Some(&record(&[true, false], None))),
        Blame::Not(Why::RedOnLastRun("c000000000".into()))
    );
    assert_eq!(
        blame(Some(&record(&[false, false], Some("bbbbbbb1234")))),
        Blame::Not(Why::PassedLater("bbbbbbb1234".into()))
    );
}

#[test]
fn only_a_new_attributable_confirmed_failure_is_red_with_a_revert() {
    let clean = blame(Some(&record(&[false; 12], None)));
    assert_eq!(clean, Blame::Merge);
    // A first run of a new workflow has nothing before it: its own commit
    // is the only place it failed.
    assert_eq!(blame(Some(&record(&[], None))), Blame::Merge);
    let s = settle(Verdict::Failed(vec![e2e()]), vec![], vec![(e2e(), clean)]);
    assert_eq!(s.verdict, Verdict::Failed(vec![e2e()]));
    assert_eq!(s.confirmed, vec![e2e()]);
    let said = render_with(MERGE, &s.verdict, &[], &s.notes);
    assert!(said.starts_with("🔴 **Post-merge health check FAILED**"));
    // The revert cites the confirmed failures only, and only on a red.
    let run = body(HEALTH, "\npub async fn run(");
    assert!(run.contains("if let (Verdict::Failed(_), false) = (&verdict, confirmed.is_empty())"));
    assert!(run.contains("let jobs = &confirmed;"));
    assert!(run.contains("propose_revert(state, &github, &msg, jobs)"));
    let judged = run.find("settle(verdict, old, blames)").unwrap();
    let revert = run.find("propose_revert(").unwrap();
    assert!(judged < revert, "every failure is judged before a revert");
}

#[test]
fn an_unreadable_record_is_red_without_a_revert() {
    let b = blame(None);
    assert_eq!(b, Blame::Unconfirmed);
    let s = settle(Verdict::Failed(vec![e2e()]), vec![], vec![(e2e(), b)]);
    assert!(matches!(s.verdict, Verdict::Failed(ref f) if f.len() == 1));
    assert!(s.confirmed.is_empty());
    let said = render_with(MERGE, &s.verdict, &[], &s.notes);
    assert!(said.contains("No revert for [**E2E after staging deploy**]"));
    assert!(said.contains("could not read its recent runs"));
}

#[test]
fn the_baseline_is_the_merges_parent_never_the_branch() {
    // Nothing reads "before the merge" from the branch name any more.
    assert!(!ACTIONS.contains("failing_checks("));
    let parent = body(HEALTH, "pub async fn parent_baseline(");
    assert!(parent.contains("commit_tree_parents(owner, repo, merge_sha)"));
    assert!(parent.contains("parents.first()"));
    assert!(parent.contains("failing_checks(github, owner, repo, parent)"));
    for sig in ["pub async fn schedule(", "pub async fn schedule_own("] {
        let f = body(HEALTH, sig);
        assert!(
            f.contains("parent_baseline(github, owner, repo, merge_sha)"),
            "{sig}"
        );
        assert!(f.contains("baseline_sha"), "{sig}");
    }
    // The auto merge watches and releases the commit GitHub made for the
    // merge, not the pull request's head.
    let post = body(ACTIONS, "pub(crate) async fn post_merge_actions(");
    assert!(post.contains("p[\"merge_commit_sha\"]"));
    assert!(post.contains("cut_tag_if_new(github, cfg, owner, repo, merge_sha)"));
    let watch = &post[post.find("super::health_check::schedule(").unwrap()..];
    assert!(watch[..watch.find(".await").unwrap()].contains("merge_sha,"));

    // A failure on the parent is named with the parent, not hidden, and a
    // deploy whose only failure is that one is not green.
    let baseline: HashSet<String> = [e2e().name].into();
    let old = old_failures(&[e2e()], &baseline, PARENT);
    assert_eq!(old[0].why, Why::RedOnParent(PARENT.into()));
    let s = settle(Verdict::Green, old, vec![]);
    let said = render_with(MERGE, &s.verdict, &[], &s.notes);
    assert!(said.contains("(already failing on `0f1e2d3`, the commit this merge sits on)"));
    assert!(!said.contains("💚"));
}

#[test]
fn a_job_record_is_read_from_its_own_ref_and_skips_superseded_runs() {
    let run = |id: u64, sha: &str, branch: &str, at: &str, conclusion: &str| WfRun {
        id,
        workflow_id: 5,
        head_sha: sha.into(),
        head_branch: branch.into(),
        event: "push".into(),
        status: "completed".into(),
        conclusion: conclusion.into(),
        created_at: at.into(),
        ..Default::default()
    };
    let this = run(10, MERGE, "main", "2026-01-05T10:00:00Z", "failure");
    let recent = vec![
        run(12, "later-two", "main", "2026-01-05T12:00:00Z", "success"),
        run(11, "later-one", "main", "2026-01-05T11:00:00Z", "failure"),
        this.clone(),
        run(9, "superseded", "main", "2026-01-05T09:30:00Z", "cancelled"),
        run(8, "before-one", "main", "2026-01-05T09:00:00Z", "failure"),
        run(7, "a-tag", "v1.2.3", "2026-01-05T08:30:00Z", "failure"),
        run(6, "before-two", "main", "2026-01-05T08:00:00Z", "success"),
    ];
    let (before, later, on) = record_window(&this, &recent, "main");
    let shas = |v: &[WfRun]| v.iter().map(|r| r.head_sha.clone()).collect::<Vec<_>>();
    assert_eq!(shas(&before), vec!["before-one", "before-two"]);
    assert_eq!(shas(&later), vec!["later-one", "later-two"]);
    assert_eq!(on, "`main`");
    // A run on a release tag is compared with other tag runs only, and no
    // later tag is taken to hold the merge.
    let tag = run(20, MERGE, "v1.2.4", "2026-01-05T10:00:00Z", "failure");
    let (before, later, on) = record_window(&tag, &recent, "main");
    assert_eq!(shas(&before), vec!["a-tag"]);
    assert!(later.is_empty());
    assert_eq!(on, "release tags");
    // The record reads each earlier failed run job by job.
    let failed_on = body(HEALTH, "async fn failed_on(");
    assert!(failed_on.contains("j.suite_id == run.suite_id && j.name == job.name && j.failed()"));
}

#[test]
fn a_deploy_the_default_branch_does_not_hold_is_never_called_healthy() {
    let notes = Notes {
        off_default: Some("main".into()),
        ..Default::default()
    };
    let green = render_with(MERGE, &Verdict::Green, &[], &notes);
    assert!(green.starts_with("⚠️ **Post-merge health check: deployed, but not from `main`**"));
    assert!(green.contains("so this is not called healthy"));
    assert!(!green.contains("💚") && !green.contains("passed"));
    let red = render_with(MERGE, &Verdict::Failed(vec![e2e()]), &[], &notes);
    assert!(
        red.contains("⚠️ `main` does not hold `a1b2c3d`: this deploy ran code from another branch")
    );
    // Read from GitHub before the comment is written, with the same rule
    // the release tag uses.
    let off = body(HEALTH, "async fn off_default(");
    assert!(off.contains(".compare_status(owner, repo, &msg.merge_sha, &default_branch)"));
    assert!(off.contains("default_branch_holds(&status)"));
    let run = body(HEALTH, "\npub async fn run(");
    let read = run
        .find("notes.off_default = off_default(&github, &msg).await;")
        .unwrap();
    let render = run
        .find("render_with(&msg.merge_sha, &verdict, &follows, &notes)")
        .unwrap();
    assert!(read < render);
}

const DEPLOY_PRODUCTION: &str = r#"
name: Deploy Production
on:
  push:
    tags: ['v*.*.*']
jobs:
  deploy:
    environment: production
    runs-on: ubuntu-latest
    steps:
      - run: ./deploy.sh
"#;

fn release_steps(staging: Status) -> Vec<Step> {
    let m = release_plan::mechanics(
        &[(
            ".github/workflows/deploy-production.yml".into(),
            DEPLOY_PRODUCTION.into(),
        )],
        None,
    );
    let mut production = release_plan::follow_steps(&m)[0].clone();
    assert!(matches!(production.trigger, Some(On::Tag(_))));
    assert_eq!(production.env, Env::Production);
    let mut stage = production.clone();
    stage.id = "deploy_staging".into();
    stage.what = "Deploy to staging".into();
    stage.env = Env::Staging;
    stage.trigger = Some(On::Merge("main".into()));
    stage.status = staging;
    stage.detail = "the workflow run ended `failure`".into();
    production.after = vec![stage.id.clone()];
    vec![stage, production]
}

#[test]
fn a_shipped_merge_reads_as_shipped_after_a_red_staging_run() {
    let mut steps = release_steps(Status::Failed);
    assert!(matches!(release_run::next(&steps, 1, true), Next::Held(_)));
    // Held by a failed run, the merged production deploy keeps looking for
    // the release tag that ships it, instead of stopping at "pending".
    assert!(release_run::awaits_release(&steps, 1, true));
    assert_eq!(release_run::delay(&steps, true), Some(900));
    assert!(!release_run::awaits_release(&steps, 1, false), "not merged");
    // A tag holds the merge: the step follows that tag's deploy run.
    release_run::follow_shipped(&mut steps[1], "v2.4.0", "feedbeef");
    assert_eq!(release_run::next(&steps, 1, true), Next::Check);
    assert!(!release_run::awaits_release(&steps, 1, true));
    // The tick looks the tag up for a held step, and follows it.
    let tick = body(RELEASE, "async fn tick(");
    let held = tick
        .find("Next::Held(_) if awaits_release(&rec.steps, i, merged) =>")
        .unwrap();
    let rest = &tick[held..];
    let look = rest
        .find("tag_holding(&github, owner, repo, &cfg.tag_prefix, &merge_sha)")
        .unwrap();
    let follow = rest
        .find("follow_shipped(&mut rec.steps[i], &tag, &sha)")
        .unwrap();
    assert!(look < follow);

    // A step a person declined still holds the rest, and nothing ticks.
    let declined = release_steps(Status::Declined);
    assert!(!release_run::awaits_release(&declined, 1, true));
    assert_eq!(release_run::delay(&declined, true), None);
}
