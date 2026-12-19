//! wv. A run that fixed a flaky end-to-end test ended "held" with the fix
//! written and nothing on its pull request but a page object change. Its
//! review fix round ran out of its time budget three steps in a row, each
//! step saving checkpoints on its WIP branch, and the round stopped there:
//! a fixed count of three steps, with the code fix and its unit test on the
//! WIP branch, the pull request unchanged, and "Resume continues from
//! there" for a person to press. The draft then held on its proof: the
//! end-to-end checks that would prove the fix were skipped on the head, the
//! hold said CoderHelm "can't tell from the workflow what runs it" and
//! asked a person to start them "or mark it ready yourself". The workflow
//! said exactly what runs it (a label added to the pull request), and the
//! preview reading had called the change "not needed": a page object is no
//! page a person sees, so nothing ran the test the change fixed.
//!
//! Guarantees: a fix round goes on from its checkpoint in a fresh step for
//! as long as its steps save work (`run_round::Round::stepped`), up to a
//! ceiling (`run_round::MAX_STEPS`), and stops only at a dead end
//! (`run_round::MAX_IDLE_STEPS` steps in a row that saved nothing). A round
//! that stops lands what it finished on the pull request as one commit
//! (`round::stop_landing`) and says what it couldn't do, never "press
//! Resume". The proof of a fix starts itself: the workflow's own triggers
//! are read (`common::e2e::workflow_gate`): a job any label runs gets a
//! label the team's rules allow, a workflow with a manual start is started,
//! a check CoderHelm started is waited for, and a check that runs only on
//! another event (a pull request closing) is no proof. Only when nothing
//! CoderHelm may do starts a check does the draft hold, naming the one
//! thing missing (a label the rules don't allow, the `actions: write`
//! permission, a manual start the workflow lacks). A change to the
//! end-to-end suite's own files needs its checks run like a page does
//! (`common::preview::e2e_proof_paths`). Runs already held this way are
//! picked up by the pull request watch after a deploy, with nobody pressing
//! anything.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::e2e::check_gate::Standing;
use common::e2e::workflow_gate::{self, WorkflowGate, ANY_LABEL};
use common::preview as pv;
use common::run_round::{self, Incomplete, Kind, Round, MAX_IDLE_STEPS, MAX_STEPS};

use super::fixture::*;
use crate::passes::pr_watch::{self, Act, Marks, Seen};
use crate::passes::round;
use crate::passes::test_fix::{self, Hold};

const PREVIEW_E2E: &str = r#"
name: Shelf review app
on:
  pull_request:
    types: [labeled, synchronize, closed]
jobs:
  e2e:
    name: Shelf e2e
    if: github.event.action == 'labeled'
    runs-on: ubuntu-latest
    steps: []
  teardown:
    name: Shelf teardown
    if: github.event.action == 'closed'
    runs-on: ubuntu-latest
    steps: []
"#;

const MANUAL_SUITE: &str = r#"
name: Checkout suite
on:
  workflow_dispatch:
  push:
    branches: [main]
jobs:
  suite:
    name: Checkout suite
    runs-on: ubuntu-latest
    steps: []
"#;

fn gate(yaml: &str, path: &str) -> Option<WorkflowGate> {
    Some(WorkflowGate {
        path: path.to_string(),
        ..workflow_gate::read(yaml)
    })
}

/// A made-up bookstore repository's feedback round: the code fix and its
/// unit test take five steps, each running out of time, each saving a
/// checkpoint. The round goes on past three steps, and everything it wrote
/// reaches the pull request. (CI and review fix rounds take three steps at
/// most, and progress there is a changed failing check or a closed finding:
/// `common::round_step`.)
#[test]
fn a_fix_round_that_runs_out_of_time_three_times_finishes_from_its_checkpoints() {
    let work = [
        "apps/storefront/src/shelf/useShelfQuery.ts",
        "apps/storefront/src/shelf/useShelfQuery.test.ts",
        "apps/storefront/src/shelf/ShelfPanel.tsx",
        "e2e/pages/shelf.page.ts",
    ];
    let mut wip: Vec<&str> = Vec::new();
    let mut round = Round::start(
        Kind::Feedback,
        2,
        "base0",
        "Keep the cart total current",
        true,
        chrono::Utc::now(),
    );
    round.last_head = "base0".into();
    let mut steps = 0;
    let landed = loop {
        steps += 1;
        // Each step writes one file and runs out of time, until the last
        // one finishes.
        wip.push(work[steps - 1]);
        if wip.len() == work.len() {
            break wip.clone();
        }
        round = round.stepped(&format!("wip{steps}"));
        assert!(
            round.may_continue(),
            "step {steps} saved work, so the round goes on"
        );
        round = round.parked(true).resumed(chrono::Utc::now());
    };
    assert!(steps > 3, "the round went past a fixed three steps");
    assert_eq!(landed, work.to_vec(), "the pull request gets the whole fix");
    const { assert!(MAX_STEPS > 3 && MAX_IDLE_STEPS >= 2) };

    // A dead end is two steps in a row that save nothing, and its account
    // names what was left; never "Resume".
    let mut stuck = round.stepped("wip3").stepped("wip3");
    stuck.attempt = 6;
    assert!(!stuck.may_continue());
    let why = run_round::out_of_time(&stuck, "`pnpm test shelf`");
    assert!(why.contains("dead end") && why.contains("not done: `pnpm test shelf`"));
    let note = run_round::pushed_note(
        &[run_round::Pushed {
            sha: "0a1b2c3d".into(),
            message: "Keep the cart total current".into(),
        }],
        &["apps/storefront/src/shelf/useShelfQuery.ts".into()],
        "coderhelm-wip/coderhelm/shelf-9",
    );
    assert!(!note.contains("Resume"), "{note}");
    assert!(!why.contains("Resume"));

    // The worker steps by progress and lands what a stopped round finished.
    let resume = include_str!("../resume.rs");
    let fix = fn_src(resume, "async fn run_fix_round(");
    let step = fix
        .find("round = super::round_step::after_step(")
        .expect("progress counted");
    let cont = fix[step..]
        .find("if round.may_continue()")
        .expect("continues on progress");
    assert!(fix[step + cont..].contains("super::round::stop_landing("));
    assert!(!fix.contains("out_of_time(round.kind, round.attempt)"));
    let feedback = include_str!("../feedback.rs");
    assert!(feedback.contains("feedback_round = feedback_round.stepped("));
    let stop = fn_src(
        include_str!("../round.rs"),
        "pub(crate) async fn stop_landing(",
    );
    assert!(stop.contains("land_agreeing("));
}

/// The proof of the fix is skipped on its head, in a workflow whose job
/// runs when any label is added: CoderHelm adds the label the team's rules
/// name and waits for the result. The teardown that runs only when the
/// pull request closes is no proof of it.
#[test]
fn a_skipped_label_triggered_proof_gets_its_label_and_is_waited_for() {
    let rows = vec![
        (
            "Shelf e2e".to_string(),
            gate(PREVIEW_E2E, ".github/workflows/shelf-preview.yml"),
        ),
        (
            "Shelf teardown".to_string(),
            gate(PREVIEW_E2E, ".github/workflows/shelf-preview.yml"),
        ),
    ];
    let on_pr = vec!["ch-review".to_string()];
    let mut skipped = workflow_gate::sort(&rows, &on_pr);
    assert_eq!(skipped.other_event, vec!["Shelf teardown"]);
    assert_eq!(skipped.label_gated[0].any, vec![ANY_LABEL]);
    let repo_labels: Vec<String> = ["ch-review", "shelf-preview", "deploy-preview"]
        .map(String::from)
        .to_vec();
    let allowed = vec!["shelf-preview".to_string()];
    let add = workflow_gate::choose(&skipped, &repo_labels, &allowed, &on_pr);
    assert_eq!(add, vec!["shelf-preview"]);
    skipped.labels_started(&add);

    let standing = Standing {
        skipped: vec!["Shelf e2e".into(), "Shelf teardown".into()],
        ..Default::default()
    };
    match test_fix::decide(&[], &standing, &skipped, false, None) {
        Hold::Wait(why) => {
            assert!(why.contains("CoderHelm started `Shelf e2e`"), "{why}");
            assert!(!why.contains("teardown"), "{why}");
        }
        other => panic!("waits for the started proof, got {other:?}"),
    }
    // The next look, with the label on and its run not reported yet: still
    // a wait, never "can't tell".
    let mut later = workflow_gate::sort(&rows, &["ch-review".into(), "shelf-preview".into()]);
    later.started_by_labels(&rows, &["shelf-preview".into()]);
    assert!(matches!(
        test_fix::decide(&[], &standing, &later, false, None),
        Hold::Wait(_)
    ));
    // The gate wires it: labels started, the ones it added on this head
    // counted, workflows started by hand.
    let src = fn_src(include_str!("../test_fix.rs"), "pub async fn ready_gate(");
    assert!(src.contains("skipped.labels_started(&add)"));
    assert!(src.contains("skipped.started_by_labels(&rows, &ours_here)"));
    assert!(src.contains(".dispatch_workflow(owner, repo, &file, &head_ref"));
}

/// A check whose workflow has only a manual start, and an app without the
/// permission to start workflows: the hold names that permission, once,
/// and nothing else.
#[test]
fn a_dispatch_only_proof_without_the_permission_names_it() {
    let rows = vec![(
        "Checkout suite".to_string(),
        gate(MANUAL_SUITE, ".github/workflows/checkout-suite.yml"),
    )];
    let mut skipped = workflow_gate::sort(&rows, &[]);
    assert_eq!(skipped.dispatchable.len(), 1);
    skipped.dispatched(
        ".github/workflows/checkout-suite.yml",
        Err(workflow_gate::dispatch_refusal(
            "HTTP status client error (403 Forbidden) for url (https://api.github.com/repos/acme/bookstore/actions/workflows/checkout-suite.yml/dispatches): {\"message\":\"Resource not accessible by integration\"}",
        )),
    );
    let standing = Standing {
        skipped: vec!["Checkout suite".into()],
        ..Default::default()
    };
    match test_fix::decide(&[], &standing, &skipped, false, None) {
        Hold::Untriggered { what, todo } => {
            assert!(what.contains("`Checkout suite`"));
            assert!(todo.contains("`actions: write`"), "{todo}");
            assert!(todo.contains("installation page"), "{todo}");
            assert!(!todo.contains("mark it ready"), "{todo}");
            assert!(!todo.contains("can't tell"), "{todo}");
            assert_eq!(todo.matches("`actions: write`").count(), 1);
        }
        other => panic!("holds with the missing permission, got {other:?}"),
    }
    // Started by hand: waited for.
    let mut started = workflow_gate::sort(&rows, &[]);
    started.dispatched(".github/workflows/checkout-suite.yml", Ok(()));
    assert!(matches!(
        test_fix::decide(&[], &standing, &started, false, None),
        Hold::Wait(_)
    ));
}

/// A fix whose change is a page object and its spec needs the suite run:
/// the preview reading never says "not needed" for it, and a "not needed"
/// an older reading wrote is read again.
#[test]
fn a_test_fix_needs_its_end_to_end_proof() {
    let tree: Vec<String> = [
        "package.json",
        "e2e/playwright.config.ts",
        "e2e/pages/shelf.page.ts",
        "e2e/tests/shelf.spec.ts",
        "apps/storefront/src/shelf/ShelfPanel.tsx",
    ]
    .map(String::from)
    .to_vec();
    let suite = pv::e2e_suite(&tree);
    let changed = vec!["e2e/pages/shelf.page.ts".to_string()];
    assert!(changed.iter().all(|c| !pv::is_user_visible(c)));
    assert!(pv::may_be_test(&changed[0]));
    assert_eq!(pv::e2e_proof_paths(&changed, suite.as_ref()), changed);
    // A change with no test and no page still needs nothing.
    assert!(pv::e2e_proof_paths(&["docs/shelf.md".into()], suite.as_ref()).is_empty());

    let old = pv::State {
        head: "abc".into(),
        why: "the change has no page a person sees".into(),
        ..Default::default()
    };
    assert_eq!(old.stage, pv::Stage::NotNeeded);
    assert!(!crate::passes::preview::settled(&old, "abc"));
    let now = pv::State {
        reader: pv::READER,
        ..old.clone()
    };
    assert!(crate::passes::preview::settled(&now, "abc"));
    let adv = fn_src(include_str!("../preview.rs"), "pub async fn advance(");
    let proof = adv.find("pv::e2e_proof_paths(").expect("reads the tests");
    let early = adv
        .find("\"the change has no page a person sees\"")
        .unwrap();
    assert!(proof < early);
    assert!(adv.contains("st.e2e_required = true;"));
}

/// A run already held after three steps of its round is run again by the
/// pull request watch, once, with nobody pressing Resume; a round at a
/// dead end is not.
#[test]
fn a_run_held_on_a_fixed_count_of_steps_is_picked_up_by_itself() {
    let mut r = Round::start(
        Kind::ReviewFix,
        2,
        "base0",
        "Keep the cart total current",
        true,
        chrono::Utc::now(),
    );
    r.wip_branch = "coderhelm-wip/coderhelm/shelf-9".into();
    let at = "2030-05-02T10:00:00+00:00";
    let inc = Incomplete::of(
        &r,
        "the review fix round ran out of its time budget 3 times in a row",
        at,
    );
    let item: HashMap<String, AttributeValue> = run_item(&[
        ("team_id", s("team-1")),
        ("run_id", s("run-1")),
        ("status", s("completed")),
        ("pr_number", n(9)),
        ("installation_id", n(77)),
        ("pr_url", s("https://github.com/acme/bookstore/pull/9")),
        (run_round::INCOMPLETE_FIELD, inc.to_attr()),
    ]);
    let c = pr_watch::candidate_of(&item).expect("a watched run");
    assert_eq!(c.limit_ended, at);
    let seen = Seen {
        open: true,
        head: "head9".into(),
        ..Default::default()
    };
    assert_eq!(
        pr_watch::resume_after_limit("completed", &seen, &Marks::default(), &c.limit_ended),
        Some(Act::ResumeRound(at.into()))
    );
    // A dead end says what it couldn't do and stays as it is.
    let mut stuck = r.clone();
    stuck.idle = MAX_IDLE_STEPS;
    assert!(!round::runs_again(&run_round::out_of_time(&stuck, "")));
    let resume = fn_src(
        include_str!("../resume.rs"),
        "pub(crate) async fn resume_limit_ended(",
    );
    assert!(resume.contains("super::round::runs_again(&inc.reason)"));
}
