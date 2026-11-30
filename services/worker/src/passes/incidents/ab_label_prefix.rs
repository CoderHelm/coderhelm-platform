//! ab. A test fix's draft had its stage deploy and its stage end-to-end
//! check skipped. The reading of why (`y_skipped_checks_wait`) went
//! through the stage workflow line by line and kept every quoted string
//! next to a label test as a label name. The fixture below has the same
//! shape: a job whose `>-` condition runs over several lines,
//!
//! ```text
//! (labeled && contains(github.event.label.name, 'deploy:stage')) ||
//! (labeled && (github.event.label.name == 'e2e:run' ||
//!              startsWith(github.event.label.name, 'e2e:')) &&
//!   contains(github.event.pull_request.labels.*.name, 'deploy:stage')) || …
//! ```
//!
//! so the end-to-end check read as "any of `deploy:stage`, `e2e:run`,
//! `e2e:`". The stage label was refused (deploy labels never are added),
//! and the team's settings allowed `e2e:run` and the family `e2e:*`, whose
//! match let the bare `e2e:` through. CoderHelm added `e2e:run` and `e2e:`.
//! Adding a label that doesn't exist creates it, so the repository got a
//! label `e2e:` that matches no real area, and `e2e:run` alone could never
//! run the job: every way needs the stage label too. The next reading saw
//! the labels on the pull request and called the check unknown.
//!
//! Guarantees:
//! - A job's `if:` is read as an expression, multi-line blocks included,
//!   into the label combinations that run it; a job that needs another asks
//!   for that one's labels too.
//! - A prefix or substring test is a pattern, never a label: CoderHelm adds
//!   only an existing repository label that satisfies it, the one the
//!   team's settings name when several do, and nothing when that isn't one
//!   certain label. A family allows `e2e:nav`, never `e2e:`.
//! - A label is added only when it alone runs the check, the team's
//!   settings allow it, it is not a deploy, staging or production label,
//!   and no such label is on the pull request already. Otherwise the hold
//!   names the exact real label for a person to add.
//! - A label CoderHelm added by the old reading that was a bare prefix, or
//!   couldn't run its check alone, comes off the pull request when CoderHelm
//!   itself put it there; a bare-prefix repository label GitHub made for
//!   that add is deleted when nothing else carries it.

use common::e2e::workflow_gate::{self, LabelWay};
use serde_json::json;

use super::fixture::fn_src;
use crate::passes::review_labels::LabelRules;
use crate::passes::skipped_checks;

/// A made-up stage workflow for the storefront.
const STAGE: &str = r#"
name: Stage
on:
  push:
    branches: [main]
  pull_request:
    types: [labeled, synchronize]
jobs:
  stage_web:
    name: Stage storefront
    if: >-
      github.event_name == 'push' ||
      (github.event.action == 'labeled' && contains(github.event.label.name, 'deploy:stage')) ||
      (github.event.action == 'labeled' &&
       (github.event.label.name == 'e2e:run' || startsWith(github.event.label.name, 'e2e:')) &&
       contains(github.event.pull_request.labels.*.name, 'deploy:stage')) ||
      (github.event.action == 'synchronize' && contains(github.event.pull_request.labels.*.name, 'deploy:stage'))
    runs-on: ubuntu-latest
  e2e_stage:
    name: e2e (stage)
    needs: stage_web
    uses: ./.github/workflows/e2e.yml
"#;

const CHECK: &str = "e2e (stage)";

fn repo_labels() -> Vec<String> {
    [
        "ch-review",
        "e2e:run",
        "deploy:stage",
        "deploy:preview",
        "e2e:cart",
        "e2e:nav",
        "e2e:search",
        // Made by the add.
        "e2e:",
    ]
    .map(String::from)
    .to_vec()
}

fn rows() -> Vec<(String, Option<workflow_gate::WorkflowGate>)> {
    vec![(CHECK.to_string(), Some(workflow_gate::read(STAGE)))]
}

#[test]
fn the_condition_is_read_as_combinations_and_the_prefix_as_a_prefix() {
    let g = workflow_gate::read(STAGE);
    let job = g.job_for(CHECK).unwrap();
    let way = |need: &[&str]| LabelWay {
        need: need.iter().map(|s| s.to_string()).collect(),
        forbid: vec![],
    };
    assert_eq!(
        job.ways,
        vec![
            way(&["*deploy:stage*"]),
            way(&["e2e:run", "deploy:stage"]),
            way(&["e2e:*", "deploy:stage"]),
            way(&["deploy:stage"]),
        ]
    );
    // The old reading's label list had `e2e:` in it; no pattern means it.
    assert!(!g.labels().iter().any(|l| l == "e2e:"));
    assert!(g
        .labels()
        .iter()
        .all(|p| !workflow_gate::matches(p, "e2e:")));
    // Only the stage label runs it alone; `e2e:run` alone never does.
    let s = workflow_gate::sort(&rows(), &["ch-review".into()]);
    assert_eq!(s.label_gated.len(), 1);
    assert!(!s.label_gated[0].any.iter().any(|p| p == "e2e:run"));
}

#[test]
fn nothing_is_added_and_the_hold_names_the_real_label() {
    let on_pr = vec!["ch-review".to_string()];
    let mut s = workflow_gate::sort(&rows(), &on_pr);
    // The team names `e2e:run` and `deploy:stage`, and allows `e2e:*`.
    let named: Vec<String> = ["e2e:run", "deploy:stage"].map(String::from).to_vec();
    assert!(workflow_gate::choose(&s, &repo_labels(), &named, &on_pr).is_empty());
    s.resolve_labels(&repo_labels(), &named);
    assert_eq!(
        s.action().unwrap(),
        "Add the `deploy:stage` label to run `e2e (stage)` (CoderHelm never adds a deploy, \
         staging or production label by itself)."
    );
    // A family allows its labels, never the bare prefix.
    let rules = LabelRules::parse("e2e:*, e2e:run, deploy:stage", "", "");
    assert!(rules.allowed("e2e:nav"));
    assert!(!rules.allowed("e2e:"));
    // The settings gate refuses a pattern, a bare prefix and deploy labels
    // before it reads the settings.
    let src = include_str!("../review_pr.rs");
    let may = fn_src(src, "pub(crate) async fn may_add_label(");
    assert!(may.contains("is_bare_prefix(label)"));
    assert!(may.contains("is_deploy_label(label)"));
    assert!(may.contains("label.contains('*')"));
    assert!(may.contains("cfg.auto_labels && cfg.label_rules.allowed(label)"));
}

#[test]
fn a_label_is_added_only_from_the_repo_labels_and_only_when_certain() {
    // A prefix-only job: several `e2e:` labels, none named by the team.
    let prefix = workflow_gate::read(
        "jobs:\n  e2e:\n    name: e2e\n    if: startsWith(github.event.label.name, 'e2e:')\n",
    );
    let rows = vec![("e2e".to_string(), Some(prefix))];
    let s = workflow_gate::sort(&rows, &[]);
    assert!(workflow_gate::choose(&s, &repo_labels(), &[], &[]).is_empty());
    // The team's settings name one: that one, never `e2e:`.
    assert_eq!(
        workflow_gate::choose(&s, &repo_labels(), &["e2e:nav".into()], &[]),
        vec!["e2e:nav"]
    );
    // The repo has only the bare prefix: nothing.
    assert!(workflow_gate::choose(&s, &["e2e:".into()], &[], &[]).is_empty());
    // An exact label the repo lacks is never added (adding would make it).
    let exact = workflow_gate::read(
        "jobs:\n  e2e:\n    name: e2e\n    if: github.event.label.name == 'run-e2e'\n",
    );
    let s = workflow_gate::sort(&[("e2e".to_string(), Some(exact))], &[]);
    assert!(workflow_gate::choose(&s, &repo_labels(), &[], &[]).is_empty());
    assert_eq!(
        workflow_gate::choose(&s, &["run-e2e".into()], &[], &[]),
        vec!["run-e2e"]
    );
    // Nothing next to a deploy label already on the pull request.
    assert!(
        workflow_gate::choose(&s, &["run-e2e".into()], &[], &["deploy:stage".into()]).is_empty()
    );
    // The ready check adds only what `choose` picks from the repo labels.
    let src = include_str!("../test_fix.rs");
    let gate = fn_src(src, "pub async fn ready_gate(");
    assert!(gate.contains("list_repo_labels("));
    assert!(gate.contains("workflow_gate::choose(&skipped, &repo_labels"));
    assert!(!gate.contains("skipped.labels()"));
    // Gates read the old way are never used again.
    let cache = include_str!("../skipped_checks.rs");
    assert!(cache.contains("WORKFLOW_GATES3#"));
}

#[test]
fn the_labels_added_by_mistake_come_off_and_the_made_label_goes() {
    // The gate record as the old reading wrote it.
    let sha = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678";
    let records = vec![format!("{sha}:e2e:run"), format!("{sha}:e2e:")];
    let ours = skipped_checks::added_before(&records);
    assert_eq!(ours, vec!["e2e:run", "e2e:"]);
    // New records are never taken for the old reading's.
    assert!(skipped_checks::added_before(&[skipped_checks::added_key(sha, "e2e:nav")]).is_empty());
    let on_pr: Vec<String> = ["ch-review", "e2e:run", "e2e:"].map(String::from).to_vec();
    assert_eq!(
        workflow_gate::to_take_off(&rows(), &on_pr, &ours, &repo_labels(), &[]),
        vec!["e2e:run", "e2e:"]
    );
    // Only when CoderHelm itself put it on last.
    let events = json!([
        {"event": "labeled", "label": {"name": "e2e:run"}, "actor": {"login": "coderhelm[bot]"}},
        {"event": "labeled", "label": {"name": "e2e:"}, "actor": {"login": "coderhelm[bot]"}},
        {"event": "unlabeled", "label": {"name": "e2e:run"}, "actor": {"login": "a-person"}},
        {"event": "labeled", "label": {"name": "e2e:run"}, "actor": {"login": "a-person"}},
    ]);
    assert!(skipped_checks::labeled_last_by(
        &events,
        "e2e:",
        "coderhelm[bot]"
    ));
    assert!(!skipped_checks::labeled_last_by(
        &events,
        "e2e:run",
        "coderhelm[bot]"
    ));
    // The repo label GitHub made for the add (grey, no description) may be
    // deleted; one a person made is left.
    assert!(skipped_checks::made_by_an_add(
        &json!({"name": "e2e:", "color": "ededed", "description": null})
    ));
    assert!(!skipped_checks::made_by_an_add(
        &json!({"name": "e2e:", "color": "1d76db", "description": "Area suites"})
    ));
    let take = fn_src(
        include_str!("../skipped_checks.rs"),
        "pub async fn take_off_mistakes(",
    );
    assert!(take.contains("labeled_last_by(&events, &l, &bot)"));
    assert!(take.contains("made && !used"));
}
