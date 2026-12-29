//! zz. A team named a deploy label in its settings, and a finished run's pull
//! request was opened with it. The repository's workflow has a first job
//! that reads who added the label and passes with "not allowed" for a bot,
//! and the deploy job that needs that answer, so the deploy was skipped.
//! Checks were green and the review approved. The pull request stayed a
//! draft with "the preview deploy and its end-to-end checks are running on
//! this head", although nothing ran.
//!
//! Why: a skipped covering check on a draft always read as started and not
//! reported yet. The wait's own budget was in minutes, but the draft's hold
//! was due at the two hour limit of every wait, and each decision in
//! between moved the hourly look on.
//!
//! Guarantee: a deploy the repository's workflow skipped with its label on
//! is an answer. Once that workflow's run for the label has completed, the
//! wait ends with the reason said on the pull request, never as a deploy
//! that passed, and the pull request leaves draft. A skip that may be
//! another label's is not taken for it, a deploy that runs is waited for,
//! and a failed one holds. A wait counted in minutes is looked at again
//! when they are over.

use crate::passes::await_merge::{classify_check_runs, Ci as GateCi};
use crate::passes::preview::{covering_results, due_at, end_skipped, settle, settle_backend};
use crate::passes::ready::{self, decide, due_with_preview, found, Ci, Decision, Facts};
use common::deploy_label::SkipFacts;
use common::draft_hold::{DraftHold, Kind, Reason};
use common::preview::{progress, Stage, State};
use serde_json::{json, Value};

const HEAD: &str = "abc1234";
const LABEL: &str = "CI:DEPLOY_APP";
const PATH: &str = ".github/workflows/deploy.yml";
const WORKFLOW: &str = r#"
on:
  pull_request:
    types: [labeled, synchronize]
jobs:
  who:
    name: Who added the label
    if: contains(github.event.pull_request.labels.*.name, 'CI:DEPLOY_APP')
    runs-on: x
  deploy:
    name: Deploy app
    needs: who
    if: needs.who.outputs.allowed == 'true'
    runs-on: x
"#;

fn time(hms: &str) -> String {
    format!("2026-11-17T{hms}Z")
}
fn unix(hms: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(&time(hms))
        .unwrap()
        .timestamp()
}
fn check(name: &str, status: &str, conclusion: Option<&str>) -> Value {
    json!({"name": name, "status": status, "conclusion": conclusion, "started_at": time("10:00:05")})
}
fn wf_run(status: &str, created: &str) -> Value {
    let ended = (status == "completed").then_some("success");
    json!({"path": PATH, "event": "pull_request", "status": status, "conclusion": ended, "created_at": time(created)})
}

/// The head's preview as a look at `now` reads it (`preview::advance`, its
/// reads faked): the pull request was opened with the label at 10:00:00.
fn look(deploy: Value, runs: &[Value], now: &str) -> State {
    look_at(deploy, runs, now, true)
}

/// [`look`] at the pull request as a draft, or marked ready.
fn look_at(deploy: Value, runs: &[Value], now: &str, draft: bool) -> State {
    let workflows = vec![(PATH.to_string(), WORKFLOW.to_string())];
    let labels = vec![LABEL.to_string()];
    let covers = common::deploy_label::covers(&workflows, &labels);
    assert_eq!(covers.len(), 2, "both jobs are the label's");
    let listing =
        json!({"check_runs": [check("Who added the label", "completed", Some("success")), deploy]});
    let mut st = State {
        head: HEAD.into(),
        covers: covers.clone(),
        checks: covering_results(&listing, &covers),
        waiting_since: time("10:00:00"),
        ..Default::default()
    };
    let events =
        json!([{"event": "labeled", "label": {"name": LABEL}, "created_at": time("10:00:00")}]);
    let facts = SkipFacts {
        workflows: &workflows,
        draft_gated: &[],
        labels: &labels,
        events: Some(&events),
        runs: Some(runs),
        waiting_since: unix("10:00:00"),
        now: unix(now),
    };
    let stage = progress(&st.checks, draft);
    let (stage, known) = end_skipped(&mut st, stage, false, &covers, &facts);
    settle_backend(&mut st, Some(stage), &time(now));
    st.due_at = due_at(&st, false, known);
    st
}

fn skipped() -> Value {
    check("Deploy app", "completed", Some("skipped"))
}

fn facts(preview: State) -> Facts {
    Facts {
        draft: true,
        head: HEAD.into(),
        ci: Ci {
            green: true,
            why: String::new(),
        },
        approved: true,
        preview: Some(preview),
        ..Default::default()
    }
}

#[test]
fn a_deploy_the_workflow_skipped_ends_the_wait_and_the_draft() {
    let st = look(skipped(), &[wf_run("completed", "10:00:02")], "10:04:00");
    assert_eq!(st.stage, Stage::Blocked);
    assert!(!st.pending());
    assert!(matches!(decide(&facts(st.clone())), Decision::Ready { .. }));
    // Said where the pull request says what it is ready on, and never as a
    // deploy that ran.
    let line = common::waiting_line::line(&common::waiting_line::Inputs {
        pr: 7,
        standing: None,
        hold: None,
        preview: Some(&st),
        checks_passed: true,
    });
    assert!(
        line.contains("`Deploy app` was skipped by the repository's own workflow"),
        "{line}"
    );
    assert!(line.contains("this change was not deployed"), "{line}");
    assert!(!line.contains("preview checked"), "{line}");
    let step = crate::passes::round_step::preview_line(st.stage, &st.url, &st.why);
    assert!(
        step.contains("it can't run (`Deploy app` was skipped"),
        "{step}"
    );
    // The description lists it as not verified, not as work to come.
    let mut f = common::pr_facts::Facts::default();
    crate::passes::description_facts::with_preview(&mut f, Some(&st));
    assert_eq!(f.unverified.len(), 1);
    assert!(f.unverified[0]
        .why
        .contains("was skipped by the repository's own workflow"));
}

#[test]
fn once_out_of_draft_the_first_jobs_pass_is_not_taken_for_the_deploys() {
    let done = [wf_run("completed", "10:00:02")];
    let st = look_at(skipped(), &done, "10:20:00", false);
    assert_eq!(st.stage, Stage::Blocked);
    assert!(
        st.why.contains("this change was not deployed"),
        "{}",
        st.why
    );
    // The label put on again: its run is listed, so it is waited for.
    let own = [done[0].clone(), wf_run("queued", "10:19:00")];
    let st = look_at(skipped(), &own, "10:20:00", false);
    assert_eq!(st.stage, Stage::Triggered);
    // It deployed: checked.
    let ok = check("Deploy app", "completed", Some("success"));
    assert_eq!(look_at(ok, &done, "10:30:00", false).stage, Stage::Checked);
}

#[test]
fn a_skip_that_may_be_another_labels_does_not_end_the_wait() {
    // Another label's run of the same workflow skipped the deploy; the
    // label's own run isn't listed yet.
    let st = look(skipped(), &[wf_run("completed", "10:00:01")], "10:00:30");
    assert_eq!(st.stage, Stage::Triggered);
    assert_eq!(st.due_at, "2026-11-17T10:03:00+00:00");
    assert!(matches!(decide(&facts(st)), Decision::Wait { ref why, .. }
        if why == ready::PREVIEW_WAIT));
    // Listed and still to run: waited for, past the grace too.
    let own = [
        wf_run("completed", "10:00:01"),
        wf_run("queued", "10:00:03"),
    ];
    assert_eq!(look(skipped(), &own, "10:20:00").stage, Stage::Triggered);
}

#[test]
fn a_deploy_that_runs_is_waited_for_and_a_failed_one_holds() {
    let runs = [wf_run("in_progress", "10:00:02")];
    let st = look(check("Deploy app", "in_progress", None), &runs, "10:20:00");
    assert_eq!(st.stage, Stage::Deploying);
    assert_eq!(st.due_at, "2026-11-17T11:00:00+00:00");
    assert!(matches!(decide(&facts(st)), Decision::Wait { .. }));
    let done = [wf_run("completed", "10:00:02")];
    let st = look(
        check("Deploy app", "completed", Some("failure")),
        &done,
        "10:20:00",
    );
    assert_eq!(st.stage, Stage::Failed);
    assert!(matches!(found(&facts(st)), Decision::Held { .. }));
}

#[test]
fn required_end_to_end_checks_that_were_skipped_are_never_called_checked() {
    let mut st = look(skipped(), &[wf_run("completed", "10:00:02")], "10:04:00");
    st.e2e_required = true;
    st.e2e_covered = true;
    // An address the team's template gives doesn't make them passed.
    let up = common::preview_find::Answer::Up(common::preview_find::Found {
        url: "https://pr-7.preview.example.com".into(),
        ..Default::default()
    });
    settle(&mut st, Some(Stage::Blocked), &up, &time("10:04:00"));
    assert_eq!(st.stage, Stage::Blocked);
    assert!(st.why.contains("was skipped"));
    // A spec the change still owes is waited for as before.
    st.e2e_covered = false;
    assert!(matches!(decide(&facts(st)), Decision::Wait { ref why, .. }
        if why == ready::E2E_WAIT));
}

#[test]
fn the_label_put_on_again_is_read_again() {
    use crate::passes::pr_watch::preview_due;
    let st = look(skipped(), &[wf_run("completed", "10:00:02")], "10:04:00");
    assert!(!crate::passes::preview::settled(&st, HEAD));
    let kept = st.to_json();
    assert!(preview_due(&kept, HEAD, true, &time("12:00:00")));
    // Nothing new on the pull request: not looked at every sweep.
    assert!(!preview_due(&kept, HEAD, false, &time("12:00:00")));
}

#[test]
fn a_wait_counted_in_minutes_is_decided_again_when_they_are_over() {
    let now = chrono::Utc::now();
    let ago = |m: i64| (now - chrono::Duration::minutes(m)).to_rfc3339();
    let mut st = State {
        head: HEAD.into(),
        stage: Stage::Deploying,
        waiting_since: ago(50),
        ..Default::default()
    };
    st.due_at = due_at(&st, false, None);
    let spec = common::wait_model::spec(
        Kind::Waiting,
        vec![Reason::new(ready::PREVIEW_WAIT, "")],
        7,
        "",
        common::wait_model::Required::decided(),
    );
    let mut hold: DraftHold =
        due_with_preview(common::wait_model::hold(spec).unwrap(), &facts(st.clone()));
    assert_eq!(hold.deadline, st.due_at);
    hold.version = "this-code".into();
    let step = |h: &DraftHold, mins: i64| {
        let c = ready::Candidate {
            team_id: "TEAM#1".into(),
            run_id: "01RUNWAIT".into(),
            status: "completed".into(),
            owner: "acme".into(),
            repo: "api".into(),
            pr: 7,
            installation_id: 41,
            hold: Some(h.clone()),
        };
        ready::sweep_step(&c, now + chrono::Duration::minutes(mins), "this-code")
    };
    // Decided just now, ten minutes before the budget ends: one look then,
    // not an hour after this decision, and none in between.
    assert_eq!(step(&hold, 5), ready::SweepStep::Peek);
    assert_eq!(step(&hold, 11), ready::SweepStep::Decide);
    // The recorded decisions carry that time.
    let src = include_str!("../ready.rs");
    let settle = super::fixture::fn_src(src, "\npub async fn settle(");
    assert_eq!(settle.matches("due_with_preview(h, &facts)").count(), 2);
}

#[test]
fn the_merge_gate_does_not_wait_for_the_skipped_deploy() {
    let checks = [
        check("Who added the label", "completed", Some("success")),
        skipped(),
    ];
    assert!(matches!(classify_check_runs(&checks).ci(), GateCi::Green));
}
