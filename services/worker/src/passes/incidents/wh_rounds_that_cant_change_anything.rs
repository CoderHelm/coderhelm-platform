//! wh. CI fix rounds met red checks no change to their branch could fix: a
//! staging infrastructure apply that failed on shared state another pull
//! request had changed, and an end-to-end test that failed because an
//! edge cache configured in another repository dropped a query string from
//! its cache key. Each round read the failure correctly, wrote that the fix lived
//! elsewhere, and changed no code. The loop then asked again "with a
//! different approach", met the same answer, and ended the run failed. A
//! second run on the same ticket did it all again, and two runs read the
//! same red two ways because the job's name differed. The earlier content
//! gap fix never caught them: it reads a word list for missing content,
//! and after a round it only ends the loop on a content verdict for a
//! failing test the report named.
//!
//! Guarantees: every CI fix round ends its account with a typed verdict of
//! where the fix lives, including a change outside the repository with its
//! place, or a GitHub permission the app lacks and what for; the verdict is
//! checked against the branch's diff (a claim that names a file the branch
//! changes, or this repository, is the branch's); a round that changed no
//! code ends the loop with that reading, said once on the pull request,
//! the pull request ready and the run completed, or, for a fix that lives
//! here, handed to a person with the round's reason, never a next round on
//! the same approach; and the reading is kept on the ticket under the
//! failure's own words, so a later run meeting the same failure spends no
//! round on it.

use super::fixture::fn_src;
use common::content_gap;
use common::red_reach::{self, Reach, Reading, Red};

/// A staging apply that fails on shared state the branch doesn't hold.
const APPLY: &str = "\u{1b}[31m│\u{1b}[0m \u{1b}[1mError: destroying queue (acme-stage-mailer-dlq): operation DeleteQueue, code 900, RequestID: AAAA0001, the queue still holds messages";
const APPLY_ROUND: &str = "I made no code change this round. The staging apply fails on a queue another pull request added to the shared staging state; this branch never declares it and can't drain it.\n\nCause: outside_change: drain and release the shared staging mailer queue the other pull request added, or land that pull request first | where: the shared staging environment";

/// An end-to-end test that fails because the edge cache, configured in
/// another repository, drops a query string from its cache key.
const EDGE: &str = "Error: page 2 of the order history rendered page 1: check that the edge cache keeps 'page' in the acme-shop cache key";
const EDGE_ROUND: &str = "I didn't change any code. The preview passes the whole query string and the list renders page 2; the staging edge cache leaves `page` out of its key.\n\nCause: outside_change: add `page` to the edge cache key's query strings | where: the acme/infra repository";

fn red<'a>(check: &'a str, error: &'a str, changed: &'a [String]) -> Red<'a> {
    Red {
        check,
        error,
        repo: "acme/shop",
        changed,
        red_on_default: false,
    }
}

#[test]
fn the_content_reading_alone_missed_these_shapes() {
    // No content words, no failing test parsed from the deploy job's
    // report: the earlier reading let a round go and, after it, went on.
    assert_eq!(content_gap::names_gap(APPLY), None);
    assert_eq!(content_gap::names_gap(EDGE), None);
    assert_eq!(
        content_gap::classify(EDGE, false, &[]),
        content_gap::Verdict::NotContent
    );
    for (round, failure) in [(APPLY_ROUND, APPLY), (EDGE_ROUND, EDGE)] {
        for test_failed in [false, true] {
            assert_eq!(
                content_gap::after_round(round, failure, false, test_failed, &[]),
                content_gap::Verdict::NotContent
            );
        }
    }
}

#[test]
fn a_round_that_finds_the_fix_outside_ends_the_loop_with_what_and_where() {
    let changed = vec!["apps/storefront/src/components/OrderHistory.tsx".to_string()];
    let r = red("stage-deploy", EDGE, &changed);
    let reach = red_reach::after_round(&r, EDGE_ROUND);
    assert_eq!(
        reach,
        Reach::Outside {
            what: "add `page` to the edge cache key's query strings".into(),
            place: "the acme/infra repository".into(),
        }
    );
    let sec = red_reach::section(&reach, "stage-deploy").unwrap();
    assert!(sec.starts_with("## Before merge: a change outside this repository"));
    assert!(sec.contains("- Where: the acme/infra repository"));
    assert!(sec.contains("stopped its CI fix rounds"));
    assert!(sec.contains("ready for review"));
    for old in [
        "doesn't know how to repair",
        "without getting it green",
        "stays a draft",
    ] {
        assert!(!sec.contains(old), "{old}");
    }
    // The apply on shared state: the same ending.
    let r = red("infra-stage", APPLY, &changed);
    assert!(matches!(
        red_reach::after_round(&r, APPLY_ROUND),
        Reach::Outside { ref place, .. } if place == "the shared staging environment"
    ));
    // The endings let the run be done, and the ready decision reads them.
    for end in [red_reach::CI_END_OUTSIDE, red_reach::CI_END_PERMISSION] {
        assert!(content_gap::allows_done(end));
        assert!(crate::passes::resume::ci_state_of_record("failed", end).allows_done());
    }
    assert_eq!(
        crate::passes::GaveUp::NeedsOutside.as_str(),
        red_reach::CI_END_OUTSIDE
    );
    assert_eq!(
        crate::passes::GaveUp::NeedsPermission.as_str(),
        red_reach::CI_END_PERMISSION
    );
}

#[test]
fn a_claim_the_branch_can_reach_is_the_branchs_and_still_ends_the_loop() {
    // The branch changes the file the round names: the fix lives here.
    let changed = vec!["infra/edge/cache-policy.tf".to_string()];
    let r = red("stage-deploy", EDGE, &changed);
    let reach = red_reach::after_round(
        &r,
        "Cause: outside_change: add `page` in infra/edge/cache-policy.tf | where: the edge cache",
    );
    assert!(matches!(reach, Reach::Here { .. }), "{reach:?}");
    assert!(red_reach::section(&reach, "stage-deploy").is_none());
    // A round that wrote no verdict: read from the default branch.
    let none: Vec<String> = vec![];
    let mut r = red("stage-deploy", APPLY, &none);
    assert!(matches!(
        red_reach::after_round(&r, "no idea"),
        Reach::Here { .. }
    ));
    r.red_on_default = true;
    assert!(matches!(
        red_reach::after_round(&r, "no idea"),
        Reach::Outside { .. }
    ));
}

#[test]
fn a_missing_permission_is_named_once_and_the_run_completes() {
    let none: Vec<String> = vec![];
    let r = red("e2e", EDGE, &none);
    let reach = red_reach::after_round(
        &r,
        "I opened what I could.\nCause: permission: actions:write | for: re-run the failed end-to-end job",
    );
    assert_eq!(
        reach,
        Reach::Permission {
            grant: "actions:write".into(),
            what: "re-run the failed end-to-end job".into(),
        }
    );
    let sec = red_reach::section(&reach, "e2e").unwrap();
    assert!(sec.contains("GitHub permission CoderHelm lacks"));
    assert!(sec.contains("did what it could without it"));
    assert!(red_reach::run_note(&reach, "e2e", false).contains("names the permission once"));
    // The run's one permission status, not one per run id.
    let src = include_str!("../resume.rs");
    let finish = fn_src(src, "\nasync fn finish_reach(");
    assert!(finish.contains("actions_write_missing("));
}

#[test]
fn a_later_run_on_the_ticket_reads_the_same_failure_before_any_round() {
    let changed = vec!["apps/storefront/src/components/OrderHistory.tsx".to_string()];
    let first = red("infra / stage", APPLY, &changed);
    let reach = red_reach::after_round(&first, APPLY_ROUND);
    let kept = Reading::of(&first, &reach, "R1", "t0").unwrap();
    let all = red_reach::readings_from_json(&red_reach::with_reading(vec![], kept));
    // The next run: another job name, new request ids, same failure.
    let again = "Error: destroying queue (acme-stage-mailer-dlq): operation DeleteQueue, code 900, RequestID: BBBB0002, the queue still holds messages";
    let next = red("infra-stage", again, &changed);
    assert_eq!(red_reach::before_round(&next, &all), Some(reach));
    assert!(
        red_reach::run_note(&red_reach::before_round(&next, &all).unwrap(), "x", true)
            .contains("An earlier run on this ticket read this same failure")
    );
    // Another failure gets its round.
    let other = red(
        "stage-deploy",
        "Error: expect(received).toEqual(expected)",
        &changed,
    );
    assert_eq!(red_reach::before_round(&other, &all), None);
}

#[test]
fn the_ci_loop_reads_the_ticket_before_it_claims_a_round_and_never_retries_a_no_change_round() {
    let src = include_str!("../resume.rs");
    let read = src
        .find("common::red_reach::before_round(&red, &readings)")
        .expect("read before the round");
    // The cycle's budget starts with its progress check (the stall
    // record), then the claim: both after the read.
    let budget = src[read..]
        .find("check_and_record_stall(state")
        .expect("the progress check after it");
    assert!(budget < 2500, "read right before the fix budget is claimed");
    assert!(
        src[read + budget..]
            .find("claim_auto_fix_slot")
            .expect("the claim")
            < 2000
    );
    // Every round is asked for the typed verdict.
    assert!(src.contains("feedback.push_str(common::red_reach::ASK);"));
    // The third is the round whose fix our own write guard refused.
    assert_eq!(src.matches("+ common::red_reach::ASK").count(), 3);
    // The no-change branch: classified, then ended, never asked again.
    let i = src
        .find("if result.files_modified.is_empty() {")
        .expect("the no-change branch");
    let branch = &src[i..];
    let branch = &branch[..branch.find("super::GaveUp::NoChange").unwrap()];
    let unrelated = branch.find("unrelated_standing(").unwrap();
    let content = branch.find("content_after_round(").unwrap();
    let reach = branch.find("common::red_reach::after_round(").unwrap();
    let hand = branch.find("return hand_off_red_ci(").unwrap();
    assert!(unrelated < content && content < reach && reach < hand);
    assert!(!branch.contains("continue 'fix;"));
    assert!(!branch.contains("next_attempt_feedback("));
    let finish = fn_src(src, "\nasync fn finish_reach(");
    assert!(finish.contains("save_reach_reading("));
    assert!(finish.contains("mark_pr_ready("));
    assert!(finish.contains("common::run_status::COMPLETED"));
    assert!(!finish.contains("fail_run("));
    // The gateway's analytics count these endings as not given up.
    let analytics = include_str!("../../../../gateway/src/routes/analytics.rs");
    assert!(analytics.contains("common::red_reach::ends_done(&self.ci_end)"));
}
