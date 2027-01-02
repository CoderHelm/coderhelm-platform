//! zz. A finished run's pull request can be red because of something outside
//! the code: a change somebody makes elsewhere, or a GitHub permission the
//! app lacks.
//!
//! Guarantee: everything that says where the pull request stands names that
//! cause and the one thing to do. It holds for the commit and the checks it
//! was read on and no others. The person is told once, no stall alert is
//! raised, and CoderHelm runs the check again itself without spending a fix
//! round when it fails the same way.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;

use super::fixture::fn_src;
use crate::passes::outside_wait::note;
use crate::passes::own_problems::{blocked_delta, person_wait, pr_open, stall};
use crate::passes::pr_watch::{candidate_of, Candidate};
use common::merge_standing::{decide, examples, Facts, Standing};
use common::outside_cause::{Kept, CODE, FIELD};
use common::red_reach::{run_note, Reach, CI_END_OUTSIDE};

const HEAD: &str = "f3a9c0de11112222333344445555666677778888";
const NOW: &str = "2030-11-20T12:00:00Z";
const QUIET: &str = "2030-11-18T09:00:00Z";

fn reach() -> Reach {
    Reach::Outside {
        what: "keep `panel` in the CDN cache key".into(),
        place: "the fernway-infra repository".into(),
    }
}

fn kept() -> Kept {
    let mut k = Kept::of(&reach(), "E2E", "Error: 2 tabs expected", HEAD, QUIET).unwrap();
    k.cause.checks = vec!["e2e / tabs".into()];
    k
}

fn run(ci_end: &str, record: &str) -> HashMap<String, AttributeValue> {
    let s = |v: &str| AttributeValue::S(v.into());
    let n = |v: &str| AttributeValue::N(v.into());
    let mut i = HashMap::from([
        ("team_id".to_string(), s("TEAM#fernway")),
        ("run_id".to_string(), s("R1")),
        ("status".to_string(), s("completed")),
        ("repo".to_string(), s("fernway/shop")),
        ("pr_number".to_string(), n("42")),
        ("installation_id".to_string(), n("7")),
        ("ci_end".to_string(), s(ci_end)),
        ("ci_cause".to_string(), s(&run_note(&reach(), "E2E", false))),
        ("watch_ci_head".to_string(), s(HEAD)),
    ]);
    if !record.is_empty() {
        i.insert(FIELD.to_string(), s(record));
    }
    i
}

fn standing(c: &Candidate, head: &str, failing: &[&str]) -> Standing {
    decide(
        "fernway/shop",
        &Facts {
            head: head.into(),
            failing: failing.iter().map(|f| f.to_string()).collect(),
            outside: c.outside.clone().map(|k| k.cause),
            ci_ended: c.marks.ci_head == head,
            auto_merge: true,
            ..Default::default()
        },
    )
}

#[test]
fn the_runs_record_gives_the_cause_for_its_commit_and_checks_only() {
    let c = candidate_of(&run(CI_END_OUTSIDE, &kept().to_json())).unwrap();
    let s = standing(&c, HEAD, &["e2e / tabs"]);
    assert_eq!(s.code, CODE);
    assert!(s.needs_person);
    assert!(s.text.contains("keep `panel` in the CDN cache key"));
    assert!(s.text.contains("the fernway-infra repository"));
    // Another check is red too, or a new commit: read as any other red.
    for (head, failing) in [
        (HEAD, vec!["e2e / tabs", "unit"]),
        ("c0ffee0000000000", vec!["e2e / tabs"]),
    ] {
        assert_eq!(standing(&c, head, &failing).code, "checks_failing");
    }
    // Green: nothing of it is left.
    assert_ne!(standing(&c, HEAD, &[]).code, CODE);
    // Retry takes the ending off, and the reading with it.
    let c = candidate_of(&run("", &kept().to_json())).unwrap();
    assert_eq!(standing(&c, HEAD, &["e2e / tabs"]).code, "checks_failing");
    // A run that ended before the record was kept still says its cause.
    let c = candidate_of(&run(CI_END_OUTSIDE, "")).unwrap();
    let cause = c.outside.unwrap().cause;
    assert_eq!((cause.head.as_str(), cause.check.as_str()), (HEAD, "E2E"));
}

#[test]
fn the_person_is_told_once_and_no_stall_is_raised() {
    let c = candidate_of(&run(CI_END_OUTSIDE, &kept().to_json())).unwrap();
    let s = standing(&c, HEAD, &["e2e / tabs"]);
    let said = note(&s, "pat-fernway").unwrap();
    assert!(
        said.starts_with("@pat-fernway, `E2E` waits on a change"),
        "{said}"
    );
    assert!(said.contains("Make that change there"), "{said}");
    assert!(!crate::passes::ownership::hands_back_without_reason(&said));
    // The stall detector names the person on the page, and alerts nobody.
    let who = person_wait(Some(&s)).unwrap();
    let st = stall(true, QUIET, "", "", Some(&who), NOW).unwrap();
    assert!(st.person.is_some() && !st.diagnosis.contains("alerted"));
    assert!(stall(
        true,
        QUIET,
        &st.seen_value(NOW),
        "",
        Some(&who),
        "2030-12-20T12:00:00Z"
    )
    .is_none());
    // Told by the cause, not by the commit: a new head with it is silent.
    let mut moved = kept();
    moved.cause.head = "c0ffee".into();
    assert_eq!(moved.cause.key(), kept().cause.key());
    let tend = fn_src(
        include_str!("../outside_wait.rs"),
        "\npub(crate) async fn tend(",
    );
    assert!(tend.contains("claim(state, c, TOLD_FIELD, &key)"));
}

/// Every standing through the stall detector and the time it counts as
/// blocked: a wait on a person never alerts, the rest stay CoderHelm's.
#[test]
fn every_standing_reaches_the_stall_detector_on_purpose() {
    let mut blocked: Vec<String> = Vec::new();
    for s in examples() {
        let open = pr_open("completed", Some(&s));
        assert_eq!(open, !matches!(s.code.as_str(), "merged" | "closed"));
        let who = person_wait(Some(&s));
        assert_eq!(who.is_some(), s.needs_person, "{}", s.code);
        if let Some(st) = stall(open, QUIET, "", "x", who.as_deref(), NOW) {
            assert_eq!(st.person.is_some(), s.needs_person, "{}", s.code);
        }
        assert_eq!(note(&s, "").is_some(), s.code == CODE && s.needs_person);
        if blocked_delta(&s.to_json(), "2030-11-20T11:45:00Z", NOW) > 0
            && !blocked.contains(&s.code)
        {
            blocked.push(s.code);
        }
    }
    blocked.sort();
    assert_eq!(
        blocked,
        [
            "auto_merge_off",
            "checks_failing",
            CODE,
            "conflict",
            "conflict_refused",
            "draft",
            "needs_person_approval",
            "plan_needs_access",
            "repo_requires_person_review",
            "review_changes_requested",
        ]
    );
}

/// The reading is kept where the run ends, read before the standing, and
/// asked before a fix round is claimed.
#[test]
fn the_reading_is_kept_read_and_asked_in_order() {
    let finish = fn_src(include_str!("../resume.rs"), "\nasync fn finish_reach(");
    let keep = finish.find("outside_wait::keep(").unwrap();
    assert!(keep < finish.find("complete_run_with_status(").unwrap());
    let look = fn_src(include_str!("../pr_watch.rs"), "\npub async fn look(");
    let hold = look.find("outside_wait::hold(").unwrap();
    let decided = look.find("= standing(").unwrap();
    let tend = look.find("outside_wait::tend(").unwrap();
    assert!(hold < decided && decided < tend);
    let feedback = include_str!("../feedback.rs");
    let same = feedback.find("outside_wait::same_red(").unwrap();
    assert!(same < feedback.find("super::claim_auto_fix_round(").unwrap());
    let again = fn_src(include_str!("../outside_wait.rs"), "\nasync fn run_again(");
    let claimed = again.find("Some(&c.outside_json)").unwrap();
    assert!(claimed < again.find("rerun_failed_jobs(").unwrap());
}
