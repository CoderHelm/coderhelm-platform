//! zw. A change with nothing a person sees (a firewall list in an
//! infrastructure repository) finished with its checks green and the review
//! approving, and its pull request stayed a draft: it waited for "each
//! ticket criterion's end-to-end test runs on staging and on the preview".
//! No end-to-end test was required, nothing made the proof, and nothing was
//! set to end the wait. The run page said "completed" and nobody was asked
//! anything.
//!
//! Guarantee: a wait is made one way (`common::wait_model::hold`), which
//! needs the fact that makes it required; a wait whose fact is false is
//! refused. The two-way proof is owed only when the change requires an
//! end-to-end test. Every kind of hold carries what wakes it, a deadline and
//! what happens at the deadline. No code makes a draft hold any other way.

use crate::passes::ready::{decide, Ci, Decision, Facts, TWO_WAY_WAIT};
use common::draft_hold::{Kind, Reason};
use common::wait_model::{hold, spec, Refused, Required};

fn facts(e2e_required: bool) -> Facts {
    let preview = common::preview::State {
        head: "abc".into(),
        stage: common::preview::Stage::Checked,
        e2e_required,
        // A spec exists; only the two-way proof is outstanding.
        e2e_covered: true,
        ..Default::default()
    };
    Facts {
        draft: true,
        head: "abc".into(),
        ci: Ci {
            green: true,
            why: String::new(),
        },
        approved: true,
        preview: Some(preview),
        // The criteria are not proven on this head.
        two_way: crate::passes::e2e_proof::Standing::Pending,
        ..Default::default()
    }
}

#[test]
fn a_change_needing_no_end_to_end_test_is_not_held_for_one() {
    // The shape of the stuck pull request: nothing required, proof pending.
    match decide(&facts(false)) {
        Decision::Ready { .. } => {}
        other => panic!("held for a proof nothing requires: {other:?}"),
    }
    // A change that does require one still waits for it.
    assert!(matches!(
        decide(&facts(true)),
        Decision::Wait { ref why, .. } if why == TWO_WAY_WAIT
    ));
}

#[test]
fn a_wait_nothing_requires_is_refused_where_it_is_made() {
    let r = hold(spec(
        Kind::Waiting,
        vec![Reason::new(TWO_WAY_WAIT, "")],
        402,
        "",
        Required::fact("e2e_required", false),
    ));
    assert_eq!(r.unwrap_err(), Refused::NotRequired("e2e_required"));
}

#[test]
fn every_kind_of_hold_has_a_wake_a_deadline_and_a_deadline_action() {
    for kind in [Kind::Held, Kind::Waiting, Kind::Failed] {
        let h = hold(spec(
            kind,
            vec![Reason::new("something", "")],
            1,
            "",
            Required::decided(),
        ))
        .unwrap();
        assert!(!h.wake.is_empty() && !h.deadline.is_empty() && !h.at_deadline.is_empty());
    }
}

/// The production code of a source file: everything before its test module.
fn production(src: &str) -> &str {
    src.split("\n#[cfg(test)]\nmod tests").next().unwrap_or(src)
}

#[test]
fn no_code_makes_a_draft_hold_or_writes_the_check_wait_any_other_way() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut files = Vec::new();
    fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                if !matches!(
                    p.file_name().and_then(|n| n.to_str()),
                    Some("target" | "incidents" | ".git")
                ) {
                    walk(&p, out);
                }
            } else if p.extension().is_some_and(|x| x == "rs") {
                out.push(p);
            }
        }
    }
    for part in ["common/src", "worker/src", "gateway/src"] {
        walk(&root.join(part), &mut files);
    }
    let mut hold_makers = Vec::new();
    let mut wait_writers = Vec::new();
    for f in files {
        let src = std::fs::read_to_string(&f).unwrap_or_default();
        let name = f
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("")
            .to_string();
        let prod = production(&src);
        if prod.contains("DraftHold::new(") && name != "draft_hold.rs" && name != "wait_model.rs" {
            hold_makers.push(name.clone());
        }
        if prod.contains("ci_watch::FIELD") && prod.contains("SET #w") {
            wait_writers.push(name);
        }
    }
    // Test-only constructors in other files' test modules are cut off above.
    assert!(
        hold_makers.is_empty(),
        "makes a hold outside wait_model: {hold_makers:?}"
    );
    wait_writers.sort();
    assert_eq!(
        wait_writers,
        vec!["resume.rs".to_string(), "run_ci_wait.rs".to_string()],
        "the check wait is written only by the run's own watch and the check events"
    );
}
