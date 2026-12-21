//! zz. Finished pull requests and waits on a person were alerted as
//! CoderHelm's own limits. The stall detector took "open" from the run's
//! status, so a run that ended "completed" on a pull request a person later
//! merged or closed counted as open: a day on, its page said "No progress
//! ... its maintainers were alerted", an error said CoderHelm met a limit
//! it owns, and the ready decision and the review were asked again on a
//! pull request that was gone. A pull request waiting on a person's
//! approval (the repository's rule) got the same error. And a conflict
//! CoderHelm had refused to merge still said "CoderHelm merges the base
//! branch in and resolves the conflict", with nobody asked to act.
//!
//! Guarantee: the pull request's own state decides. Merged or closed never
//! stalls, nothing is asked again on it, and the false stall note is taken
//! off its page. A wait on a person is said once on the page with who must
//! act, never alerted and never retried. A refused conflict that still
//! stands says a person resolves it, and why, and the pull request's
//! person is told once.

use crate::passes::merge3::{Contested, Refusals, RefusedMerge, Versions};
use crate::passes::own_problems::{false_stall_notes, person_wait, pr_open, stall, STALL_NOTE};
use crate::passes::pr_watch::{conflict_note, conflict_refusal, Marks, Seen};
use common::merge_standing::{decide, Facts, Standing};

const HEAD: &str = "f3a9c0de11112222333344445555666677778888";
const BASE: &str = "b45e0000aaaabbbbccccddddeeeeffff00001111";
const NOW: &str = "2026-11-20T12:00:00Z";
const QUIET: &str = "2026-11-18T09:00:00Z";

fn standing(f: Facts) -> Standing {
    decide("fernway/shop", &f)
}

/// The run ended "completed"; a person merged its pull request a day later.
#[test]
fn a_completed_run_on_a_merged_pull_request_never_stalls() {
    let merged = standing(Facts {
        merged: true,
        ..Default::default()
    });
    let closed = standing(Facts {
        closed: true,
        ..Default::default()
    });
    for s in [&merged, &closed] {
        let open = pr_open("completed", Some(s));
        assert!(!open, "{}", s.code);
        assert!(stall(open, QUIET, "", "", None, NOW).is_none());
    }
    // The note the old detector left on such a run is taken off its page,
    // and nothing else is.
    let old_note = format!(
        "{STALL_NOTE}51 hours. It was waiting on: Nothing: #42 is merged; CoderHelm watches \
         the deploy.. CoderHelm is asking the ready decision again, and its maintainers \
         were alerted."
    );
    let notes = [
        "Opened the pull request.",
        old_note.as_str(),
        "The pull request was merged.",
    ];
    assert_eq!(false_stall_notes(notes.iter().copied()), vec![1]);
}

/// "Needs 1 approval from a person (repo rule)": the person's to act.
#[test]
fn a_wait_on_a_persons_approval_is_said_once_and_never_alerted() {
    let s = standing(Facts {
        head: HEAD.into(),
        reviewer_on: true,
        own_verdict: Some(("APPROVE".into(), HEAD.into())),
        auto_merge: true,
        require_human_approval: true,
        approvals_required: 1,
        ..Default::default()
    });
    assert!(pr_open("completed", Some(&s)));
    let who = person_wait(Some(&s)).expect("a person must act");
    let st = stall(true, QUIET, "", "", Some(&who), NOW).expect("said on the page");
    assert!(st.person.is_some(), "never an alert, never a retry");
    assert!(!st.diagnosis.contains("alerted"), "{}", st.diagnosis);
    assert!(
        st.diagnosis.contains("1 approval from a person"),
        "{}",
        st.diagnosis
    );
    let kept = st.seen_value(NOW);
    assert!(stall(true, QUIET, &kept, "", Some(&who), "2026-11-25T12:00:00Z").is_none());
}

fn refused(contested: bool) -> Refusals {
    Refusals {
        files: vec![RefusedMerge {
            path: "apps/web/src/cart.ts".into(),
            versions: Versions {
                ancestor: "a1".into(),
                ours: "o1".into(),
                theirs: "t1".into(),
            },
            head: HEAD.into(),
            merge_base: "m1".into(),
            why: "both sides changed the same lines with different intent".into(),
            contested: contested.then(|| {
                Contested::of(
                    "apps/web/src/cart.ts",
                    "total += fee\n",
                    "total += tax\n",
                    false,
                )
            }),
        }],
    }
}

fn conflicted() -> Seen {
    Seen {
        open: true,
        head: HEAD.into(),
        base_sha: BASE.into(),
        conflict: true,
        ..Default::default()
    }
}

/// CoderHelm refused the merge; the base moved without changing the file.
#[test]
fn a_refused_conflict_that_stands_names_the_person_and_why() {
    let seen = conflicted();
    let marks = Marks {
        conflict_base: BASE.into(),
        ..Default::default()
    };
    let kept = refused(false);
    // A round already took this base and its refusal was made at this head.
    let r = conflict_refusal(&seen, &marks, &kept, false, false).expect("it stands");
    let s = standing(Facts {
        head: HEAD.into(),
        conflict: true,
        conflict_refused: Some(r.clone()),
        ..Default::default()
    });
    assert_eq!(s.code, "conflict_refused");
    assert!(s.needs_person);
    assert!(s.text.contains("`apps/web/src/cart.ts`") && s.text.contains("different intent"));
    assert!(
        !s.next.contains("CoderHelm merges the base branch in"),
        "never promises a merge it refused: {}",
        s.next
    );
    assert!(person_wait(Some(&s)).is_some());
    // The person is told, once per head (the watch claims it).
    let note = conflict_note(&s, &kept, HEAD, "pat-fernway").expect("told");
    assert!(note.starts_with("@pat-fernway, "), "{note}");
    assert!(note.contains("Your call: resolve the conflict"), "{note}");
    // When the round's own question already showed both versions, it is
    // not said twice.
    assert!(conflict_note(&s, &refused(true), HEAD, "pat-fernway").is_none());
    // Found standing on this look (the refused files unchanged on the
    // moved base), before any mark: the same.
    assert_eq!(
        conflict_refusal(&seen, &Marks::default(), &kept, true, false),
        Some(r)
    );
    // A conflict no round took yet, a round working on it, or a branch
    // that moved since: CoderHelm's to try again.
    assert!(conflict_refusal(&seen, &Marks::default(), &kept, false, false).is_none());
    assert!(conflict_refusal(&seen, &marks, &kept, false, true).is_none());
    let moved = Seen {
        head: "c0ffee0000000000000000000000000000000000".into(),
        ..conflicted()
    };
    assert!(conflict_refusal(&moved, &marks, &kept, false, false).is_none());
    let plain = standing(Facts {
        head: HEAD.into(),
        conflict: true,
        ..Default::default()
    });
    assert_eq!(plain.code, "conflict");
    assert!(conflict_note(&plain, &kept, HEAD, "pat-fernway").is_none());
}

/// A refused conflict waits on a person like any other person's wait: a
/// reminder after a day, then the team.
#[test]
fn a_refused_conflict_is_reminded_then_handed_to_the_team() {
    use common::wait_deadline::{after, next, track, Step, PERSON_SECS};
    let esc = track(None, "conflict_refused", 0);
    assert_eq!(next(&esc, PERSON_SECS), Step::Remind);
    let esc = after(&esc, &Step::Remind, PERSON_SECS);
    assert_eq!(next(&esc, 2 * PERSON_SECS), Step::HandToTeam);
}
