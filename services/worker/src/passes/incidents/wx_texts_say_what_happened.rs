//! wx. A sweep of what CoderHelm had shown people on one install found the
//! same kinds of words again and again. A pull request CoderHelm meant to
//! mark ready itself said "or mark it ready yourself". One that GitHub kept
//! refusing to take out of draft said "Mark it ready for review on GitHub
//! yourself" while CoderHelm was already trying again on its own, and the
//! run's waiting line said it waited on a person. A wait on a pull request
//! pasted GitHub's raw error body, JSON and all, and ended with "Mark it
//! ready once that is dealt with". Reminders ran four clauses together with
//! colons ("still waiting after 24 hours for: x: y: z"). A plan check note
//! showed the planner's internal key in brackets. Notes said "1 lookups
//! answered" and "3 file(s)". Pull request titles, review headings and file
//! notes were cut in the middle of a word ("on every order in the chec...").
//!
//! Guarantees: a status a person reads says what happened and what
//! CoderHelm does next, and hands a person only what only a person can do
//! (`common::rendered::person_text` holds it in tests). Text cut to fit is
//! cut at a word and ends in "…" (`rendered::clip`). An API error's JSON
//! never reaches a reader (`rendered::without_json`). Every progress note
//! writes its plurals out.

use common::draft_hold::{DraftHold, Kind, Reason};
use common::git_conventions::{pr_title, Tokens, MAX_PR_TITLE_CHARS};
use common::rendered::{clip, person_text, without_json};
use common::run_wait::WaitingOn;

const READY: &str = include_str!("../ready.rs");
const WEBHOOKS: &str = include_str!("../webhooks.rs");
const PLAN: &str = include_str!("../plan.rs");
const PASSES: &str = include_str!("../mod.rs");
const WAITING_LINE: &str = include_str!("../../../../common/src/waiting_line.rs");
const SWEEP: &str = include_str!("../../../../../lambda/stuck-run-cleanup/handler.py");

#[test]
fn a_pull_request_coderhelm_marks_ready_hands_nothing_to_a_person() {
    // CoderHelm's own checks, and GitHub refusing every try: both are
    // CoderHelm's to finish.
    assert!(!READY.contains("or mark it ready yourself if they're fine"));
    assert!(!READY.contains("Mark it ready for review on GitHub yourself"));
    assert!(!READY.contains("Mark it ready for review yourself"));
    let failed = DraftHold::new(
        Kind::Failed,
        vec![Reason::new(
            "GitHub didn't mark it ready (GitHub's rate limit) on each of 8 tries",
            "CoderHelm tries again within the hour.",
        )],
        12,
        "",
    )
    .unwrap();
    assert!(!failed.needs_person());
    assert_eq!(person_text(&failed.summary()), None, "{}", failed.summary());
    // The waiting line agrees with the hold: GitHub, not a person.
    assert!(!WAITING_LINE.contains("Waiting on: a person to mark"));
    assert!(WAITING_LINE.contains("tries again within the hour"));
}

#[test]
fn a_wait_on_a_pull_request_shows_no_json_and_no_hand_off() {
    let raw = "GitHub refused the pull request: Validation Failed: {\"message\":\"Validation \
               Failed\",\"errors\":[{\"resource\":\"PullRequest\",\"field\":\"title\"}],\
               \"status\":\"422\"}";
    let w = WaitingOn::review_pr(12, "https://github.com/acme/bookstore/pull/12", raw).unwrap();
    assert!(
        !w.detail.contains('{') && !w.detail.contains("\"status\""),
        "{}",
        w.detail
    );
    assert!(w.detail.contains("Validation Failed."), "{}", w.detail);
    assert_eq!(person_text(&w.detail), None, "{}", w.detail);
    assert_eq!(
        without_json("Checks [draft] still pending"),
        "Checks [draft] still pending"
    );
    // The stuck-run sweep writes the same words.
    assert!(!SWEEP.contains("Mark it ready once that is dealt"));
    assert!(SWEEP.contains("without_json(reason)"));
}

#[test]
fn a_reminder_is_sentences_not_clauses_run_together() {
    let w = WaitingOn::review_pr(12, "", "the link check couldn't reach /pricing").unwrap();
    let note = format!("Reminder: still waiting after 24 hours. {}", w.sentences());
    assert_eq!(person_text(&note), None, "{note}");
    assert!(!WEBHOOKS.contains("hours for: {what}"));
    assert!(WEBHOOKS.contains("w.sentences()"));
    // The sweep still recognises both notes by how they open.
    assert!(SWEEP.contains("\"Reminder: still waiting\""));
    assert!(WEBHOOKS.contains("\"This run was waiting with nothing asked."));
}

#[test]
fn a_plan_check_note_shows_no_internal_key() {
    let f = crate::passes::plan_judge::PlanFinding {
        point: "cursor_readers".into(),
        detail: "The plan changes how a cursor column is written.".into(),
        settle: "Name every reader of that column.".into(),
    };
    assert!(
        f.line().starts_with("[cursor_readers]"),
        "the planner keeps it"
    );
    assert_eq!(
        f.shown(),
        "The plan changes how a cursor column is written. Name every reader of that column."
    );
    assert_eq!(person_text(&format!("- {}", f.shown())), None);
    assert!(PLAN.contains(".map(|f| format!(\"- {}\", f.shown()))"));
}

#[test]
fn notes_write_their_plurals_out() {
    assert_eq!(
        common::comment_style::fix_plurals("1 lookup(s) answered, 3 file(s) read"),
        "1 lookup answered, 3 files read"
    );
    let add = &PASSES[PASSES.find("async fn add_progress_note(").unwrap()..];
    let add = &add[..add.find("\n}\n").unwrap()];
    assert!(
        add.contains("common::comment_style::fix_plurals(message)"),
        "{add}"
    );
}

#[test]
fn text_cut_to_fit_is_cut_at_a_word() {
    let t = Tokens::new(
        "ABC-1",
        "ABC-1",
        "Show the gift wrap option on every order in the checkout summary for bookstore orders",
    );
    let p = pr_title("{ticket}: {title}", &t);
    assert!(p.chars().count() <= MAX_PR_TITLE_CHARS, "{p}");
    assert!(p.ends_with('…') && !p.ends_with("..."), "{p}");
    let kept = p.trim_end_matches('…');
    let full = "ABC-1: Show the gift wrap option on every order in the checkout summary for bookstore orders";
    assert!(
        full[kept.len()..].starts_with(' '),
        "cut inside a word: {p}"
    );
    let heading = clip(
        "Framing and iframe sizing are still unproven: the preview end-to-end run hasn't happened",
        80,
    );
    assert!(
        heading.ends_with('…') && !heading.contains("happ…"),
        "{heading}"
    );
}
