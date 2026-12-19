//! zz. A look at one install's review spend found most of it paying for
//! reviews nobody needed. Many reviews read a commit that
//! had already been reviewed. Others went to CoderHelm's own pull
//! requests while the run that owned them was still reviewing and proving
//! its own work, most of them started by CoderHelm rewriting the pull
//! request's description. A person's one-line reply to a finding started a
//! full review on the strongest model, priced like a first review. Two jobs
//! for the same commit a second apart both ran, because each trigger was
//! deduplicated only by its own key. Every push after a request for changes
//! re-read the whole pull request. And every review wrote its prompt to the
//! one-hour cache, twice the price of a five-minute entry, for a pass that
//! is over in minutes.
//!
//! Guarantees:
//! - One review of a pull request at a time, never two of one commit: a
//!   job takes the pull request's lease before any model work; one that
//!   finds the same commit under review ends and says so. Triggers that
//!   arrive while another commit is reviewed, or within ten minutes of a
//!   review starting, fold into one review queued for the end of that
//!   window, which reads the newest commit (`review_gate`).
//! - No review of CoderHelm's own pull request while its run is in
//!   flight: the run's own review and proof cover it, and one full review
//!   runs when the run hands it over, when it is marked ready, or at the
//!   merge gate. An edit of a description alone never starts a review.
//! - A reply to a finding is answered from the thread and the code around
//!   the finding on the team's light model; it gives a new verdict only
//!   when it changes the finding (`review_thread_reply`).
//! - A push after a request for changes is reviewed on what moved since
//!   and what the open findings sit on, the findings carried in; it never
//!   approves alone: a would-be approval reviews the whole pull request in
//!   full first (`review_scope::incremental_scope`, `widen_to_full`).
//! - A review, its critic and a reply cache their prompt for five
//!   minutes; only the loops that resume after a long wait keep the hour.

use serde_json::Value;

use crate::agent::anthropic::PrefixLife;
use crate::passes::review_gate::{admit, Admission, GateStore, Job, MemoryGate, Skip};
use crate::passes::{review_pr, review_scope, review_thread_reply};

const FIXTURE: &str = include_str!("../review_cases/gate/one_pull_request_through_a_day.json");
const REVIEW_PR: &str = include_str!("../review_pr.rs");
const THREAD_REPLY: &str = include_str!("../review_thread_reply.rs");

/// What the gate said, in the fixture's words.
fn word(a: &Admission) -> &'static str {
    match a {
        Admission::Run { .. } => "run",
        Admission::Collapse { .. } => "collapse",
        Admission::Skip(Skip::SameHeadRunning { .. }) => "same_head",
        Admission::Skip(Skip::Folded) => "folded",
        Admission::Skip(Skip::DescriptionOnly) => "description",
        Admission::Skip(Skip::OwnRunActive) => "own_run",
    }
}

/// Replays one pull request's triggers through the gate: (paid reviews
/// before, paid reviews now).
async fn replay(events: &[Value], pr: u64) -> (usize, usize) {
    let store = MemoryGate::default();
    let (mut before, mut now) = (0, 0);
    for e in events {
        let at = 1_000_000 + e["at"].as_i64().unwrap();
        let head = e["head"].as_str().unwrap();
        if let Some(job) = e["ends"].as_str() {
            store
                .give_up(
                    "t1",
                    &crate::passes::review_gate::running_sk("acme", "shop", pr),
                    job,
                    "",
                )
                .await;
            continue;
        }
        let trigger = e["trigger"].as_str().unwrap();
        let key = match e["hop"].as_u64() {
            Some(h) => crate::passes::review_gate::collapsed_key(h as u32, pr, at),
            None => format!("{trigger}#{}", e["job"].as_str().unwrap()),
        };
        let job = Job {
            team: "t1",
            owner: "acme",
            name: "shop",
            pr,
            head,
            trigger,
            dedup_key: &key,
            job_id: e["job"].as_str().unwrap(),
            person_ask: e["person"].as_bool().unwrap_or(false),
            resuming: false,
            own_run_active: e["run_active"].as_bool().unwrap_or(false),
        };
        let got = admit(&store, &job, at).await;
        assert_eq!(
            word(&got),
            e["expect"].as_str().unwrap(),
            "{trigger} on {head} at +{}s",
            e["at"]
        );
        // Each trigger was a paid review before; a folded one is paid
        // once, by the review queued for it (its own event).
        if e["hop"].is_null() {
            before += 1;
        }
        if matches!(got, Admission::Run { .. }) {
            now += 1;
        }
    }
    (before, now)
}

#[tokio::test]
async fn a_persons_pull_request_is_reviewed_once_per_burst() {
    let f: Value = serde_json::from_str(FIXTURE).unwrap();
    let (before, now) = replay(f["person_pr"].as_array().unwrap(), 7).await;
    assert_eq!(before, 8);
    // The label's review, the folded review of the newest commit, the
    // answer to the reply, and the next push after the window.
    assert_eq!(now, 4);
}

#[tokio::test]
async fn coderhelms_own_pull_request_waits_for_its_run() {
    let f: Value = serde_json::from_str(FIXTURE).unwrap();
    let (before, now) = replay(f["own_pr"].as_array().unwrap(), 8).await;
    assert_eq!(before, 7);
    // The run's own review and the one full review at ready.
    assert_eq!(now, 2);
}

#[test]
fn the_gate_runs_before_any_model_work_and_its_lease_ends_with_the_job() {
    let at = |s: &str| REVIEW_PR.find(s).unwrap_or_else(|| panic!("{s}"));
    let gate = at("super::review_gate::admit(&store, &gate_job, now)");
    assert!(gate < at("live_job.reviewing(state, &msg, &head_sha, title)"));
    assert!(gate < at("let compare = github\n        .get_diff("));
    assert!(REVIEW_PR.contains("job.give_up_lease(state, &msg, &reviewed_head).await;"));
    assert!(REVIEW_PR.contains("own_run_in_flight(state, &msg.team_id, run_id)"));
}

#[test]
fn a_reply_to_a_finding_is_a_light_pass() {
    let reply = REVIEW_PR
        .find("super::review_thread_reply::answer_light(")
        .expect("the reply path calls the light pass");
    let heavy = REVIEW_PR
        .find("max_turns: 12,")
        .expect("the full answer for other questions");
    assert!(reply < heavy);
    let light = &THREAD_REPLY[THREAD_REPLY.find("pub async fn answer_light(").unwrap()..];
    assert!(light.contains("provider.primary_model_id()"));
    assert!(light.contains("max_turns: LIGHT_MAX_TURNS"));
    assert!(!light.contains("heavy_model_id"));
    let f = review_thread_reply::AnsweredFinding {
        finding: "**The refund total skips the shipping line** on split orders.".into(),
        thread: None,
    };
    let asked =
        review_thread_reply::answer_prompt(&f, "sam", "Shipping is refunded by a separate job.");
    let p = review_thread_reply::light_prompt(
        &asked,
        "billing/refund.py",
        "9a8b7c6d5e",
        "   40  total = sum(items)",
    );
    assert!(p.contains("billing/refund.py") && !p.contains("## Diff"));
    // Only a changed finding gives a new verdict.
    assert!(review_thread_reply::needs_new_verdict(true, true));
    assert!(!review_thread_reply::needs_new_verdict(false, true));
    assert!(REVIEW_PR.contains("super::review_thread_reply::needs_new_verdict(settled, holds)"));
}

#[test]
fn a_push_after_a_request_for_changes_is_reviewed_incrementally_never_approved_alone() {
    let since = review_scope::SinceLastReview {
        reviewed: "77aa88bb99cc".into(),
        approved: false,
        moved: vec!["shop/cart.py".into()],
        only_base: false,
    };
    let changed: Vec<String> = ["shop/cart.py", "shop/tax.py", "shop/views.py"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let scope = review_scope::incremental_scope(
        review_scope::TRIGGER_PUSH,
        false,
        false,
        Some(&since),
        &["shop/tax.py".to_string()],
        &changed,
    )
    .expect("incremental");
    assert_eq!(scope, vec!["shop/cart.py", "shop/tax.py"]);
    assert!(
        review_scope::incremental_section(&since, &scope).contains("Check every earlier finding")
    );
    assert!(review_scope::widen_to_full(true, "APPROVE"));
    assert!(REVIEW_PR.contains("return Ok(Outcome::Widen {"));
    assert!(REVIEW_PR.contains("if let Ok(Outcome::Widen { review }) = &first {"));
}

#[test]
fn single_shot_passes_cache_for_five_minutes() {
    let review = review_pr::review_instructions_block("repo rules", "this pull request");
    assert_eq!(PrefixLife::of(&review), PrefixLife::FiveMinutes);
    let fix_round =
        crate::passes::feedback::feedback_system_prompt("acme", "shop", "", "", "", "m");
    assert_eq!(PrefixLife::of(&fix_round), PrefixLife::OneHour);
}
