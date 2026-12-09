//! zb. Pull requests that had sat for weeks burned a team's token limit in
//! one day. CoderHelm's own review asked for changes on a commit, a fix round
//! ran under a fresh budget and pushed nothing that settled the findings, the
//! run went back to its review, the review asked again on the same commit,
//! and the next round was parked with another fresh budget. Between rounds
//! the pull request watch, the self-heal sweep, webhooks and the delayed
//! resume each picked the run back up. Nothing counted the tokens across
//! rounds, so each round looked new; a day's usage came to several times
//! the normal, from a handful of pull requests nobody had touched.
//!
//! Guarantee: every message of a run (webhook resume, delayed resume, the
//! watch's pickup, self-heal, feedback) is refused once the run is over its
//! token allowance, in its life or in a day; the run waits on a person and
//! only the person's Retry starts it again. A round started again on the
//! same commit for the same findings is not progress: after two the run goes
//! to a person. A pull request no person has touched for the team's number
//! of days gets no new round on its own; a person's comment is what starts
//! one. The limits are the team's own setting with defaults, and a team's
//! day several times its normal is logged and emailed to its admins once.
//!
//! This reproduces the loop with invented numbers and proves each stop.

use crate::passes::pr_watch::{decide, Act, Marks, Seen};
use crate::passes::run_ceiling::{Over, Totals};
use common::run_limits::{self as rl, RoundGuard, RoundStop, RunLimits};
use common::run_wake::{wakes, Wake};

const HEAD: &str = "5f3a9c1e0b7d";
const FINDINGS: &str = "Missing check on the empty list (`list.ts:41`)";
const ROUND_TOKENS: u64 = 700_000;

/// What starts work on a run again, each the way the incident saw it.
#[derive(Debug, Clone, Copy)]
enum Pickup {
    Webhook,
    DelayedResume,
    PrWatch,
    SelfHeal,
    OwnReview,
}

const PICKUPS: [Pickup; 5] = [
    Pickup::Webhook,
    Pickup::DelayedResume,
    Pickup::PrWatch,
    Pickup::SelfHeal,
    Pickup::OwnReview,
];

/// A run on its pull request, as its record holds it.
struct Run {
    status: &'static str,
    totals: Totals,
    guard: RoundGuard,
    created_at: &'static str,
    human_at: Option<&'static str>,
    round: u32,
    rounds_run: u32,
    stopped: Option<String>,
}

impl Run {
    fn new(limits: RunLimits) -> Run {
        Run {
            status: "awaiting_ci",
            totals: Totals {
                limits,
                ..Default::default()
            },
            guard: RoundGuard::default(),
            created_at: "2030-02-01T09:00:00Z",
            human_at: None,
            round: 0,
            rounds_run: 0,
            stopped: None,
        }
    }

    /// The one entry every message of the run passes (`run_ceiling::admit`):
    /// over the allowance, the message doesn't run and the run waits.
    fn admit(&mut self, _by: Pickup) -> bool {
        if self.status == "needs_input" {
            return false;
        }
        match self.totals.over() {
            None => true,
            Some(over) => {
                self.status = "needs_input";
                self.stopped = Some(over.code().to_string());
                false
            }
        }
    }

    /// A fix round the run starts by itself, as `round_gate::stopped` and
    /// the round's own model calls see it. `head` is the pull request's
    /// commit.
    fn start_round(&mut self, head: &str, now: &str) -> bool {
        let last = self.human_at.unwrap_or(self.created_at);
        let key = rl::fingerprint("review_fix", head, FINDINGS);
        self.round += 1;
        let stop = rl::old_pr(false, last, now, self.totals.limits.stale_days)
            .or_else(|| self.guard.admit(&key, self.round));
        if let Some(stop) = stop {
            self.status = "needs_input";
            self.stopped = Some(stop.code().to_string());
            return false;
        }
        // The round's model calls ask the message's allowance first.
        if self.totals.tokens_left() == 0 {
            return false;
        }
        self.totals.tokens += ROUND_TOKENS;
        self.totals.day_tokens += ROUND_TOKENS;
        self.rounds_run += 1;
        true
    }
}

/// Every pickup in turn, many times over, as the incident saw them in a day:
/// returns the rounds that ran.
fn thrash(run: &mut Run, head: &str, now: &str, laps: u32) -> u32 {
    for _ in 0..laps {
        for by in PICKUPS {
            if run.admit(by) {
                run.start_round(head, now);
            }
        }
    }
    run.rounds_run
}

/// Before: nothing counted the rounds, so every pickup started another.
#[test]
fn without_the_stops_the_loop_never_ends() {
    let unlimited = RunLimits {
        run_tokens: u64::MAX / 4,
        day_tokens: u64::MAX / 4,
        stale_days: 0,
    };
    let mut run = Run::new(unlimited);
    // The old guard: every round is a new round, never the same findings.
    let mut rounds = 0;
    for _ in 0..10 {
        for _ in PICKUPS {
            run.round += 1;
            run.totals.tokens += ROUND_TOKENS;
            rounds += 1;
        }
    }
    assert_eq!(rounds, 50);
    assert!(run.totals.tokens > 30_000_000);
}

/// After: the same thrash on the same commit and findings stops at the third
/// round, whatever sent each pickup, and nothing re-arms it.
#[test]
fn the_same_findings_on_the_same_commit_stop_the_run_for_a_person() {
    let mut run = Run::new(RunLimits::default());
    run.human_at = Some("2030-02-12T09:00:00Z");
    let rounds = thrash(&mut run, HEAD, "2030-02-13T09:00:00Z", 10);
    assert_eq!(rounds, rl::MAX_SAME_ROUNDS, "{rounds} rounds ran");
    assert_eq!(run.status, "needs_input");
    assert_eq!(run.stopped.as_deref(), Some("ping_pong"));
    assert!(run.totals.tokens <= u64::from(rl::MAX_SAME_ROUNDS) * ROUND_TOKENS);
    // Every pickup after is refused at the entry.
    for by in PICKUPS {
        assert!(!run.admit(by), "{by:?} re-armed a stopped run");
    }
    // The words on the run page are plain and say what the person does.
    let why = RoundStop::SameFindings { rounds }.reason();
    assert!(
        why.contains("same findings") && why.contains("Retry"),
        "{why}"
    );
}

/// A push that changes the commit is progress: rounds go on.
#[test]
fn a_push_that_changes_the_commit_is_progress() {
    let mut run = Run::new(RunLimits {
        run_tokens: u64::MAX / 4,
        day_tokens: u64::MAX / 4,
        ..Default::default()
    });
    run.human_at = Some("2030-02-12T09:00:00Z");
    let now = "2030-02-13T09:00:00Z";
    for head in ["a1", "b2", "c3", "d4"] {
        assert!(run.start_round(head, now), "{head}");
    }
    assert_eq!(run.status, "awaiting_ci");
}

/// Rounds that each look new still share one allowance: the run's tokens in
/// its life and in a day, from the whole record, never from one round.
#[test]
fn rounds_that_each_start_fresh_share_one_allowance() {
    // Findings that change a little each time dodge the same-findings stop,
    // as a reviewer rewording its finding does.
    let mut run = Run::new(RunLimits {
        run_tokens: 4_000_000,
        day_tokens: 100_000_000,
        stale_days: 0,
    });
    let mut ran = 0;
    for i in 0..40u32 {
        let head = format!("c{i}");
        if run.admit(Pickup::PrWatch) && run.start_round(&head, "2030-02-13T09:00:00Z") {
            ran += 1;
        }
    }
    assert_eq!(ran, 6, "the allowance ends the run after {ran} rounds");
    assert!(run.totals.tokens <= 4_000_000 + ROUND_TOKENS);
    assert_eq!(run.totals.over(), Some(Over::Tokens));
    assert!(!run.admit(Pickup::SelfHeal));
    assert_eq!(run.status, "needs_input");

    // A day: the daily allowance stops it long before its life total.
    let mut run = Run::new(RunLimits::default());
    let mut ran = 0;
    for i in 0..40u32 {
        let head = format!("d{i}");
        if run.admit(Pickup::Webhook) && run.start_round(&head, "2030-02-13T09:00:00Z") {
            ran += 1;
        }
        run.human_at = Some("2030-02-13T08:00:00Z");
    }
    assert!(ran <= 4, "{ran} rounds in a day");
    assert_eq!(run.stopped.as_deref(), Some("ceiling_day_tokens"));
}

/// A pull request nobody has touched for the team's days starts no round on
/// its own; a person's comment starts one.
#[test]
fn an_old_pull_request_waits_for_a_person() {
    let mut run = Run::new(RunLimits::default());
    // Created Feb 1, no word from a person; now Feb 20.
    let now = "2030-02-20T09:00:00Z";
    assert!(!run.start_round(HEAD, now));
    assert_eq!(run.stopped.as_deref(), Some("old_pr"));
    assert_eq!(run.rounds_run, 0);
    assert_eq!(run.totals.tokens, 0, "no model work was started");
    // A person's own ask is never held (`round_gate`: a feedback round).
    assert_eq!(rl::old_pr(true, run.created_at, now, 14), None);
    // The team can raise the days, or set 0 to hold nothing off.
    let mut run = Run::new(RunLimits {
        stale_days: 30,
        ..Default::default()
    });
    assert!(run.start_round(HEAD, now));
}

/// Nothing that finds a stopped run starts it: the watch looks only at a
/// finished run, a comment doesn't wake a person's wait, and the entry
/// refuses every message.
#[test]
fn nothing_re_arms_a_stopped_run() {
    use common::handback::HumanOnly;
    // The pull request watch acts on finished runs only.
    let seen = Seen {
        open: true,
        conflict: true,
        head: HEAD.into(),
        ..Default::default()
    };
    assert_eq!(
        decide("needs_input", &seen, &Marks::default()),
        Act::Nothing
    );
    // A person's wait is ended by that person's Retry, not a comment.
    assert!(!wakes(Some(HumanOnly::PersonAction), Wake::Comment));
    assert!(!wakes(Some(HumanOnly::PersonAction), Wake::Limit));
    assert!(!wakes(Some(HumanOnly::PersonAction), Wake::Access));
    // Every message kind of a run goes through one entry that checks the
    // allowance first, and every round through one gate.
    let main = include_str!("../../main.rs");
    let admit = main.find("run_ceiling::admit(").expect("the entry guard");
    let worked = main.find("run_ceiling::worked(").expect("the allowance");
    assert!(admit < worked, "the entry guard comes before any work");
    let resume = include_str!("../resume.rs");
    let gate = resume.find("round_gate::stopped(").expect("the round gate");
    let run_round = resume.find("async fn run_fix_round").expect("the round");
    let first_call = resume[run_round..]
        .find("implement::run(")
        .expect("the round's model work");
    assert!(
        gate > run_round && gate < run_round + first_call,
        "the gate is before the round's first model call"
    );
}

/// The caps are the team's setting, with defaults the team never has to set.
#[test]
fn the_caps_are_a_team_setting_with_defaults() {
    use aws_sdk_dynamodb::types::AttributeValue as V;
    let d = RunLimits::from_item(None);
    assert_eq!(d.run_tokens, rl::DEFAULT_RUN_TOKENS);
    assert_eq!(d.day_tokens, rl::DEFAULT_DAY_TOKENS);
    assert_eq!(d.stale_days, rl::DEFAULT_STALE_DAYS);
    let item = std::collections::HashMap::from([
        (rl::FIELD_RUN_TOKENS.to_string(), V::N("1500000".into())),
        (rl::FIELD_STALE_DAYS.to_string(), V::N("7".into())),
    ]);
    let t = RunLimits::from_item(Some(&item));
    assert_eq!((t.run_tokens, t.stale_days), (1_500_000, 7));
    // The settings route takes the same three names.
    let api = include_str!("../../../../gateway/src/routes/api.rs");
    for f in [
        rl::FIELD_RUN_TOKENS,
        rl::FIELD_DAY_TOKENS,
        rl::FIELD_STALE_DAYS,
    ] {
        // The route reads and writes each field through its constant.
        let name = match f {
            x if x == rl::FIELD_RUN_TOKENS => "FIELD_RUN_TOKENS",
            x if x == rl::FIELD_DAY_TOKENS => "FIELD_DAY_TOKENS",
            _ => "FIELD_STALE_DAYS",
        };
        assert!(api.contains(&format!("common::run_limits::{name}")), "{f}");
    }
}

/// A team's day several times its normal is told to its admins once.
#[test]
fn a_day_several_times_the_normal_is_an_alarm() {
    let normal = [1_100_000, 900_000, 1_300_000, 1_000_000, 800_000, 0, 0];
    assert_eq!(rl::usage_alarm(1_800_000, &normal), None);
    assert!(rl::usage_alarm(38_000_000, &normal).is_some());
    // It is sent once a day, by a marker written before the email.
    let src = include_str!("../mod.rs");
    assert!(src.contains("USAGE_ALARM#"));
    assert!(src.contains("attribute_not_exists(sk)"));
}
