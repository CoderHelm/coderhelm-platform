//! Navigator's stuck detection: what has stopped moving, why, and what to do.
//!
//! This extends For you's signals (`foryou_signals`), it does not copy them:
//! the failing checks are `foryou_signals::failing_names`, the sprint's last
//! two days are `foryou_signals::sprint_risk_days` (the same function For
//! you's `sprint_risk` item runs), and a stuck item reaches For you through
//! `foryou_signals::course_items`, so a person sees their slice of exactly
//! these signals. Navigator shows the whole team's.
//!
//! Kinds, each from facts and each with a reason that names the numbers:
//!
//! | Kind | Fires when |
//! | --- | --- |
//! | `run_stalled` | a run is working and has had no event for longer than the team's usual quiet spell (default 45 minutes) |
//! | `needs_input_unanswered` | a run waits on a person for more than 4 weekday hours |
//! | `run_failed` | the newest run failed and no pull request is open |
//! | `review_waiting` | a pull request waits for review more than 1 working day |
//! | `checks_red` | checks are red for more than 4 hours with no push since |
//! | `approved_not_merged` | approved and green for more than 1 working day |
//! | `merge_queue_failed` | the pull request left the merge queue |
//! | `no_activity` | In progress in Jira for 2 working days with no branch, run or pull request |
//! | `sprint_risk` | the sprint ends within two days and the ticket has no pull request |
//! | `chain_at_risk` | the forecast says it cannot finish before the sprint ends |
//! | `blocked_on_stuck` | a rule it waits on has an object that is itself stuck |
//!
//! **Thresholds are learned per team** ([`Thresholds::learn`]): with at least
//! [`MIN_SAMPLES`] of the team's own past waits, a threshold is the 85th
//! percentile (95th for a run's quiet spell) times one and a half, held
//! between half the default and four times it. With fewer samples the default
//! is used, and the reason says which one was. Waits that count in "working"
//! time skip Saturdays and Sundays ([`weekday_secs`]).
//!
//! **The forecast** ([`forecast`]) adds up the team's median time in each
//! stage still ahead of an item, follows its binding rules, and says
//! "unknown" when the history for a stage is too thin: it never fills a gap
//! with a guess.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{Datelike, TimeZone, Utc, Weekday};

use crate::course_facts::{AssigneeKind, Board, BoardKind, ItemFacts, PrFacts, Stage, TeamHistory};
use crate::course_model::{Evidence, RuleKind, Stuck, SuggestedAction};
use crate::pr_history::percentile;

/// Past waits needed before a threshold is learned from them.
pub const MIN_SAMPLES: usize = 8;
const HOUR: i64 = 3_600;
const DAY: i64 = 86_400;
/// Default: a working run goes quiet this long.
pub const RUN_STALL_DEFAULT: i64 = 45 * 60;
/// Default: a run waits on a person this long (weekday time).
pub const ANSWER_DEFAULT: i64 = 4 * HOUR;
/// Default: a pull request waits for review this long (weekday time).
pub const REVIEW_DEFAULT: i64 = DAY;
/// Default: red checks with no push this long.
pub const RED_DEFAULT: i64 = 4 * HOUR;
/// Default: approved and not merged this long (weekday time).
pub const APPROVED_DEFAULT: i64 = DAY;
/// Default: In progress in Jira with nothing behind it this long (weekday time).
pub const NO_ACTIVITY_DEFAULT: i64 = 2 * DAY;
/// How deep a chain of waits is followed.
const MAX_CHAIN: usize = 5;

/// Seconds between `from` and `to` that fall on Monday to Friday (UTC).
pub fn weekday_secs(from: i64, to: i64) -> i64 {
    if to <= from {
        return 0;
    }
    // Every whole week holds five weekdays; only the rest is walked.
    let weeks = (to - from) / (7 * DAY);
    let mut total = weeks * 5 * DAY;
    let mut t = from + weeks * 7 * DAY;
    while t < to {
        let next = ((t / DAY) + 1) * DAY;
        let end = next.min(to);
        let wd = Utc.timestamp_opt(t, 0).single().map(|d| d.weekday());
        if !matches!(wd, Some(Weekday::Sat) | Some(Weekday::Sun)) {
            total += end - t;
        }
        t = end;
    }
    total
}

/// `from` moved forward by `secs` of weekday time (weekends skipped).
pub fn advance_weekdays(from: i64, secs: i64) -> i64 {
    let mut t = from;
    let mut left = secs.max(0);
    let mut guard = 0;
    while left > 0 && guard < 5_000 {
        guard += 1;
        let next = ((t / DAY) + 1) * DAY;
        let wd = Utc.timestamp_opt(t, 0).single().map(|d| d.weekday());
        if matches!(wd, Some(Weekday::Sat) | Some(Weekday::Sun)) {
            t = next;
            continue;
        }
        let step = (next - t).min(left);
        t += step;
        left -= step;
    }
    t
}

/// A span in words ("1 h 20 min", "2 days").
pub fn human(secs: i64) -> String {
    let s = secs.max(0);
    if s < HOUR {
        return format!("{} min", (s / 60).max(1));
    }
    if s < 36 * HOUR {
        let h = s / HOUR;
        let m = (s % HOUR) / 60;
        return if m == 0 {
            format!("{h} h")
        } else {
            format!("{h} h {m} min")
        };
    }
    let d = s as f64 / DAY as f64;
    if (d - d.round()).abs() < 0.15 {
        let n = d.round() as i64;
        format!("{n} day{}", if n == 1 { "" } else { "s" })
    } else {
        format!("{d:.1} days")
    }
}

/// A span of weekday time in words ("2 working days"), so it is never read as
/// calendar days. Under a day and a half it is hours either way.
pub fn human_weekdays(secs: i64) -> String {
    human(secs).replace(" day", " working day")
}

/// One threshold and where it came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Threshold {
    pub secs: i64,
    /// `default`, or `learned from N` pull requests or runs.
    pub from: String,
    /// The team's usual, in words, when learned ("85% within 20 h").
    pub usual: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Thresholds {
    pub run_stall: Threshold,
    pub answer: Threshold,
    pub review: Threshold,
    pub red: Threshold,
    pub approved: Threshold,
    pub no_activity: Threshold,
}

fn learned(samples: &[i64], pct: u32, default: i64, what: &str) -> Threshold {
    if samples.len() < MIN_SAMPLES {
        return Threshold {
            secs: default,
            from: "default".into(),
            usual: None,
        };
    }
    let p = percentile(samples, pct).unwrap_or(default);
    let secs = (p * 3 / 2).clamp(default / 2, default * 4);
    Threshold {
        secs,
        from: format!("learned from {} {what}", samples.len()),
        usual: Some(format!("{pct}% within {}", human(p))),
    }
}

impl Thresholds {
    pub fn learn(h: &TeamHistory) -> Thresholds {
        let d = |secs| Threshold {
            secs,
            from: "default".into(),
            usual: None,
        };
        Thresholds {
            run_stall: learned(&h.run_gap_secs, 95, RUN_STALL_DEFAULT, "run pauses"),
            answer: learned(&h.answer_secs, 85, ANSWER_DEFAULT, "answered questions"),
            review: learned(
                &h.review_wait_secs,
                85,
                REVIEW_DEFAULT,
                "merged pull requests",
            ),
            red: d(RED_DEFAULT),
            approved: learned(
                &h.approved_to_merge_secs,
                85,
                APPROVED_DEFAULT,
                "merged pull requests",
            ),
            no_activity: d(NO_ACTIVITY_DEFAULT),
        }
    }
}

/// How a threshold reads in a reason.
fn usual_note(t: &Threshold) -> String {
    match &t.usual {
        Some(u) => format!(" (for this team, {u})"),
        None => String::new(),
    }
}

fn ev(text: String, repo: Option<&str>, path: Option<&str>) -> Evidence {
    Evidence {
        text,
        repo: repo.map(str::to_string),
        path: path.map(str::to_string),
        line: None,
    }
}

fn people_of(i: &ItemFacts, pr: Option<&PrFacts>) -> Vec<String> {
    let mut v: Vec<String> = Vec::new();
    for p in [
        i.assignee.login.as_str(),
        i.assignee.name.as_str(),
        pr.map(|p| p.author.as_str()).unwrap_or(""),
    ] {
        let p = p.trim().trim_start_matches('@');
        if !p.is_empty() && !v.iter().any(|x| x.eq_ignore_ascii_case(p)) {
            v.push(p.to_string());
        }
    }
    v
}

fn action(kind: &str, label: String, payload: serde_json::Value) -> Option<SuggestedAction> {
    Some(SuggestedAction {
        kind: kind.into(),
        label,
        payload,
    })
}

/// A stuck item with what the page and For you need beyond the contract's
/// `Stuck`: who it concerns, the lines it rests on, and where to look.
#[derive(Debug, Clone, PartialEq)]
pub struct StuckDetail {
    pub key: String,
    pub kind: String,
    pub since: i64,
    pub reason: String,
    pub action: Option<SuggestedAction>,
    /// GitHub logins and Jira names this concerns, for For you's slice.
    pub people: Vec<String>,
    pub evidence: Vec<Evidence>,
    /// The pull request, else the ticket.
    pub url: String,
}

impl From<StuckDetail> for Stuck {
    fn from(s: StuckDetail) -> Stuck {
        Stuck {
            key: s.key,
            kind: s.kind,
            since: s.since,
            reason: s.reason,
            action: s.action,
        }
    }
}

/// Whether the viewer may act on the item's ticket (the identity rule: only
/// a proven Jira link acts on a person's ticket).
pub fn may_act(i: &ItemFacts, viewer: Option<&crate::course_facts::Viewer>) -> bool {
    match i.assignee.kind {
        AssigneeKind::Person => !i.is_someone_elses(viewer),
        AssigneeKind::Nobody | AssigneeKind::Coderhelm => viewer
            .and_then(|v| v.jira_account.as_deref())
            .is_some_and(|a| !a.is_empty()),
    }
}

/// Tells the ticket's person, through For you's nudge path: what a viewer
/// may do for a ticket that is someone else's.
fn nudge(i: &ItemFacts, text: &str) -> Option<SuggestedAction> {
    let to = if !i.assignee.login.is_empty() {
        i.assignee.login.clone()
    } else {
        i.assignee.name.clone()
    };
    if to.is_empty() {
        return None;
    }
    action(
        "nudge",
        format!(
            "Tell {}",
            if i.assignee.name.is_empty() {
                &to
            } else {
                &i.assignee.name
            }
        ),
        serde_json::json!({"to": to, "ticket": i.key, "text": text}),
    )
}

fn stuck(
    i: &ItemFacts,
    kind: &str,
    since: i64,
    reason: String,
    action: Option<SuggestedAction>,
    pr: Option<&PrFacts>,
    evidence: Vec<Evidence>,
) -> StuckDetail {
    StuckDetail {
        key: i.key.clone(),
        kind: kind.into(),
        since,
        reason,
        action,
        people: people_of(i, pr),
        evidence,
        url: pr
            .map(|p| p.url.clone())
            .filter(|u| !u.is_empty())
            .unwrap_or_else(|| i.url.clone()),
    }
}

/// The signals that need only an item: its run, its pull requests, its
/// ticket. `now` is epoch seconds.
pub fn item_stuck(facts: &Board, i: &ItemFacts, th: &Thresholds, now: i64) -> Vec<StuckDetail> {
    let mut out = Vec::new();
    // Finished work is never stuck: merged or deployed, or Done in Jira (a
    // run that still says it waits on a ticket Jira calls Done is a stale run).
    if i.stage.is_out() || i.jira_category == "done" {
        return out;
    }
    // A run CoderHelm is still working on or waiting to hear back on.
    let run_live = i.run.as_ref().is_some_and(|r| {
        matches!(
            r.state.as_str(),
            "running" | "pending" | "queued" | "awaiting_ci" | "awaiting_setup" | "needs_input"
        )
    });
    let merged_pr = i.prs.iter().any(|p| p.state == "merged");
    let viewer = facts.viewer.as_ref();
    let mine = may_act(i, viewer);
    let open_pr = i.prs.iter().find(|p| p.is_open());

    if let Some(run) = &i.run {
        match run.state.as_str() {
            "running" if run.last_event_at > 0 && now - run.last_event_at > th.run_stall.secs => {
                let quiet = now - run.last_event_at;
                let reason = format!(
                    "The run has had no progress for {}; its pauses are usually under {}{}.",
                    human(quiet),
                    human(th.run_stall.secs),
                    usual_note(&th.run_stall)
                );
                let act = if mine {
                    action(
                        "retry",
                        "Retry the run".into(),
                        serde_json::json!({"run_id": run.id, "ticket": i.key}),
                    )
                } else {
                    nudge(i, "Its CoderHelm run has stopped moving.")
                };
                out.push(stuck(
                    i,
                    "run_stalled",
                    run.last_event_at,
                    reason,
                    act,
                    open_pr,
                    vec![ev(
                        format!("Run {} last reported progress {} ago", run.id, human(quiet)),
                        None,
                        None,
                    )],
                ));
            }
            "needs_input"
                if !merged_pr
                    && run.waiting_since > 0
                    && weekday_secs(run.waiting_since, now) > th.answer.secs =>
            {
                let waited = weekday_secs(run.waiting_since, now);
                let what = if run.waiting_action.is_empty() {
                    "an answer".to_string()
                } else {
                    run.waiting_action.clone()
                };
                let reason = format!(
                    "The run has waited {} for {what}; answers usually come within {}{}.",
                    human(waited),
                    human(th.answer.secs),
                    usual_note(&th.answer)
                );
                let act = if mine {
                    action(
                        "answer",
                        if run.waiting_action.is_empty() {
                            "Answer the run".into()
                        } else {
                            run.waiting_action.clone()
                        },
                        serde_json::json!({"run_id": run.id, "ticket": i.key}),
                    )
                } else {
                    nudge(i, "Its CoderHelm run is waiting for your answer.")
                };
                out.push(stuck(
                    i,
                    "needs_input_unanswered",
                    run.waiting_since,
                    reason,
                    act,
                    open_pr,
                    vec![ev(format!("Run {} waits: {what}", run.id), None, None)],
                ));
            }
            // A failed run is stuck work only while no pull request (open,
            // merged or closed) stands for the ticket: a closed one was a
            // person's decision, a merged one finished it.
            "failed" if i.prs.is_empty() => {
                let why = if run.failure.is_empty() {
                    "it gave no reason".to_string()
                } else {
                    run.failure.clone()
                };
                let act = if mine {
                    action(
                        "retry",
                        "Retry the run".into(),
                        serde_json::json!({"run_id": run.id, "ticket": i.key}),
                    )
                } else {
                    nudge(i, "Its CoderHelm run failed.")
                };
                out.push(stuck(
                    i,
                    "run_failed",
                    run.last_event_at.max(run.started_at),
                    format!("The run failed and no pull request is open: {why}."),
                    act,
                    None,
                    vec![ev(format!("Run {} failed: {why}", run.id), None, None)],
                ));
            }
            _ => {}
        }
    }

    for pr in i.prs.iter().filter(|p| p.is_open()) {
        let coderhelm = i.assignee.kind == AssigneeKind::Coderhelm;
        let label = format!("{}#{}", pr.repo, pr.number);
        // Waiting for review.
        // Someone who reviewed it (a comment too) has answered: the next move
        // is the author's, so it is not waiting for a review.
        let reviewed = pr.reviewed_at > 0 && pr.reviewed_at >= pr.ready_at;
        if !pr.draft
            && !pr.approved
            && !pr.changes_requested
            && !reviewed
            && pr.ready_at > 0
            && weekday_secs(pr.ready_at.max(pr.last_push_at), now) > th.review.secs
        {
            // The wait counts from the later of ready and the last push, and
            // the reason says which.
            let (since, from) = if pr.last_push_at > pr.ready_at {
                (pr.last_push_at, "its last push")
            } else {
                (pr.ready_at, "it was opened or marked ready")
            };
            let waited = weekday_secs(since, now);
            let choice = crate::course_suggest::choose_reviewer(facts, pr, now);
            let who = if pr.requested.is_empty() {
                "No one has been asked to review it".to_string()
            } else {
                format!("{} asked and has not reviewed", pr.requested.join(", "))
            };
            let mut evidence = vec![ev(
                format!(
                    "{label} has waited for a review for {}",
                    human_weekdays(waited)
                ),
                Some(&pr.repo),
                None,
            )];
            let act = match &choice {
                Some(c) => {
                    evidence.extend(c.evidence.iter().cloned());
                    action(
                        "ask_review",
                        format!("Ask {} to review", c.login),
                        serde_json::json!({
                            "repo": pr.repo, "number": pr.number, "reviewer": c.login,
                            "ticket": i.key,
                        }),
                    )
                }
                None => None,
            };
            let suffix = match &choice {
                Some(c) => format!(" {}", c.line),
                None => " No one with recent history on these files was found to ask.".into(),
            };
            out.push(stuck(
                i,
                "review_waiting",
                since,
                format!(
                    "{label} has waited {} for a review since {from} (reviews here usually start within {}{}). {who}.{suffix}",
                    human_weekdays(waited),
                    human_weekdays(th.review.secs),
                    usual_note(&th.review)
                ),
                act,
                Some(pr),
                evidence,
            ));
        }
        // Red checks, no push since.
        if pr.checks == "red"
            && !pr.draft
            && !run_live
            && pr.red_since > 0
            && !pr.failing.is_empty()
            && pr.last_push_at <= pr.red_since
            && now - pr.red_since > th.red.secs
        {
            let names = pr.failing.join(", ");
            let act = if coderhelm {
                action(
                    "retry",
                    format!("Ask CoderHelm to fix {}", pr.failing[0]),
                    serde_json::json!({"op": "fix", "repo": pr.repo, "number": pr.number, "ticket": i.key}),
                )
            } else {
                nudge(i, &format!("{label}: {names} failing with no push since."))
            };
            out.push(stuck(
                i,
                "checks_red",
                pr.red_since,
                format!(
                    "{names} on {label} has been red for {} with no push since.",
                    human(now - pr.red_since)
                ),
                act,
                Some(pr),
                vec![ev(
                    format!("{names} failing on {label}"),
                    Some(&pr.repo),
                    None,
                )],
            ));
        }
        // Approved and green, not merged.
        if pr.approved
            && pr.checks == "green"
            && !pr.in_queue
            && pr.approved_at > 0
            && weekday_secs(pr.approved_at, now) > th.approved.secs
        {
            let waited = weekday_secs(pr.approved_at, now);
            out.push(stuck(
                i,
                "approved_not_merged",
                pr.approved_at,
                format!(
                    "{label} has been approved and green for {} and is not merged (merges here usually follow within {}{}).",
                    human_weekdays(waited),
                    human_weekdays(th.approved.secs),
                    usual_note(&th.approved)
                ),
                nudge(i, &format!("{label} is approved and green: it can merge.")),
                Some(pr),
                vec![ev(format!("{label} was approved {} ago", human_weekdays(waited)), Some(&pr.repo), None)],
            ));
        }
        // Dropped from the merge queue.
        if let Some(why) = &pr.left_queue {
            let why = if why.is_empty() {
                "no reason was given"
            } else {
                why
            };
            let act = if coderhelm {
                action(
                    "retry",
                    "Ask CoderHelm to fix it".into(),
                    serde_json::json!({"op": "fix", "repo": pr.repo, "number": pr.number, "ticket": i.key}),
                )
            } else {
                nudge(i, &format!("{label} left the merge queue: {why}."))
            };
            out.push(stuck(
                i,
                "merge_queue_failed",
                pr.last_push_at.max(pr.ready_at),
                format!("{label} left the merge queue: {why}."),
                act,
                Some(pr),
                vec![ev(
                    format!("{label} left the merge queue: {why}"),
                    Some(&pr.repo),
                    None,
                )],
            ));
        }
    }

    // In progress with nothing behind it.
    if i.jira_category == "indeterminate"
        && i.in_progress_since > 0
        && i.prs.is_empty()
        && i.run.is_none()
        && weekday_secs(i.in_progress_since, now) > th.no_activity.secs
    {
        let waited = weekday_secs(i.in_progress_since, now);
        let act = if !mine {
            nudge(i, "In progress with no branch or pull request.")
        } else if i.points.is_some_and(|p| p >= 8.0) {
            action(
                "split",
                "Split the ticket".into(),
                serde_json::json!({"ticket": i.key}),
            )
        } else {
            action(
                "plan",
                "Draft a plan".into(),
                serde_json::json!({"ticket": i.key}),
            )
        };
        out.push(stuck(
            i,
            "no_activity",
            i.in_progress_since,
            format!(
                "In progress in Jira{} for {} with no branch, run or pull request.",
                // "In progress in Jira (In Progress)" says it twice.
                if i.jira_status.is_empty() || i.jira_status.eq_ignore_ascii_case("in progress") {
                    String::new()
                } else {
                    format!(" ({})", i.jira_status)
                },
                human_weekdays(waited)
            ),
            act,
            None,
            vec![ev(
                format!(
                    "{} has been {} for {}",
                    i.key,
                    i.jira_status,
                    human_weekdays(waited)
                ),
                None,
                None,
            )],
        ));
    }

    // The sprint's last two days, with no pull request (For you's rule).
    if let Some(sp) = &facts.sprint {
        let t = crate::foryou_signals::RiskTicket {
            key: i.key.clone(),
            title: i.title.clone(),
            url: i.url.clone(),
            category: i.jira_category.clone(),
            secs_left: sp.end - now,
            fit: String::new(),
        };
        if let Some(days) =
            crate::foryou_signals::sprint_risk_days(&t, !i.prs.is_empty() || run_live)
        {
            let fit = crate::foryou::fit(&i.ticket_facts());
            let can_give = i.jira_category == "new"
                && matches!(
                    fit.band,
                    crate::foryou::Band::Good | crate::foryou::Band::Maybe
                );
            let act = if !mine {
                nudge(i, "The sprint ends soon and it has no pull request.")
            } else if can_give {
                action(
                    "give",
                    "Give to CoderHelm".into(),
                    serde_json::json!({"ticket": i.key}),
                )
            } else {
                action(
                    "move_out",
                    "Move out of the sprint".into(),
                    serde_json::json!({"ticket": i.key}),
                )
            };
            out.push(stuck(
                i,
                "sprint_risk",
                sp.end - days * DAY,
                format!(
                    "The sprint ends in {days} {} and {} has no pull request.",
                    if days == 1 { "day" } else { "days" },
                    i.key
                ),
                act,
                None,
                vec![ev(format!("{} has no pull request", i.key), None, None)],
            ));
        }
    }
    out
}

// ── The forecast ───────────────────────────────────────────────────────────

/// The stages an item still passes, in order.
const AHEAD: [Stage; 4] = [
    Stage::ToPlan,
    Stage::Ready,
    Stage::Building,
    Stage::InReview,
];

/// The team's median time in a stage, when enough items went through it.
fn median(cycle: &BTreeMap<String, (i64, u32)>, stage: Stage) -> Option<i64> {
    cycle
        .get(stage.code())
        .filter(|(_, n)| *n as usize >= MIN_SAMPLES)
        .map(|(m, _)| *m)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AtRisk {
    pub key: String,
    pub reason: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Forecast {
    pub likely_done: usize,
    pub total: usize,
    pub by_stage: BTreeMap<String, usize>,
    pub at_risk: Vec<AtRisk>,
    /// Items whose finish cannot be estimated, with what is missing.
    pub unknown: Vec<AtRisk>,
}

/// Seconds of weekday time an item still needs, with the parts in words;
/// `None` when a stage ahead of it has too little history.
fn remaining(
    i: &ItemFacts,
    cycle: &BTreeMap<String, (i64, u32)>,
    now: i64,
) -> Result<(i64, Vec<String>), String> {
    let from = AHEAD.iter().position(|s| *s == i.stage).unwrap_or(0);
    let mut total = 0;
    let mut parts = Vec::new();
    for (n, s) in AHEAD.iter().enumerate().skip(from) {
        let Some(m) = median(cycle, *s) else {
            return Err(format!(
                "not enough history for the {} stage ({MIN_SAMPLES} merged items needed)",
                s.code().replace('_', " ")
            ));
        };
        // Time already spent in the stage this item is in.
        let spent = if n == from {
            match s {
                Stage::InReview => i
                    .pr()
                    .filter(|p| p.ready_at > 0)
                    .map(|p| weekday_secs(p.ready_at, now))
                    .unwrap_or(0),
                Stage::Building => i
                    .run
                    .as_ref()
                    .filter(|r| r.started_at > 0)
                    .map(|r| weekday_secs(r.started_at, now))
                    .unwrap_or(0),
                _ => 0,
            }
        } else {
            0
        };
        let left = (m - spent).max(0);
        total += left;
        parts.push(format!("{} {}", s.code().replace('_', " "), human(left)));
    }
    Ok((total, parts))
}

/// "N of M likely done by the sprint end": items already out, plus items
/// whose remaining typical work, after the items they wait on, ends in time.
/// A kanban board has no end: it reports the stage counts only.
pub fn forecast(facts: &Board, now: i64) -> Forecast {
    let mut f = Forecast {
        total: facts.items.len(),
        ..Default::default()
    };
    for i in &facts.items {
        *f.by_stage.entry(i.stage.code().to_string()).or_default() += 1;
    }
    let by_key: BTreeMap<&str, &ItemFacts> =
        facts.items.iter().map(|i| (i.key.as_str(), i)).collect();
    let Some(sp) = facts
        .sprint
        .as_ref()
        .filter(|_| facts.board == BoardKind::Scrum)
    else {
        f.likely_done = facts.items.iter().filter(|i| i.stage.is_out()).count();
        return f;
    };
    // Estimated finish of each item, following binding waits.
    let mut memo: BTreeMap<String, Result<(i64, Vec<String>), String>> = BTreeMap::new();
    fn finish(
        key: &str,
        facts: &Board,
        by_key: &BTreeMap<&str, &ItemFacts>,
        now: i64,
        memo: &mut BTreeMap<String, Result<(i64, Vec<String>), String>>,
        depth: usize,
    ) -> Result<(i64, Vec<String>), String> {
        if let Some(m) = memo.get(key) {
            return m.clone();
        }
        let Some(i) = by_key.get(key) else {
            return Err(format!("{key} is not on the board"));
        };
        if i.stage.is_out() {
            return Ok((now, Vec::new()));
        }
        if depth > MAX_CHAIN {
            return Err("a chain of waits too long to follow".into());
        }
        memo.insert(key.to_string(), Err("it waits on itself".into()));
        let mut start = now;
        let mut waits_on = Vec::new();
        for r in facts.rules.iter().filter(|r| {
            r.binding
                && r.subject == key
                && matches!(r.kind, RuleKind::StartAfter | RuleKind::DeployAfter)
        }) {
            let Some(o) = r.object.as_deref().and_then(|o| by_key.get(o)) else {
                continue;
            };
            if r.met {
                continue;
            }
            match finish(&o.key, facts, by_key, now, memo, depth + 1) {
                Ok((t, _)) => {
                    start = start.max(t);
                    waits_on.push(format!("waits on {}", o.key));
                }
                Err(e) => {
                    let out = Err(format!(
                        "it waits on {}, which cannot be estimated: {e}",
                        o.key
                    ));
                    memo.insert(key.to_string(), out.clone());
                    return out;
                }
            }
        }
        let out = match remaining(i, &facts.cycle, now) {
            Ok((secs, mut parts)) => {
                parts.extend(waits_on);
                Ok((advance_weekdays(start, secs), parts))
            }
            Err(e) => Err(e),
        };
        memo.insert(key.to_string(), out.clone());
        out
    }
    for i in &facts.items {
        if i.stage.is_out() {
            f.likely_done += 1;
            continue;
        }
        match finish(&i.key, facts, &by_key, now, &mut memo, 0) {
            Ok((t, parts)) if t <= sp.end => {
                let _ = parts;
                f.likely_done += 1;
            }
            Ok((t, parts)) => {
                let end = Utc
                    .timestamp_opt(sp.end, 0)
                    .single()
                    .map(|d| d.format("%b %-d").to_string())
                    .unwrap_or_default();
                let eta = Utc
                    .timestamp_opt(t, 0)
                    .single()
                    .map(|d| d.format("%b %-d").to_string())
                    .unwrap_or_default();
                f.at_risk.push(AtRisk {
                    key: i.key.clone(),
                    reason: format!(
                        "At the team's usual pace it finishes around {eta} ({}), and the sprint ends {end}.",
                        parts.join(", ")
                    ),
                });
            }
            Err(e) => f.unknown.push(AtRisk {
                key: i.key.clone(),
                reason: format!("Not estimated: {e}."),
            }),
        }
    }
    f
}

/// Stuck items of the whole board: each item's own signals, the forecast's
/// at-risk list, and every item that waits on one of them.
pub fn detect(facts: &Board, now: i64) -> Vec<StuckDetail> {
    let th = Thresholds::learn(&facts.history);
    let mut out: Vec<StuckDetail> = Vec::new();
    for i in &facts.items {
        out.extend(item_stuck(facts, i, &th, now));
    }
    let fc = forecast(facts, now);
    for r in &fc.at_risk {
        let Some(i) = facts.items.iter().find(|i| i.key == r.key) else {
            continue;
        };
        if i.stage.is_out() || i.jira_category == "done" {
            continue;
        }
        // An item already flagged for being quiet is not flagged twice.
        let act = if may_act(i, facts.viewer.as_ref()) {
            action(
                "move_out",
                "Move out of the sprint".into(),
                serde_json::json!({"ticket": i.key}),
            )
        } else {
            nudge(i, "It may not finish before the sprint ends.")
        };
        out.push(stuck(
            i,
            "chain_at_risk",
            facts.sprint.as_ref().map(|s| s.start).unwrap_or(now),
            r.reason.clone(),
            act,
            i.pr(),
            vec![ev(r.reason.clone(), None, None)],
        ));
    }
    // Blocked on something stuck, with the chain shown.
    let by_key: BTreeMap<&str, &ItemFacts> =
        facts.items.iter().map(|i| (i.key.as_str(), i)).collect();
    let base: BTreeMap<String, StuckDetail> = out
        .iter()
        .filter(|s| s.kind != "chain_at_risk")
        .map(|s| (s.key.clone(), s.clone()))
        .collect();
    let mut blocked: Vec<StuckDetail> = Vec::new();
    for r in facts
        .rules
        .iter()
        .filter(|r| r.binding && matches!(r.kind, RuleKind::StartAfter | RuleKind::DeployAfter))
    {
        let (Some(subject), Some(obj_key)) = (by_key.get(r.subject.as_str()), r.object.as_deref())
        else {
            continue;
        };
        if !by_key.contains_key(obj_key) {
            continue;
        }
        if subject.stage.is_out() || subject.jira_category == "done" || r.met {
            continue;
        }
        // Follow the chain to what is stuck.
        let mut chain = vec![subject.key.clone(), obj_key.to_string()];
        let mut at = obj_key.to_string();
        let mut seen: BTreeSet<String> = chain.iter().cloned().collect();
        let root = loop {
            if let Some(s) = base.get(&at) {
                break Some(s);
            }
            if chain.len() > MAX_CHAIN {
                break None;
            }
            let next = facts.rules.iter().find(|x| {
                x.binding
                    && x.subject == at
                    && matches!(x.kind, RuleKind::StartAfter | RuleKind::DeployAfter)
                    && x.object
                        .as_deref()
                        .is_some_and(|o| !x.met && by_key.contains_key(o) && !seen.contains(o))
            });
            match next.and_then(|x| x.object.clone()) {
                Some(o) => {
                    seen.insert(o.clone());
                    chain.push(o.clone());
                    at = o;
                }
                None => break None,
            }
        };
        let Some(root) = root else { continue };
        blocked.push(StuckDetail {
            key: subject.key.clone(),
            kind: "blocked_on_stuck".into(),
            since: root.since,
            reason: format!(
                "{} waits on {}, which is stuck: {}",
                subject.key,
                chain[1..].join(", which waits on "),
                root.reason
            ),
            // Fixing the thing at the end of the chain frees this one.
            action: root.action.clone(),
            people: people_of(subject, None),
            evidence: {
                let mut e = vec![ev(
                    format!("Chain: {}", chain.join(" waits on ")),
                    None,
                    None,
                )];
                e.extend(root.evidence.iter().cloned());
                e
            },
            url: subject.url.clone(),
        });
    }
    out.extend(blocked);
    out.sort_by(|a, b| {
        a.since
            .cmp(&b.since)
            .then(a.key.cmp(&b.key))
            .then(a.kind.cmp(&b.kind))
    });
    out.dedup_by(|a, b| a.key == b.key && a.kind == b.kind);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::course_facts::{
        Assignee, ExistingRule, PlanFacts, ReviewedFile, ReviewerCandidate, RunFacts, SprintFacts,
        Viewer,
    };
    use crate::course_model::Condition;

    // A Thursday, 12:00 UTC.
    const NOW: i64 = 1_796_904_000;

    fn run(state: &str, last: i64) -> RunFacts {
        RunFacts {
            id: "r1".into(),
            state: state.into(),
            started_at: NOW - 6 * HOUR,
            last_event_at: last,
            ..Default::default()
        }
    }

    fn item(key: &str, stage: Stage) -> ItemFacts {
        ItemFacts {
            key: key.into(),
            title: format!("{key} title"),
            stage,
            jira_category: "indeterminate".into(),
            jira_status: "In progress".into(),
            assignee: Assignee {
                kind: AssigneeKind::Coderhelm,
                name: "CoderHelm".into(),
                ..Default::default()
            },
            plan: PlanFacts::default(),
            ..Default::default()
        }
    }

    fn pr(state: &str) -> PrFacts {
        PrFacts {
            repo: "acme/api".into(),
            number: 412,
            url: "https://example.test/acme/api/pull/412".into(),
            author: "coderhelm[bot]".into(),
            state: state.into(),
            ready_at: NOW - 3 * DAY,
            checks: "green".into(),
            files: vec!["api/orders/list.ts".into()],
            ..Default::default()
        }
    }

    fn facts(items: Vec<ItemFacts>) -> Board {
        Board {
            team: "t".into(),
            viewer: Some(Viewer {
                login: "nam".into(),
                jira_account: Some("acct-nam".into()),
            }),
            items,
            ..Default::default()
        }
    }

    fn kinds(s: &[StuckDetail]) -> Vec<&str> {
        s.iter().map(|s| s.kind.as_str()).collect()
    }

    #[test]
    fn a_working_run_with_no_events_for_an_hour_is_stalled_and_a_slow_one_is_not() {
        let mut quiet = item("ACME-1", Stage::Building);
        quiet.run = Some(run("running", NOW - 75 * 60));
        let mut slow = item("ACME-2", Stage::Building);
        slow.run = Some(run("running", NOW - 10 * 60));
        let s = detect(&facts(vec![quiet, slow]), NOW);
        assert_eq!(kinds(&s), vec!["run_stalled"]);
        assert_eq!(s[0].key, "ACME-1");
        assert!(s[0].reason.contains("1 h 15 min"), "{}", s[0].reason);
        assert_eq!(s[0].action.as_ref().unwrap().kind, "retry");
    }

    #[test]
    fn the_stall_threshold_is_the_teams_own_when_it_has_history() {
        // Runs here go quiet for ~2 hours between events, routinely.
        let mut f = facts(vec![]);
        f.history.run_gap_secs = vec![2 * HOUR; 12];
        let th = Thresholds::learn(&f.history);
        assert_eq!(th.run_stall.secs, 3 * HOUR);
        assert!(th.run_stall.from.starts_with("learned from 12"));
        let mut i = item("ACME-1", Stage::Building);
        i.run = Some(run("running", NOW - 75 * 60));
        f.items = vec![i];
        assert!(detect(&f, NOW).is_empty(), "75 min is normal for this team");
        // With too few samples the default holds, and says so.
        let thin = Thresholds::learn(&TeamHistory {
            run_gap_secs: vec![2 * HOUR; 3],
            ..Default::default()
        });
        assert_eq!(thin.run_stall.secs, RUN_STALL_DEFAULT);
        assert_eq!(thin.run_stall.from, "default");
    }

    #[test]
    fn a_question_unanswered_for_over_four_weekday_hours_is_stuck() {
        let mut i = item("ACME-1", Stage::Building);
        let mut r = run("needs_input", NOW - 20 * 60);
        r.waiting_since = NOW - 5 * HOUR;
        r.waiting_action = "Answer 2 questions".into();
        i.run = Some(r);
        let s = detect(&facts(vec![i.clone()]), NOW);
        assert_eq!(kinds(&s), vec!["needs_input_unanswered"]);
        assert_eq!(s[0].action.as_ref().unwrap().kind, "answer");
        // Waited 3 hours: not yet.
        i.run.as_mut().unwrap().waiting_since = NOW - 3 * HOUR;
        assert!(detect(&facts(vec![i]), NOW).is_empty());
    }

    #[test]
    fn a_weekend_does_not_count_as_waiting() {
        // Friday 17:00 to Monday 09:00 UTC is 7 + 9 = 16 weekday hours.
        let fri = Utc
            .with_ymd_and_hms(2026, 12, 4, 17, 0, 0)
            .unwrap()
            .timestamp();
        let mon = Utc
            .with_ymd_and_hms(2026, 12, 7, 9, 0, 0)
            .unwrap()
            .timestamp();
        assert_eq!(weekday_secs(fri, mon), 16 * HOUR);
        assert_eq!(advance_weekdays(fri, 16 * HOUR), mon);
    }

    #[test]
    fn a_long_wait_is_counted_to_the_end_in_working_days() {
        // 40 weeks is 200 weekdays, and a part of a week still skips the
        // weekend, wherever the span starts.
        let mon = Utc
            .with_ymd_and_hms(2026, 1, 5, 9, 0, 0)
            .unwrap()
            .timestamp();
        assert_eq!(weekday_secs(mon, mon + 280 * DAY), 200 * DAY);
        assert_eq!(weekday_secs(mon, mon + 287 * DAY), 205 * DAY);
        let fri = mon + 4 * DAY;
        assert_eq!(weekday_secs(fri, fri + 283 * DAY), 201 * DAY);
        assert_eq!(human_weekdays(200 * DAY), "200 working days");
        assert_eq!(human_weekdays(DAY * 2), "2 working days");
        assert_eq!(human_weekdays(5 * HOUR), "5 h");
    }

    #[test]
    fn a_pull_request_waiting_a_working_day_for_review_names_who_to_ask() {
        let mut i = item("ACME-1", Stage::InReview);
        i.assignee = Assignee {
            kind: AssigneeKind::Person,
            name: "Sam".into(),
            account_id: "acct-nam".into(),
            login: "sam".into(),
        };
        let mut p = pr("open");
        p.author = "sam".into();
        i.prs = vec![p];
        let mut f = facts(vec![i]);
        f.reviewers = vec![
            ReviewerCandidate {
                login: "dana".into(),
                waiting: 1,
                reviewed: vec![ReviewedFile {
                    repo: "acme/api".into(),
                    path: "api/orders/list.ts".into(),
                    pr: 388,
                    at: NOW - 3 * DAY,
                }],
            },
            ReviewerCandidate {
                login: "lee".into(),
                waiting: 4,
                reviewed: vec![ReviewedFile {
                    repo: "acme/api".into(),
                    path: "api/orders/list.ts".into(),
                    pr: 390,
                    at: NOW - DAY,
                }],
            },
        ];
        let s = detect(&f, NOW);
        assert_eq!(kinds(&s), vec!["review_waiting"]);
        let a = s[0].action.as_ref().unwrap();
        assert_eq!(a.kind, "ask_review");
        assert_eq!(a.payload["reviewer"], "dana", "fewest waiting reviews");
        assert!(s[0]
            .evidence
            .iter()
            .any(|e| e.text.contains("api/orders/list.ts")));
    }

    #[test]
    fn a_pull_request_with_a_review_on_it_or_a_fresh_one_is_not_waiting() {
        let mut i = item("ACME-1", Stage::InReview);
        let mut p = pr("open");
        p.approved = true;
        p.approved_at = NOW - HOUR;
        i.prs = vec![p];
        assert!(detect(&facts(vec![i.clone()]), NOW).is_empty());
        let mut p = pr("open");
        p.ready_at = NOW - 2 * HOUR;
        i.prs = vec![p];
        assert!(detect(&facts(vec![i]), NOW).is_empty());
    }

    #[test]
    fn red_checks_with_no_push_since_are_stuck_and_a_push_clears_it() {
        let mut i = item("ACME-1", Stage::InReview);
        let mut p = pr("open");
        p.ready_at = NOW - 2 * HOUR;
        p.checks = "red".into();
        p.red_since = NOW - 5 * HOUR;
        p.last_push_at = NOW - 6 * HOUR;
        p.failing = vec!["unit-tests".into()];
        i.prs = vec![p.clone()];
        let s = detect(&facts(vec![i.clone()]), NOW);
        assert_eq!(kinds(&s), vec!["checks_red"]);
        assert_eq!(s[0].action.as_ref().unwrap().payload["op"], "fix");
        p.last_push_at = NOW - 4 * HOUR;
        i.prs = vec![p];
        assert!(
            detect(&facts(vec![i]), NOW).is_empty(),
            "pushed after the red"
        );
    }

    #[test]
    fn approved_and_green_for_a_working_day_is_stuck_unmerged() {
        let mut i = item("ACME-1", Stage::InReview);
        i.assignee = Assignee {
            kind: AssigneeKind::Person,
            name: "Sam".into(),
            account_id: "acct-sam".into(),
            login: "sam".into(),
        };
        let mut p = pr("open");
        p.approved = true;
        p.approved_at = NOW - 2 * DAY;
        p.ready_at = NOW - 2 * HOUR;
        i.prs = vec![p];
        let s = detect(&facts(vec![i]), NOW);
        assert_eq!(kinds(&s), vec!["approved_not_merged"]);
        // Sam's ticket, a different viewer: tell Sam, never act on it.
        assert_eq!(s[0].action.as_ref().unwrap().kind, "nudge");
        assert_eq!(s[0].action.as_ref().unwrap().payload["to"], "sam");
    }

    #[test]
    fn leaving_the_merge_queue_is_stuck() {
        let mut i = item("ACME-1", Stage::InReview);
        let mut p = pr("open");
        p.ready_at = NOW - HOUR;
        p.left_queue = Some("required check failed".into());
        i.prs = vec![p];
        let s = detect(&facts(vec![i]), NOW);
        assert_eq!(kinds(&s), vec!["merge_queue_failed"]);
        assert!(s[0].reason.contains("required check failed"));
    }

    #[test]
    fn in_progress_for_two_working_days_with_nothing_behind_it_is_stuck() {
        let mut i = item("ACME-1", Stage::Ready);
        i.assignee = Assignee {
            kind: AssigneeKind::Person,
            name: "Nam".into(),
            account_id: "acct-nam".into(),
            login: "nam".into(),
        };
        i.in_progress_since = NOW - 3 * DAY;
        i.description = "Do the thing.".into();
        let s = detect(&facts(vec![i.clone()]), NOW);
        assert_eq!(kinds(&s), vec!["no_activity"]);
        assert_eq!(s[0].action.as_ref().unwrap().kind, "plan");
        // A branch exists: not stuck.
        i.prs = vec![pr("open")];
        i.prs[0].ready_at = NOW - HOUR;
        assert!(detect(&facts(vec![i]), NOW).is_empty());
    }

    #[test]
    fn the_last_two_days_with_no_pull_request_is_for_yous_sprint_risk() {
        let mut i = item("ACME-1", Stage::Ready);
        i.jira_category = "new".into();
        i.assignee = Assignee {
            kind: AssigneeKind::Nobody,
            ..Default::default()
        };
        i.description = "Acceptance criteria:\n- [ ] it works\nChange `web/src/Cart.tsx`.".into();
        i.repos = vec!["acme/web".into()];
        i.points = Some(2.0);
        let mut f = facts(vec![i]);
        f.sprint = Some(SprintFacts {
            id: "9".into(),
            name: "Sprint 9".into(),
            start: NOW - 10 * DAY,
            end: NOW + DAY,
        });
        let s = detect(&f, NOW);
        let r = s
            .iter()
            .find(|s| s.kind == "sprint_risk")
            .expect("sprint risk");
        assert_eq!(r.action.as_ref().unwrap().kind, "give");
        assert!(r.reason.contains("ends in 1 day"));
    }

    #[test]
    fn a_ticket_waiting_on_a_stuck_one_shows_the_chain() {
        let mut a = item("ACME-239", Stage::Building);
        a.run = Some(run("running", NOW - 3 * HOUR));
        let b = item("ACME-247", Stage::Ready);
        let c = item("ACME-250", Stage::Ready);
        let mut f = facts(vec![a, b, c]);
        let rule = |s: &str, o: &str| ExistingRule {
            id: format!("{s}-{o}"),
            subject: s.into(),
            kind: RuleKind::StartAfter,
            object: Some(o.into()),
            condition: Some(Condition::Merged),
            binding: true,
            met: false,
        };
        f.rules = vec![rule("ACME-247", "ACME-239"), rule("ACME-250", "ACME-247")];
        let s = detect(&f, NOW);
        let ks: Vec<(&str, &str)> = s
            .iter()
            .map(|s| (s.key.as_str(), s.kind.as_str()))
            .collect();
        assert!(ks.contains(&("ACME-239", "run_stalled")));
        assert!(ks.contains(&("ACME-247", "blocked_on_stuck")));
        let c = s
            .iter()
            .find(|s| s.key == "ACME-250")
            .expect("two links down");
        assert!(
            c.reason.contains("ACME-247, which waits on ACME-239"),
            "{}",
            c.reason
        );
        // The thing to do is the stuck one's action.
        assert_eq!(c.action.as_ref().unwrap().kind, "retry");
    }

    #[test]
    fn an_item_whose_rule_is_met_is_not_blocked() {
        let mut a = item("ACME-239", Stage::Merged);
        a.run = None;
        let b = item("ACME-247", Stage::Ready);
        let mut f = facts(vec![a, b]);
        f.rules = vec![ExistingRule {
            id: "r".into(),
            subject: "ACME-247".into(),
            kind: RuleKind::StartAfter,
            object: Some("ACME-239".into()),
            condition: Some(Condition::Merged),
            binding: true,
            met: true,
        }];
        assert!(detect(&f, NOW).is_empty());
    }

    fn cycle() -> BTreeMap<String, (i64, u32)> {
        [
            Stage::ToPlan,
            Stage::Ready,
            Stage::Building,
            Stage::InReview,
        ]
        .iter()
        .map(|s| (s.code().to_string(), (DAY, 10)))
        .collect()
    }

    #[test]
    fn the_forecast_says_likely_done_at_risk_and_unknown() {
        let mut f = facts(vec![
            item("ACME-1", Stage::Merged),
            item("ACME-2", Stage::InReview),
            item("ACME-3", Stage::ToPlan),
        ]);
        f.cycle = cycle();
        f.sprint = Some(SprintFacts {
            id: "9".into(),
            name: "Sprint 9".into(),
            start: NOW - 5 * DAY,
            end: NOW + 3 * DAY,
        });
        let fc = forecast(&f, NOW);
        assert_eq!(fc.total, 3);
        assert_eq!(fc.likely_done, 2, "merged, and one day of review ahead");
        assert_eq!(fc.at_risk.len(), 1);
        assert_eq!(fc.at_risk[0].key, "ACME-3");
        assert!(fc.at_risk[0].reason.contains("sprint ends"));
        // Thin history: no claim.
        f.cycle = BTreeMap::new();
        let fc = forecast(&f, NOW);
        assert_eq!(fc.unknown.len(), 2);
        assert!(fc.at_risk.is_empty());
        assert_eq!(fc.likely_done, 1);
    }

    #[test]
    fn a_chain_of_waits_pushes_the_finish_out() {
        let mut f = facts(vec![
            item("ACME-1", Stage::Building),
            item("ACME-2", Stage::Ready),
        ]);
        f.cycle = cycle();
        f.sprint = Some(SprintFacts {
            id: "9".into(),
            name: "S".into(),
            start: NOW - DAY,
            end: NOW + 6 * DAY,
        });
        // Alone, ACME-2 needs 3 days and fits; behind ACME-1 (2 days) it does not.
        assert!(forecast(&f, NOW).at_risk.is_empty());
        f.rules = vec![ExistingRule {
            id: "r".into(),
            subject: "ACME-2".into(),
            kind: RuleKind::StartAfter,
            object: Some("ACME-1".into()),
            condition: Some(Condition::Merged),
            binding: true,
            met: false,
        }];
        let fc = forecast(&f, NOW);
        assert_eq!(fc.at_risk.len(), 1);
        assert!(fc.at_risk[0].reason.contains("waits on ACME-1"));
    }

    #[test]
    fn a_kanban_board_has_no_end_to_miss() {
        let mut f = facts(vec![item("ACME-1", Stage::ToPlan)]);
        f.board = BoardKind::Kanban;
        f.cycle = cycle();
        let fc = forecast(&f, NOW);
        assert!(fc.at_risk.is_empty() && fc.unknown.is_empty());
        assert!(detect(&f, NOW).is_empty());
    }

    #[test]
    fn nothing_acts_on_a_ticket_that_is_someone_elses() {
        let mut i = item("ACME-1", Stage::Building);
        i.assignee = Assignee {
            kind: AssigneeKind::Person,
            name: "Sam".into(),
            account_id: "acct-sam".into(),
            login: "sam".into(),
        };
        let mut r = run("needs_input", NOW - 20 * 60);
        r.waiting_since = NOW - 6 * HOUR;
        i.run = Some(r);
        let mut f = facts(vec![i]);
        let s = detect(&f, NOW);
        assert_eq!(s[0].action.as_ref().unwrap().kind, "nudge");
        // With no viewer at all, still no action on it.
        f.viewer = None;
        assert_eq!(detect(&f, NOW)[0].action.as_ref().unwrap().kind, "nudge");
        // The ticket's own person (a proven link) may answer.
        f.viewer = Some(Viewer {
            login: "sam".into(),
            jira_account: Some("acct-sam".into()),
        });
        assert_eq!(detect(&f, NOW)[0].action.as_ref().unwrap().kind, "answer");
    }

    #[test]
    fn an_unproven_jira_link_is_not_an_identity() {
        let mut i = item("ACME-1", Stage::Building);
        i.assignee = Assignee {
            kind: AssigneeKind::Person,
            name: "Sam".into(),
            account_id: "acct-sam".into(),
            login: "sam".into(),
        };
        let mut r = run("failed", NOW - HOUR);
        r.failure = "the build broke".into();
        i.run = Some(r);
        let mut f = facts(vec![i]);
        // Sam, but only matched, not proven: no Jira account on the viewer.
        f.viewer = Some(Viewer {
            login: "sam".into(),
            jira_account: None,
        });
        assert_eq!(detect(&f, NOW)[0].action.as_ref().unwrap().kind, "nudge");
    }
    // ── Regression: work that is not stuck is not shown as stuck ───────────

    fn stale_needs_input() -> RunFacts {
        let mut r = run("needs_input", NOW - 3 * DAY);
        r.waiting_since = NOW - 3 * DAY;
        r.waiting_action = "Answer 1 question".into();
        r
    }

    #[test]
    fn a_ticket_done_in_jira_is_never_stuck_whatever_its_old_run_says() {
        let mut i = item("ACME-1", Stage::Building);
        i.jira_category = "done".into();
        i.run = Some(stale_needs_input());
        assert!(detect(&facts(vec![i.clone()]), NOW).is_empty());
        i.run = Some(run("running", NOW - 3 * DAY));
        assert!(detect(&facts(vec![i]), NOW).is_empty());
    }

    #[test]
    fn a_question_on_a_ticket_whose_pull_request_merged_is_not_stuck() {
        let mut i = item("ACME-1", Stage::Building);
        i.run = Some(stale_needs_input());
        i.prs = vec![pr("merged")];
        assert!(detect(&facts(vec![i]), NOW).is_empty());
    }

    #[test]
    fn a_failed_run_is_not_stuck_once_a_pull_request_merged_or_was_closed() {
        for state in ["merged", "closed"] {
            let mut i = item("ACME-1", Stage::Building);
            let mut r = run("failed", NOW - 2 * DAY);
            r.failure = "tests failed".into();
            i.run = Some(r);
            i.prs = vec![pr(state)];
            assert!(detect(&facts(vec![i]), NOW).is_empty(), "{state}");
        }
        // With no pull request at all it is stuck, and says why.
        let mut i = item("ACME-2", Stage::Building);
        let mut r = run("failed", NOW - 2 * DAY);
        r.failure = "tests failed".into();
        i.run = Some(r);
        let s = detect(&facts(vec![i]), NOW);
        assert_eq!(kinds(&s), vec!["run_failed"]);
        assert!(s[0].reason.contains("tests failed"));
    }

    #[test]
    fn runs_that_ended_normally_or_were_cancelled_are_never_stuck() {
        for state in [
            "completed",
            "cancelled",
            "closed",
            "retried",
            "covered_by_pr",
            "no_change",
        ] {
            let mut i = item("ACME-1", Stage::Building);
            i.run = Some(run(state, NOW - 5 * DAY));
            assert!(detect(&facts(vec![i]), NOW).is_empty(), "{state}");
        }
    }

    #[test]
    fn a_pull_request_that_was_reviewed_with_a_comment_is_not_waiting_for_review() {
        let mut i = item("ACME-1", Stage::InReview);
        let mut p = pr("open");
        p.ready_at = NOW - 3 * DAY;
        p.reviewed_at = NOW - 2 * DAY;
        i.prs = vec![p];
        assert!(detect(&facts(vec![i.clone()]), NOW).is_empty());
        // A review that came before it was marked ready again does not count.
        i.prs[0].reviewed_at = NOW - 4 * DAY;
        assert_eq!(kinds(&detect(&facts(vec![i]), NOW)), vec!["review_waiting"]);
    }

    #[test]
    fn a_pull_request_just_opened_is_not_waiting_and_a_old_one_says_since_when() {
        let mut fresh = item("ACME-1", Stage::InReview);
        let mut p = pr("open");
        p.ready_at = NOW - 3 * HOUR;
        fresh.prs = vec![p];
        assert!(detect(&facts(vec![fresh]), NOW).is_empty());
        let mut old = item("ACME-2", Stage::InReview);
        let mut p = pr("open");
        p.ready_at = NOW - 3 * DAY;
        old.prs = vec![p];
        let s = detect(&facts(vec![old]), NOW);
        assert_eq!(kinds(&s), vec!["review_waiting"]);
        assert!(
            s[0].reason.contains("acme/api#412 has waited")
                && s[0].reason.contains("for a review since it was opened"),
            "{}",
            s[0].reason
        );
    }

    #[test]
    fn a_push_since_it_was_ready_restarts_the_review_wait() {
        let mut i = item("ACME-1", Stage::InReview);
        let mut p = pr("open");
        p.ready_at = NOW - 3 * DAY;
        p.last_push_at = NOW - 2 * HOUR;
        i.prs = vec![p];
        assert!(detect(&facts(vec![i]), NOW).is_empty());
    }

    #[test]
    fn red_checks_on_a_draft_or_while_a_run_is_fixing_them_are_not_stuck() {
        let red = |draft: bool| {
            let mut p = pr("open");
            p.draft = draft;
            p.ready_at = NOW - HOUR;
            p.checks = "red".into();
            p.red_since = NOW - 6 * HOUR;
            p.failing = vec!["unit".into()];
            p
        };
        let mut draft = item("ACME-1", Stage::Building);
        draft.prs = vec![red(true)];
        assert!(detect(&facts(vec![draft]), NOW).is_empty());
        let mut fixing = item("ACME-2", Stage::InReview);
        fixing.prs = vec![red(false)];
        fixing.run = Some(run("running", NOW - 5 * 60));
        assert!(detect(&facts(vec![fixing]), NOW).is_empty());
        let mut stuck = item("ACME-3", Stage::InReview);
        stuck.prs = vec![red(false)];
        assert_eq!(kinds(&detect(&facts(vec![stuck]), NOW)), vec!["checks_red"]);
    }

    #[test]
    fn a_ticket_in_a_sprint_with_a_live_run_is_not_at_risk_for_having_no_pull_request() {
        let mut f = facts(vec![]);
        f.sprint = Some(SprintFacts {
            start: NOW - 12 * DAY,
            end: NOW + DAY,
            ..Default::default()
        });
        let mut i = item("ACME-1", Stage::Building);
        i.jira_category = "indeterminate".into();
        i.run = Some(run("running", NOW - 60));
        f.items = vec![i];
        assert!(!kinds(&detect(&f, NOW)).contains(&"sprint_risk"));
    }

    #[test]
    fn the_review_wait_names_what_it_counts_from() {
        let mut i = item("ACME-1", Stage::InReview);
        let mut p = pr("open");
        p.ready_at = NOW - 4 * DAY;
        p.last_push_at = NOW - 2 * DAY;
        i.prs = vec![p];
        let s = detect(&facts(vec![i]), NOW);
        assert_eq!(kinds(&s), vec!["review_waiting"]);
        assert!(
            s[0].reason
                .contains("2 working days for a review since its last push"),
            "{}",
            s[0].reason
        );
        assert_eq!(s[0].since, NOW - 2 * DAY);
    }
}
