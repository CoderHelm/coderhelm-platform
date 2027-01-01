//! Armed auto-merge gate. Merges a PR only once BOTH keys are present —
//! CoderHelm's own latest verdict for this head is APPROVE (verified here, not
//! assumed, and withdrawn when that review is dismissed) and a person approved
//! (on CoderHelm's own PRs always, whatever the settings and the branch's
//! rules say; on people's when the repo asks for it, `needs_person`) — AND
//! every CI
//! check is green. If the repo configures an (operator-set, never hardcoded)
//! deploy label, it is added once per commit after both keys are in and the
//! gate waits for that deploy's CI. It NEVER merges on failing, still-running
//! or unreadable CI, nor on a head its base has moved past (the head's green
//! CI never ran on the merged result): it brings the base in and waits for CI
//! on that commit (`MergeOutcome::BaseMoved`). Bound to the reviewed head: a
//! later commit stops the gate (the review of the new commit re-arms it).
//!
//! Event-driven, with bounded polling only as a fallback:
//! - Waiting on people never polls. An approval, a dismissal or a new review
//!   on the PR re-arms the gate (the gateway reads the gate record).
//! - Waiting on CI polls for up to `WATCH_WINDOW_SECS`, and the gateway also
//!   re-arms the gate whenever a check suite on the PR's head completes, on
//!   any branch. A slow deploy, or a flaky job re-run to green, still merges.
//! - An error (GitHub, DynamoDB) is retried on the requeue schedule shared
//!   with model errors (`common::model_retry`), never ends the gate, and never
//!   counts as green.
//!
//! State lives in one record per PR (`common::merge_gate`), and the PR shows
//! ONE status comment, edited in place, saying exactly what the gate waits on.
//! Each arming starts a new chain; a tick from an older chain stops, so a PR
//! never has two polling loops.
//!
//! A person can stop the gate (`@coderhelm stop auto-merge`, or the
//! dashboard). The stop moves the record to a new chain, so a running loop
//! stops; nothing but a person clears it, so an arming (the review of a new
//! commit) finds it stopped and only says so on the PR. The record is read
//! again right before merging, so a stop that lands mid-evaluation still
//! wins.

use crate::clients::github::{GitHubClient, MergeOutcome};
use crate::models::AwaitMergeMessage;
use crate::passes::review_actions::{
    fetch_approvals, post_merge_actions, should_merge, Approvals, OnApproveConfig,
};
use crate::passes::{attr_n, attr_s};
use crate::WorkerState;
use aws_sdk_dynamodb::types::AttributeValue;
use common::merge_gate::{
    record_sk as gate_sk, Control, Stopped, STATE_BLOCKED_CI, STATE_DECLINED, STATE_HEAD_MOVED,
    STATE_MERGED, STATE_PAUSED, STATE_STOPPED, STATE_WAITING_APPROVAL, STATE_WAITING_CI,
};
use std::collections::HashMap;
use tracing::{info, warn};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Delay between polls while CI runs.
const POLL_DELAY_SECS: i32 = 90;
/// Delay before the first evaluation after CoderHelm approves, so the checks
/// the reviewed push triggered have registered.
const SETTLE_DELAY_SECS: i32 = 45;
/// How long one arming keeps polling CI before it pauses. A completed check
/// suite re-arms a paused gate, so this bounds cost, not correctness.
const WATCH_WINDOW_SECS: i64 = 60 * 60;
/// Hard ceiling on CI polls per chain.
const MAX_POLLS: u32 = 60;
/// Errors in a row retried before the gate pauses (≈ a day at the longest
/// requeue delay). A pause still wakes on the next CI or review event.
const MAX_ERROR_RETRIES: u32 = 100;
/// While the gate waits on people it still reads the PR again on this
/// delay (the longest a queue delay can be), so a review event the webhook
/// missed, or one it never sends, can't strand an approved PR.
const PEOPLE_RECHECK_SECS: i32 = 900;
/// How long one arming keeps re-reading while it waits on people. Any review
/// event re-arms it after that.
const PEOPLE_WATCH_SECS: i64 = 24 * 60 * 60;
/// How long a gate record is kept after its last arming.
const RECORD_TTL_SECS: u64 = 30 * 86_400;

/// Hidden marker that identifies the gate's status comment.
pub const STATUS_MARKER: &str = "<!-- coderhelm:merge-status -->";

/// Starts the line under the checklist (the commit and branch), in the same
/// size as the rest of the comment. Notes are added above it.
const FOOTER_START: &str = "\n<!-- coderhelm:merge-footer -->\n";
/// How comments before that marked their footer (as small print).
const OLD_FOOTER_START: &str = "\n<sub>";

// ─── CI ─────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Ci {
    Green,
    Pending(Vec<String>),
    Failing(Vec<String>),
}

/// Pure summary of a ref's checks.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct CheckSummary {
    pub pending: Vec<String>,
    pub failing: Vec<String>,
    /// Latest `started_at` across the kept runs (RFC 3339), if any.
    pub latest_start: Option<String>,
    /// How many checks passed on the ref, CoderHelm's own left out: green
    /// with none of them means no CI has said anything.
    pub passed: usize,
    /// The ref has a "CoderHelm UI proof" check, whatever it says.
    pub ui_proof: bool,
    /// Why the gate waits for that check where there is none, and how to go
    /// on ([`with_ui_proof`]).
    pub owes_proof: Option<String>,
}

impl CheckSummary {
    /// The verdict: anything still running is not final yet, so a failure is
    /// only reported once every check has finished.
    pub(crate) fn ci(&self) -> Ci {
        if !self.pending.is_empty() {
            Ci::Pending(self.pending.clone())
        } else if !self.failing.is_empty() {
            Ci::Failing(self.failing.clone())
        } else {
            Ci::Green
        }
    }

    /// `latest_start` as epoch seconds.
    pub(crate) fn latest_start_secs(&self) -> Option<i64> {
        self.latest_start
            .as_deref()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|d| d.timestamp())
    }
}

/// Pure classification of a ref's GitHub check-runs.
/// GitHub returns EVERY check-run for a ref, including superseded ones: a re-run or
/// a concurrency-cancel leaves the stale earlier run behind, so one check name can
/// appear several times (e.g. a `cancelled` plus a later `success`). We keep only
/// the LATEST run per name so a stale duplicate can't veto the current result (and
/// a re-run of a flaky job that passed replaces its failure), and `cancelled` is
/// treated as NEUTRAL — GitHub cancels superseded / concurrency-grouped runs and
/// fail-fast matrix siblings as a matter of course, and a genuine failure always
/// surfaces as `failure`/`timed_out` on its own check.
pub(crate) fn classify_check_runs(runs: &[serde_json::Value]) -> CheckSummary {
    let mut latest: HashMap<&str, &serde_json::Value> = HashMap::new();
    for r in runs {
        let name = r["name"].as_str().unwrap_or("check");
        let ts = r["started_at"].as_str().unwrap_or("");
        let newer = latest
            .get(name)
            .and_then(|e| e["started_at"].as_str())
            .map(|prev| prev <= ts)
            .unwrap_or(true);
        if newer {
            latest.insert(name, r);
        }
    }
    let mut out = CheckSummary {
        ui_proof: latest.contains_key(common::ui_proof::CHECK_NAME),
        ..Default::default()
    };
    for (name, r) in &latest {
        if let Some(ts) = r["started_at"].as_str() {
            if out.latest_start.as_deref().is_none_or(|cur| cur < ts) {
                out.latest_start = Some(ts.to_string());
            }
        }
        if r["status"].as_str() != Some("completed") {
            out.pending.push(name.to_string());
            continue;
        }
        if matches!(
            r["conclusion"].as_str().unwrap_or(""),
            "failure" | "timed_out" | "startup_failure" | "action_required"
        ) {
            out.failing.push(name.to_string());
        } else if r["conclusion"].as_str() == Some("success")
            && !r["app"]["slug"]
                .as_str()
                .is_some_and(|s| s.starts_with("coderhelm"))
        {
            out.passed += 1;
        }
    }
    out.pending.sort();
    out.failing.sort();
    out
}

/// Legacy commit statuses (external CI that posts a status, e.g. a staging
/// apply) folded into the summary, one entry per context.
fn add_commit_statuses(summary: &mut CheckSummary, status: &serde_json::Value) {
    for st in status["statuses"]
        .as_array()
        .map(|a| a.as_slice())
        .unwrap_or(&[])
    {
        let ctx = st["context"]
            .as_str()
            .unwrap_or("commit status")
            .to_string();
        match st["state"].as_str().unwrap_or("") {
            "failure" | "error" => summary.failing.push(ctx),
            "pending" => summary.pending.push(ctx),
            "success" => summary.passed += 1,
            _ => {}
        }
    }
}

/// What a quarantine check does to a failing verdict: only quarantined tests
/// failed makes it green; a test report still being read, or every failure
/// fixed in a separate test-fix pull request, makes it pending (keep
/// waiting).
fn with_quarantine(ci: Ci, gate: &crate::passes::quarantine::Gate) -> Ci {
    use crate::passes::quarantine::Gate;
    match (ci, gate) {
        (Ci::Failing(_), Gate::OnlyQuarantined(_)) => Ci::Green,
        // Blocked on a separate test fix: not failing, so keep waiting.
        (Ci::Failing(names), Gate::Unrelated(_)) => Ci::Pending(names),
        (Ci::Failing(names), Gate::Waiting) => Ci::Pending(names),
        (ci, _) => ci,
    }
}

/// Every check-run and commit status on `sha`. No checks at all is green
/// (nothing to gate on). An API error is an error — never a green light.
/// CoderHelm's own UI proof counts also while it waits: its check is only
/// there then when the repository requires it.
async fn ci_summary(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    sha: &str,
) -> Result<CheckSummary, BoxError> {
    let runs = github.list_every_check_run(owner, repo, sha).await?;
    let runs = runs["check_runs"].as_array().cloned();
    let runs = runs.ok_or("GitHub's list of checks couldn't be read")?;
    let mut summary = classify_check_runs(&runs);
    // Without the statuses permission the check runs alone decide.
    if let Some(status) = github.commit_statuses(owner, repo, sha).await? {
        add_commit_statuses(&mut summary, &status);
    }
    summary.pending.sort();
    summary.failing.sort();
    Ok(summary)
}

/// [`ci_summary`], and the UI proof the head still owes.
async fn ci_with_ui_proof(
    state: &WorkerState,
    github: &GitHubClient,
    team_id: &str,
    (owner, repo, pr): (&str, &str, u64),
    sha: &str,
) -> Result<CheckSummary, BoxError> {
    let summary = ci_summary(github, owner, repo, sha).await?;
    with_ui_proof(state, github, team_id, (owner, repo, pr), summary).await
}

/// A green summary of a head without the "CoderHelm UI proof" check, where
/// the repository requires that proof: not green, and it says why. Only on
/// a pull request a run of CoderHelm's follows: no proof is made for any
/// other, so there is nothing to wait for. The setting is read only then,
/// once, and the run only where it requires the proof; a failed read is an
/// error, never a green light.
async fn with_ui_proof(
    state: &WorkerState,
    github: &GitHubClient,
    team_id: &str,
    (owner, repo, pr): (&str, &str, u64),
    summary: CheckSummary,
) -> Result<CheckSummary, BoxError> {
    if summary.ui_proof || summary.ci() != Ci::Green {
        return Ok(summary);
    }
    let set = super::ui_proof::setting(state, team_id, &format!("{owner}/{repo}")).await?;
    if !set.required
        || super::review_pr::run_by_pr(state, team_id, owner, repo, pr)
            .await?
            .is_none()
    {
        return Ok(summary);
    }
    let can_write = super::ui_proof::may_write_checks(github);
    Ok(owing_ui_proof(summary, set.required, can_write))
}

/// Pure: [`with_ui_proof`] once the setting is known. `can_write`: GitHub
/// lets CoderHelm write checks, as far as is known.
fn owing_ui_proof(summary: CheckSummary, required: bool, can_write: bool) -> CheckSummary {
    if !required || summary.ui_proof || summary.ci() != Ci::Green {
        return summary;
    }
    let name = common::ui_proof::CHECK_NAME;
    let (why, way) = if can_write {
        (
            "required, not there yet",
            "Not merging yet: this repository requires the UI proof, and this commit has no \
             check for it. CoderHelm writes one, and this goes on by itself once it passes.",
        )
    } else {
        (
            "required, and CoderHelm may not write checks",
            "Not merging: this repository requires the UI proof, and the CoderHelm app may not \
             write checks on GitHub. Give it write access to Checks in the app's settings on \
             GitHub.",
        )
    };
    CheckSummary {
        pending: vec![format!("{name} ({why})")],
        owes_proof: Some(format!(
            "{way} {}",
            common::ui_proof::present::TURN_OFF_HERE
        )),
        ..summary
    }
}

/// Pure: may a green result be trusted yet, given when the deploy labels
/// were added (`common::deploy_label::settled`).
pub(crate) fn label_ci_settled(
    labels_added_at: Option<i64>,
    latest_start: Option<i64>,
    now: i64,
) -> bool {
    common::deploy_label::settled(labels_added_at, latest_start, now)
}

/// Pure: the deploy labels among `labels` CoderHelm leaves off: a person
/// or another app took them off last, or the pull request's events
/// (`None` when they couldn't be read) don't say who did
/// (`common::deploy_label::put_back`; `bots` are the logins that count as a
/// workflow). A label never taken off, or one its workflow took off, isn't
/// one.
pub(crate) fn taken_off(
    events: Option<&serde_json::Value>,
    labels: &[String],
    bots: &[&str],
) -> Vec<common::deploy_label::KeptOff> {
    common::deploy_label::put_back(labels, events, bots).1
}

// ─── The decision (pure) ────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mark {
    Done,
    Waiting,
    Blocked,
}

impl Mark {
    fn icon(self) -> &'static str {
        match self {
            // Shared with the dashboard's reading of the comment.
            Mark::Done => common::merge_gate::ICON_DONE,
            Mark::Waiting => common::merge_gate::ICON_WAITING,
            Mark::Blocked => common::merge_gate::ICON_BLOCKED,
        }
    }
}

/// Everything the gate knows about the PR at one evaluation.
#[derive(Debug, Clone)]
pub(crate) struct GateView {
    pub draft: bool,
    /// CoderHelm's own pull request, another app's, or a person's with
    /// commits of CoderHelm's in it.
    pub by_app: bool,
    pub require_human: bool,
    /// CoderHelm's own latest verdict recorded for this head.
    pub bot_verdict: Option<String>,
    /// What holds that verdict, by name, as the review named it.
    pub bot_holding: Vec<String>,
    pub approvals: Approvals,
    /// Deploy labels the repo wants on a PR cleared to merge.
    pub want_labels: Vec<String>,
    pub present_labels: Vec<String>,
    /// The gate already added the deploy labels for this head, and when.
    pub labels_added_at: Option<i64>,
    /// Deploy labels a person or another app took off the pull request:
    /// never put back.
    pub taken_off: Vec<common::deploy_label::KeptOff>,
    /// Deploy labels the head's preview already ran on this commit
    /// (`common::deploy_label::ran_on`): never added again, so one commit
    /// never gets a second deploy.
    pub preview_ran: Vec<String>,
    /// CI on the head, quarantine applied. None until both keys are in (CI is
    /// not read for a PR that can't merge yet).
    pub ci: Option<CheckSummary>,
    pub now: i64,
    /// The head commit and the base branch, to name them.
    pub head: String,
    pub base: String,
    /// GitHub's own reading of the branch's required reviews
    /// (`reviewDecision`): `APPROVED`, `REVIEW_REQUIRED`,
    /// `CHANGES_REQUESTED`, or `None` when the branch requires none.
    pub review_decision: Option<String>,
    /// A person approved an earlier commit and every commit since only
    /// brought the base in: the PR's own change is the one they approved
    /// (`review_scope::same_own_change`, the reviewer's own comparison).
    pub earlier_approval_holds: bool,
    /// The branch's rules for reviews, where they could be read.
    pub rules: ReviewRules,
    /// People asked to review who haven't yet.
    pub requested: Vec<String>,
    /// This head is CoderHelm's own merge of the base into the branch.
    pub base_merge_at_head: bool,
    /// GitHub reports the merge blocked (`mergeable_state` = `blocked`) and
    /// this is the reason CoderHelm derived (`common::own_push::blocked`).
    /// `None` when GitHub doesn't report it blocked, or before it is read.
    pub blocked: Option<common::own_push::Blocked>,
}

/// What the base branch's rules (classic protection and rulesets) say
/// about reviews. `None` where they couldn't be read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ReviewRules {
    pub required_approvals: Option<u64>,
    pub dismiss_stale: Option<bool>,
}

/// Pure: the review rules from classic protection and the branch's
/// rulesets (`pull_request` rules); the strictest of them wins.
pub(crate) fn review_rules(
    protection: Option<&serde_json::Value>,
    rulesets: Option<&serde_json::Value>,
) -> ReviewRules {
    let mut out = ReviewRules::default();
    let mut take = |count: Option<u64>, dismiss: Option<bool>| {
        if let Some(c) = count {
            out.required_approvals = Some(out.required_approvals.map_or(c, |o| o.max(c)));
        }
        if let Some(d) = dismiss {
            out.dismiss_stale = Some(out.dismiss_stale.unwrap_or(false) || d);
        }
    };
    if let Some(p) = protection {
        let r = &p["required_pull_request_reviews"];
        if r.is_object() {
            take(
                r["required_approving_review_count"].as_u64(),
                r["dismiss_stale_reviews"].as_bool(),
            );
        } else if p.is_object() {
            take(Some(0), Some(false));
        }
    }
    for rule in rulesets.and_then(|r| r.as_array()).into_iter().flatten() {
        if rule["type"].as_str() == Some("pull_request") {
            let params = &rule["parameters"];
            take(
                params["required_approving_review_count"].as_u64(),
                params["dismiss_stale_reviews_on_push"].as_bool(),
            );
        }
    }
    out
}

/// Pure: whether the merge waits for a person's approval.
///
/// - CoderHelm's own pull request, any other app's, and a person's that
///   CoderHelm pushed its own code to (`by_app`): always.
///   No setting and no branch without rules lets code that no person wrote
///   merge without a person having approved it.
/// - A person's pull request: when the repo's setting asks for one
///   (`require_human_approval`, on unless a person turned it off), when the
///   branch's rules require reviews, or when they couldn't be read (never
///   guessed as "not required").
pub(crate) fn needs_person(
    setting: bool,
    by_app: bool,
    review_decision: Option<&str>,
    decision_read: bool,
) -> bool {
    by_app || setting || review_decision.is_some() || !decision_read
}

/// Pure: the person key. Nobody's standing request for changes, and either
/// a person approved this very commit, or a person's approval of an earlier
/// commit still counts: GitHub's own required-review rule keeps it
/// (`reviewDecision` is `APPROVED`), or every commit since only brought the
/// base in. On an app's pull request only the second counts: commits it
/// pushed after the approval are code no person has seen. GitHub saying
/// reviews are still required, or changes requested, is never outvoted.
pub(crate) fn person_key(v: &GateView) -> bool {
    let a = &v.approvals;
    if !a.blocking_by.is_empty() {
        return false;
    }
    match v.review_decision.as_deref() {
        Some("REVIEW_REQUIRED") | Some("CHANGES_REQUESTED") => false,
        Some("APPROVED") if !v.by_app => !a.approved_by.is_empty(),
        _ => {
            !a.approved_at_head.is_empty()
                || (!a.approved_by.is_empty() && v.earlier_approval_holds)
        }
    }
}

/// Pure: exactly what the person key is missing, in one line. Names a
/// dismissed approval and the commit that dismissed it, the branch's
/// required count, an approval of an earlier commit, and who was asked.
pub(crate) fn missing_person_line(v: &GateView, rest_done: bool) -> (Mark, String) {
    let a = &v.approvals;
    let head = short(&v.head);
    if !a.blocking_by.is_empty() {
        return (
            Mark::Blocked,
            format!("Changes requested by {}", mention_list(&a.blocking_by)),
        );
    }
    let tail = if rest_done {
        "is all that's left"
    } else {
        "is needed too"
    };
    let dismissed: Vec<&(String, String)> =
        a.dismissed.iter().filter(|(_, c)| c != &v.head).collect();
    if !dismissed.is_empty() && a.approved_at_head.is_empty() {
        let who: Vec<String> = dismissed
            .iter()
            .map(|(l, c)| format!("@{l}'s approval of {}", short(c)))
            .collect();
        let by = if v.base_merge_at_head {
            format!("by CoderHelm's merge of `{}` at {head}", v.base)
        } else {
            format!("when new commits were pushed (the head is now {head})")
        };
        let was = if who.len() == 1 { "was" } else { "were" };
        return (
            Mark::Waiting,
            format!(
                "{} {was} dismissed {by}; a re-approval of {head} {tail}",
                who.join(", ")
            ),
        );
    }
    if v.review_decision.as_deref() == Some("REVIEW_REQUIRED") {
        let have = a.approved_by.len();
        let need = match v.rules.required_approvals {
            Some(n) if n > 0 => format!(
                "{n} approving review{} from people",
                if n == 1 { "" } else { "s" }
            ),
            _ => "an approving review from a person".to_string(),
        };
        let mut line = format!("The branch's rules need {need}; ");
        if have == 0 {
            line.push_str("none is in yet");
        } else {
            line.push_str(&format!("in so far: {}", mention_list(&a.approved_by)));
        }
        line.push_str(". CoderHelm's approval doesn't count toward them");
        if !v.requested.is_empty() {
            line.push_str(&format!(
                ". Asked to review: {}",
                mention_list(&v.requested)
            ));
        }
        return (Mark::Waiting, line);
    }
    if !a.approved_on.is_empty() {
        let who: Vec<String> = a
            .approved_on
            .iter()
            .map(|(l, c)| format!("@{l} ({})", short(c)))
            .collect();
        return (
            Mark::Waiting,
            format!(
                "Approved by {} on an earlier commit, and the PR's own change moved since; a \
                 re-approval of {head} {tail}",
                who.join(", ")
            ),
        );
    }
    if !v.requested.is_empty() {
        return (
            Mark::Waiting,
            format!(
                "Waiting for a person's approval (asked: {})",
                mention_list(&v.requested)
            ),
        );
    }
    (Mark::Waiting, "Waiting for a person's approval".to_string())
}

/// What the gate does next.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Action {
    /// Waiting on a person: record it and stop; a review event re-arms.
    WaitForPeople,
    /// Both keys are in; read CI and decide again.
    ReadCi,
    /// Add these deploy labels (once for this head), then poll.
    AddLabels(Vec<String>),
    /// CI still running: poll (bounded); a completed check suite also re-arms.
    PollCi,
    /// CI failed: stop; a completed check suite (a re-run) or a new commit
    /// re-arms.
    BlockedOnCi,
    /// Everything is green: merge.
    Merge,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GateDecision {
    pub state: &'static str,
    pub lines: Vec<(Mark, String)>,
    pub note: Option<String>,
    pub action: Action,
}

fn short(sha: &str) -> &str {
    &sha[..sha.len().min(7)]
}

/// Pure: the gate's decision from what it knows. The only place the two
/// keys, the deploy labels and CI are weighed, so the evals drive exactly
/// what production runs.
pub(crate) fn decide_gate(v: &GateView) -> GateDecision {
    let bot_dismissed = v.approvals.bot_dismissed_at_head;
    let bot_approved = v.bot_verdict.as_deref() == Some("APPROVE") && !bot_dismissed;
    let human_present = person_key(v);

    let mut lines: Vec<(Mark, String)> = Vec::new();
    match (v.bot_verdict.as_deref(), bot_dismissed) {
        (Some("APPROVE"), false) => lines.push((Mark::Done, "CoderHelm approved".to_string())),
        (Some("APPROVE"), true) => lines.push((
            Mark::Blocked,
            "CoderHelm's approval was dismissed. Comment `@coderhelm re-review` to review \
             again"
                .to_string(),
        )),
        (Some(_), _) => lines.extend(holding_lines(&v.bot_holding)),
        (None, _) => lines.push((Mark::Waiting, "Waiting for CoderHelm's review".to_string())),
    }
    if v.require_human && !human_present && v.approvals.blocking_by.is_empty() {
        let no = v.approvals.cant_write.iter();
        let no = no.map(|l| super::review_actions::no_say(l));
        lines.extend(no.map(|l| (Mark::Waiting, l)));
    }
    if v.require_human {
        lines.push(if human_present {
            let by = if v.approvals.approved_at_head.is_empty() {
                &v.approvals.approved_by
            } else {
                &v.approvals.approved_at_head
            };
            (Mark::Done, format!("Approved by {}", mention_list(by)))
        } else {
            missing_person_line(v, bot_approved && !v.draft)
        });
    }
    if v.draft {
        lines.push((
            Mark::Waiting,
            "Waiting for the PR to leave draft".to_string(),
        ));
    }

    // Gate 1: both keys (and not a draft). Waiting on people never polls.
    if v.draft || !should_merge(true, v.require_human, bot_approved, human_present) {
        return GateDecision {
            state: STATE_WAITING_APPROVAL,
            lines,
            note: None,
            action: Action::WaitForPeople,
        };
    }

    // Gate 2: deploy labels, added once per head.
    let joined = v
        .want_labels
        .iter()
        .map(|l| format!("`{l}`"))
        .collect::<Vec<_>>()
        .join(", ");
    if !v.want_labels.is_empty() {
        let has = |list: &[String], l: &str| list.iter().any(|p| p.eq_ignore_ascii_case(l));
        let kept_off = |l: &str| v.taken_off.iter().find(|k| k.label.eq_ignore_ascii_case(l));
        let missing: Vec<String> = v
            .want_labels
            .iter()
            .filter(|l| {
                !has(&v.present_labels, l) && kept_off(l).is_none() && !has(&v.preview_ran, l)
            })
            .cloned()
            .collect();
        let ran: Vec<&String> = v
            .want_labels
            .iter()
            .filter(|l| !has(&v.present_labels, l) && has(&v.preview_ran, l))
            .collect();
        let left_off: Vec<&common::deploy_label::KeptOff> = v
            .want_labels
            .iter()
            .filter(|l| !has(&v.present_labels, l))
            .filter_map(|l| kept_off(l))
            .collect();
        if !missing.is_empty() && v.labels_added_at.is_none() {
            lines.push((
                Mark::Waiting,
                format!("Adding {joined}, then waiting for its CI to start"),
            ));
            return GateDecision {
                state: STATE_WAITING_CI,
                lines,
                note: None,
                action: Action::AddLabels(missing),
            };
        }
        // Present, or added earlier for this head and since removed by the
        // repo's own workflow: never re-added in a loop. One a person or
        // another app took off stays off.
        if left_off.is_empty() && ran.is_empty() {
            lines.push((Mark::Done, format!("Deploy label {joined} applied")));
        }
        for l in ran {
            lines.push((
                Mark::Done,
                format!("Deploy label `{l}` already ran on this commit's preview"),
            ));
        }
        for k in left_off {
            lines.push((
                Mark::Done,
                format!(
                    "Deploy label `{}` was taken off by {}, so CoderHelm left it off",
                    k.label,
                    k.by.who()
                ),
            ));
        }
    }

    // Gate 3: CI.
    let Some(summary) = &v.ci else {
        return GateDecision {
            state: STATE_WAITING_CI,
            lines,
            note: None,
            action: Action::ReadCi,
        };
    };
    let ci = match summary.ci() {
        Ci::Green if !label_ci_settled(v.labels_added_at, summary.latest_start_secs(), v.now) => {
            Ci::Pending(vec!["label-triggered CI (not started yet)".to_string()])
        }
        other => other,
    };
    match ci {
        Ci::Pending(names) => {
            lines.push((Mark::Waiting, format!("CI running: {}", code_list(&names))));
            GateDecision {
                state: STATE_WAITING_CI,
                lines,
                note: summary.owes_proof.clone(),
                action: Action::PollCi,
            }
        }
        Ci::Failing(names) => {
            lines.push((Mark::Blocked, format!("CI failing: {}", code_list(&names))));
            GateDecision {
                state: STATE_BLOCKED_CI,
                lines,
                note: Some(
                    "Not merging. Re-run the failed checks or push a fix; this picks up again \
                     when CI finishes."
                        .to_string(),
                ),
                action: Action::BlockedOnCi,
            }
        }
        Ci::Green => {
            lines.push((Mark::Done, "CI green".to_string()));
            // The shared needs function has the last word: the gate merges
            // only what the pull requests view shows as ready.
            let needs = common::pr_needs::decide("", &gate_facts(v, Some(&Ci::Green)));
            if !needs.state.is_ready() {
                // GitHub holds the merge with the checks green: its reason,
                // said as blocked, never a quiet wait.
                lines.push(match &v.blocked {
                    Some(b) => (Mark::Blocked, b.line(&v.head)),
                    None => (Mark::Waiting, needs.next.text),
                });
                return GateDecision {
                    state: STATE_WAITING_APPROVAL,
                    lines,
                    note: None,
                    action: Action::WaitForPeople,
                };
            }
            GateDecision {
                state: STATE_WAITING_CI,
                lines,
                note: None,
                action: Action::Merge,
            }
        }
    }
}

/// Pure: what the gate knows, as the shared needs function
/// (`common::pr_needs::decide`) reads it. `ci` is the gate's reading of the
/// head's checks, `None` before it reads them. Conflicts are read by the
/// merge itself (`MergeOutcome::BaseMoved`), so the gate's facts say none.
pub(crate) fn gate_facts(v: &GateView, ci: Option<&Ci>) -> common::pr_needs::Facts {
    use common::pr_needs::{Checks, Facts};
    let human = person_key(v);
    let mut checks = Checks::default();
    match ci {
        Some(Ci::Green) => {
            checks.known = true;
            checks.total = 1;
            checks.passed = 1;
        }
        Some(Ci::Pending(names)) => {
            checks.known = true;
            checks.total = names.len().max(1) as u32;
            checks.running = names.clone();
        }
        Some(Ci::Failing(names)) => {
            checks.known = true;
            checks.total = names.len().max(1) as u32;
            checks.failed = names.clone();
        }
        None => {}
    }
    // People's approvals. The team's rule takes them only through the
    // person key; GitHub's rule is GitHub's own decision.
    let people = if v.approvals.approved_at_head.is_empty() {
        v.approvals.approved_by.clone()
    } else {
        v.approvals.approved_at_head.clone()
    };
    let approved_by = if v.require_human && !human {
        Vec::new()
    } else {
        people
    };
    // GitHub reports no review decision when the branch requires no review:
    // then no approval count holds the merge, whatever rules were read.
    let approvals_required = if v.review_decision.is_none() {
        0
    } else {
        v.rules
            .required_approvals
            .unwrap_or(0)
            .min(u64::from(u32::MAX)) as u32
    };
    Facts {
        known: true,
        draft: v.draft,
        head: v.head.clone(),
        base: v.base.clone(),
        coderhelm_verdict: v
            .bot_verdict
            .clone()
            .filter(|_| !v.approvals.bot_dismissed_at_head)
            .map(|verdict| (verdict, v.head.clone())),
        changes_requested_by: v.approvals.blocking_by.clone(),
        approved_by,
        requested: v.requested.clone(),
        review_decision: v.review_decision.clone(),
        approvals_required,
        team_requires_approval: v.require_human,
        conflict: Some(false),
        checks,
        coderhelm_merges: true,
        ..Default::default()
    }
}

/// Pure: the panel's lines for CoderHelm's block: what holds it, as the review
/// named it. A review older than named items points at the review.
fn holding_lines(holding: &[String]) -> Vec<(Mark, String)> {
    const SHOW: usize = 5;
    if holding.is_empty() {
        return vec![(
            Mark::Blocked,
            "CoderHelm requested changes: its review of this commit says what holds the merge"
                .to_string(),
        )];
    }
    let mut lines: Vec<(Mark, String)> = holding
        .iter()
        .take(SHOW)
        .map(|h| (Mark::Blocked, format!("CoderHelm requested changes: {h}")))
        .collect();
    if holding.len() > SHOW {
        lines.push((
            Mark::Blocked,
            format!(
                "CoderHelm requested changes: {} more in its review",
                holding.len() - SHOW
            ),
        ));
    }
    lines
}

fn mention_list(logins: &[String]) -> String {
    logins
        .iter()
        .map(|l| format!("@{l}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn code_list(names: &[String]) -> String {
    const SHOW: usize = 8;
    let mut out = names
        .iter()
        .take(SHOW)
        .map(|n| format!("`{n}`"))
        .collect::<Vec<_>>()
        .join(", ");
    if names.len() > SHOW {
        out.push_str(&format!(" and {} more", names.len() - SHOW));
    }
    out
}

/// Pure: the status comment body: one bold line with the overall state,
/// any note, the checklist, then the commit and branch in small print. No
/// timestamps, so an unchanged state renders byte-identically and the comment
/// is not rewritten.
///
/// A comment holds a few lines and is cut after them (`common::comment_style`):
/// the note and what is still open come first.
pub(crate) fn render_status(
    head: &str,
    base: &str,
    lines: &[(Mark, String)],
    note: Option<&str>,
    stop_url: Option<&str>,
) -> String {
    let state = if lines.iter().any(|(m, _)| *m == Mark::Blocked) {
        " · blocked"
    } else if lines.iter().any(|(m, _)| *m == Mark::Waiting) {
        " · waiting"
    } else {
        ""
    };
    let mut body = format!("{STATUS_MARKER}\n**Auto-merge**{state}\n\n");
    if let Some(note) = note {
        body.push_str(&format!("{note}\n\n"));
    }
    let (done, open): (Vec<_>, Vec<_>) = lines.iter().partition(|(m, _)| *m == Mark::Done);
    for (mark, line) in open.into_iter().chain(done) {
        body.push_str(&format!("- {} {line}\n", mark.icon()));
    }
    body.push_str(&format!(
        "{FOOTER_START}Commit {} into {base}. Merges on its own once every item is done.",
        short(head)
    ));
    if let Some(url) = stop_url {
        body.push_str(&stop_line(url));
    }
    body
}

/// The way to stop the gate, under the commit line of a gate that may still
/// merge: the dashboard (asks a signed-in team member to confirm) or a
/// comment (write access needed).
fn stop_line(url: &str) -> String {
    format!(
        "\n\n[Stop auto-merge]({url}) or comment `{}`.",
        common::merge_gate::STOP_COMMAND
    )
}

/// Pure: the status comment of a stopped gate. Keeps the checklist the gate
/// last showed for this commit, says who stopped it and how to re-arm it.
pub(crate) fn render_stopped(
    last_body: &str,
    head: &str,
    base: &str,
    who: &str,
    rearm_url: &str,
) -> String {
    let same_commit = last_body.contains(&format!("Commit {} into", short(head)));
    let icons = [
        common::merge_gate::ICON_DONE,
        common::merge_gate::ICON_WAITING,
        common::merge_gate::ICON_BLOCKED,
    ];
    let mut body = format!("{STATUS_MARKER}\n**Auto-merge** · stopped\n\n");
    body.push_str(&format!(
        "Auto-merge stopped by {who} · re-arm: comment `{}` or [open in CoderHelm]({rearm_url})\n\n",
        common::merge_gate::RESUME_COMMAND
    ));
    if same_commit {
        for line in last_body.lines() {
            let t = line.trim();
            if t.strip_prefix("- ")
                .is_some_and(|r| icons.iter().any(|i| r.starts_with(i)))
            {
                body.push_str(t);
                body.push('\n');
            }
        }
        body.push('\n');
    }
    body.push_str(&format!(
        "{FOOTER_START}Commit {} into {base}. Won't merge until someone re-arms it.",
        short(head)
    ));
    body
}

/// Pure: the last status body with `note` added under its first line (used
/// when the gate pauses, so the checklist of what it was waiting on stays
/// visible, and never pushes the note out of a comment that is cut).
fn with_note(
    last_body: &str,
    head: &str,
    base: &str,
    note: &str,
    stop_url: Option<&str>,
) -> String {
    let footer_at = last_body
        .rfind(FOOTER_START)
        .or_else(|| last_body.rfind(OLD_FOOTER_START));
    match footer_at {
        Some(i) if last_body.starts_with(STATUS_MARKER) => {
            let (main, footer) = last_body.split_at(i);
            let (title, list) = main.trim_end().split_once("\n\n").unwrap_or((main, ""));
            format!("{}\n\n{note}\n\n{list}\n{footer}", title.trim_end())
        }
        _ => render_status(head, base, &[], Some(note), stop_url),
    }
}

/// The delay before error retry `n` (0-based): the shared requeue schedule,
/// then its longest step. None once the gate should pause instead.
pub(crate) fn error_retry_delay(n: u32) -> Option<i32> {
    if n >= MAX_ERROR_RETRIES {
        return None;
    }
    let longest = *common::model_retry::REQUEUE_DELAYS_SECS
        .last()
        .unwrap_or(&900);
    Some(
        common::model_retry::requeue_delay(n)
            .unwrap_or(longest)
            .min(900) as i32,
    )
}

// ─── Gate record ────────────────────────────────────────────────────────────

#[derive(Debug, Default)]
struct GateRecord {
    chain_id: String,
    armed_at: i64,
    status_comment_id: Option<u64>,
    status_hash: String,
    status_body: String,
    labels_added_head: String,
    labels_added_at: Option<i64>,
    /// A person's stop (see `common::merge_gate::stop`).
    stopped: Option<Stopped>,
    /// The head CoderHelm's own merge of the base made, if it made one.
    base_merge_head: String,
    /// When the current chain started waiting on people (epoch seconds).
    waiting_since: Option<i64>,
    /// The gate's state, the head it is bound to, and when it was last
    /// touched (`common::merge_gate::last_touched`): what a wake reads.
    state: String,
    head_sha: String,
    last_touched: i64,
    /// The head CoderHelm last added to the base branch's merge queue.
    queue_head: String,
    /// The head CoderHelm was about to add there: known also when the answer
    /// couldn't be written down.
    queue_asked: String,
    /// Whether this look at the gate found nothing against the merge, so what
    /// is in the merge queue stays there. Not stored.
    stays_queued: bool,
    /// When CoderHelm last merged the base into the branch (epoch seconds).
    base_merge_at: Option<i64>,
    /// The last judgment of a moved base (`base_change::judge_base`): the
    /// head and base tip it read (`<head>..<tip>`), and how the base's new
    /// files reach the head's build (empty: they can't).
    base_judged: String,
    base_judged_reach: String,
}

fn num(item: &HashMap<String, AttributeValue>, k: &str) -> Option<i64> {
    item.get(k)?.as_n().ok()?.parse().ok()
}

fn text(item: &HashMap<String, AttributeValue>, k: &str) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn record_key(msg: &AwaitMergeMessage) -> String {
    gate_sk(&msg.repo_owner, &msg.repo_name, msg.pr_number)
}

async fn load_record(state: &WorkerState, msg: &AwaitMergeMessage) -> Result<GateRecord, BoxError> {
    let out = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&msg.team_id))
        .key("sk", attr_s(&record_key(msg)))
        .consistent_read(true)
        .send()
        .await?;
    let Some(item) = out.item() else {
        return Ok(GateRecord::default());
    };
    Ok(GateRecord {
        chain_id: text(item, "chain_id"),
        armed_at: num(item, "armed_at").unwrap_or(0),
        status_comment_id: num(item, "status_comment_id").map(|n| n as u64),
        status_hash: text(item, "status_hash"),
        status_body: text(item, "status_body"),
        labels_added_head: text(item, "labels_added_head"),
        labels_added_at: num(item, "labels_added_at"),
        stopped: common::merge_gate::stopped(item),
        base_merge_head: text(item, "base_merge_head"),
        waiting_since: num(item, "waiting_since"),
        state: text(item, "state"),
        head_sha: text(item, "head_sha"),
        last_touched: common::merge_gate::last_touched(item),
        queue_head: text(item, "queue_head"),
        queue_asked: text(item, "queue_asked"),
        stays_queued: false,
        base_merge_at: num(item, "base_merge_at"),
        base_judged: text(item, "base_judged"),
        base_judged_reach: text(item, "base_judged_reach"),
    })
}

/// Start a new chain for this arming: it becomes the only current chain.
/// Keeps the status comment and the label bookkeeping.
async fn start_chain(
    state: &WorkerState,
    msg: &AwaitMergeMessage,
    now: i64,
) -> Result<(), BoxError> {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&msg.team_id))
        .key("sk", attr_s(&record_key(msg)))
        .update_expression(
            "SET chain_id = :c, head_sha = :h, base_branch = :b, self_authored = :sa, \
             installation_id = :i, armed_at = :now, #st = :st, #ttl = :ttl \
             REMOVE waiting_since",
        )
        .expression_attribute_names("#st", "state")
        .expression_attribute_names("#ttl", "ttl")
        .expression_attribute_values(":c", attr_s(&msg.chain_id))
        .expression_attribute_values(":h", attr_s(&msg.head_sha))
        .expression_attribute_values(":b", attr_s(&msg.base_branch))
        .expression_attribute_values(":sa", AttributeValue::Bool(msg.self_authored))
        .expression_attribute_values(":i", attr_n(msg.installation_id))
        .expression_attribute_values(":now", attr_n(now))
        .expression_attribute_values(":st", attr_s(STATE_WAITING_CI))
        .expression_attribute_values(":ttl", attr_n(now as u64 + RECORD_TTL_SECS))
        .send()
        .await?;
    Ok(())
}

/// Record the gate's state, only while this chain is still the current one.
async fn set_state(state: &WorkerState, msg: &AwaitMergeMessage, gate_state: &str, detail: &str) {
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&msg.team_id))
        .key("sk", attr_s(&record_key(msg)))
        .update_expression("SET #st = :st, detail = :d, updated_at = :t")
        .condition_expression("chain_id = :c")
        .expression_attribute_names("#st", "state")
        .expression_attribute_values(":st", attr_s(gate_state))
        .expression_attribute_values(":d", attr_s(common::truncate_str(detail, 1000)))
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .expression_attribute_values(":c", attr_s(&msg.chain_id))
        .send()
        .await;
    if let Err(e) = res {
        let superseded = e
            .as_service_error()
            .map(|se| se.is_conditional_check_failed_exception())
            .unwrap_or(false);
        if !superseded {
            warn!(pr = msg.pr_number, error = %e, "await-merge: could not record gate state");
        }
    }
}

async fn record_labels_added(
    state: &WorkerState,
    msg: &AwaitMergeMessage,
    now: i64,
) -> Result<(), BoxError> {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&msg.team_id))
        .key("sk", attr_s(&record_key(msg)))
        .update_expression("SET labels_added_head = :h, labels_added_at = :t")
        .expression_attribute_values(":h", attr_s(&msg.head_sha))
        .expression_attribute_values(":t", attr_n(now))
        .send()
        .await?;
    Ok(())
}

// ─── Status comment ─────────────────────────────────────────────────────────

/// Create or update the PR's single status comment. Skips the write when the
/// rendered body is unchanged. Finds an existing status comment on the PR
/// when the record has none, so a lost record never doubles it.
async fn publish_status(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    record: &mut GateRecord,
    body: &str,
) {
    let hash = common::content_hash(body);
    if record.status_hash == hash {
        return;
    }
    // A chain's tick never writes over a newer arming's or a stop's status.
    if !msg.chain_id.is_empty() {
        match load_record(state, msg).await {
            Ok(r) if r.chain_id == msg.chain_id && r.stopped.is_none() => {}
            Ok(_) => return,
            Err(e) => {
                warn!(pr = msg.pr_number, error = %e, "await-merge: could not re-read the gate before the status edit");
                return;
            }
        }
    }
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    if record.status_comment_id.is_none() {
        if let Ok(comments) = github.list_issue_comments(owner, repo, msg.pr_number).await {
            record.status_comment_id = comments
                .iter()
                .rev()
                .find(|c| {
                    c["body"]
                        .as_str()
                        .is_some_and(|b| b.starts_with(STATUS_MARKER))
                })
                .and_then(|c| c["id"].as_u64());
        }
    }
    let mut comment_id = None;
    if let Some(id) = record.status_comment_id {
        match crate::passes::conversation::edit_own(
            github,
            owner,
            repo,
            msg.pr_number,
            "merge-status",
            body,
        )
        .await
        {
            Ok(_) => comment_id = Some(id),
            Err(e) => {
                warn!(pr = msg.pr_number, error = %e, "await-merge: status comment edit failed — posting a new one")
            }
        }
    }
    if comment_id.is_none() {
        // Two chains can briefly overlap; only one may create the comment.
        let create_sk = format!("MERGESTATUSCREATE#{owner}/{repo}#{:06}", msg.pr_number);
        let claim = common::claim::claim(
            &state.dynamo,
            &state.config.settings_table_name,
            &msg.team_id,
            &create_sk,
            60,
        )
        .await;
        if !claim.won_or_failed_open() {
            return;
        }
        match crate::passes::conversation::github(
            github,
            owner,
            repo,
            msg.pr_number,
            common::conversation::Say::status("merge-status", body),
        )
        .await
        {
            Ok(v) => comment_id = v["id"].as_u64(),
            Err(e) => {
                warn!(pr = msg.pr_number, error = %e, "await-merge: status comment post failed");
                return;
            }
        }
    }
    let Some(id) = comment_id else { return };
    record.status_comment_id = Some(id);
    record.status_hash = hash.clone();
    record.status_body = body.to_string();
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&msg.team_id))
        .key("sk", attr_s(&gate_sk(owner, repo, msg.pr_number)))
        .update_expression("SET status_comment_id = :id, status_hash = :h, status_body = :b")
        .expression_attribute_values(":id", attr_n(id))
        .expression_attribute_values(":h", attr_s(&hash))
        .expression_attribute_values(":b", attr_s(body))
        .send()
        .await
    {
        warn!(pr = msg.pr_number, error = %e, "await-merge: could not record the status comment");
    }
}

// ─── Bot key ────────────────────────────────────────────────────────────────

/// CoderHelm's own latest verdict for this head, from the persisted review
/// records (uniform across people's PRs, where the bot posts a real review,
/// and its own PRs, where GitHub forbids self-approval so the verdict lives
/// only in the record). None = no verdict for this head yet. A failed read
/// is an error (the gate retries; it never merges on it).
async fn bot_verdict_at_head(
    state: &WorkerState,
    msg: &AwaitMergeMessage,
) -> Result<Option<common::merge_gate::BotVerdict>, BoxError> {
    common::merge_gate::bot_review_at_head(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
        &msg.repo_owner,
        &msg.repo_name,
        msg.pr_number,
        &msg.head_sha,
    )
    .await
}

// ─── Gate ───────────────────────────────────────────────────────────────────

enum Next {
    /// Evaluate again after a delay.
    Poll,
    /// Waiting on people: read again on the slow timer, while the watch lasts.
    Recheck,
    /// Nothing to poll for; an event re-arms the gate if needed.
    Stop,
    /// Waiting on something no CI event on the head announces (the merge
    /// queue, the base merge's settle window): poll while the window lasts,
    /// then read again on the slow timer.
    Watch,
}

/// What a tick does with the gate record it read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Tick {
    /// A person stopped the gate: only say so on the PR.
    Stopped,
    /// A newer arming (or a stop) owns the gate: this tick ends.
    Superseded,
    /// A fresh arming: start a new chain and evaluate.
    Start,
    /// The current chain's next tick: evaluate.
    Continue,
}

/// Pure: a tick's course from the record. A stop wins over everything, and
/// an arming for any head (the review of a new commit, a re-run) never
/// clears it: only a person does (`common::merge_gate::rearm`).
pub(crate) fn tick(msg_chain: &str, record_chain: &str, stopped: bool) -> Tick {
    if stopped {
        Tick::Stopped
    } else if msg_chain.is_empty() {
        Tick::Start
    } else if record_chain != msg_chain {
        Tick::Superseded
    } else {
        Tick::Continue
    }
}

/// The dashboard page that stops or re-arms this PR's gate.
fn control_url(state: &WorkerState, msg: &AwaitMergeMessage, control: Control) -> String {
    common::merge_gate::control_url(
        crate::passes::skills::app_url(&state.config.stage),
        &msg.repo_owner,
        &msg.repo_name,
        msg.pr_number,
        control,
    )
}

pub async fn run(state: &WorkerState, mut msg: AwaitMergeMessage) -> Result<(), BoxError> {
    let now = chrono::Utc::now().timestamp();
    let github = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    )?;
    let mut record = match load_record(state, &msg).await {
        Ok(r) => r,
        Err(e) => {
            warn!(pr = msg.pr_number, error = %e, "await-merge: could not read gate record — retrying");
            retry_after_error(state, &msg, None, &e.to_string()).await;
            return Ok(());
        }
    };
    match tick(&msg.chain_id, &record.chain_id, record.stopped.is_some()) {
        Tick::Stopped => {
            show_stopped(state, &github, &msg, &mut record).await;
            return Ok(());
        }
        Tick::Superseded => {
            info!(
                pr = msg.pr_number,
                "await-merge: superseded by a newer arming or a stop — stopping"
            );
            return Ok(());
        }
        Tick::Continue => {}
        Tick::Start => {
            // A wake (CI finished, the sweep, a repeat review delivery) only
            // ever re-evaluates the PR's current head, and leaves a chain
            // that is polling that head to its own next poll.
            if !msg.wake.is_empty() {
                match wake_holds(&github, &msg, &record, now).await {
                    Ok(true) => {}
                    Ok(false) => return Ok(()),
                    Err(e) => {
                        warn!(pr = msg.pr_number, error = %e, "await-merge: could not read the PR for a wake — retrying");
                        retry_after_error(state, &msg, None, &e.to_string()).await;
                        return Ok(());
                    }
                }
            }
            msg.chain_id = ulid::Ulid::new().to_string();
            msg.attempts = 0;
            if let Err(e) = start_chain(state, &msg, now).await {
                // Without a chain the gate can't guard against a second loop;
                // retry the arming instead of dropping it.
                warn!(pr = msg.pr_number, error = %e, "await-merge: could not start chain — retrying");
                msg.chain_id.clear();
                retry_after_error(state, &msg, None, &e.to_string()).await;
                return Ok(());
            }
            record = match load_record(state, &msg).await {
                Ok(r) => r,
                Err(e) => {
                    warn!(pr = msg.pr_number, error = %e, "await-merge: could not read gate record — retrying");
                    retry_after_error(state, &msg, None, &e.to_string()).await;
                    return Ok(());
                }
            };
            // A stop (or another arming) that landed between the two reads.
            if record.stopped.is_some() {
                show_stopped(state, &github, &msg, &mut record).await;
                return Ok(());
            }
            if record.chain_id != msg.chain_id {
                return Ok(());
            }
        }
    }
    if record.armed_at == 0 {
        record.armed_at = now;
    }

    let mut found = evaluate(state, &github, &msg, &mut record, now).await;
    // GitHub merges what is queued whatever the gate says now. Something that
    // couldn't be read once is looked at a second time first.
    if !record.stays_queued && (found.is_ok() || msg.error_retries > 0) {
        match leaves_queue(state, &github, &msg, &mut record).await {
            Ok(true) => say_left_queue(state, &github, &msg, &mut record).await,
            Ok(false) => {}
            Err(e) => {
                warn!(pr = msg.pr_number, error = %e, "await-merge: could not take it out of the merge queue — will retry");
                found = found.and(Err(e));
            }
        }
    }
    match found {
        Ok(Next::Stop) => {}
        Ok(Next::Recheck) => {
            msg.error_retries = 0;
            recheck_people(state, &msg, &mut record, now).await;
        }
        Ok(Next::Poll) => {
            msg.error_retries = 0;
            if !poll_again(state, &msg, now, record.armed_at).await {
                pause(state, &github, &msg, &mut record, None).await;
            }
        }
        Ok(Next::Watch) => {
            msg.error_retries = 0;
            if !poll_again(state, &msg, now, record.armed_at).await {
                recheck_people(state, &msg, &mut record, now).await;
            }
        }
        Err(e) => {
            warn!(pr = msg.pr_number, attempt = msg.error_retries, error = %e, "await-merge: evaluation failed — will retry");
            retry_after_error(state, &msg, Some((&github, &mut record)), &e.to_string()).await;
        }
    }
    Ok(())
}

/// Does a wake start a chain? Not while a chain polls the same head
/// (`common::merge_gate::wake_starts`), and only on an open PR whose head is
/// still the woken one: a wake for a head the PR has moved past never takes
/// the gate from the arming of the newer head.
async fn wake_holds(
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    record: &GateRecord,
    now: i64,
) -> Result<bool, BoxError> {
    if !common::merge_gate::wake_starts(
        &record.state,
        &record.head_sha,
        &msg.head_sha,
        now - record.last_touched,
    ) {
        info!(
            pr = msg.pr_number,
            wake = %msg.wake,
            "await-merge: a chain is polling this head — it reads the new CI itself"
        );
        return Ok(false);
    }
    let pr = github
        .get_pull_request(&msg.repo_owner, &msg.repo_name, msg.pr_number)
        .await?;
    let holds = wake_on_current_head(&pr, &msg.head_sha);
    if !holds {
        info!(
            pr = msg.pr_number,
            wake = %msg.wake,
            head = %msg.head_sha,
            "await-merge: woken for a head that is no longer the open PR's — left alone"
        );
    }
    Ok(holds)
}

/// Pure: is the PR open with `head` as its head?
pub(crate) fn wake_on_current_head(pr: &serde_json::Value, head: &str) -> bool {
    pr["state"].as_str() == Some("open") && pr["head"]["sha"].as_str() == Some(head)
}

/// Say on the PR that a person stopped the gate, and keep its state
/// `stopped` (only while the stop stands and the PR isn't merged). What is in
/// the merge queue leaves it; when that fails, it is tried again.
async fn show_stopped(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    record: &mut GateRecord,
) {
    let Some(stop) = record.stopped.clone() else {
        return;
    };
    info!(pr = msg.pr_number, via = %stop.via, "await-merge: stopped by a person — not merging");
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&msg.team_id))
        .key("sk", attr_s(&record_key(msg)))
        .update_expression("SET #st = :st")
        // A re-arm in between wins, and a merged PR stays merged.
        .condition_expression("attribute_exists(stopped_by) AND #st <> :merged")
        .expression_attribute_names("#st", "state")
        .expression_attribute_values(":st", attr_s(STATE_STOPPED))
        .expression_attribute_values(":merged", attr_s(STATE_MERGED))
        .send()
        .await;
    if let Err(e) = res {
        let rearmed = e
            .as_service_error()
            .map(|se| se.is_conditional_check_failed_exception())
            .unwrap_or(false);
        if rearmed {
            return;
        }
        warn!(pr = msg.pr_number, error = %e, "await-merge: could not record the stop");
    }
    let left = leaves_queue(state, github, msg, record).await;
    let who = common::merge_gate::public_name(&stop.by, stop.is_login);
    let last = match left {
        Ok(true) => left_queue(&record.status_body, &msg.base_branch),
        _ => record.status_body.clone(),
    };
    let body = render_stopped(
        &last,
        &msg.head_sha,
        &msg.base_branch,
        &who,
        &control_url(state, msg, Control::Rearm),
    );
    // Not bound to a chain: the stop owns the comment now.
    let mut unbound = msg.clone();
    unbound.chain_id.clear();
    publish_status(state, github, &unbound, record, &body).await;
    if let Err(e) = left {
        warn!(pr = msg.pr_number, error = %e, "await-merge: stopped, but still in the merge queue — retrying");
        retry_after_error(state, msg, None, &e.to_string()).await;
    }
}

/// Right before merging: is this tick's chain still the current one, and
/// not stopped? A stop moves the record to a new chain, so this catches one
/// that landed while the gate was reading CI.
async fn still_armed(state: &WorkerState, msg: &AwaitMergeMessage) -> Result<bool, BoxError> {
    Ok(is_armed(msg, &load_record(state, msg).await?))
}

fn is_armed(msg: &AwaitMergeMessage, now: &GateRecord) -> bool {
    tick(&msg.chain_id, &now.chain_id, now.stopped.is_some()) == Tick::Continue
}

/// Requeue after an error on the shared requeue schedule. Errors never end
/// the gate and never count as green; after `MAX_ERROR_RETRIES` in a row it
/// pauses (an event re-arms it) and says why on the PR.
async fn retry_after_error(
    state: &WorkerState,
    msg: &AwaitMergeMessage,
    pause_with: Option<(&GitHubClient, &mut GateRecord)>,
    error: &str,
) {
    if let Some(delay) = error_retry_delay(msg.error_retries) {
        let mut next = msg.clone();
        next.error_retries += 1;
        if send(state, &next, next.attempts, delay).await {
            return;
        }
    }
    match pause_with {
        Some((github, record)) => pause(state, github, msg, record, Some(error)).await,
        None => warn!(
            pr = msg.pr_number,
            error, "await-merge: could not requeue — the next PR event re-arms the gate"
        ),
    }
}

/// Queue the next CI poll unless the window or poll budget is spent. Returns
/// false when the gate should pause instead.
async fn poll_again(state: &WorkerState, msg: &AwaitMergeMessage, now: i64, armed_at: i64) -> bool {
    if msg.attempts >= MAX_POLLS || (armed_at > 0 && now - armed_at >= WATCH_WINDOW_SECS) {
        return false;
    }
    send(state, msg, msg.attempts + 1, POLL_DELAY_SECS).await
}

/// Stop polling and say so on the PR. A completed check suite, a review event
/// or a new commit re-arms the gate.
async fn pause(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    record: &mut GateRecord,
    last_error: Option<&str>,
) {
    info!(
        pr = msg.pr_number,
        attempts = msg.attempts,
        "await-merge: pausing — waiting for the next CI or review event"
    );
    set_state(
        state,
        msg,
        STATE_PAUSED,
        last_error.unwrap_or("poll window elapsed"),
    )
    .await;
    let mut note = "Paused. This picks up again on its own when CI finishes on this commit, \
                    or on a new review or commit."
        .to_string();
    if let Some(err) = last_error {
        note.push_str(&format!(
            "\n\nLast check failed with: `{}`",
            common::truncate_str(err, 300).replace('`', "'")
        ));
    }
    let body = with_note(
        &record.status_body,
        &msg.head_sha,
        &msg.base_branch,
        &note,
        Some(&control_url(state, msg, Control::Stop)),
    );
    publish_status(state, github, msg, record, &body).await;
}

async fn evaluate(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    record: &mut GateRecord,
    now: i64,
) -> Result<Next, BoxError> {
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let cfg = OnApproveConfig::try_load(state, &msg.team_id, owner, repo).await?;
    if !cfg.auto_merge {
        info!(
            pr = msg.pr_number,
            "auto_merge disabled — dropping await-merge"
        );
        return Ok(Next::Stop);
    }

    let pr = github.get_pull_request(owner, repo, msg.pr_number).await?;
    let present_labels: Vec<String> = pr["labels"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|l| l["name"].as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    // People's PRs opted into review (the label, or a repo that reviews
    // every pull request) get the status comment; CoderHelm's own PRs always do.
    let watched = msg.self_authored
        || cfg.review_every_pr
        || present_labels
            .iter()
            .any(|n| n.eq_ignore_ascii_case(&cfg.review_label));

    if pr["state"].as_str() != Some("open") {
        info!(pr = msg.pr_number, "PR not open — stop await-merge");
        record.stays_queued = true;
        // Another tick of this gate merged it (two wakes at once), or the
        // merge queue CoderHelm added this head to: the record says merged,
        // never "by hand".
        let queued = queued_here(record, &msg.head_sha);
        let by_coderhelm = pr["merged"].as_bool() == Some(true)
            && (queued
                || pr["merged_by"]["login"]
                    .as_str()
                    .is_some_and(|l| l.to_ascii_lowercase().contains("coderhelm")));
        // The queue merged it: what follows a merge happens once, here.
        if by_coderhelm && queued && claim_queue_merged(state, msg).await {
            return after_merge(state, github, msg, record, &cfg, Vec::new(), None).await;
        }
        if record.status_comment_id.is_some() || !record.status_body.is_empty() {
            let note = if by_coderhelm {
                "Merged. Nothing left to do."
            } else if pr["merged"].as_bool() == Some(true) {
                "Merged by hand. Nothing left to do."
            } else {
                "PR closed. Nothing left to do."
            };
            let body = render_status(&msg.head_sha, &msg.base_branch, &[], Some(note), None);
            publish_status(state, github, msg, record, &body).await;
        }
        // After the status edit (which is bound to this chain): the record
        // says merged for any merge (by hand, the queue or this gate) and
        // closed otherwise, and every chain on it stops.
        let (merged, merged_by) = common::merge_gate::closed_outcome(&pr)
            .unwrap_or((pr["merged"].as_bool() == Some(true), String::new()));
        if let Err(e) = common::merge_gate::finish_closed(
            &state.dynamo,
            &state.config.settings_table_name,
            &msg.team_id,
            &msg.repo_owner,
            &msg.repo_name,
            msg.pr_number,
            merged,
            &merged_by,
        )
        .await
        {
            warn!(pr = msg.pr_number, error = %e, "await-merge: could not record the PR as closed");
        }
        return Ok(Next::Stop);
    }

    // Bound to the reviewed head: a new commit invalidates the review.
    let cur_head = pr["head"]["sha"].as_str().unwrap_or("");
    if cur_head != msg.head_sha {
        info!(
            pr = msg.pr_number,
            armed = %msg.head_sha,
            current = cur_head,
            "head moved — stop await-merge (the review of the new commit re-arms)"
        );
        // GitHub took the earlier commit out itself.
        record.stays_queued = true;
        set_state(state, msg, STATE_HEAD_MOVED, cur_head).await;
        if watched && !record.status_body.is_empty() {
            let note = format!(
                "New commit {}. Waiting for CoderHelm to review it before merging.",
                short(cur_head)
            );
            let body = render_status(
                &msg.head_sha,
                &msg.base_branch,
                &[],
                Some(&note),
                Some(&control_url(state, msg, Control::Stop)),
            );
            publish_status(state, github, msg, record, &body).await;
        }
        return Ok(Next::Stop);
    }

    // A base that is a merged pull request's branch reaches nothing: the
    // gate never merges there. It moves the pull request to the branch that
    // one merged into, brings it in, and waits for the review there
    // (`dead_base::gate`).
    let stack = super::dead_base::GhRepo {
        state,
        github,
        team_id: &msg.team_id,
        installation_id: msg.installation_id,
        owner,
        repo,
        cfg: &cfg,
        keep: String::new(),
    };
    match super::dead_base::gate(&stack, &pr).await? {
        super::dead_base::Gate::Live => {}
        super::dead_base::Gate::Moved { under, moved } => {
            let line = super::dead_base::moved_line(&moved.from, under, &moved.to);
            info!(pr = msg.pr_number, from = %moved.from, to = %moved.to, under, "await-merge: the base already merged — moved, not merged");
            set_state(state, msg, STATE_HEAD_MOVED, &line).await;
            let body = render_status(
                &msg.head_sha,
                &moved.to,
                &[(Mark::Waiting, line)],
                None,
                Some(&control_url(state, msg, Control::Stop)),
            );
            publish_status(state, github, msg, record, &body).await;
            return Ok(Next::Stop);
        }
        // A person's merged branch with the setting off: never merged
        // into, and left for a person to move; read again on the slow timer.
        super::dead_base::Gate::Held { under, to } => {
            let from = pr["base"]["ref"].as_str().unwrap_or("");
            let line = super::dead_base::held_line(from, under, &to);
            info!(pr = msg.pr_number, %from, %to, under, "await-merge: the base already merged — held for a person to move");
            set_state(state, msg, STATE_WAITING_APPROVAL, &line).await;
            let body = render_status(
                &msg.head_sha,
                from,
                &[(Mark::Waiting, line)],
                None,
                Some(&control_url(state, msg, Control::Stop)),
            );
            publish_status(state, github, msg, record, &body).await;
            return Ok(Next::Recheck);
        }
    }

    let bot = bot_verdict_at_head(state, msg).await?;
    let (bot_verdict, bot_holding) = match bot {
        Some(b) => (Some(b.verdict), b.holding),
        None => (None, Vec::new()),
    };
    // Behind or conflicting with the base: bring the base in now, as soon
    // as the gate is armed (before a person's approval lands, where the
    // branch's rules dismiss approvals on push), not at merge time. A review
    // that holds changes is left to its author, who pushes anyway.
    if let Some(need) = needs_base(&pr) {
        // With a merge queue the queue tests the merged result itself: a
        // branch only behind its base is never brought current.
        if bot_verdict.as_deref().is_none_or(|v| v == "APPROVE")
            && !(need == BaseNeed::Behind && queue_on(github, msg).await?)
        {
            return keep_current(state, github, msg, record, &pr, need, Vec::new()).await;
        }
    }
    let approvals = fetch_approvals(github, owner, repo, msg.pr_number, &msg.head_sha).await?;
    // CoderHelm's own commits on a person's pull request are code no person
    // wrote, just like its own pull request (`review_actions::lacks_person`).
    let by_app = msg.self_authored
        || super::review_actions::by_app(&pr["user"])
        || super::review_actions::has_own_commit(github, owner, repo, msg.pr_number).await?;
    // GitHub's own required-review rule decides whether an approval of an
    // earlier commit still counts; unreadable, the gate's own rule does.
    let (review_decision, decision_read) = match github
        .pr_review_decision(owner, repo, msg.pr_number)
        .await
    {
        Ok(d) => (d, true),
        Err(e) => {
            warn!(pr = msg.pr_number, error = %e, "await-merge: could not read GitHub's review decision");
            (None, false)
        }
    };
    let earlier_approval_holds = approvals.approved_at_head.is_empty()
        && (by_app || review_decision.is_none())
        && !super::review_actions::whose_approval_holds(
            github,
            owner,
            repo,
            &msg.base_branch,
            &msg.head_sha,
            &approvals,
        )
        .await
        .is_empty();
    let requested: Vec<String> = pr["requested_reviewers"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|r| r["login"].as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let mut view = GateView {
        draft: pr["draft"].as_bool().unwrap_or(false),
        by_app,
        require_human: needs_person(
            cfg.require_human_approval,
            by_app,
            review_decision.as_deref(),
            decision_read,
        ),
        bot_verdict,
        bot_holding,
        approvals,
        want_labels: common::deploy_label::configured(&cfg.deploy_label),
        present_labels,
        labels_added_at: (record.labels_added_head == msg.head_sha)
            .then_some(record.labels_added_at)
            .flatten(),
        taken_off: vec![],
        preview_ran: vec![],
        ci: None,
        now,
        head: msg.head_sha.clone(),
        base: msg.base_branch.clone(),
        review_decision,
        earlier_approval_holds,
        rules: ReviewRules::default(),
        requested,
        base_merge_at_head: !record.base_merge_head.is_empty()
            && record.base_merge_head == msg.head_sha,
        blocked: None,
    };
    let adds = view.labels_added_at.is_none()
        && view.want_labels.iter().any(|l| {
            !view
                .present_labels
                .iter()
                .any(|p| p.eq_ignore_ascii_case(l))
        });
    if adds {
        // A label the head's preview already ran on this commit isn't added
        // again: one commit, one deploy.
        if let Some(run_id) =
            super::review_pr::lookup_run_by_pr(state, &msg.team_id, owner, repo, msg.pr_number)
                .await
        {
            if let Some(st) = crate::passes::preview::load(state, &msg.team_id, &run_id).await {
                view.preview_ran = view
                    .want_labels
                    .iter()
                    .filter(|l| common::deploy_label::ran_on(&st, &msg.head_sha, l))
                    .cloned()
                    .collect();
            }
        }
        // A failed read leaves the labels off (CoderHelm can't tell who took
        // them off) and never fails the gate.
        let events = match github.list_issue_events(owner, repo, msg.pr_number).await {
            Ok(e) => Some(e),
            Err(e) => {
                warn!(pr = msg.pr_number, error = %e, "await-merge: could not read who took the deploy labels off");
                None
            }
        };
        let bots = crate::passes::deploy_label::workflow_logins(github).await;
        let bots: Vec<&str> = bots.iter().map(String::as_str).collect();
        view.taken_off = taken_off(events.as_ref(), &view.want_labels, &bots);
    }
    let mut decision = decide_gate(&view);
    // Waiting on a person: read the branch's review rules, so the wait names
    // the required count.
    if decision.action == Action::WaitForPeople && view.require_human && !person_key(&view) {
        view.rules = read_review_rules(github, owner, repo, &msg.base_branch).await;
        decision = decide_gate(&view);
    }
    let mut quarantined: Option<Vec<String>> = None;
    if decision.action == Action::ReadCi {
        let summary = ci_summary(github, owner, repo, &msg.head_sha).await?;
        let summary = match summary.ci() {
            Ci::Failing(names) => {
                let gate = crate::passes::quarantine::gate(
                    state,
                    github,
                    &msg.team_id,
                    owner,
                    repo,
                    &msg.head_sha,
                )
                .await;
                if let crate::passes::quarantine::Gate::OnlyQuarantined(tests) = &gate {
                    quarantined = Some(tests.clone());
                }
                match with_quarantine(Ci::Failing(names), &gate) {
                    Ci::Green => CheckSummary {
                        failing: vec![],
                        ..summary
                    },
                    Ci::Pending(p) => CheckSummary {
                        pending: p,
                        ..summary
                    },
                    Ci::Failing(_) => summary,
                }
            }
            _ => summary,
        };
        let on = (owner, repo, msg.pr_number);
        let summary = with_ui_proof(state, github, &msg.team_id, on, summary).await?;
        view.ci = Some(summary);
        decision = decide_gate(&view);
    }
    // Green checks and still not mergeable while GitHub reports the merge
    // blocked: read the branch's rules and say why.
    if decision.action == Action::WaitForPeople
        && view.ci.is_some()
        && pr["mergeable_state"].as_str() == Some("blocked")
    {
        view.blocked = Some(blocked_reason(github, msg, &view).await);
        decision = decide_gate(&view);
    }

    // A follow-up working on (or waiting for) the person's machine: the
    // status says so, and nothing merges before its round lands. Asked first:
    // whose work it is takes reading every run of the team.
    let follow_up = || {
        let (team, number) = (&msg.team_id, msg.pr_number);
        super::local_run::fix_route::merge_status_line(state, team, owner, repo, number)
    };
    let mut on_a_machine = follow_up().await?;
    // Work written on a person's machine is the person's: it merges only
    // with someone else's approval, their write access and no gate flag
    // (`local_run::merge_rule`).
    let mut writers = Vec::new();
    let ci_passed = quarantined.is_some() || view.ci.as_ref().is_some_and(|c| c.passed > 0);
    if decision.action == Action::Merge && on_a_machine.is_none() {
        let (said, why) = a_machines_work(state, github, msg, ci_passed).await?;
        writers = said.writers;
        if let Some(line) = said.waits {
            decision.action = Action::WaitForPeople;
            decision.state = STATE_WAITING_APPROVAL;
            let lines = why.into_iter().chain([line]);
            decision.lines.extend(lines.map(|l| (Mark::Waiting, l)));
        }
        // One may have begun while the runs were read.
        on_a_machine = follow_up().await?;
    }
    let mut people = false;
    if let Some(line) = on_a_machine {
        if decision.action == Action::Merge {
            decision.action = Action::WaitForPeople;
        }
        people = true;
        decision.lines.push((Mark::Waiting, line));
    }
    people |= decision.action == Action::WaitForPeople;
    // Its checks run again or failed after it was queued. That alone is the
    // queue's to judge; a missing approval is not.
    if !people && decision.action != Action::Merge && queued_here(record, &msg.head_sha) {
        // `true`: it stays queued also while none of its checks has passed.
        let (said, why) = a_machines_work(state, github, msg, true).await?;
        if let Some(line) = said.waits {
            people = true;
            let lines = why.into_iter().chain([line]);
            decision.lines.extend(lines.map(|l| (Mark::Waiting, l)));
        }
    }
    // GitHub would merge what is queued all the same.
    let left = people && leaves_queue(state, github, msg, record).await?;
    // `merge` has more to ask first.
    record.stays_queued = !people && decision.action != Action::Merge;
    // What the gate waits on, for the run page: the first item not done.
    let detail = decision
        .lines
        .iter()
        .find(|(m, _)| *m != Mark::Done)
        .or(decision.lines.last())
        .map(|(_, l)| l.clone())
        .unwrap_or_default();
    if left {
        let line = left_queue_line(&msg.base_branch);
        decision.lines.insert(0, (Mark::Waiting, line));
    }
    let status = render_status(
        &msg.head_sha,
        &msg.base_branch,
        &decision.lines,
        decision.note.as_deref(),
        Some(&control_url(state, msg, Control::Stop)),
    );
    match decision.action {
        Action::WaitForPeople => {
            info!(
                pr = msg.pr_number,
                "await-merge: waiting on approvals — stopping until the next review event"
            );
            set_state(state, msg, decision.state, &detail).await;
            // A person's approval that no longer counts is never waited on
            // silently: the PR's one status comment says so. Waiting on
            // people's reviews is a PR's normal state, so it never goes to a
            // team channel (`incidents::nt_alerts_channel_alerts_only`).
            let person_gap = view.require_human
                && !person_key(&view)
                && (!view.approvals.approved_by.is_empty()
                    || !view.approvals.cant_write.is_empty()
                    || !view.approvals.dismissed.is_empty());
            if watched || person_gap || view.blocked.is_some() {
                publish_status(state, github, msg, record, &status).await;
            }
            Ok(Next::Recheck)
        }
        Action::ReadCi => Err("the gate asked for CI after reading it".into()),
        Action::AddLabels(missing) => {
            github
                .add_labels(owner, repo, msg.pr_number, &missing)
                .await?;
            record_labels_added(state, msg, now).await?;
            record.labels_added_head = msg.head_sha.clone();
            record.labels_added_at = Some(now);
            info!(pr = msg.pr_number, labels = ?missing, "await-merge: added deploy label(s)");
            set_state(state, msg, decision.state, "deploy labels added").await;
            publish_status(state, github, msg, record, &status).await;
            Ok(Next::Poll)
        }
        Action::PollCi => {
            set_state(state, msg, decision.state, &detail).await;
            publish_status(state, github, msg, record, &status).await;
            Ok(Next::Poll)
        }
        Action::BlockedOnCi => {
            info!(pr = msg.pr_number, detail = %detail, "await-merge: CI failing — waiting for a re-run or a new commit");
            set_state(state, msg, decision.state, &detail).await;
            publish_status(state, github, msg, record, &status).await;
            Ok(Next::Stop)
        }
        Action::Merge => {
            let is = load_record(state, msg).await?;
            if !is_armed(msg, &is) {
                info!(
                    pr = msg.pr_number,
                    "await-merge: stopped or re-armed while reading CI — not merging"
                );
                // Stopped, it leaves the queue here. A newer arming decides
                // on the queue itself.
                record.stays_queued = is.stopped.is_none();
                return Ok(Next::Stop);
            }
            merge(
                state,
                github,
                msg,
                record,
                &cfg,
                decision.lines,
                quarantined,
                &writers,
            )
            .await
        }
    }
}

/// What the rule for work that a person's machine wrote some of says
/// (`local_run::merge_rule`), with the approvals as they are now. When it
/// waits, also why approvals that are there don't count.
async fn a_machines_work(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    ci_passed: bool,
) -> Result<(super::local_run::merge_rule::Said, Vec<String>), BoxError> {
    use super::local_run::merge_rule::check;
    use super::review_actions::{whose_approval_holds, why_not_counted};
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let (base, head) = (&msg.base_branch, &msg.head_sha);
    let approvals = fetch_approvals(github, owner, repo, msg.pr_number, head).await?;
    let by = whose_approval_holds(github, owner, repo, base, head, &approvals).await;
    let on = (owner, repo, msg.pr_number);
    let team = msg.team_id.as_str();
    let said = check(state, github, team, on, &by, ci_passed).await?;
    let mut why = Vec::new();
    if said.waits.is_some() {
        let at = (base.as_str(), head.as_str());
        why = why_not_counted(github, (owner, repo), at, &approvals, &said.writers).await;
    }
    Ok((said, why))
}

/// Whether CoderHelm put this head in the merge queue, or may have.
fn queued_here(record: &GateRecord, head: &str) -> bool {
    !head.is_empty() && (record.queue_head == head || record.queue_asked == head)
}

fn left_queue_line(base: &str) -> String {
    format!("Taken out of `{base}`'s merge queue until nothing here is open")
}

/// Pure: the last status body, no longer in the merge queue.
fn left_queue(last_body: &str, base: &str) -> String {
    let icon = common::merge_gate::ICON_WAITING;
    let there = format!("In `{base}`'s merge queue");
    let out = format!(
        "- {icon} Taken out of `{base}`'s merge queue: CoderHelm doesn't merge this pull request now"
    );
    let lines = last_body.lines().map(|l| match l.contains(&there) {
        true => out.as_str(),
        false => l,
    });
    lines.collect::<Vec<_>>().join("\n")
}

/// The status comment says it is in the merge queue: not any more.
async fn say_left_queue(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    record: &mut GateRecord,
) {
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let asked =
        super::review_fix::pr_constraints(state, &msg.team_id, owner, repo, msg.pr_number).await;
    if record.status_body.is_empty() || !asked.is_ok_and(|a| a.may_comment()) {
        return;
    }
    let body = left_queue(&record.status_body, &msg.base_branch);
    publish_status(state, github, msg, record, &body).await;
}

/// Takes the pull request out of the merge queue CoderHelm put it in: the gate
/// doesn't merge it as it is. Whether it was in there. It is added again once
/// nothing is open.
async fn leaves_queue(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    record: &mut GateRecord,
) -> Result<bool, BoxError> {
    if !queued_here(record, &msg.head_sha) {
        return Ok(false);
    }
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let pr = github.merge_queue_state(owner, repo, msg.pr_number).await?;
    let read = common::merge_standing::queue_read(&pr);
    if read.merged {
        return Ok(false);
    }
    if read.entry.is_some() {
        let id = pr["id"].as_str().filter(|s| !s.is_empty());
        let id = id.ok_or("the pull request has no node id")?;
        github.dequeue_pull_request(id).await?;
        info!(
            pr = msg.pr_number,
            "await-merge: taken out of the merge queue, the gate doesn't merge it now"
        );
    }
    forget_queue(state, msg, record).await?;
    Ok(read.entry.is_some())
}

/// CoderHelm has this head in no merge queue.
async fn forget_queue(
    state: &WorkerState,
    msg: &AwaitMergeMessage,
    record: &mut GateRecord,
) -> Result<(), BoxError> {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&msg.team_id))
        .key("sk", attr_s(&record_key(msg)))
        .update_expression("REMOVE queue_head, queue_asked")
        .send()
        .await?;
    record.queue_head.clear();
    record.queue_asked.clear();
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn merge(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    record: &mut GateRecord,
    cfg: &OnApproveConfig,
    mut lines: Vec<(Mark, String)>,
    quarantined: Option<Vec<String>>,
    writers: &[String],
) -> Result<Next, BoxError> {
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    // The person who asked for the work said not to merge it (read from the
    // ticket and the review thread, see `review_fix::constraints`): the gate
    // never merges it, whatever the team's on-approve setting.
    let asked =
        super::review_fix::pr_constraints(state, &msg.team_id, owner, repo, msg.pr_number).await?;
    if !asked.may_merge() {
        let reason = format!(
            "The requester asked not to merge this pull request (\"{}\")",
            asked.quotes.join("\", \"")
        );
        info!(pr = msg.pr_number, reason = %reason, "await-merge: not merging");
        lines.push((Mark::Blocked, reason.clone()));
        set_state(state, msg, STATE_DECLINED, &reason).await;
        if asked.may_comment() {
            let body = render_status(
                &msg.head_sha,
                &msg.base_branch,
                &lines,
                None,
                Some(&control_url(state, msg, Control::Stop)),
            );
            publish_status(state, github, msg, record, &body).await;
        }
        return Ok(Next::Stop);
    }
    // CoderHelm's own PR: its redirects and links are checked again right
    // before merging, the description's dated table updated, and a target
    // that fails now stops the merge.
    if msg.self_authored {
        if let Some(r) = super::link_checks::refresh_pr(
            state,
            github,
            &msg.team_id,
            owner,
            repo,
            msg.pr_number,
            "",
            true,
        )
        .await?
        .filter(|r| !r.blocking.is_empty())
        {
            let reason = format!(
                "Link and redirect checks fail now: {}",
                common::truncate_str(&r.blocking.join("; "), 300)
            );
            warn!(pr = msg.pr_number, reason = %reason, "await-merge: not merging");
            lines.push((Mark::Blocked, reason.clone()));
            set_state(state, msg, STATE_DECLINED, &reason).await;
            let body = render_status(
                &msg.head_sha,
                &msg.base_branch,
                &lines,
                None,
                Some(&control_url(state, msg, Control::Stop)),
            );
            publish_status(state, github, msg, record, &body).await;
            return Ok(Next::Stop);
        }
    }
    // Navigator: a deploy rule on this pull request's ticket holds the merge
    // (and the queue entry) until the ticket it goes after is deployed. The
    // gate reads again on the slow timer and on every deploy event's check.
    if let Some(held) = super::order_gate::merge_hold(state, msg, github).await? {
        info!(pr = msg.pr_number, held = %held, "await-merge: held to deploy order");
        lines.push((Mark::Waiting, held.clone()));
        set_state(
            state,
            msg,
            common::merge_gate::STATE_HELD_DEPLOY_ORDER,
            &held,
        )
        .await;
        let body = render_status(
            &msg.head_sha,
            &msg.base_branch,
            &lines,
            None,
            Some(&control_url(state, msg, Control::Stop)),
        );
        publish_status(state, github, msg, record, &body).await;
        return Ok(Next::Recheck);
    }
    record.stays_queued = true;
    // A base branch with a merge queue: the queue tests the pull request
    // merged with the base and every entry ahead of it, and merges it once
    // those checks pass. CoderHelm adds it to the queue and reads the
    // queue's answer as the proof; it never merges the base into the branch
    // for it, and never calls the merge endpoint.
    if queue_on(github, msg).await? {
        return through_queue(state, github, msg, record, lines, writers).await;
    }
    // One merge attempt per head at a time: two wakes that arrive at once
    // both reach here, and only one asks GitHub to merge. The other reads
    // the PR again on its next poll (merged, or the reason it isn't).
    let merge_claim = common::merge_gate::merge_claim_sk(owner, repo, msg.pr_number, &msg.head_sha);
    if !common::claim::claim(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
        &merge_claim,
        common::merge_gate::MERGE_CLAIM_SECS,
    )
    .await
    .won_or_failed_open()
    {
        info!(
            pr = msg.pr_number,
            "await-merge: another tick is merging this head — reading again on the next poll"
        );
        return Ok(Next::Poll);
    }
    // A base that moved past the head is read once per base tip
    // (`base_change::judge_base`). When none of its new files reach what the
    // head builds, the head merges as it is: at this exact head (the merge
    // call sends it) and only while the base is still at that tip.
    // Otherwise the base is brought in and CI runs on the merged result.
    let mut judged: Option<String> = None;
    let mut reach: Vec<String> = Vec::new();
    let outcome = loop {
        let outcome = github
            .merge_pull_request(
                owner,
                repo,
                msg.pr_number,
                &msg.head_sha,
                &cfg.merge_method,
                judged.as_deref(),
                writers,
            )
            .await;
        if let (Ok(MergeOutcome::BaseMoved(base)), None) = (&outcome, &judged) {
            match base_reach(state, github, msg, record, base).await {
                Ok((tip, r)) if r.is_empty() && !tip.is_empty() => {
                    info!(pr = msg.pr_number, base = %base, tip = %tip, "await-merge: the base moved, but nothing it changed reaches this head's build — merging the head as it is");
                    lines.push(base_clear_line(base, &tip));
                    judged = Some(tip);
                    continue;
                }
                Ok((_, r)) => reach = r,
                Err(e) => {
                    warn!(pr = msg.pr_number, error = %e, "await-merge: could not read what moved on the base — bringing it in");
                    reach = vec![format!("what changed on `{base}` couldn't be read")];
                }
            }
        }
        break outcome;
    };
    if !matches!(outcome, Ok(MergeOutcome::Merged)) {
        // Not merged: the next attempt need not wait out the claim.
        common::claim::release(
            &state.dynamo,
            &state.config.settings_table_name,
            &msg.team_id,
            &merge_claim,
        )
        .await;
    }
    match outcome? {
        MergeOutcome::NeedsPerson => {
            waits_for_person(state, github, msg, record, lines, writers).await
        }
        MergeOutcome::Merged => {
            after_merge(state, github, msg, record, cfg, lines, quarantined).await
        }
        MergeOutcome::NotMergeable(reason) => {
            // A conflict, or a branch the rules want current, never clears by
            // waiting: CoderHelm brings the base in itself.
            if let Ok(pr) = github.get_pull_request(owner, repo, msg.pr_number).await {
                if let Some(need) = needs_base(&pr) {
                    return keep_current(state, github, msg, record, &pr, need, lines).await;
                }
            }
            // Branch protection, or a required check GitHub still counts as
            // missing. Keep polling: most of these clear on their own, and
            // the reason is on the PR for the ones that don't.
            warn!(pr = msg.pr_number, reason = %reason, "await-merge: GitHub declined the merge");
            lines.push((
                Mark::Waiting,
                format!(
                    "GitHub won't merge yet: {}",
                    common::truncate_str(&reason, 300)
                ),
            ));
            if let Some(line) =
                declined_blocked_line(state, github, msg, &record.base_merge_head).await
            {
                lines.push(line);
            }
            set_state(state, msg, STATE_DECLINED, &reason).await;
            let body = render_status(
                &msg.head_sha,
                &msg.base_branch,
                &lines,
                None,
                Some(&control_url(state, msg, Control::Stop)),
            );
            publish_status(state, github, msg, record, &body).await;
            Ok(Next::Poll)
        }
        MergeOutcome::HeadMoved(reason) => {
            info!(pr = msg.pr_number, reason = %reason, "await-merge: head moved at merge time — stopping");
            set_state(state, msg, STATE_HEAD_MOVED, &reason).await;
            Ok(Next::Stop)
        }
        MergeOutcome::BaseMoved(base) if judged.is_some() => {
            // The base moved again after it was read: nothing merged, and
            // the next read judges its new tip.
            info!(pr = msg.pr_number, base = %base, "await-merge: the base moved again while merging — reading it again");
            lines.pop();
            let line = (
                Mark::Waiting,
                format!(
                    "`{base}` moved again while CoderHelm merged; it reads what changed once more"
                ),
            );
            set_state(state, msg, STATE_WAITING_CI, &line.1).await;
            lines.push(line);
            let body = render_status(
                &msg.head_sha,
                &msg.base_branch,
                &lines,
                None,
                Some(&control_url(state, msg, Control::Stop)),
            );
            publish_status(state, github, msg, record, &body).await;
            Ok(Next::Poll)
        }
        MergeOutcome::BaseMoved(base) => {
            // The base moved since this head's checks ran, whether or not
            // the branch's rules ask for it to be current, and what moved
            // reaches what the head builds: CoderHelm brings the base in,
            // and the gate goes on on that commit, where CI runs on the
            // merged result and is read again before merging. At most once
            // a settle window, so the checks finish before they restart.
            lines.push(base_reach_line(&base, &reach));
            let now = chrono::Utc::now().timestamp();
            if let Some(left) = super::base_change::settle_wait(record.base_merge_at, now) {
                info!(pr = msg.pr_number, base = %base, left, "await-merge: the base reaches this head's build, but it was merged in moments ago — settling first");
                let line = settle_line(&base, left);
                set_state(state, msg, STATE_WAITING_CI, &line.1).await;
                lines.push(line);
                let body = render_status(
                    &msg.head_sha,
                    &msg.base_branch,
                    &lines,
                    None,
                    Some(&control_url(state, msg, Control::Stop)),
                );
                publish_status(state, github, msg, record, &body).await;
                return Ok(Next::Watch);
            }
            info!(
                pr = msg.pr_number,
                base = %base,
                "await-merge: the base moved since the head's checks ran — bringing it in"
            );
            lines.push(base_moved_line(&base));
            let pr = github.get_pull_request(owner, repo, msg.pr_number).await?;
            keep_current(state, github, msg, record, &pr, BaseNeed::Behind, lines).await
        }
        MergeOutcome::Queued => Err("GitHub answered a merge as queued with no merge queue".into()),
    }
}

/// What follows a merge CoderHelm made (or the merge queue it sent the head
/// to): the record says merged, the post-merge actions run once, and the
/// status comment carries their report.
async fn after_merge(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    record: &mut GateRecord,
    cfg: &OnApproveConfig,
    mut lines: Vec<(Mark, String)>,
    quarantined: Option<Vec<String>>,
) -> Result<Next, BoxError> {
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    set_state(state, msg, STATE_MERGED, "").await;
    let mut merged_lines = post_merge_actions(
        state,
        github,
        cfg,
        &msg.team_id,
        msg.installation_id,
        owner,
        repo,
        msg.pr_number,
        &msg.head_sha,
        &msg.base_branch,
    )
    .await;
    if let Some(tests) = &quarantined {
        merged_lines.push(crate::passes::quarantine::passing_line(tests));
    }
    lines.push((Mark::Done, format!("Merged into `{}`", msg.base_branch)));
    let mut body = render_status(&msg.head_sha, &msg.base_branch, &lines, None, None);
    if !merged_lines.is_empty() {
        // The merge report lives in the same comment: one comment per PR.
        body = with_note(
            &body,
            &msg.head_sha,
            &msg.base_branch,
            &format!("**After merging**\n\n{}", merged_lines.join("\n")),
            None,
        );
    }
    publish_status(state, github, msg, record, &body).await;
    info!(pr = msg.pr_number, "Armed auto-merge: merged");
    Ok(Next::Stop)
}

/// Whether the base branch's rules put merges through GitHub's merge queue
/// (`common::merge_standing::merge_queue_on`). Rules that can't be read
/// leave the gate on its own merge, which still never merges a head whose
/// base moved in what it builds.
async fn queue_on(github: &GitHubClient, msg: &AwaitMergeMessage) -> Result<bool, BoxError> {
    match github
        .branch_rules(&msg.repo_owner, &msg.repo_name, &msg.base_branch)
        .await
    {
        Ok(rules) => Ok(common::merge_standing::merge_queue_on(Some(&rules))),
        Err(e) => {
            warn!(pr = msg.pr_number, error = %e, "await-merge: could not read the base branch's rules — merging without the queue");
            Ok(false)
        }
    }
}

/// The merge call found no person's approval (it was withdrawn, or the head
/// is not the one approved): the gate waits for one, like any other wait on
/// a person. The review event wakes it.
async fn waits_for_person(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    record: &mut GateRecord,
    mut lines: Vec<(Mark, String)>,
    writers: &[String],
) -> Result<Next, BoxError> {
    warn!(
        pr = msg.pr_number,
        "await-merge: no person approved this change, not merging"
    );
    record.stays_queued = false;
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let at = (msg.base_branch.as_str(), msg.head_sha.as_str());
    let mut why = vec![super::review_actions::NO_PERSON.to_string()];
    if let Ok(a) = fetch_approvals(github, owner, repo, msg.pr_number, at.1).await {
        let on = (owner, repo);
        why.extend(super::review_actions::why_not_counted(github, on, at, &a, writers).await);
    }
    set_state(state, msg, STATE_WAITING_APPROVAL, &why.join(". ")).await;
    lines.extend(why.into_iter().map(|l| (Mark::Waiting, l)));
    let body = render_status(
        &msg.head_sha,
        &msg.base_branch,
        &lines,
        None,
        Some(&control_url(state, msg, Control::Stop)),
    );
    publish_status(state, github, msg, record, &body).await;
    Ok(Next::Recheck)
}

/// The approved, green head on a base branch with a merge queue: added to
/// the queue once per head, then the queue's answer is the gate's. Merged is
/// merged; taken out of the queue is the reason the merge is blocked, said
/// on the pull request and the run page until a new commit, or a person
/// adding it again.
async fn through_queue(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    record: &mut GateRecord,
    mut lines: Vec<(Mark, String)>,
    writers: &[String],
) -> Result<Next, BoxError> {
    use common::merge_standing::{queue_read, queue_step, QueueStep};
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let base = msg.base_branch.as_str();
    let read = queue_read(&github.merge_queue_state(owner, repo, msg.pr_number).await?);
    let mut step = queue_step(&read, &msg.head_sha, &record.queue_head);
    if step == QueueStep::Enqueue {
        record_queue(state, msg, "queue_asked").await?;
        record.queue_asked = msg.head_sha.clone();
        let added = github
            .enqueue_pull_request(owner, repo, msg.pr_number, &msg.head_sha, writers)
            .await?;
        // Whoever queues it now is a person.
        if !matches!(added, MergeOutcome::Queued) {
            forget_queue(state, msg, record).await?;
        }
        match added {
            MergeOutcome::Queued => {
                record_queue(state, msg, "queue_head").await?;
                record.queue_head = msg.head_sha.clone();
                info!(pr = msg.pr_number, "await-merge: added to the merge queue");
                // Stopped while it was being added.
                if !still_armed(state, msg).await? {
                    record.stays_queued = false;
                    return Ok(Next::Stop);
                }
                step = QueueStep::InQueue {
                    state: "QUEUED".into(),
                    position: None,
                };
            }
            MergeOutcome::NeedsPerson => {
                return waits_for_person(state, github, msg, record, lines, writers).await
            }
            MergeOutcome::HeadMoved(reason) => {
                info!(pr = msg.pr_number, reason = %reason, "await-merge: head moved at enqueue time — stopping");
                set_state(state, msg, STATE_HEAD_MOVED, &reason).await;
                return Ok(Next::Stop);
            }
            MergeOutcome::NotMergeable(reason) => {
                warn!(pr = msg.pr_number, reason = %reason, "await-merge: GitHub declined to queue the merge");
                lines.push((
                    Mark::Waiting,
                    format!(
                        "GitHub won't add it to `{base}`'s merge queue yet: {}",
                        common::truncate_str(&reason, 300)
                    ),
                ));
                set_state(state, msg, STATE_DECLINED, &reason).await;
                let body = render_status(
                    &msg.head_sha,
                    base,
                    &lines,
                    None,
                    Some(&control_url(state, msg, Control::Stop)),
                );
                publish_status(state, github, msg, record, &body).await;
                return Ok(Next::Poll);
            }
            other => {
                return Err(format!("unexpected answer from the merge queue: {other:?}").into())
            }
        }
    }
    // It is in there, and that CoderHelm put it there wasn't written down.
    let in_queue = matches!(step, QueueStep::InQueue { .. });
    if in_queue && record.queue_asked == msg.head_sha && record.queue_head != msg.head_sha {
        record_queue(state, msg, "queue_head").await?;
        record.queue_head = msg.head_sha.clone();
    }
    let line = queue_line(base, &step);
    let (gate_state, next) = match &step {
        QueueStep::Merged => {
            let cfg = OnApproveConfig::try_load(state, &msg.team_id, owner, repo).await?;
            return after_merge(state, github, msg, record, &cfg, lines, None).await;
        }
        QueueStep::Dequeued { reason } => {
            info!(pr = msg.pr_number, reason = %reason, "await-merge: taken out of the merge queue — blocked until a new commit");
            (STATE_DECLINED, Next::Stop)
        }
        QueueStep::InQueue { .. } | QueueStep::Enqueue => (STATE_WAITING_CI, Next::Watch),
    };
    set_state(state, msg, gate_state, &line.1).await;
    lines.push(line);
    let body = render_status(
        &msg.head_sha,
        base,
        &lines,
        None,
        Some(&control_url(state, msg, Control::Stop)),
    );
    publish_status(state, github, msg, record, &body).await;
    Ok(next)
}

/// Pure: the status line for the pull request's place in the merge queue.
pub(crate) fn queue_line(base: &str, step: &common::merge_standing::QueueStep) -> (Mark, String) {
    use common::merge_standing::QueueStep;
    match step {
        QueueStep::InQueue { state, .. } if state == "UNMERGEABLE" => (
            Mark::Blocked,
            format!(
                "In `{base}`'s merge queue, but GitHub reports it can't merge there as it \
                 stands; GitHub takes it out, and this says why"
            ),
        ),
        QueueStep::InQueue { position, .. } => (
            Mark::Waiting,
            format!(
                "In `{base}`'s merge queue{}: GitHub tests it merged with `{base}` and the pull \
                 requests ahead of it, and merges it once those checks pass. CoderHelm doesn't \
                 merge `{base}` into this branch",
                position
                    .map(|p| format!(" (position {p})"))
                    .unwrap_or_default()
            ),
        ),
        QueueStep::Dequeued { reason } => (
            Mark::Blocked,
            format!(
                "Taken out of `{base}`'s merge queue: {}. Nothing was merged; a new commit, or \
                 adding it to the queue again on GitHub, moves it on",
                common::merge_standing::dequeue_words(reason)
            ),
        ),
        QueueStep::Merged => (
            Mark::Done,
            format!("Merged into `{base}` by its merge queue"),
        ),
        QueueStep::Enqueue => (
            Mark::Waiting,
            format!("Adding it to `{base}`'s merge queue"),
        ),
    }
}

/// How the base's new files reach the head's build, in words (empty: they
/// can't), and the base tip that was read. Read once per head and base tip.
async fn base_reach(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    record: &mut GateRecord,
    base: &str,
) -> Result<(String, Vec<String>), BoxError> {
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let (_, tip) = github
        .compare_status_and_tip(owner, repo, base, &msg.head_sha)
        .await?;
    if !tip.is_empty() && record.base_judged == format!("{}..{tip}", msg.head_sha) {
        let reach = record
            .base_judged_reach
            .lines()
            .filter(|l| !l.is_empty())
            .map(str::to_string)
            .collect();
        return Ok((tip, reach));
    }
    let judged = super::base_change::judge_base(github, owner, repo, base, &msg.head_sha).await?;
    let reach: Vec<String> = judged
        .reach
        .iter()
        .take(4)
        .map(super::base_change::Reach::words)
        .collect();
    let key = format!("{}..{}", msg.head_sha, judged.base_tip);
    record_base_judged(state, msg, &key, &reach.join("\n")).await;
    record.base_judged = key;
    record.base_judged_reach = reach.join("\n");
    Ok((judged.base_tip, reach))
}

/// Pure: the status line when the base moved but none of it reaches the
/// head's build.
pub(crate) fn base_clear_line(base: &str, tip: &str) -> (Mark, String) {
    (
        Mark::Done,
        format!(
            "`{base}` moved since this head's checks ran (to {}), but none of its new files \
             reach what this pull request builds (its files, the packages built with them, \
             lockfiles, the toolchain, CI config): merged as it is, without bringing `{base}` in",
            short(tip)
        ),
    )
}

/// Pure: the status line naming how the base's new files reach the build.
pub(crate) fn base_reach_line(base: &str, reach: &[String]) -> (Mark, String) {
    (
        Mark::Waiting,
        format!(
            "What moved on `{base}` reaches what this pull request builds: {}",
            reach.join("; ")
        ),
    )
}

/// Pure: the status line while a base merge waits out its settle window.
pub(crate) fn settle_line(base: &str, left_secs: i64) -> (Mark, String) {
    let window = super::base_change::BASE_MERGE_SETTLE_SECS / 60;
    let mins = ((left_secs + 59) / 60).max(1);
    (
        Mark::Waiting,
        format!(
            "CoderHelm merged `{base}` into this branch less than {window} minutes ago: it \
             merges `{base}` in again in about {mins} min, so the checks finish before they \
             restart, and merges once they pass on that commit"
        ),
    )
}

/// Pure: the status line when the base moved past the head that passed.
pub(crate) fn base_moved_line(base: &str) -> (Mark, String) {
    (
        Mark::Waiting,
        format!(
            "`{base}` has commits this branch doesn't, so its checks never ran on the merged \
             result: CoderHelm merges `{base}` into this branch and merges once the checks pass \
             on that commit"
        ),
    )
}

/// Why the base has to come in before the PR can merge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BaseNeed {
    /// The PR conflicts with its base.
    Conflict,
    /// The branch's rules want it current with its base, and it isn't.
    Behind,
}

/// Pure: whether GitHub reports the PR conflicting with, or behind, its
/// base (`mergeable_state`).
pub(crate) fn needs_base(pr: &serde_json::Value) -> Option<BaseNeed> {
    if common::merge_gate::is_conflict(pr) {
        Some(BaseNeed::Conflict)
    } else if pr["mergeable_state"].as_str() == Some("behind") {
        Some(BaseNeed::Behind)
    } else {
        None
    }
}

/// The line the status comment shows while CoderHelm's own PR's run
/// resolves a conflict in its conflict round.
fn conflict_line(base: &str, updating: bool) -> (Mark, String) {
    if updating {
        (
            Mark::Waiting,
            format!(
                "Merge conflict with `{base}`: CoderHelm merges `{base}` into this branch once; \
                 the review of that commit starts auto-merge again"
            ),
        )
    } else {
        (
            Mark::Blocked,
            format!(
                "Merge conflict with `{base}`: resolve it on this branch; the review of the new \
                 commit starts auto-merge again"
            ),
        )
    }
}

/// How bringing the base in went.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BaseMerge {
    /// Merged in; the PR's own change is (or isn't) the one before.
    Merged { sha: String, own_unchanged: bool },
    /// Conflicts CoderHelm couldn't resolve on its own; nothing pushed.
    Unresolved { files: Vec<String> },
    /// The branch is somewhere CoderHelm can't push (a fork).
    CannotPush,
    /// A person's pull request conflicts with its base under rules that
    /// don't let CoderHelm's approval cover changes CoderHelm pushed: only
    /// a clean merge was tried, nothing was pushed, and the author merges
    /// the base in (`common::own_push::BaseMerge::CleanOnly`).
    AuthorMerges {
        files: Vec<String>,
        author: String,
        rules: common::own_push::PushRules,
    },
    /// Others work from the branch, so CoderHelm doesn't update it: the
    /// whole sentence of why, and who does.
    Shared(String),
}

/// How the base may come into a pull request's branch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BaseHow {
    /// Merged in, a conflict resolved by CoderHelm.
    Resolve,
    /// A clean merge only; a conflict is `author`'s, under `rules`.
    CleanOnly {
        author: String,
        rules: common::own_push::PushRules,
    },
}

/// Pure: how the base may come in, from the pull request (GitHub's JSON),
/// whether it is CoderHelm's own, and the branch's rules (`None` when they
/// couldn't be read).
pub(crate) fn base_how(
    pr: &serde_json::Value,
    self_authored: bool,
    rules: Option<&common::own_push::PushRules>,
) -> BaseHow {
    use common::own_push::{base_merge, owner_of, BaseMerge as How, Owner};
    let owner = owner_of(pr, self_authored);
    match (base_merge(rules, &owner), owner, rules) {
        (How::CleanOnly, Owner::Person(author), Some(rules)) => BaseHow::CleanOnly {
            author,
            rules: *rules,
        },
        _ => BaseHow::Resolve,
    }
}

/// Pure: the status line for a base merge.
pub(crate) fn base_merge_line(base: &str, outcome: &BaseMerge) -> (Mark, String) {
    match outcome {
        BaseMerge::Merged {
            sha,
            own_unchanged: true,
        } => (
            Mark::Waiting,
            format!(
                "CoderHelm merged `{base}` into this branch ({}). The PR's own change is the \
                 one approved, so the approval carries to it; auto-merge goes on once its checks \
                 pass",
                short(sha)
            ),
        ),
        BaseMerge::Merged { sha, .. } => (
            Mark::Waiting,
            format!(
                "CoderHelm merged `{base}` into this branch ({}). Resolving the conflict touched \
                 the PR's own change, so CoderHelm reviews that part before auto-merge goes on",
                short(sha)
            ),
        ),
        BaseMerge::Unresolved { files } if !files.is_empty() => (
            Mark::Blocked,
            format!(
                "Merge conflict with `{base}` in {} that the automatic merge couldn't settle. \
                 Nothing was pushed; the review of the commit that resolves it starts auto-merge \
                 again",
                code_list(files)
            ),
        ),
        BaseMerge::Unresolved { .. } => (
            Mark::Blocked,
            format!(
                "Merge conflict with `{base}` that the automatic merge couldn't settle. Nothing \
                 was pushed; the review of the commit that resolves it starts auto-merge again"
            ),
        ),
        BaseMerge::AuthorMerges {
            files,
            author,
            rules,
        } => (
            Mark::Blocked,
            common::own_push::author_merges_line(base, author, files, rules),
        ),
        BaseMerge::Shared(why) => (
            Mark::Blocked,
            format!("{why}; the review of that commit starts auto-merge again"),
        ),
        BaseMerge::CannotPush => (
            Mark::Blocked,
            format!(
                "Behind or conflicting with `{base}`, and the branch is in a fork CoderHelm can't \
                 push to: merge `{base}` into it; the review of that commit starts auto-merge \
                 again"
            ),
        ),
    }
}

/// The PR is behind or conflicts with its base: CoderHelm brings the base
/// in itself, once per head, on anyone's PR. The run's conflict round does
/// it on CoderHelm's own PR when it has a run. After the merge the PR's own
/// change is compared with the one before (the reviewer's comparison,
/// `review_scope::same_own_change`); the push's review carries the approval
/// or reviews what moved, CI runs on the new head, and the gate is armed on
/// it. Only a conflict it can't resolve is reported, once, with the files.
async fn keep_current(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    record: &mut GateRecord,
    pr: &serde_json::Value,
    need: BaseNeed,
    mut lines: Vec<(Mark, String)>,
) -> Result<Next, BoxError> {
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let base = msg.base_branch.as_str();
    if !claim_base_update(state, msg).await {
        info!(
            pr = msg.pr_number,
            ?need,
            "await-merge: the base was brought in for this head already — the gate stops"
        );
        return Ok(Next::Stop);
    }
    let shared = match super::shared_branch::of_pull(state, github, &msg.team_id, pr).await {
        Ok(()) => None,
        Err(e) => match e.downcast::<super::shared_branch::SharedBranch>() {
            Ok(s) => Some(BaseMerge::Shared(s.for_a_person(base))),
            Err(e) => {
                release_base_update(state, msg).await;
                return Err(e);
            }
        },
    };
    if shared.is_none()
        && need == BaseNeed::Conflict
        && msg.self_authored
        && claim_conflict_round(state, msg).await
        && super::resume::start_conflict_round(
            state,
            &msg.team_id,
            msg.installation_id,
            owner,
            repo,
            msg.pr_number,
        )
        .await
    {
        info!(
            pr = msg.pr_number,
            "await-merge: merge conflict — the run's conflict round resolves it"
        );
        let line = conflict_line(base, true);
        set_state(state, msg, common::merge_gate::STATE_CONFLICT, &line.1).await;
        lines.push(line);
        let body = render_status(
            &msg.head_sha,
            base,
            &lines,
            None,
            Some(&control_url(state, msg, Control::Stop)),
        );
        publish_status(state, github, msg, record, &body).await;
        return Ok(Next::Stop);
    }
    let brought = match shared {
        Some(s) => Ok(s),
        None => {
            let how = read_base_how(github, msg, pr).await;
            bring_base_in(state, github, msg, pr, &how).await
        }
    };
    let outcome = match brought {
        Ok(o) => o,
        Err(e) => {
            release_base_update(state, msg).await;
            return Err(e);
        }
    };
    info!(
        pr = msg.pr_number,
        ?need,
        ?outcome,
        "await-merge: brought the base in"
    );
    let line = base_merge_line(base, &outcome);
    lines.push(line.clone());
    let body = render_status(
        &msg.head_sha,
        base,
        &lines,
        None,
        Some(&control_url(state, msg, Control::Stop)),
    );
    match &outcome {
        BaseMerge::Merged { sha, .. } => {
            record_base_merge(state, msg, sha).await;
            set_state(state, msg, STATE_HEAD_MOVED, &line.1).await;
            publish_status(state, github, msg, record, &body).await;
            // The gate never waits on a review it caused: it queues
            // CoderHelm's review of the new head itself, labelled PR or not,
            // which carries the approval when the PR's own change is the one
            // approved and arms the gate again.
            super::review_pr::review_after_base_merge(
                state,
                &msg.team_id,
                msg.installation_id,
                (owner, repo, msg.pr_number),
                sha,
            )
            .await;
            // The gate goes on on the new head: it waits for the review of
            // it, then CI, then merges.
            arm(
                state,
                &msg.team_id,
                msg.installation_id,
                owner,
                repo,
                msg.pr_number,
                sha,
                base,
                msg.self_authored,
            )
            .await;
        }
        BaseMerge::Unresolved { .. }
        | BaseMerge::CannotPush
        | BaseMerge::Shared(_)
        | BaseMerge::AuthorMerges { .. } => {
            set_state(state, msg, common::merge_gate::STATE_CONFLICT, &line.1).await;
            publish_status(state, github, msg, record, &body).await;
            tell_team(state, msg, pr, TeamNotice::Conflict, &line.1).await;
        }
    }
    Ok(Next::Stop)
}

/// The branch's rules, read for how the base may come in: only on a
/// person's pull request, the one where they can change it.
async fn read_base_how(
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    pr: &serde_json::Value,
) -> BaseHow {
    use common::own_push::{owner_of, push_rules, Owner};
    if !matches!(owner_of(pr, msg.self_authored), Owner::Person(_)) {
        return BaseHow::Resolve;
    }
    let (owner, repo, base) = (
        msg.repo_owner.as_str(),
        msg.repo_name.as_str(),
        msg.base_branch.as_str(),
    );
    let rules = match github.branch_rules(owner, repo, base).await {
        Ok(r) => {
            let classic = github.branch_protection(owner, repo, base).await.ok();
            Some(push_rules(Some(&r), classic.as_ref()))
        }
        Err(e) => {
            warn!(pr = msg.pr_number, error = %e, "await-merge: could not read the branch's rules");
            None
        }
    };
    base_how(pr, msg.self_authored, rules.as_ref())
}

/// Merges the base into the PR's branch through the conflict resolution
/// every run uses (`pr::resolve_conflicts`: a clean merge, or the
/// conflicting files merged and checked, one merge commit). With
/// [`BaseHow::CleanOnly`] only the clean merge is tried
/// (`pr::merge_base_clean`), and a conflict is the author's: nothing of
/// CoderHelm's own is pushed to a branch whose rules wouldn't let its
/// approval cover it.
async fn bring_base_in(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    pr: &serde_json::Value,
    how: &BaseHow,
) -> Result<BaseMerge, BoxError> {
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let base = msg.base_branch.as_str();
    let same_repo = pr["head"]["repo"]["full_name"].as_str().is_some()
        && pr["head"]["repo"]["full_name"] == pr["base"]["repo"]["full_name"];
    let Some(branch) = pr["head"]["ref"].as_str().filter(|_| same_repo) else {
        return Ok(BaseMerge::CannotPush);
    };
    let before = github.get_diff(owner, repo, base, &msg.head_sha).await?;
    let provider = crate::agent::provider::ModelProvider::load_for_team(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
    )
    .await?
    .for_run(
        "",
        &format!("{owner}/{repo}"),
        "",
        &format!("Base merge for pull request #{}", msg.pr_number),
    );
    let ticket = gate_ticket(msg)?;
    if let BaseHow::CleanOnly { author, rules } = how {
        if !super::pr::merge_base_clean(state, &ticket, github, branch).await? {
            let files = changed_on_both_sides(github, owner, repo, base, branch).await;
            return Ok(BaseMerge::AuthorMerges {
                files,
                author: author.clone(),
                rules: *rules,
            });
        }
    } else {
        let mut usage = crate::models::TokenUsage::default();
        // A merge that failed its checks pushed nothing: the head is
        // unchanged and the conflict stands (said below).
        match super::pr::resolve_conflicts(
            state,
            &ticket,
            github,
            branch,
            &provider,
            &mut usage,
            super::pr::Overlap::Model,
        )
        .await
        {
            Err(e) if e.is::<super::merge3::Refused>() => {}
            other => {
                other?;
            }
        }
    }
    let head = github.get_ref(owner, repo, branch).await?;
    if head == msg.head_sha {
        let files = changed_on_both_sides(github, owner, repo, base, branch).await;
        return Ok(BaseMerge::Unresolved { files });
    }
    let own_unchanged = match github.get_diff(owner, repo, base, &head).await {
        Ok(after) => super::review_scope::same_own_change(&before, &after),
        Err(_) => false,
    };
    Ok(BaseMerge::Merged {
        sha: head,
        own_unchanged,
    })
}

/// Files both the branch and the base changed since they parted.
async fn changed_on_both_sides(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    base: &str,
    branch: &str,
) -> Vec<String> {
    let Ok(cmp) = github.get_diff(owner, repo, base, branch).await else {
        return Vec::new();
    };
    let Some(fork) = cmp
        .pointer("/merge_base_commit/sha")
        .and_then(|v| v.as_str())
    else {
        return Vec::new();
    };
    match (
        github
            .compare_changed_files(owner, repo, fork, branch)
            .await,
        github.compare_changed_files(owner, repo, fork, base).await,
    ) {
        (Ok(ours), Ok(theirs)) => ours.into_iter().filter(|f| theirs.contains(f)).collect(),
        _ => Vec::new(),
    }
}

/// The ticket the conflict resolution's merge commit is written for: a
/// pull request with no tracker key, in the team's commit convention.
fn gate_ticket(msg: &AwaitMergeMessage) -> Result<crate::models::TicketMessage, BoxError> {
    Ok(serde_json::from_value(serde_json::json!({
        "team_id": msg.team_id,
        "installation_id": msg.installation_id,
        "source": "github",
        "ticket_id": "",
        "title": format!("Pull request #{}", msg.pr_number),
        "body": "",
        "repo_owner": msg.repo_owner,
        "repo_name": msg.repo_name,
        "issue_number": 0,
        "sender": "",
        "base_branch": msg.base_branch,
    }))?)
}

/// Claims the one base merge a head gets. False when it was claimed for
/// this head before (or the record can't be written).
async fn claim_base_update(state: &WorkerState, msg: &AwaitMergeMessage) -> bool {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&msg.team_id))
        .key("sk", attr_s(&record_key(msg)))
        .update_expression("SET base_update_head = :h")
        .condition_expression(
            "attribute_exists(sk) AND (attribute_not_exists(base_update_head) OR base_update_head <> :h)",
        )
        .expression_attribute_values(":h", attr_s(&msg.head_sha))
        .send()
        .await
        .is_ok()
}

/// A base merge that failed on an error is tried again on the retry.
async fn release_base_update(state: &WorkerState, msg: &AwaitMergeMessage) {
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&msg.team_id))
        .key("sk", attr_s(&record_key(msg)))
        .update_expression("REMOVE base_update_head")
        .send()
        .await;
}

async fn record_base_merge(state: &WorkerState, msg: &AwaitMergeMessage, sha: &str) {
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&msg.team_id))
        .key("sk", attr_s(&record_key(msg)))
        .update_expression("SET base_merge_head = :h, base_merge_at = :t")
        .expression_attribute_values(":h", attr_s(sha))
        .expression_attribute_values(":t", attr_n(chrono::Utc::now().timestamp()))
        .send()
        .await
    {
        warn!(pr = msg.pr_number, error = %e, "await-merge: could not record the base merge");
    }
}

/// Records the head CoderHelm adds to the merge queue (`queue_asked`) or added
/// to it (`queue_head`): a later read that finds that one out of the queue,
/// unmerged, is a dequeue.
async fn record_queue(
    state: &WorkerState,
    msg: &AwaitMergeMessage,
    field: &str,
) -> Result<(), BoxError> {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&msg.team_id))
        .key("sk", attr_s(&record_key(msg)))
        .update_expression("SET #f = :h")
        .expression_attribute_names("#f", field)
        .expression_attribute_values(":h", attr_s(&msg.head_sha))
        .send()
        .await?;
    Ok(())
}

/// Claims what follows the merge queue's merge of this head, once.
async fn claim_queue_merged(state: &WorkerState, msg: &AwaitMergeMessage) -> bool {
    let sk = format!(
        "{}#QUEUE",
        common::merge_gate::merge_claim_sk(
            &msg.repo_owner,
            &msg.repo_name,
            msg.pr_number,
            &msg.head_sha
        )
    );
    common::claim::claim(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
        &sk,
        RECORD_TTL_SECS,
    )
    .await
    .won_or_failed_open()
}

/// Records the last judgment of a moved base (`base_reach`).
async fn record_base_judged(state: &WorkerState, msg: &AwaitMergeMessage, key: &str, reach: &str) {
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&msg.team_id))
        .key("sk", attr_s(&record_key(msg)))
        .update_expression("SET base_judged = :k, base_judged_reach = :r")
        .expression_attribute_values(":k", attr_s(key))
        .expression_attribute_values(":r", attr_s(reach))
        .send()
        .await
    {
        warn!(pr = msg.pr_number, error = %e, "await-merge: could not record the base judgment");
    }
}

/// Claims the one conflict round a PR gets. False when it was claimed
/// before (or the record can't be written).
async fn claim_conflict_round(state: &WorkerState, msg: &AwaitMergeMessage) -> bool {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&msg.team_id))
        .key("sk", attr_s(&record_key(msg)))
        .update_expression("SET conflict_round_head = :h")
        .condition_expression("attribute_exists(sk) AND attribute_not_exists(conflict_round_head)")
        .expression_attribute_values(":h", attr_s(&msg.head_sha))
        .send()
        .await
        .is_ok()
}

/// Why GitHub holds a merge with green checks: the branch's rules, whether
/// CoderHelm pushed the head (its recorded base merge, or a commit its app
/// made) and the approvals on it (`common::own_push::blocked`).
async fn blocked_reason(
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    v: &GateView,
) -> common::own_push::Blocked {
    let (owner, repo, base) = (
        msg.repo_owner.as_str(),
        msg.repo_name.as_str(),
        msg.base_branch.as_str(),
    );
    let rulesets = github.branch_rules(owner, repo, base).await.ok();
    let classic = github.branch_protection(owner, repo, base).await.ok();
    let pushed = v.base_merge_at_head
        || github
            .commit_by_app(owner, repo, &msg.head_sha)
            .await
            .unwrap_or(false);
    common::own_push::blocked(
        &common::own_push::push_rules(rulesets.as_ref(), classic.as_ref()),
        &blocked_facts(
            v,
            pushed,
            common::merge_standing::approvals_required(rulesets.as_ref(), classic.as_ref()),
        ),
    )
}

/// Pure: the facts [`common::own_push::blocked`] reads, from the gate's
/// view. `pushed`: CoderHelm pushed the head.
pub(crate) fn blocked_facts(
    v: &GateView,
    pushed: bool,
    approvals_required: u32,
) -> common::own_push::BlockedFacts {
    common::own_push::BlockedFacts {
        coderhelm_approved_head: v.bot_verdict.as_deref() == Some("APPROVE")
            && !v.approvals.bot_dismissed_at_head,
        coderhelm_pushed_head: pushed,
        review_required: v.review_decision.as_deref() == Some("REVIEW_REQUIRED"),
        approvals_required,
        people_approved_head: v.approvals.approved_at_head.len() as u32,
    }
}

/// GitHub declined the merge and reports it blocked: the reason, read the
/// way the gate reads it, as a blocked line. `None` when GitHub reports
/// another state (or can't be read).
async fn declined_blocked_line(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &AwaitMergeMessage,
    base_merge_head: &str,
) -> Option<(Mark, String)> {
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let pr = github
        .get_pull_request(owner, repo, msg.pr_number)
        .await
        .ok()?;
    if pr["mergeable_state"].as_str() != Some("blocked") {
        return None;
    }
    let approvals = fetch_approvals(github, owner, repo, msg.pr_number, &msg.head_sha)
        .await
        .ok()?;
    let bot = bot_verdict_at_head(state, msg).await.ok().flatten();
    let v = GateView {
        draft: false,
        by_app: false,
        require_human: false,
        bot_verdict: bot.map(|b| b.verdict),
        bot_holding: vec![],
        approvals,
        want_labels: vec![],
        present_labels: vec![],
        labels_added_at: None,
        taken_off: vec![],
        preview_ran: vec![],
        ci: None,
        now: 0,
        head: msg.head_sha.clone(),
        base: msg.base_branch.clone(),
        review_decision: github
            .pr_review_decision(owner, repo, msg.pr_number)
            .await
            .ok()
            .flatten(),
        earlier_approval_holds: false,
        rules: ReviewRules::default(),
        requested: vec![],
        base_merge_at_head: !base_merge_head.is_empty() && base_merge_head == msg.head_sha,
        blocked: None,
    };
    let why = blocked_reason(github, msg, &v).await;
    Some((Mark::Blocked, why.line(&msg.head_sha)))
}

/// The base branch's review rules, from classic protection and rulesets.
async fn read_review_rules(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    base: &str,
) -> ReviewRules {
    let protection = github.branch_protection(owner, repo, base).await.ok();
    let rulesets = github.branch_rules(owner, repo, base).await.ok();
    review_rules(protection.as_ref(), rulesets.as_ref())
}

/// Why the gate tells the team, beyond the PR's own status comment. Only
/// a wait a person has to end is here: a review the branch's rules ask for
/// is the PR's normal state, and CI, labels and CoderHelm's own review end
/// by themselves, so none of those is ever posted to a channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TeamNotice {
    /// A merge conflict CoderHelm could not resolve, or could not push.
    Conflict,
}

impl TeamNotice {
    fn key(self) -> &'static str {
        match self {
            TeamNotice::Conflict => "conflict",
        }
    }
}

/// Pure: the claim that makes a notice go out once per PR and reason, ever
/// (for the record's life): not once per commit or per wording.
pub(crate) fn told_sk(owner: &str, repo: &str, pr: u64, notice: TeamNotice) -> String {
    format!(
        "MERGEGATETOLD#{}/{}#{pr}#{}",
        owner.to_ascii_lowercase(),
        repo.to_ascii_lowercase(),
        notice.key()
    )
}

/// One "needs you" message, once per PR and reason: what a person has to
/// do before the merge can go on. It goes only where the team takes action
/// messages (`common::notify::route`), never to an alert channel that takes
/// alerts only, and nowhere when none is set up.
async fn tell_team(
    state: &WorkerState,
    msg: &AwaitMergeMessage,
    pr: &serde_json::Value,
    notice: TeamNotice,
    line: &str,
) {
    let channels = super::security_fixes::team_channels(state, &msg.team_id)
        .await
        .get(common::notify::route::Kind::Action);
    if channels.is_empty() {
        return;
    }
    let sk = told_sk(&msg.repo_owner, &msg.repo_name, msg.pr_number, notice);
    let claim = common::claim::claim(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
        &sk,
        RECORD_TTL_SECS,
    )
    .await;
    if !claim.won_or_failed_open() {
        return;
    }
    let message = wait_message(
        &msg.repo_owner,
        &msg.repo_name,
        msg.pr_number,
        pr["title"].as_str().unwrap_or(""),
        pr["html_url"].as_str().unwrap_or(""),
        line,
    );
    common::notify::deliver_recorded(
        &common::notify::Http(&state.http),
        &channels,
        &message,
        "merge_gate_wait",
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
    )
    .await;
}

/// Pure: the team channel's message for a merge that waits on something.
pub(crate) fn wait_message(
    owner: &str,
    repo: &str,
    pr: u64,
    title: &str,
    url: &str,
    line: &str,
) -> common::notify::Message {
    use common::notify::{Block, Button, Message, Text};
    let head = format!("Auto-merge waits on {owner}/{repo}#{pr}");
    let mut buttons = Vec::new();
    if !url.is_empty() {
        buttons.push(Button::new("Open the pull request", url));
    }
    Message {
        summary: format!("{head}: {}", common::truncate_str(line, 200)),
        blocks: vec![
            Block::Text(Text::new(head).bold()),
            Block::Text(Text::new(common::truncate_str(title, 200).to_string()).subtle()),
            Block::Text(Text::new(common::truncate_str(line, 600).to_string())),
        ],
        buttons,
        full_width: false,
    }
}

/// Waiting on people: read again on the slow timer while the watch lasts,
/// so a review event the webhook missed can't strand the PR. The CI window
/// starts when the keys are in, not when the wait began.
async fn recheck_people(
    state: &WorkerState,
    msg: &AwaitMergeMessage,
    record: &mut GateRecord,
    now: i64,
) {
    let since = record.waiting_since.unwrap_or(now);
    if now - since >= PEOPLE_WATCH_SECS {
        info!(
            pr = msg.pr_number,
            "await-merge: waited a day on people — the next review event re-arms the gate"
        );
        return;
    }
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&msg.team_id))
        .key("sk", attr_s(&record_key(msg)))
        .update_expression(
            "SET waiting_since = if_not_exists(waiting_since, :now), armed_at = :now",
        )
        .condition_expression("chain_id = :c")
        .expression_attribute_values(":now", attr_n(now))
        .expression_attribute_values(":c", attr_s(&msg.chain_id))
        .send()
        .await;
    if res.is_err() {
        // Superseded (a newer arming or a stop), or unwritable: no timer.
        return;
    }
    send(state, msg, 0, PEOPLE_RECHECK_SECS).await;
}

/// Arm the gate for a PR (called when CoderHelm approves; the gateway arms on
/// approvals, dismissals, new reviews and completed check suites). Every
/// arming starts a new chain. Returns false if the queue isn't configured.
#[allow(clippy::too_many_arguments)]
pub async fn arm(
    state: &WorkerState,
    team_id: &str,
    installation_id: u64,
    owner: &str,
    repo: &str,
    pr_number: u64,
    head_sha: &str,
    base_branch: &str,
    self_authored: bool,
) -> bool {
    let msg = AwaitMergeMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: repo.to_string(),
        pr_number,
        head_sha: head_sha.to_string(),
        base_branch: base_branch.to_string(),
        self_authored,
        attempts: 0,
        chain_id: String::new(),
        error_retries: 0,
        wake: String::new(),
    };
    send(state, &msg, 0, SETTLE_DELAY_SECS).await
}

/// A review of the head still requests changes: a gate that already shows its
/// panel on the PR reads it again, so the panel names what holds the merge now.
/// It can't merge on this verdict (see [`decide_gate`]). A PR without a panel,
/// or stopped by a person, is left alone.
#[allow(clippy::too_many_arguments)]
pub async fn refresh_panel(
    state: &WorkerState,
    team_id: &str,
    installation_id: u64,
    owner: &str,
    repo: &str,
    pr_number: u64,
    head_sha: &str,
    base_branch: &str,
    self_authored: bool,
) {
    let msg = AwaitMergeMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: repo.to_string(),
        pr_number,
        head_sha: head_sha.to_string(),
        base_branch: base_branch.to_string(),
        self_authored,
        attempts: 0,
        chain_id: String::new(),
        error_retries: 0,
        wake: String::new(),
    };
    match load_record(state, &msg).await {
        Ok(r) if !r.status_body.is_empty() && r.stopped.is_none() => {
            send(state, &msg, 0, 0).await;
        }
        Ok(_) => {}
        Err(e) => warn!(pr = pr_number, error = %e, "Could not read the merge gate to refresh it"),
    }
}

/// A repeat delivery of a review CoderHelm already did ("Already handled")
/// still re-evaluates the gate: the first delivery's arming may have run
/// before the PR's head moved to the reviewed commit, and nothing else
/// would wake it. Same rule and window as a CI completion
/// (`common::merge_gate::wake_on_ci`). Best effort.
#[allow(clippy::too_many_arguments)]
pub async fn wake_after_review(
    state: &WorkerState,
    team_id: &str,
    installation_id: u64,
    owner: &str,
    repo: &str,
    pr_number: u64,
    head_sha: &str,
) -> bool {
    let target = match common::merge_gate::wake_on_ci(
        &state.dynamo,
        &state.config.settings_table_name,
        team_id,
        owner,
        repo,
        pr_number,
        head_sha,
    )
    .await
    {
        Ok(Some(t)) => t,
        Ok(None) => return false,
        Err(e) => {
            warn!(pr = pr_number, error = %e, "Could not read the merge gate after a repeat review");
            return false;
        }
    };
    let msg = AwaitMergeMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: repo.to_string(),
        pr_number,
        head_sha: head_sha.to_string(),
        base_branch: target.base_branch,
        self_authored: target.self_authored,
        attempts: 0,
        chain_id: String::new(),
        error_retries: 0,
        wake: common::merge_gate::WAKE_REVIEW.to_string(),
    };
    info!(
        pr = pr_number,
        head = head_sha,
        "Repeat review delivery — waking the merge gate"
    );
    send(state, &msg, 0, common::merge_gate::WAKE_DELAY_SECS).await
}

/// GitHub requests one sweep look at a stalled gate costs (the PR, its
/// check runs, its commit statuses).
pub(crate) const SWEEP_LOOK_REQUESTS: u64 = 3;

/// The backstop and the sync (part of the pull request watch sweep).
///
/// Every gate record not finished and idle a few minutes
/// (`common::merge_gate::sync_looks`) is read against GitHub, least recently
/// read first and at most `SYNC_MAX_LOOKS` a sweep, inside the sweep's
/// GitHub budget:
///
/// - its pull request merged or closed: the record says so
///   (`finish_closed`), so a close no event reported (a missed delivery)
///   still leaves the reviewer page's waiting list;
/// - open on the gate's head: the head's checks as they are now are written
///   beside the gate (`record_synced`), so a check that passed since the
///   gate last wrote shows as passing;
/// - one CoderHelm approved at its head, with every check passed and idle
///   past `SWEEP_IDLE_SECS`, gets one wake per head, ever
///   (`sweep_claim_sk`), so a merge an event never re-triggered still
///   happens, and a PR the gate then declines is never looped on. The gate
///   decides the merge itself.
///
/// A team whose every due gate was read gets the time (`mark_team_synced`):
/// the page says when its list was last read against GitHub. Returns
/// `owner/repo#pr` for each woken.
pub(crate) async fn sweep_stalled(
    state: &WorkerState,
    budget: &mut crate::clients::github_budget::SweepGate,
    clients: &mut HashMap<u64, GitHubClient>,
) -> Vec<String> {
    let now = chrono::Utc::now().timestamp();
    let mut woken = Vec::new();
    let mut healed = Vec::new();
    let mut looks = 0usize;
    for team in super::learning_wait::teams(state).await {
        let items = match gate_records(state, &team).await {
            Ok(i) => i,
            Err(e) => {
                warn!(team_id = %team, error = %e, "Merge gate sweep: could not read the team's gates");
                continue;
            }
        };
        // A team with no gate has nothing to read: it is synced too.
        let due = sync_due(&items, now);
        let (mut looked, mut closed, mut missed) = (0usize, 0usize, 0usize);
        for item in due {
            let Some((owner, repo, pr)) = common::merge_gate::parse_record_sk(&text(item, "sk"))
            else {
                continue;
            };
            let installation_id = num(item, "installation_id").unwrap_or(0) as u64;
            if looks >= common::merge_gate::SYNC_MAX_LOOKS
                || installation_id == 0
                || !budget
                    .allows(state, installation_id, SWEEP_LOOK_REQUESTS)
                    .await
            {
                missed += 1;
                continue;
            }
            if let std::collections::hash_map::Entry::Vacant(v) = clients.entry(installation_id) {
                match GitHubClient::new(
                    &state.secrets.github_app_id,
                    &state.secrets.github_private_key,
                    installation_id,
                    &state.http,
                ) {
                    Ok(g) => {
                        v.insert(g);
                    }
                    Err(_) => {
                        missed += 1;
                        continue;
                    }
                }
            }
            looks += 1;
            let github = &clients[&installation_id];
            match sync_one(
                state,
                github,
                &team,
                installation_id,
                (&owner, &repo, pr),
                item,
                now,
            )
            .await
            {
                Synced::Closed => {
                    looked += 1;
                    closed += 1;
                    healed.push(format!("{owner}/{repo}#{pr}"));
                }
                Synced::Open { woken: w } => {
                    looked += 1;
                    if w {
                        woken.push(format!("{owner}/{repo}#{pr}"));
                    }
                }
                Synced::Failed => missed += 1,
            }
        }
        // Only a team whose every due gate was read is "synced" now.
        if missed == 0 {
            if let Err(e) = common::merge_gate::mark_team_synced(
                &state.dynamo,
                &state.config.settings_table_name,
                &team,
                now,
                looked,
                closed,
            )
            .await
            {
                warn!(team_id = %team, error = %e, "Merge gate sweep: could not record the sync");
            }
        }
    }
    if !healed.is_empty() {
        info!(prs = ?healed, "Merge gate sweep: merged or closed with no event recorded, now recorded");
    }
    if !woken.is_empty() {
        info!(prs = ?woken, "Merge gate sweep: approved and green, woken");
    }
    woken
}

/// Pure: the gate records the sync reads now
/// (`common::merge_gate::sync_looks`), least recently read first.
pub(crate) fn sync_due(
    items: &[HashMap<String, AttributeValue>],
    now: i64,
) -> Vec<&HashMap<String, AttributeValue>> {
    let mut due: Vec<_> = items
        .iter()
        .filter(|item| {
            common::merge_gate::sync_looks(
                &text(item, "state"),
                now - common::merge_gate::last_touched(item),
                num(item, "synced_at"),
                now,
            )
        })
        .collect();
    due.sort_by_key(|item| num(item, "synced_at").unwrap_or(0));
    due
}

/// How one gate's read went.
enum Synced {
    /// Merged or closed: recorded.
    Closed,
    /// Open; `woken` when the backstop woke its gate.
    Open { woken: bool },
    /// GitHub couldn't be read, or the record couldn't be written.
    Failed,
}

/// Reads one gate's pull request and brings its record up to date
/// ([`sweep_stalled`]).
async fn sync_one(
    state: &WorkerState,
    github: &GitHubClient,
    team: &str,
    installation_id: u64,
    (owner, repo, pr_number): (&str, &str, u64),
    item: &HashMap<String, AttributeValue>,
    now: i64,
) -> Synced {
    let table = &state.config.settings_table_name;
    let pr = match github.get_pull_request(owner, repo, pr_number).await {
        Ok(p) => p,
        Err(e) => {
            warn!(pr = pr_number, error = %e, "Merge gate sweep: could not read the PR");
            return Synced::Failed;
        }
    };
    if let Some((merged, merged_by)) = common::merge_gate::closed_outcome(&pr) {
        return match common::merge_gate::finish_closed(
            &state.dynamo,
            table,
            team,
            owner,
            repo,
            pr_number,
            merged,
            &merged_by,
        )
        .await
        {
            Ok(_) => Synced::Closed,
            Err(e) => {
                warn!(pr = pr_number, error = %e, "Merge gate sweep: could not record the PR as closed");
                Synced::Failed
            }
        };
    }
    let head = pr["head"]["sha"].as_str().unwrap_or("").to_string();
    // The checks of the head the gate is bound to: what its CI line speaks of.
    let ci = if !head.is_empty() && head == text(item, "head_sha") {
        match ci_with_ui_proof(state, github, team, (owner, repo, pr_number), &head).await {
            Ok(summary) => Some(summary),
            Err(e) => {
                warn!(pr = pr_number, error = %e, "Merge gate sweep: could not read CI");
                None
            }
        }
    } else {
        None
    };
    let ci_now = ci.as_ref().map(|c| common::merge_gate::CiNow {
        pending: c.pending.clone(),
        failing: c.failing.clone(),
    });
    if let Err(e) = common::merge_gate::record_synced(
        &state.dynamo,
        table,
        team,
        owner,
        repo,
        pr_number,
        now,
        ci_now.as_ref().map(|c| (head.as_str(), c)),
    )
    .await
    {
        warn!(pr = pr_number, error = %e, "Merge gate sweep: could not record the read");
        return Synced::Failed;
    }
    // CI on the gate's head moved since the gate last looked, and no event
    // woke it: wake it once for this head and CI state, so its own state
    // and status comment catch up.
    if let Some(c) = ci_now.as_ref() {
        let state_now = text(item, "state");
        let gate_ci = common::merge_gate::gate_ci_state(&text(item, "status_body"));
        if common::merge_gate::sync_wakes(&state_now, gate_ci, c) {
            let claim = common::claim::claim(
                &state.dynamo,
                table,
                team,
                &common::merge_gate::sync_claim_sk(owner, repo, pr_number, &head, c.state()),
                common::merge_gate::SWEEP_CLAIM_SECS,
            )
            .await;
            if claim == common::claim::Claim::Won {
                let msg = AwaitMergeMessage {
                    team_id: team.to_string(),
                    installation_id,
                    repo_owner: owner.to_string(),
                    repo_name: repo.to_string(),
                    pr_number,
                    head_sha: head.clone(),
                    base_branch: pr["base"]["ref"].as_str().unwrap_or("").to_string(),
                    self_authored: item
                        .get("self_authored")
                        .and_then(|v| v.as_bool().ok())
                        .copied()
                        .unwrap_or(false),
                    attempts: 0,
                    chain_id: String::new(),
                    error_retries: 0,
                    wake: common::merge_gate::WAKE_SWEEP.to_string(),
                };
                return Synced::Open {
                    woken: send(state, &msg, 0, 0).await,
                };
            }
        }
    }
    let idle = now - common::merge_gate::last_touched(item);
    if !common::merge_gate::sweep_looks(
        &text(item, "state"),
        common::merge_gate::stopped(item).is_some(),
        idle,
    ) {
        return Synced::Open { woken: false };
    }
    let self_authored = item
        .get("self_authored")
        .and_then(|v| v.as_bool().ok())
        .copied()
        .unwrap_or(false);
    let green = ci.as_ref().map(|c| c.ci() == Ci::Green);
    let woken = sweep_one(
        state,
        github,
        team,
        installation_id,
        (owner, repo, pr_number),
        &pr,
        green,
        self_authored,
    )
    .await;
    Synced::Open { woken }
}

/// The repositories of one team's gate records (each armed in the
/// records' life), with their installation: `(owner, repo, installation)`.
pub(crate) async fn gated_repos(state: &WorkerState, team: &str) -> Vec<(String, String, u64)> {
    let items = match gate_records(state, team).await {
        Ok(i) => i,
        Err(e) => {
            warn!(team_id = %team, error = %e, "Could not read the team's gates");
            return Vec::new();
        }
    };
    let mut out: Vec<(String, String, u64)> = Vec::new();
    for item in items {
        let Some((owner, repo, _)) = common::merge_gate::parse_record_sk(&text(&item, "sk")) else {
            continue;
        };
        let installation_id = num(&item, "installation_id").unwrap_or(0) as u64;
        if installation_id == 0
            || out
                .iter()
                .any(|(o, r, _)| o.eq_ignore_ascii_case(&owner) && r.eq_ignore_ascii_case(&repo))
        {
            continue;
        }
        out.push((owner, repo, installation_id));
    }
    out
}

/// One team's gate records, every page.
async fn gate_records(
    state: &WorkerState,
    team: &str,
) -> Result<Vec<HashMap<String, AttributeValue>>, String> {
    super::team_runs::read_all(|start| async move {
        let page = state
            .dynamo
            .query()
            .table_name(&state.config.settings_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :sk)")
            .expression_attribute_values(":pk", attr_s(team))
            .expression_attribute_values(":sk", attr_s(common::merge_gate::SK_PREFIX))
            .set_exclusive_start_key(start)
            .send()
            .await
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string())?;
        Ok((page.items().to_vec(), page.last_evaluated_key().cloned()))
    })
    .await
}

/// Wakes one idle gate whose open PR (`pr`, just read) CoderHelm approved
/// at its current head with every check passed (`green`: the head's checks
/// as the sync read them, `None` when it read none). True when woken.
#[allow(clippy::too_many_arguments)]
async fn sweep_one(
    state: &WorkerState,
    github: &GitHubClient,
    team: &str,
    installation_id: u64,
    (owner, repo, pr_number): (&str, &str, u64),
    pr: &serde_json::Value,
    green: Option<bool>,
    self_authored: bool,
) -> bool {
    let head = pr["head"]["sha"].as_str().unwrap_or("").to_string();
    let open = pr["state"].as_str() == Some("open") && !head.is_empty();
    if !open {
        return false;
    }
    let verdict = match common::merge_gate::bot_verdict_at_head(
        &state.dynamo,
        &state.config.settings_table_name,
        team,
        owner,
        repo,
        pr_number,
        &head,
    )
    .await
    {
        Ok(v) => v,
        Err(e) => {
            warn!(pr = pr_number, error = %e, "Merge gate sweep: could not read CoderHelm's verdict");
            return false;
        }
    };
    if verdict.as_deref() != Some("APPROVE") {
        return false;
    }
    // The gate's head moved: the sync read no checks for this head.
    let green = match green {
        Some(g) => g,
        None => {
            match ci_with_ui_proof(state, github, team, (owner, repo, pr_number), &head).await {
                Ok(summary) => summary.ci() == Ci::Green,
                Err(e) => {
                    warn!(pr = pr_number, error = %e, "Merge gate sweep: could not read CI");
                    return false;
                }
            }
        }
    };
    if !common::merge_gate::sweep_wakes(open, verdict.as_deref(), green) {
        return false;
    }
    let claim = common::claim::claim(
        &state.dynamo,
        &state.config.settings_table_name,
        team,
        &common::merge_gate::sweep_claim_sk(owner, repo, pr_number, &head),
        common::merge_gate::SWEEP_CLAIM_SECS,
    )
    .await;
    if claim != common::claim::Claim::Won {
        // Woken once for this head already, or the claim can't be written:
        // never a second sweep wake, so the sweep can't loop.
        return false;
    }
    let msg = AwaitMergeMessage {
        team_id: team.to_string(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: repo.to_string(),
        pr_number,
        head_sha: head,
        base_branch: pr["base"]["ref"].as_str().unwrap_or("").to_string(),
        self_authored,
        attempts: 0,
        chain_id: String::new(),
        error_retries: 0,
        wake: common::merge_gate::WAKE_SWEEP.to_string(),
    };
    send(state, &msg, 0, 0).await
}

/// After a stop: the look that takes the pull request out of the merge queue,
/// when the gate put it there (`common::merge_gate::look_after_stop`).
pub(crate) async fn look_after_stop(
    state: &WorkerState,
    team_id: &str,
    (owner, repo, pr): (&str, &str, u64),
) {
    let (db, table) = (&state.dynamo, &state.config.settings_table_name);
    match common::merge_gate::look_after_stop(db, table, team_id, owner, repo, pr).await {
        Ok(None) => {}
        Ok(Some(look)) => {
            if !send(state, &look, 0, 0).await {
                warn!(
                    team_id,
                    pr, "await-merge: stopped, and the look at the merge queue wasn't sent"
                );
            }
        }
        Err(e) => {
            warn!(team_id, pr, error = %e, "await-merge: stopped, and its record couldn't be read for the merge queue")
        }
    }
}

/// Enqueue an AwaitMerge tick with `attempts` and an SQS delay.
async fn send(state: &WorkerState, msg: &AwaitMergeMessage, attempts: u32, delay: i32) -> bool {
    if state.config.ticket_queue_url.is_empty() {
        return false;
    }
    let mut next = msg.clone();
    next.attempts = attempts;
    let body = match serde_json::to_value(&next) {
        Ok(mut v) => {
            if let Some(o) = v.as_object_mut() {
                o.insert("type".to_string(), serde_json::json!("await_merge"));
            }
            v.to_string()
        }
        Err(e) => {
            warn!(error = %e, "await-merge: serialize failed");
            return false;
        }
    };
    match state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .delay_seconds(delay.clamp(0, 900))
        .send()
        .await
    {
        Ok(_) => true,
        Err(e) => {
            warn!(pr = msg.pr_number, error = %e, "await-merge: enqueue failed");
            false
        }
    }
}

#[cfg(test)]
mod ci_tests {
    use super::*;

    /// A conflict says once what happens next, and never asks to wait on CI.
    #[test]
    fn a_conflict_says_who_resolves_it() {
        let (mark, text) = conflict_line("main", true);
        assert_eq!(mark, Mark::Waiting);
        assert!(text.contains("CoderHelm merges `main` into this branch once"));
        let (mark, text) = conflict_line("main", false);
        assert_eq!(mark, Mark::Blocked);
        assert!(text.contains("resolve it on this branch"));
        assert!(!common::merge_gate::wakes_on_ci(
            common::merge_gate::STATE_CONFLICT
        ));
    }
    use crate::passes::quarantine::Gate;
    use serde_json::json;

    #[test]
    fn quarantined_only_failures_do_not_hold_back_the_merge() {
        let failing = || Ci::Failing(vec!["e2e".into()]);
        let only = Gate::OnlyQuarantined(vec!["a".into()]);
        assert_eq!(with_quarantine(failing(), &only), Ci::Green);
        assert!(matches!(
            with_quarantine(failing(), &Gate::Waiting),
            Ci::Pending(_)
        ));
        assert!(matches!(
            with_quarantine(failing(), &Gate::Real),
            Ci::Failing(_)
        ));
        assert!(matches!(
            with_quarantine(Ci::Pending(vec![]), &only),
            Ci::Pending(_)
        ));
        // Blocked on a separate test fix: wait, don't treat as failing.
        assert!(matches!(
            with_quarantine(failing(), &Gate::Unrelated(vec!["Blocked on #9".into()])),
            Ci::Pending(_)
        ));
    }

    fn cr(name: &str, status: &str, conclusion: &str, started_at: &str) -> serde_json::Value {
        json!({"name": name, "status": status, "conclusion": conclusion, "started_at": started_at})
    }

    #[test]
    fn cancelled_duplicate_does_not_fail() {
        // A superseded `cancelled` run alongside a later `success` for the same
        // check must NOT be reported as failing.
        let runs = vec![
            cr(
                "Web App Lint",
                "completed",
                "success",
                "2026-08-11T10:00:00Z",
            ),
            cr(
                "Web App Lint",
                "completed",
                "cancelled",
                "2026-08-11T09:00:00Z",
            ),
        ];
        let s = classify_check_runs(&runs);
        assert!(s.pending.is_empty());
        assert!(
            s.failing.is_empty(),
            "cancelled dup must not fail: {:?}",
            s.failing
        );
    }

    #[test]
    fn cancelled_only_is_neutral() {
        let runs = vec![cr(
            "Deploy",
            "completed",
            "cancelled",
            "2026-08-11T10:00:00Z",
        )];
        let s = classify_check_runs(&runs);
        assert_eq!(s.ci(), Ci::Green);
    }

    #[test]
    fn a_required_ui_proof_that_waits_or_fails_holds_the_merge() {
        let proof = |status: &str, conclusion: serde_json::Value| {
            classify_check_runs(&[
                serde_json::json!({"name": "build", "status": "completed",
                    "conclusion": "success", "started_at": "2027-01-01T10:00:00Z"}),
                serde_json::json!({"name": common::ui_proof::CHECK_NAME, "status": status,
                    "conclusion": conclusion, "started_at": "2027-01-01T10:00:00Z"}),
            ])
            .ci()
        };
        let name = vec![common::ui_proof::CHECK_NAME.to_string()];
        let waits = proof("in_progress", serde_json::Value::Null);
        assert_eq!(waits, Ci::Pending(name.clone()));
        assert_eq!(proof("completed", "failure".into()), Ci::Failing(name));
        assert_eq!(proof("completed", "success".into()), Ci::Green);
        assert_eq!(proof("completed", "neutral".into()), Ci::Green);
        // None yet where it is required: never green, with the reason and
        // the way on, whether CoderHelm may write checks or not.
        let build = |conclusion: &str| {
            classify_check_runs(&[serde_json::json!({"name": "build", "status": "completed",
                "conclusion": conclusion, "started_at": "2027-01-01T10:00:00Z"})])
        };
        assert!(!build("success").ui_proof);
        for (can_write, why) in [(true, "not there yet"), (false, "may not write checks")] {
            let owes = owing_ui_proof(build("success"), true, can_write);
            let Ci::Pending(names) = owes.ci() else {
                panic!("{:?}", owes.ci());
            };
            assert!(names[0].starts_with(common::ui_proof::CHECK_NAME));
            assert!(names[0].contains(why), "{names:?}");
            assert!(owes.owes_proof.unwrap().contains("**Required to merge**"));
            // Not required, or held for another reason: as it was.
            let free = owing_ui_proof(build("success"), false, can_write);
            assert_eq!(free, build("success"));
            let red = owing_ui_proof(build("failure"), true, can_write);
            assert_eq!(red, build("failure"));
        }
        // The gate reads the checks with the proof that still waits.
        let code = include_str!("await_merge.rs");
        // Nothing is owed on a pull request no run follows, and a run that
        // can't be read is an error.
        let owes = &code[code.find("async fn with_ui_proof(").unwrap()..];
        let owes = &owes[..owes.find("\n}\n").unwrap()];
        assert!(owes.contains("run_by_pr(state, team_id, owner, repo, pr)"));
        assert!(!owes.contains("lookup_run_by_pr"));
        let read = &code[code.find("async fn ci_summary(").unwrap()..];
        assert!(read[..400].contains("list_every_check_run("));
    }

    #[test]
    fn real_failure_is_reported() {
        let runs = vec![cr("Lint", "completed", "failure", "2026-08-11T10:00:00Z")];
        assert_eq!(classify_check_runs(&runs).failing, vec!["Lint".to_string()]);
    }

    #[test]
    fn in_progress_is_pending_by_name() {
        let runs = vec![
            cr("Deploy Preview", "in_progress", "", "2026-08-11T10:00:00Z"),
            cr("Lint", "completed", "success", "2026-08-11T09:00:00Z"),
        ];
        let s = classify_check_runs(&runs);
        assert_eq!(s.pending, vec!["Deploy Preview".to_string()]);
        assert!(s.failing.is_empty());
        assert_eq!(s.latest_start.as_deref(), Some("2026-08-11T10:00:00Z"));
    }

    #[test]
    fn latest_run_per_name_wins() {
        // Older success then newer failure for one name => failing (latest wins).
        let runs = vec![
            cr("Lint", "completed", "success", "2026-08-11T09:00:00Z"),
            cr("Lint", "completed", "failure", "2026-08-11T10:00:00Z"),
        ];
        assert_eq!(classify_check_runs(&runs).failing, vec!["Lint".to_string()]);
        // A flaky job re-run to green replaces its failure.
        let rerun = vec![
            cr("E2E", "completed", "failure", "2026-08-11T09:00:00Z"),
            cr("E2E", "completed", "success", "2026-08-11T10:00:00Z"),
        ];
        assert_eq!(classify_check_runs(&rerun).ci(), Ci::Green);
    }

    #[test]
    fn commit_statuses_are_named_by_context() {
        let mut s = CheckSummary::default();
        add_commit_statuses(
            &mut s,
            &json!({"statuses": [
                {"context": "staging-apply", "state": "pending"},
                {"context": "security", "state": "error"},
                {"context": "lint", "state": "success"}
            ]}),
        );
        assert_eq!(s.pending, vec!["staging-apply".to_string()]);
        assert_eq!(s.failing, vec!["security".to_string()]);
    }

    #[test]
    fn green_is_not_trusted_until_label_ci_starts() {
        let added = 1_000;
        assert!(!label_ci_settled(Some(added), Some(added - 50), added + 30));
        assert!(label_ci_settled(Some(added), Some(added + 10), added + 30));
        assert!(label_ci_settled(
            Some(added),
            None,
            added + common::deploy_label::GRACE_SECS
        ));
        assert!(label_ci_settled(None, None, added));
    }

    fn view() -> GateView {
        GateView {
            draft: false,
            by_app: false,
            require_human: true,
            bot_verdict: Some("APPROVE".into()),
            bot_holding: vec![],
            approvals: Approvals {
                approved_by: vec!["alice".into()],
                approved_at_head: vec!["alice".into()],
                approved_on: vec![("alice".into(), "0516eab0000".into())],
                ..Default::default()
            },
            want_labels: vec![],
            present_labels: vec![],
            labels_added_at: None,
            taken_off: vec![],
            preview_ran: vec![],
            ci: None,
            now: 10_000,
            head: "0516eab0000".into(),
            base: "main".into(),
            review_decision: None,
            earlier_approval_holds: false,
            rules: ReviewRules::default(),
            requested: vec![],
            base_merge_at_head: false,
            blocked: None,
        }
    }

    fn green() -> CheckSummary {
        CheckSummary::default()
    }

    #[test]
    fn both_keys_then_ci_then_merge() {
        let mut v = view();
        assert_eq!(decide_gate(&v).action, Action::ReadCi);
        v.ci = Some(green());
        assert_eq!(decide_gate(&v).action, Action::Merge);
    }

    #[test]
    fn waiting_on_people_never_polls() {
        let mut v = view();
        v.approvals = Approvals::default();
        let d = decide_gate(&v);
        assert_eq!(d.action, Action::WaitForPeople);
        assert_eq!(d.state, STATE_WAITING_APPROVAL);
        assert!(d
            .lines
            .iter()
            .any(|(m, l)| *m == Mark::Waiting && l.contains("person's approval")));
        // A standing request for changes is named.
        v.approvals = Approvals {
            approved_by: vec!["alice".into()],
            blocking_by: vec!["bob".into()],
            ..Default::default()
        };
        let d = decide_gate(&v);
        assert_eq!(d.action, Action::WaitForPeople);
        assert!(d.lines.iter().any(|(_, l)| l.contains("@bob")));
    }

    #[test]
    fn a_dismissed_coderhelm_approval_disarms_the_gate() {
        let mut v = view();
        v.approvals.bot_dismissed_at_head = true;
        v.ci = Some(green());
        let d = decide_gate(&v);
        assert_eq!(d.action, Action::WaitForPeople);
        assert!(d
            .lines
            .iter()
            .any(|(m, l)| *m == Mark::Blocked && l.contains("dismissed")));
    }

    /// Person approved, auto-merge armed, CoderHelm's block named on the panel;
    /// the description is edited and the threads settle; the verdict clears.
    /// What happens next, exactly: the approval re-arms the gate, which merges
    /// only with a person's approval of this very commit and green CI.
    #[test]
    fn a_verdict_that_clears_merges_only_with_a_persons_approval_of_this_commit_and_green_ci() {
        // Blocked, naming what holds it, not merged, CI not even read.
        let mut v = view();
        v.bot_verdict = Some("REQUEST_CHANGES".into());
        v.bot_holding = vec!["`deploy.tf:3` State key is shared".into()];
        v.ci = Some(green());
        let d = decide_gate(&v);
        assert_eq!(d.action, Action::WaitForPeople);
        assert_eq!(
            d.lines[0],
            (
                Mark::Blocked,
                "CoderHelm requested changes: `deploy.tf:3` State key is shared".to_string()
            )
        );
        assert!(!d
            .lines
            .iter()
            .any(|(_, l)| l == "CoderHelm requested changes"));
        // The verdict clears: with the approval and green CI, the merge fires.
        v.bot_verdict = Some("APPROVE".into());
        v.bot_holding = vec![];
        let d = decide_gate(&v);
        assert_eq!(d.action, Action::Merge);
        assert!(d.lines.iter().any(|(_, l)| l == "CoderHelm approved"));
        // CI not green yet: it waits.
        v.ci = None;
        assert_eq!(decide_gate(&v).action, Action::ReadCi);
        // The person's approval is of an earlier commit: it waits for a person.
        let mut stale = view();
        stale.approvals.approved_at_head = vec![];
        stale.ci = Some(green());
        let d = decide_gate(&stale);
        assert_eq!(d.action, Action::WaitForPeople);
        assert!(d
            .lines
            .iter()
            .any(|(m, l)| *m == Mark::Waiting && l.contains("on an earlier commit")));
        // A repo that turned off requiring a person merges people's pull
        // requests on CoderHelm's approval and green CI alone.
        let mut no_human = view();
        no_human.require_human = false;
        no_human.approvals = Approvals::default();
        no_human.ci = Some(green());
        assert_eq!(decide_gate(&no_human).action, Action::Merge);
        let src = include_str!("await_merge.rs");
        assert!(src.contains("require_human: needs_person("));
    }

    #[test]
    fn an_apps_pull_request_always_waits_for_a_person() {
        // No setting, no branch without rules and no read lets it through.
        for setting in [false, true] {
            for d in [
                None,
                Some("REVIEW_REQUIRED"),
                Some("APPROVED"),
                Some("CHANGES_REQUESTED"),
            ] {
                for read in [false, true] {
                    assert!(
                        needs_person(setting, true, d, read),
                        "{setting} {d:?} {read}"
                    );
                }
            }
        }
        // A person's PR keeps the repo's setting, and the branch's rules.
        assert!(needs_person(true, false, None, true));
        assert!(!needs_person(false, false, None, true));
        assert!(needs_person(false, false, Some("REVIEW_REQUIRED"), true));
        assert!(needs_person(false, false, None, false));
    }

    #[test]
    fn a_long_list_of_holds_points_at_the_review_and_an_old_record_does_too() {
        let many: Vec<String> = (1..=7).map(|i| format!("item {i}")).collect();
        let lines = holding_lines(&many);
        assert_eq!(lines.len(), 6);
        assert!(lines[5].1.contains("2 more in its review"));
        assert!(holding_lines(&[])[0]
            .1
            .contains("its review of this commit"));
    }

    #[test]
    fn coderhelm_s_request_for_changes_is_never_merged_on() {
        let mut v = view();
        v.bot_verdict = Some("REQUEST_CHANGES".into());
        v.ci = Some(green());
        assert_eq!(decide_gate(&v).action, Action::WaitForPeople);
        v.bot_verdict = None;
        assert_eq!(decide_gate(&v).action, Action::WaitForPeople);
    }

    #[test]
    fn a_draft_is_never_merged() {
        let mut v = view();
        v.draft = true;
        v.ci = Some(green());
        assert_eq!(decide_gate(&v).action, Action::WaitForPeople);
    }

    #[test]
    fn the_person_key_is_optional_when_the_repo_says_so() {
        let mut v = view();
        v.require_human = false;
        v.approvals = Approvals::default();
        v.ci = Some(green());
        assert_eq!(decide_gate(&v).action, Action::Merge);
    }

    #[test]
    fn deploy_labels_are_added_once_per_head() {
        let mut v = view();
        v.want_labels = vec!["deploy:staging".into()];
        assert_eq!(
            decide_gate(&v).action,
            Action::AddLabels(vec!["deploy:staging".into()])
        );
        // Added for this head (and since removed by the repo's workflow): not again.
        v.labels_added_at = Some(v.now - 10);
        v.ci = Some(green());
        // Green right after adding is not trusted until label CI starts.
        assert_eq!(decide_gate(&v).action, Action::PollCi);
        v.now += common::deploy_label::GRACE_SECS;
        assert_eq!(decide_gate(&v).action, Action::Merge);
        // Present already (case-insensitive): nothing to add.
        let mut w = view();
        w.want_labels = vec!["Deploy:Staging".into()];
        w.present_labels = vec!["deploy:staging".into()];
        assert_eq!(decide_gate(&w).action, Action::ReadCi);
    }

    #[test]
    fn a_deploy_label_a_person_took_off_is_not_put_back_by_the_gate() {
        // Opened with the label (recorded for H0), a person took it off, a fix
        // pushed H1, and the gate arms on H1: nothing recorded for H1.
        let ev = |event: &str, login: &str| json!({"event": event, "label": {"name": "deploy:staging"}, "actor": {"login": login}});
        let bots = ["github-actions[bot]", "coderhelm[bot]"];
        let by_person = json!([ev("labeled", "coderhelm[bot]"), ev("unlabeled", "dana")]);
        let mut v = view();
        v.want_labels = vec!["deploy:staging".into()];
        v.taken_off = taken_off(Some(&by_person), &v.want_labels, &bots);
        let d = decide_gate(&v);
        assert_eq!(d.action, Action::ReadCi);
        assert_eq!(
            d.lines.last().map(|(_, l)| l.as_str()),
            Some(
                "Deploy label `deploy:staging` was taken off by a person, so CoderHelm left it off"
            )
        );
        // Another app took it off: left off too, and named as an app.
        let by_app = json!([
            ev("labeled", "coderhelm[bot]"),
            {"event": "unlabeled", "label": {"name": "deploy:staging"},
             "actor": {"login": "deploy-bot[bot]", "type": "Bot"}}
        ]);
        v.taken_off = taken_off(Some(&by_app), &v.want_labels, &bots);
        let d = decide_gate(&v);
        assert_eq!(d.action, Action::ReadCi);
        assert_eq!(
            d.lines.last().map(|(_, l)| l.as_str()),
            Some("Deploy label `deploy:staging` was taken off by another app, so CoderHelm left it off")
        );
        // Its workflow took it off after its run, or it was never on: added.
        let by_workflow = json!([
            ev("labeled", "coderhelm[bot]"),
            ev("unlabeled", "github-actions[bot]")
        ]);
        for events in [by_workflow, json!([])] {
            v.taken_off = taken_off(Some(&events), &v.want_labels, &bots);
            assert_eq!(
                decide_gate(&v).action,
                Action::AddLabels(vec!["deploy:staging".into()])
            );
        }
        // The events couldn't be read: left off, and the gate carries on.
        v.taken_off = taken_off(None, &v.want_labels, &bots);
        let d = decide_gate(&v);
        assert_eq!(d.action, Action::ReadCi);
        assert_eq!(
            d.lines.last().map(|(_, l)| l.as_str()),
            Some(
                "Deploy label `deploy:staging` was taken off by someone CoderHelm couldn't \
                 identify, so CoderHelm left it off"
            )
        );
    }

    /// A "label as a button" workflow: the preview added the label on this
    /// commit, the workflow ran and its bot took the label off, then the
    /// gate arms on the same commit. It doesn't add the label again.
    #[test]
    fn the_gate_never_re_adds_a_deploy_label_the_preview_already_ran_on_this_commit() {
        use common::preview::{CheckResult, Covering, Outcome as P, State};
        let preview = State {
            head: "abc".into(),
            covers: vec![Covering {
                check: "Deploy app".into(),
                label: "deploy:staging".into(),
                ..Default::default()
            }],
            checks: vec![CheckResult {
                name: "Deploy app".into(),
                outcome: P::Passed,
                url: String::new(),
                environment: String::new(),
                no_jobs: false,
            }],
            ..Default::default()
        };
        let mut v = view();
        v.want_labels = vec!["deploy:staging".into()];
        // Its workflow took it off after its run: on its own, put back.
        let by_workflow = json!([{"event": "unlabeled", "label": {"name": "deploy:staging"},
                                  "actor": {"login": "github-actions[bot]"}}]);
        v.taken_off = taken_off(Some(&by_workflow), &v.want_labels, &["github-actions[bot]"]);
        v.preview_ran = v
            .want_labels
            .iter()
            .filter(|l| common::deploy_label::ran_on(&preview, "abc", l))
            .cloned()
            .collect();
        let d = decide_gate(&v);
        assert_eq!(d.action, Action::ReadCi);
        assert!(d.lines.iter().any(
            |(_, l)| l == "Deploy label `deploy:staging` already ran on this commit's preview"
        ));
        // A new commit the preview hasn't run it on: added.
        v.preview_ran = v
            .want_labels
            .iter()
            .filter(|l| common::deploy_label::ran_on(&preview, "def", l))
            .cloned()
            .collect();
        assert_eq!(
            decide_gate(&v).action,
            Action::AddLabels(vec!["deploy:staging".into()])
        );
    }

    #[test]
    fn ci_running_polls_and_failing_stops() {
        let mut v = view();
        v.ci = Some(CheckSummary {
            pending: vec!["Deploy".into()],
            ..Default::default()
        });
        let d = decide_gate(&v);
        assert_eq!(d.action, Action::PollCi);
        assert_eq!(d.state, STATE_WAITING_CI);
        assert_eq!(d.note, None);
        // A required UI proof that isn't there: the same wait, said why.
        v.ci = Some(owing_ui_proof(CheckSummary::default(), true, true));
        let d = decide_gate(&v);
        assert_eq!((d.action, d.state), (Action::PollCi, STATE_WAITING_CI));
        assert!(d.note.unwrap().contains("requires the UI proof"));
        v.ci = Some(CheckSummary {
            failing: vec!["E2E".into()],
            ..Default::default()
        });
        let d = decide_gate(&v);
        assert_eq!(d.action, Action::BlockedOnCi);
        assert_eq!(d.state, STATE_BLOCKED_CI);
        assert!(common::merge_gate::wakes_on_ci(d.state));
    }

    #[test]
    fn error_retries_follow_the_shared_schedule_then_pause() {
        assert_eq!(error_retry_delay(0), Some(120));
        assert_eq!(error_retry_delay(1), Some(600));
        assert_eq!(error_retry_delay(2), Some(900));
        assert_eq!(error_retry_delay(50), Some(900));
        assert_eq!(error_retry_delay(MAX_ERROR_RETRIES), None);
    }

    #[test]
    fn status_renders_marks_and_is_stable() {
        let lines = vec![
            (Mark::Done, "CoderHelm approved".to_string()),
            (Mark::Waiting, "Waiting for a person's approval".to_string()),
        ];
        let a = render_status("abc1234def", "main", &lines, None, None);
        let b = render_status("abc1234def", "main", &lines, None, None);
        assert_eq!(a, b, "same state must render identically (no rewrite)");
        assert!(a.starts_with(STATUS_MARKER));
        assert!(a.contains("**Auto-merge** · waiting\n"));
        assert!(!a.contains('#'), "no heading: the status is one bold line");
        assert!(a.contains("Commit abc1234 into main."));
        assert!(a.contains("- ✅ CoderHelm approved"));
        assert!(a.contains("- ⏳ Waiting for a person's approval"));
    }

    #[test]
    fn dashboard_reads_back_the_rendered_checklist() {
        let lines = vec![
            (Mark::Done, "CoderHelm approved".to_string()),
            (Mark::Blocked, "CI failing: `build`".to_string()),
            (Mark::Waiting, "Waiting for a person's approval".to_string()),
        ];
        let body = render_status("abc1234", "main", &lines, Some("Not merging."), None);
        let read: Vec<(&str, String)> = common::merge_gate::checklist(&body)
            .into_iter()
            .map(|l| (l.mark, l.text))
            .collect();
        assert_eq!(
            read,
            vec![
                ("blocked", "CI failing: build".to_string()),
                ("waiting", "Waiting for a person's approval".to_string()),
                ("done", "CoderHelm approved".to_string()),
            ]
        );
    }

    /// However much is done, the comment as it is posted says what is open,
    /// who stopped the gate and why it paused.
    #[test]
    fn a_cut_comment_says_what_matters() {
        let done = ["CoderHelm approved", "Approved by @a-reviewer", "CI green"];
        let mut lines: Vec<_> = done.map(|l| (Mark::Done, l.to_string())).into();
        lines.push((Mark::Waiting, "In `main`'s merge queue".to_string()));
        let posted = |body: &str| common::comment_style::render(body, true);
        let last = render_status("abc1234", "main", &lines, None, None);
        assert!(posted(&last).contains("merge queue"), "{last}");
        let noted = render_status("abc1234", "main", &lines, Some("Not merging."), None);
        assert!(posted(&noted).contains("Not merging."), "{noted}");
        let paused = with_note(&last, "abc1234", "main", "Paused.", None);
        assert!(posted(&paused).contains("Paused."), "{paused}");
        assert!(posted(&paused).contains("merge queue"), "{paused}");
        let stopped = render_stopped(&last, "abc1234", "main", "@a-reviewer", "https://x/r");
        let said = posted(&stopped);
        assert!(said.contains("stopped by @a-reviewer"), "{said}");
        assert!(said.contains("merge queue"), "{said}");
    }

    #[test]
    fn pause_note_keeps_the_checklist() {
        let lines = vec![(Mark::Waiting, "CI running: `Deploy`".to_string())];
        let last = render_status("abc1234", "main", &lines, None, None);
        let paused = with_note(&last, "abc1234", "main", "Paused.", None);
        assert!(paused.contains("CI running: `Deploy`"));
        assert!(paused.find("Paused.") < paused.find("Commit abc1234 into main."));
        assert!(paused.ends_with("every item is done."));
        assert!(!last.contains("<sub>"), "one size: no small print");
        // A comment written before keeps its footer below the note too.
        let old = format!(
            "{STATUS_MARKER}\n**Auto-merge**\n\n- ⏳ x\n\n<sub>Commit abc1234 into main.</sub>"
        );
        let n = with_note(&old, "abc1234", "main", "Paused.", None);
        assert!(n.find("Paused.") < n.find("Commit abc1234"));
        let fresh = with_note("", "abc1234", "main", "Paused.", None);
        assert!(fresh.starts_with(STATUS_MARKER) && fresh.contains("Paused."));
    }

    #[test]
    fn a_note_on_an_old_style_comment_keeps_its_checklist() {
        let old = format!(
            "{STATUS_MARKER}\n### 🚦 Auto-merge status — `abc1234` → `main`\n\n- ⏳ CI running: `Deploy`\n\n<sub>I merge automatically once every item is ✅. This comment updates in place.</sub>"
        );
        let paused = with_note(&old, "abc1234", "main", "Paused.", None);
        assert!(paused.contains("CI running: `Deploy`") && paused.contains("Paused."));
    }

    #[test]
    fn long_check_lists_are_capped() {
        let names: Vec<String> = (1..=10).map(|i| format!("c{i}")).collect();
        let out = code_list(&names);
        assert!(out.contains("`c8`"));
        assert!(!out.contains("`c9`"));
        assert!(out.ends_with("and 2 more"));
    }

    #[test]
    fn a_stop_survives_a_push_and_every_arming() {
        // The review of a new commit arms the gate with an empty chain: a
        // person's stop still holds, whatever the head.
        assert_eq!(tick("", "stopped-01", true), Tick::Stopped);
        // A tick of the loop that was running when the stop landed.
        assert_eq!(tick("01OLD", "stopped-01", true), Tick::Stopped);
        assert_eq!(tick("01OLD", "stopped-01", false), Tick::Superseded);
        // Re-armed by a person: the next arming starts a fresh chain.
        assert_eq!(tick("", "stopped-01", false), Tick::Start);
        assert_eq!(tick("01NEW", "01NEW", false), Tick::Continue);
        // A stopped gate is never woken by CI or reviews either.
        assert!(!common::merge_gate::wakes_on_ci(STATE_STOPPED));
        assert!(!common::merge_gate::wakes_on_review(STATE_STOPPED));
    }

    #[test]
    fn a_rearm_rechecks_every_key_on_the_current_head() {
        // Re-armed after a push: CoderHelm has no verdict on the new head
        // yet, so the gate waits for its review even with CI green and a
        // person's approval in.
        let mut v = view();
        v.bot_verdict = None;
        v.ci = Some(green());
        let d = decide_gate(&v);
        assert_eq!(d.action, Action::WaitForPeople);
        assert!(d
            .lines
            .iter()
            .any(|(m, l)| *m == Mark::Waiting && l.contains("CoderHelm's review")));
        // CoderHelm approved, but the person's approval is missing.
        let mut v = view();
        v.approvals = Approvals::default();
        v.ci = Some(green());
        assert_eq!(decide_gate(&v).action, Action::WaitForPeople);
        // Both keys in but CI failing: blocked, not merged.
        let mut v = view();
        v.ci = Some(CheckSummary {
            failing: vec!["build".into()],
            ..Default::default()
        });
        assert_eq!(decide_gate(&v).action, Action::BlockedOnCi);
        // Only everything in and green merges.
        let mut v = view();
        v.ci = Some(green());
        assert_eq!(decide_gate(&v).action, Action::Merge);
    }

    #[test]
    fn an_open_gate_shows_how_to_stop_it() {
        let lines = vec![(Mark::Waiting, "CI running: `build`".to_string())];
        let url = "https://app.example.com/reviewer/pr?repo=your-team/web&pr=7&do=stop";
        let body = render_status("abc1234", "main", &lines, None, Some(url));
        assert!(body.contains(&format!("[Stop auto-merge]({url})")));
        assert!(body.contains("`@coderhelm stop auto-merge`"));
        // The link is no checklist line, and a note still goes above it.
        assert_eq!(common::merge_gate::checklist(&body).len(), 1);
        let paused = with_note(&body, "abc1234", "main", "Paused.", None);
        assert!(paused.find("Paused.") < paused.find("[Stop auto-merge]"));
        // A merged or closed PR has nothing to stop.
        assert!(!render_status("abc1234", "main", &lines, None, None).contains("Stop auto-merge"));
    }

    #[test]
    fn a_stopped_gate_says_who_and_how_to_rearm() {
        let lines = vec![
            (Mark::Done, "CoderHelm approved".to_string()),
            (Mark::Waiting, "CI running: `build`".to_string()),
        ];
        let last = render_status("abc1234", "main", &lines, None, Some("https://x/stop"));
        let url = "https://app.example.com/reviewer/pr?repo=your-team/web&pr=7&do=rearm";
        let body = render_stopped(&last, "abc1234", "main", "@a-reviewer", url);
        assert!(body.starts_with(STATUS_MARKER));
        assert!(body.contains("**Auto-merge** · stopped"));
        assert!(body.contains(&format!(
            "Auto-merge stopped by @a-reviewer · re-arm: comment `@coderhelm resume auto-merge` or [open in CoderHelm]({url})"
        )));
        assert!(!body.contains("Stop auto-merge"));
        assert!(!body.contains("Merges on its own"));
        // The checklist of this commit stays readable for the dashboard.
        assert_eq!(common::merge_gate::checklist(&body).len(), 2);
        // A stop carried to a new commit drops the old commit's checklist.
        let moved = render_stopped(&last, "def5678", "main", "@a-reviewer", url);
        assert!(common::merge_gate::checklist(&moved).is_empty());
        assert!(moved.contains("Commit def5678 into main."));
        // Same state, same bytes: the comment isn't rewritten.
        assert_eq!(
            body,
            render_stopped(&last, "abc1234", "main", "@a-reviewer", url)
        );
    }
}
