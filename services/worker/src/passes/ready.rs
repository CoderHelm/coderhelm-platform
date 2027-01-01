//! Whether a finished run's pull request leaves draft, decided in one place.
//!
//! A run finished with CI green and CoderHelm's review approving. Its pull
//! request stayed a draft: CoderHelm's own sandbox checks had failed on that
//! head, the mark-ready step returned without a word, and the run page said
//! "completed". The same day, mark-ready messages that hit GitHub's rate
//! limit were logged once and dropped, and five more pull requests were
//! never marked ready. Two mark-ready paths each carried their own list of
//! holds, and every hold was silent.
//!
//! The rules:
//!
//! - [`decide`] is the one decision, and every way a pull request is marked
//!   ready goes through [`settle`]: the run's own completion
//!   (`resume::mark_pr_ready`), the mark-ready message (CI passed, a
//!   failing-test fix's recheck), an end-to-end proof that held, and the
//!   sweep. It answers [`Decision::Ready`], [`Decision::Held`] with named
//!   reasons, or [`Decision::Wait`] with what it waits for.
//! - CoderHelm defaults to progress. Its own sandbox failures and
//!   verification checklist items (all about tests, none a correctness,
//!   security or data-loss finding) don't keep the draft once the
//!   repository's CI is green on the head and CoderHelm's review approved
//!   it: the pull request is marked ready with them listed under Open items.
//!   What a person must decide keeps it a draft: security items, planned
//!   work not done, a check the change didn't pass, CoderHelm's own open
//!   review findings, a stacked change asking for a look, a person putting
//!   it back to draft, a failing-test fix that loosens a test, and redirect
//!   or link checks that fail now.
//! - A hold is never silent. It is logged at warn with the reasons, written
//!   at the top of the description, and recorded on the run
//!   (`common::draft_hold`). A hold a person must act on sets the run to
//!   `needs_input` with what to do, so the run never reads as plain
//!   "completed" while its pull request is held.
//! - Marking ready can't be lost. GitHub refusing for a while (its rate
//!   limit, a 5xx, a timeline it can't serve) sends the decision again after
//!   GitHub's reset, up to `common::github_wait::MAX_WAITS` tries; the last
//!   refusal is recorded on the run like a hold.
//! - [`sweep`] finds finished runs whose pull request is still a draft with
//!   no recorded reason, and decides again: it marks the pull request ready
//!   or records why not. A person's draft and a closed pull request are
//!   respected.
//! - A hold is only as current as the code that wrote it. When the pull
//!   request is held on a check line other code than the code running now
//!   wrote ([`recheck_due`]), the run checks it again on the head in a fresh
//!   step (`recheck`), once per code version, and the pull request waits for
//!   that instead of staying held on the old line. What the checks find then
//!   decides, here, as always.
//! - A draft never waits on checks that skip drafts. A failing-test fix once
//!   stayed a draft for twelve hours waiting for its staging deploy and
//!   end-to-end checks, which in that repository run only on a pull request
//!   that isn't a draft: draft, so skipped, so still a draft. When the proof
//!   a decision waits on (the failing-test fix's checks, an end-to-end fix's
//!   repeat runs) is skipped on the draft because its workflow skips drafts
//!   (`skipped_checks`), the pull request is marked ready so they run
//!   ([`Decision::Proving`]); the description says it is still being proven
//!   until they pass, and if they fail it is held with the reason. Checks
//!   skipped for a label CoderHelm can't add are a hold with that one
//!   action, never a wait.
//! - Every wait is bounded: one whose reason hasn't changed on the same head
//!   for `common::draft_hold::WAIT_LIMIT_SECS` becomes a hold that names what
//!   didn't happen.
//! - A hold never promises work nothing queued. A finished run's pull
//!   request once stayed a draft for days on "CoderHelm fixes them in its
//!   review rounds" after its run had spent its fix budget: no round ever
//!   ran. CoderHelm's own open review findings on a finished run's draft
//!   are CoderHelm's to finish (`resume::queue_own_review_round`): a round
//!   no review has read yet sends the same head back to review, otherwise a
//!   review-fix round is queued while the ledger has an approach left, and
//!   the pull request waits for it ("CoderHelm is fixing N findings from its
//!   review"). What is left after every approach is listed as CoderHelm's
//!   note and the pull request goes ready; no CoderHelm limit holds it for a
//!   person. Every other hold says only what CoderHelm does when something
//!   is queued to do it.

use common::run_ending::EndWrite;
use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::draft_hold::{DraftHold, Kind, Reason};
use common::run_status::EndedValues;
use common::run_wait::NeedsInput;
use tracing::{error, info, warn};

use super::feature::FeatureHold;
use super::test_fix::Hold as TestHold;
use super::{attr_n, attr_s};
use crate::clients::github::GitHubClient;
use crate::models::{MarkReadyMessage, WorkerMessage};
use crate::WorkerState;

/// Around the description's draft status, at its very top.
pub const STATUS_START: &str = "<!-- coderhelm:draft-status -->";
pub const STATUS_END: &str = "<!-- /coderhelm:draft-status -->";

/// GitHub requests one sweep decision may make (the pull request, its
/// timeline, CI, the description, the mark-ready): a decision isn't started
/// with less than this left of the sweep's budget.
pub const SWEEP_DECISION_REQUESTS: u64 = 15;

/// A held pull request is decided again this long after the last decision
/// (the sweep): a person may have dealt with it without a push.
pub const RECHECK_HELD_SECS: i64 = 3600;
/// The sweep looks at runs finished this recently.
pub const SWEEP_WINDOW_DAYS: i64 = 14;
/// Decisions one sweep makes at most; the rest wait for the next sweep.
pub const SWEEP_MAX_DECISIONS: usize = 40;
/// The longest delay one SQS message carries.
const MAX_DELAY_SECS: u64 = common::github_wait::MAX_HOP_SECS;
/// The first wait after a refusal that named no reset.
const BASE_RETRY_SECS: u64 = 60;

// ── the decision ────────────────────────────────────────────────────────

/// Where the repository's own CI stands on the head (CoderHelm's own checks
/// left out).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Ci {
    pub green: bool,
    /// Why it isn't green, in plain words; empty when green.
    pub why: String,
}

/// An end-to-end fix or new test's repeat-run proof.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum E2e {
    /// Not such a pull request, or proven.
    #[default]
    None,
    /// Its repeat runs are going.
    Running,
    /// The fix loosened the test or its repeat runs failed.
    Refused,
}

/// What [`decide`] reads, gathered from GitHub and the records.
#[derive(Debug, Clone, Default)]
pub struct Facts {
    pub closed: bool,
    pub draft: bool,
    pub body: String,
    pub title: String,
    /// An end-to-end fix or generated test whose repeat runs proved it.
    pub proven: bool,
    pub e2e: E2e,
    /// A person put it back to draft (their login).
    pub put_back_by: Option<String>,
    /// Redirect and link checks failing now.
    pub links_blocking: Vec<String>,
    /// The failing-test fix's own ready check; `None` for any other pull
    /// request.
    pub test_fix: Option<TestHold>,
    /// What CoderHelm's own feature checks still find on the head.
    pub feature: Option<FeatureHold>,
    pub ci: Ci,
    /// CoderHelm's review verdict on the head is APPROVE.
    pub approved: bool,
    /// CoderHelm has no finished review of the head (read, not a failed
    /// read): an approval the decision needs can only come from a review
    /// that is queued now ([`wants_review`]).
    pub review_missing: bool,
    /// The reviewer is off for the repository: no review, so no approval,
    /// ever comes.
    pub reviewer_off: bool,
    /// The pull request's head commit; empty when not read.
    pub head: String,
    /// Checks the proof waits on that were skipped on this draft and run
    /// once it is marked ready (an end-to-end fix's; the failing-test fix
    /// reports its own in [`TestHold::RunsWhenReady`]).
    pub runs_when_ready: Vec<String>,
    /// The run's last recorded hold, to bound a wait that doesn't change.
    pub prior: Option<DraftHold>,
    /// A review-fix round for CoderHelm's own open review findings is
    /// queued or running on this head (`resume::queue_own_review_round`):
    /// the findings are a wait, not a hold.
    pub own_fixing: bool,
    /// When it is decided; a wait is bounded against it.
    pub now: Option<chrono::DateTime<chrono::Utc>>,
    /// A security fix's pull request (its description carries the security
    /// marker): it leaves draft only once the repository's CI passes.
    pub security: bool,
    /// Its CI fix loop found its failing checks aren't this change's
    /// (`common::ci_unrelated::not_ours`: red on the base branch too, or an
    /// unrelated test).
    pub red_on_base: bool,
    /// The head's preview (`preview::advance`): a web change is ready only
    /// once its preview deploy and end-to-end checks passed on it, and only
    /// with an end-to-end spec when the repository has a suite.
    pub preview: Option<common::preview::State>,
    /// Each ticket criterion's end-to-end test run on staging and on the
    /// preview (`e2e_proof`).
    pub two_way: super::e2e_proof::Standing,
    /// Places the diff ships a placeholder or stub in place of real code
    /// (`common::stub_check`), one line each.
    pub stubs: Vec<String>,
    /// The diff couldn't be listed to look for placeholders: the draft
    /// waits for the next read, never offered unread.
    pub diff_unread: bool,
    /// Repositories of the run's plan still owed (`common::plan_repos`):
    /// the pull requests are offered for review together, once each part
    /// is built and linked.
    pub plan_owed: Vec<String>,
    /// The pull request is one of two attempts at the ticket and the pair has
    /// not chosen it (`two_attempts`): only the attempt that is kept is
    /// marked ready.
    pub pair_hold: Option<String>,
    /// The pull request carries the attempt label.
    pub attempt_labelled: bool,
}

/// Why the pull request can't be offered for review yet, whatever else is
/// true: the run's plan still owes another repository, or the diff ships a
/// placeholder in place of what the ticket needs. `None` when neither.
/// [`decide`] never marks ready over it, and [`make_ready`] refuses it
/// before GitHub is asked.
pub fn offer_blocked(f: &Facts) -> Option<String> {
    if let Some(why) = &f.pair_hold {
        return Some(why.clone());
    }
    if !f.plan_owed.is_empty() {
        return Some(format!(
            "the rest of the plan is still being built in {}; the pull requests are offered for review together, linked",
            f.plan_owed.join(" and ")
        ));
    }
    if !f.stubs.is_empty() {
        return Some(format!(
            "it ships a placeholder in place of code the ticket needs, and CoderHelm replaces it first: {}",
            f.stubs.join("; ")
        ));
    }
    if f.diff_unread {
        return Some(
            "its changed files couldn't be read to check it ships no placeholder; CoderHelm reads them again on the next pass"
                .into(),
        );
    }
    None
}

/// What a draft waits for while its criteria are proven both ways.
pub const TWO_WAY_WAIT: &str =
    "each ticket criterion's end-to-end test runs on staging (where it must fail) and on the preview (where it must pass)";

/// What a change a person sees waits on while it has no end-to-end spec in
/// a repository with a suite: CoderHelm writes it in its next round, so it
/// is CoderHelm's own wait (bounded like every wait), never a person's hold.
pub const E2E_WAIT: &str =
    "the change alters what a person sees, so CoderHelm writes its end-to-end spec and runs it on the preview";

/// What a draft waits for while its preview checks run.
pub const PREVIEW_WAIT: &str =
    "the preview deploy and its end-to-end checks are running on this head";

impl Ci {
    /// A check failed on the head (not merely running or missing).
    pub fn failing(&self) -> bool {
        !self.green && self.why.starts_with("CI fails")
    }
    /// Checks are still running on the head.
    pub fn running(&self) -> bool {
        !self.green && self.why.starts_with("CI is still running")
    }
}

/// Marks a ready pull request's description as still being proven.
pub const PROVING_MARK: &str = "<!-- coderhelm:proving -->";

/// Whether CoderHelm marked the pull request ready while it is still being
/// proven (its description says so).
pub fn is_proving(body: &str) -> bool {
    body.contains(PROVING_MARK)
}

/// What the description and the run say while CoderHelm's review of the
/// head, which the decision waits for, runs.
pub const REVIEWING_WHY: &str = "CoderHelm is reviewing this head; once the review approves and \
                                 the repository's CI is green, it is marked ready";

/// Whether the decision needs CoderHelm's approval on the head and no review
/// of it exists, so one is queued (once per head). Without it, a draft whose
/// hand-off review never ran waited on an approval nobody would give, at
/// every sweep.
pub fn wants_review(f: &Facts) -> bool {
    !f.closed
        && f.pair_hold.is_none()
        && f.draft
        && f.put_back_by.is_none()
        && f.feature.is_some()
        && !f.approved
        && f.review_missing
        && !f.reviewer_off
}

/// What happens to the pull request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// Mark it ready (or it is already). `open` goes under Open items: what
    /// CoderHelm's own checks found that doesn't hold the draft.
    Ready { open: Vec<String> },
    /// It stays a draft until a person deals with each reason.
    Held { reasons: Vec<Reason> },
    /// It stays a draft while something settles by itself; CoderHelm
    /// decides again on its own (`until` epoch seconds, when known).
    Wait { why: String, until: Option<u64> },
    /// A person closed it: nothing to mark, and it is never reopened.
    Closed,
    /// Marked ready (or kept ready) while it is still being proven: the
    /// checks that test it skip drafts, so they run only once it is ready.
    /// With no `reasons` it waits for them (`why`); with reasons they
    /// failed or can't run, and a person deals with each.
    Proving { why: String, reasons: Vec<Reason> },
    /// A wait stalled on this head: CoderHelm takes its own next action
    /// (its checks run again on the head in a fresh step) and waits again,
    /// `attempt` of [`MAX_STALL_RETRIES`].
    Retry { why: String, attempt: u32 },
}

/// Times CoderHelm acts on a wait that stalled on the same head before
/// what it waits for is listed as its note and the pull request goes ready.
pub const MAX_STALL_RETRIES: u32 = 2;

/// How a CoderHelm-side reason is listed on a pull request that goes ready.
pub const NOTE_PREFIX: &str = "CoderHelm's note: ";

/// What a stalled wait becomes ([`stalled`]).
#[derive(Debug, Clone, PartialEq, Eq)]
enum Stall {
    /// CoderHelm acts again ([`Decision::Retry`]).
    Retry { why: String, attempt: u32 },
    /// Its attempts are spent: listed as its note on a ready pull request.
    Note(String),
}

/// A preview check as a hold names it: `` `name` what ([run](url)) ``.
fn linked_check(c: &common::preview::CheckResult, what: &str) -> String {
    let name = c.name.replace('`', "'");
    if c.url.starts_with("https://") {
        format!("`{name}` {what} ([run]({}))", c.url)
    } else {
        format!("`{name}` {what}")
    }
}

fn check_names(v: &[String]) -> String {
    v.iter()
        .map(|n| format!("`{n}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// What a wait becomes once it stalled on this head
/// (`DraftHold::stalled`), or `None` while it may still settle. Never a
/// person's to-do: CoderHelm acts again, and once its attempts are spent
/// what it waited for is its note on a ready pull request. A stalled wait
/// once became "Look at why it didn't happen ... or mark it ready
/// yourself" after two hours.
fn stalled(f: &Facts, why: &str) -> Option<Stall> {
    let (prior, now) = (f.prior.as_ref()?, f.now?);
    if !prior.stalled(why, &f.head, now) {
        return None;
    }
    let tried = if prior.head == f.head {
        prior.retried
    } else {
        0
    };
    if tried < MAX_STALL_RETRIES {
        return Some(Stall::Retry {
            why: why.trim().trim_end_matches('.').to_string(),
            attempt: tried + 1,
        });
    }
    Some(Stall::Note(format!(
        "{}; it hadn't changed in {} hours on this head after CoderHelm ran its checks again {} \
         times",
        why.trim().trim_end_matches('.'),
        common::draft_hold::WAIT_LIMIT_SECS / 3600,
        tried
    )))
}

/// The open item a CoderHelm-side reason becomes on a ready pull request.
pub fn note_line(what: &str) -> String {
    format!("{NOTE_PREFIX}{}", what.trim().trim_end_matches('.'))
}

/// Whether a reason needs a person: only one on the human-only list.
pub fn needs_person(r: &Reason) -> bool {
    r.human_only().is_some()
}

/// The reasons the description itself holds the draft for, each with what a
/// person can do. Every one of these is something a person must decide or
/// fix, so each stays a hold (see the module's rules).
#[cfg(test)]
pub fn body_holds(body: &str) -> Vec<Reason> {
    body_holds_on(body, false)
}

/// [`body_holds`] with the repository's CI where it stands on the head: a
/// check CoderHelm's own tools couldn't run is settled once CI is green, so it
/// no longer holds (`proof::holds_blocked_on`).
pub fn body_holds_on(body: &str, ci_green: bool) -> Vec<Reason> {
    let mut out = Vec::new();
    // Security: never shipped over without a person. Nothing runs the
    // security audit again once the run is over, so a person settles each.
    if super::proof::holds_security_items(body) {
        out.push(Reason::new(
            "Security items are open under Open items",
            "Fix them on this branch, then delete each security line once a person has checked \
             it.",
        ));
    }
    // The change doesn't yet do what the ticket asked: correctness. The
    // run's planned-work rounds are over by the time this is decided for a
    // finished run, and nothing queues another.
    if super::proof::holds_unfinished(body) {
        out.push(Reason::new(
            "Planned work is not done yet (listed under Not finished)",
            "Each item there says why it was deferred; CoderHelm finishes it on this branch when a comment asks, or the section goes if the work isn't needed.",
        ));
    }
    // A change the plan puts in another connected repository has no pull
    // request: the work is not finished (`common::plan_repos::missing_prs`).
    if let Some(first) = common::plan_repos::elsewhere_lines(body).first() {
        out.push(Reason::new(
            first.clone(),
            "The run page says why that pull request isn't open yet. Once it is, or the change isn't needed, the line comes out and this pull request is offered for review.",
        ));
    }
    // A check that would once have stopped the pull request (carried-over
    // commits, missing registrations, a migration that can't be released
    // safely, redirects): a named, checked problem.
    if super::proof::holds_blocked_on(body, ci_green) {
        out.push(Reason::new(
            "A check the change didn't pass is listed under Open items",
            "Fix it on this branch, or delete that line once a person has dealt with it.",
        ));
    }
    // Correctness findings of CoderHelm's own review, not yet fixed: a
    // person's, unless a round is queued for them ([`decide`]).
    if let Some(r) = own_review_reason(body) {
        out.push(r);
    }
    // An infrastructure fix the replacement guard gave up on: it would
    // replace or destroy a resource that holds data.
    if let Some(why) = common::infra_vuln::guard::hold(body) {
        // Replacing or destroying a resource that holds data is hard to
        // reverse: a person's decision.
        out.push(Reason::person(
            common::handback::HumanOnly::ProductDecision,
            why,
            "Correct the lines named at the top of the description on this branch, then remove that section and mark the pull request ready; or apply the update with the runbook on the finding.",
        ));
    }
    // A stacked change asks a person to look first.
    if let Some(why) = super::stack::hold(body) {
        // The change it builds on is someone else's to settle first.
        out.push(Reason::person(
            common::handback::HumanOnly::HeldByAnother,
            why,
            "Look at the change it builds on, then mark it ready.",
        ));
    }
    out
}

/// The hold for CoderHelm's own open review findings no queued round will
/// fix: what is open and what a person does, no CoderHelm work promised.
fn own_review_reason(body: &str) -> Option<Reason> {
    super::own_review::hold(body).map(|why| Reason::new(why, super::own_review::person_todo()))
}

/// The one decision. Pure, so every case is tested. Only a reason on the
/// human-only list keeps the draft for a person (`common::handback`):
/// every other reason, once CoderHelm's own attempts are spent, is listed
/// as its note and the pull request goes ready.
pub fn decide(f: &Facts) -> Decision {
    let d = finish(f, decide_raw(f));
    // Never offered for review over a placeholder or an unbuilt part of the
    // plan: a draft stays CoderHelm's wait (never a person's hold).
    match (offer_blocked(f), &d) {
        (Some(why), Decision::Ready { .. } | Decision::Proving { .. }) if f.draft => {
            Decision::Wait { why, until: None }
        }
        _ => d,
    }
}

/// What the decision's reasons come to: the human-only ones hold; the rest
/// are CoderHelm's notes on a ready pull request.
fn finish(f: &Facts, raw: Decision) -> Decision {
    let split = |reasons: Vec<Reason>| -> (Vec<Reason>, Vec<String>) {
        let (person, own): (Vec<Reason>, Vec<Reason>) = reasons.into_iter().partition(needs_person);
        (person, own.iter().map(|r| note_line(&r.what)).collect())
    };
    let base_open = || match (&f.feature, f.ci.green && f.approved) {
        (Some(h), true) => h.items(),
        _ => Vec::new(),
    };
    match raw {
        Decision::Held { reasons } => {
            let (person, notes) = split(reasons);
            if person.is_empty() {
                let mut open = base_open();
                open.extend(notes);
                Decision::Ready { open }
            } else {
                Decision::Held { reasons: person }
            }
        }
        Decision::Proving { why, reasons } if !reasons.is_empty() => {
            let (person, notes) = split(reasons);
            if person.is_empty() {
                let mut open = base_open();
                open.extend(notes);
                Decision::Ready { open }
            } else {
                Decision::Proving {
                    why,
                    reasons: person,
                }
            }
        }
        other => other,
    }
}

/// What holds the pull request before the human-only rule
/// ([`decide`]): every reason CoderHelm finds, each with its words. Tests
/// read the reasons here; what becomes of them is [`decide`]'s.
#[cfg(test)]
pub fn found(f: &Facts) -> Decision {
    decide_raw(f)
}

fn decide_raw(f: &Facts) -> Decision {
    if f.closed {
        return Decision::Closed;
    }
    let mut open = match (&f.feature, f.ci.green && f.approved) {
        (Some(h), true) => h.items(),
        _ => Vec::new(),
    };
    let proving = !f.draft && is_proving(&f.body);
    if !f.draft && !proving {
        return Decision::Ready { open };
    }
    // A person put it back to draft: their call, and nothing CoderHelm
    // decides undoes it.
    if let Some(who) = f.put_back_by.as_ref().filter(|_| f.draft) {
        return Decision::Held {
            reasons: vec![Reason::person(
                common::handback::HumanOnly::PersonAction,
                format!("`{who}` put it back to draft"),
                "It stays a draft until a person marks it ready; CoderHelm doesn't undo that.",
            )],
        };
    }
    let mut reasons = body_holds_on(&f.body, f.ci.green);
    // A round queued for CoderHelm's own findings settles them by itself:
    // a wait (bounded like every wait), not a person's hold.
    let mut wait: Option<String> = None;
    if f.own_fixing {
        if let Some(own) = own_review_reason(&f.body) {
            reasons.retain(|r| r != &own);
            wait = Some(super::own_review::fixing_why(
                super::own_review::listed(&f.body).len(),
            ));
        }
    }
    // Redirects and links the change adds that fail when checked now: a
    // named, checked correctness problem a reader would hit.
    if !f.links_blocking.is_empty() {
        reasons.push(Reason::new(
            format!(
                "The redirect and link checks fail now: {}",
                f.links_blocking.join("; ")
            ),
            "Fix them on this branch; the checks run again on the next push and when the pull \
             request is marked ready.",
        ));
    }
    // A wait on CI proof (the failing-test fix's checks, an end-to-end
    // fix's repeat runs), and the checks of it that skip drafts.
    let mut proof_wait: Option<String> = None;
    let mut runs_when_ready = f.runs_when_ready.clone();
    match &f.test_fix {
        // A "fix" that loosens the test can hide the bug: a person decides.
        Some(TestHold::Refused(why)) => reasons.push(Reason::new(
            format!("This failing-test fix stays a draft: {why}"),
            "Change the fix so the test isn't loosened, or mark it ready yourself if the change \
             is right.",
        )),
        Some(TestHold::GaveUp(why)) => reasons.push(Reason::new(
            format!("This failing-test fix never cleared its ready check: {why}"),
            "Run the affected test on the branch and mark it ready yourself, or push a fix.",
        )),
        // Checks only a person can start (a label the app may not add, a
        // trigger the workflow doesn't offer CoderHelm): missing access.
        Some(TestHold::Untriggered { what, todo }) => reasons.push(Reason::person(
            common::handback::human_only_in(todo)
                .unwrap_or(common::handback::HumanOnly::MissingAccess),
            format!("This failing-test fix can't be proven yet: {what}"),
            todo,
        )),
        Some(TestHold::Failed(why)) => reasons.push(Reason::new(
            format!("This failing-test fix isn't proven: {why}"),
            "Push a fix to the branch (CoderHelm decides again on the push), or close the pull \
             request if the fix is wrong.",
        )),
        Some(TestHold::RunsWhenReady(checks)) => runs_when_ready.extend(checks.iter().cloned()),
        Some(TestHold::Wait(why)) => {
            proof_wait = Some(format!("this failing-test fix waits: {why}"))
        }
        Some(TestHold::Go) | None => {}
    }
    match f.e2e {
        E2e::Refused => reasons.push(Reason::new(
            "The end-to-end fix was refused: it loosened the test, or its repeat runs failed \
             (the comment on the pull request says which)",
            "Push a fix that makes the test pass without loosening it, or close the pull request.",
        )),
        E2e::Running => {
            proof_wait.get_or_insert_with(|| "its repeat runs are going".to_string());
        }
        E2e::None => {
            if !f.proven && super::resume::is_e2e_proof_pr(&f.title) {
                proof_wait.get_or_insert_with(|| {
                    "it is an end-to-end fix or new test, which leaves draft once its repeat \
                     runs prove it"
                        .to_string()
                });
            }
        }
    }
    // A web change: its preview checks are proof like any other, and a
    // visible change needs its end-to-end spec.
    if let Some(p) = f
        .preview
        .as_ref()
        .filter(|p| f.head.is_empty() || p.head == f.head)
    {
        use common::preview::{Outcome as PvOutcome, Stage};
        if p.e2e_required && !p.e2e_covered {
            proof_wait.get_or_insert_with(|| E2E_WAIT.to_string());
        }
        // Each criterion proven both ways before it is done: a test that
        // passes on staging too, or fails on the preview, is the coder's.
        match &f.two_way {
            // Only a change that requires an end-to-end test owes the proof.
            // A wait for something not required never ends, so it is never
            // made, and a hold already kept for it is released by the next
            // decision (the sweep decides held drafts after a release).
            super::e2e_proof::Standing::Pending if p.e2e_required => {
                proof_wait.get_or_insert_with(|| TWO_WAY_WAIT.to_string());
            }
            super::e2e_proof::Standing::Pending => {}
            super::e2e_proof::Standing::Fixing(n) => {
                wait.get_or_insert_with(|| {
                    format!(
                        "CoderHelm is fixing {n} criterion test(s) the two-way proof sent back (a test that passes on staging too, fails on the preview, or is missing)"
                    )
                });
            }
            super::e2e_proof::Standing::Done(notes) => {
                open.extend(notes.iter().map(|n| note_line(n)));
            }
            super::e2e_proof::Standing::None => {}
        }
        match p.stage {
            Stage::Failed => {
                // A failing check CI's hold already names isn't held twice.
                let named_by_ci = |n: &str| f.ci.failing() && f.ci.why.contains(&format!("`{n}`"));
                let failed: Vec<&common::preview::CheckResult> = p
                    .checks
                    .iter()
                    .filter(|c| c.outcome == PvOutcome::Failed)
                    .collect();
                let fixable: Vec<String> = failed
                    .iter()
                    .filter(|c| !c.no_jobs && !named_by_ci(&c.name))
                    .map(|c| c.name.clone())
                    .collect();
                if failed.is_empty() {
                    reasons.push(Reason::new(
                        "The preview checks failed",
                        "CoderHelm fixes the cause like any failing check and pushes; the preview runs again on the new head.",
                    ));
                }
                if !fixable.is_empty() {
                    let deploy = fixable.iter().all(|n| {
                        p.covers.iter().any(|c| {
                            !c.label.is_empty()
                                && common::preview::is_covering(std::slice::from_ref(c), n)
                        })
                    });
                    reasons.push(Reason::new(
                        format!(
                            "The {} checks failed: {}",
                            if deploy { "deploy label's" } else { "preview" },
                            check_names(&fixable)
                        ),
                        "CoderHelm fixes the cause like any failing check and pushes; the preview runs again on the new head.",
                    ));
                }
                let unstarted: Vec<String> = failed
                    .iter()
                    .filter(|c| c.no_jobs)
                    .map(|c| linked_check(c, "failed to start"))
                    .collect();
                if !unstarted.is_empty() {
                    // The workflow's setup (its secrets, permissions, the
                    // environment it deploys to) is what CoderHelm can't reach.
                    reasons.push(Reason::person(
                        common::handback::HumanOnly::MissingAccess,
                        format!(
                            "The deploy label's workflow didn't pass on this head: {}",
                            unstarted.join(", ")
                        ),
                        "No job ran, so there is nothing on this branch to fix: the workflow's \
                         setup in the repository (its secrets, permissions or the environment it \
                         deploys to) stopped it. Re-run the workflow once that is right; the pull \
                         request leaves draft once it passes.",
                    ));
                }
            }
            Stage::Approval => {
                let held: Vec<&common::preview::CheckResult> = p
                    .checks
                    .iter()
                    .filter(|c| c.outcome == PvOutcome::Waiting)
                    .collect();
                let envs: Vec<String> = held
                    .iter()
                    .filter(|c| !c.environment.is_empty())
                    .map(|c| format!("`{}`", c.environment.replace('`', "'")))
                    .collect();
                let todo = if !envs.is_empty() && envs.len() == held.len() {
                    format!(
                        "Approve the deployment to {} on the workflow run; the pull request leaves \
                         draft once the checks pass.",
                        envs.join(", ")
                    )
                } else {
                    "Approve the waiting deployment on the workflow run; the pull request leaves \
                     draft once the checks pass."
                        .to_string()
                };
                reasons.push(Reason::person(
                    common::handback::HumanOnly::Approval,
                    format!(
                        "A check is waiting for an environment's approval: {}",
                        held.iter()
                            .map(|c| linked_check(c, "waiting for an approval"))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                    todo,
                ));
            }
            Stage::Triggered | Stage::Deploying => {
                let not_run: Vec<String> = p
                    .draft_gated
                    .iter()
                    .filter(|g| {
                        !p.checks
                            .iter()
                            .any(|c| &c.name == *g && c.outcome != PvOutcome::Skipped)
                    })
                    .cloned()
                    .collect();
                if f.draft && !not_run.is_empty() {
                    runs_when_ready.extend(not_run);
                } else {
                    proof_wait.get_or_insert_with(|| PREVIEW_WAIT.to_string());
                }
            }
            _ => {}
        }
    }
    // A security fix leaves draft on green CI only.
    let (sec_hold, sec_wait) = security_ci(f);
    if let Some(r) = sec_hold {
        reasons.push(r);
    }
    if let Some(w) = sec_wait {
        proof_wait.get_or_insert(w);
    }
    // Every other pull request too (`outcome`): never ready with a failing
    // check, never ready while one runs. CoderHelm's own findings already
    // name CI in their reason, so they aren't said twice.
    if !f.security && f.feature.is_none() {
        let (ci_hold, ci_wait) = repo_ci(f);
        if let Some(r) = ci_hold {
            reasons.push(r);
        }
        if let Some(w) = ci_wait {
            proof_wait.get_or_insert(w);
        }
    }
    // CoderHelm's own sandbox and checklist findings weigh against the
    // repository's CI and the review: with both green they are open items
    // on a ready pull request, never a hold by themselves.
    if let Some(h) = &f.feature {
        // CI is green and the one thing missing is CoderHelm's own review,
        // which is queued now: that settles by itself, so it is a wait,
        // never a hold that names nothing a person can do.
        let reviewing = f.review_missing && !f.reviewer_off && !f.approved;
        if f.ci.green && reviewing {
            wait.get_or_insert_with(|| REVIEWING_WHY.to_string());
        } else if !(f.ci.green && f.approved) {
            let mut not_yet = Vec::new();
            if !f.ci.green {
                not_yet.push(if f.ci.why.is_empty() {
                    "the repository's CI isn't green on this head".to_string()
                } else {
                    f.ci.why.clone()
                });
            }
            if !f.approved {
                not_yet.push(if reviewing {
                    "CoderHelm is reviewing this head".to_string()
                } else if f.reviewer_off && f.review_missing {
                    "CoderHelm's reviewer is off for this repository, so no approval comes"
                        .to_string()
                } else {
                    "CoderHelm's review hasn't approved this head".to_string()
                });
            }
            let n = h.items().len();
            reasons.push(Reason::new(
                format!(
                    "CoderHelm's own checks still find {n} {} on this head ({}), and {}",
                    if n == 1 { "item" } else { "items" },
                    h.items().join("; "),
                    not_yet.join(", and ")
                ),
                "CoderHelm marks it ready once CI is green and its review approves, with these \
                 listed as open items.",
            ));
        }
    }
    if !reasons.is_empty() {
        if proving {
            return Decision::Proving {
                why: String::new(),
                reasons,
            };
        }
        return Decision::Held { reasons };
    }
    runs_when_ready.dedup();
    // The proof it waits on skips drafts: waiting on the draft is waiting
    // forever, so it is marked ready for them (CoderHelm's own review, when
    // that is what the draft waits for, comes first).
    if f.draft && !runs_when_ready.is_empty() && wait.is_none() {
        return Decision::Proving {
            why: format!(
                "{} run only on a pull request that isn't a draft, so it was marked ready for \
                 them",
                check_names(&runs_when_ready)
            ),
            reasons: Vec::new(),
        };
    }
    if proving {
        return match proof_wait.or(wait) {
            Some(why) => match stalled(f, &why) {
                Some(Stall::Retry { why, attempt }) => Decision::Retry { why, attempt },
                Some(Stall::Note(note)) => {
                    let mut open = open;
                    open.push(note_line(&note));
                    Decision::Ready { open }
                }
                None => Decision::Proving {
                    why,
                    reasons: Vec::new(),
                },
            },
            None => Decision::Ready { open },
        };
    }
    if let Some(why) = wait.or(proof_wait) {
        match stalled(f, &why) {
            Some(Stall::Retry { why, attempt }) => return Decision::Retry { why, attempt },
            Some(Stall::Note(note)) => {
                let mut open = open;
                open.push(note_line(&note));
                return Decision::Ready { open };
            }
            None => return Decision::Wait { why, until: None },
        }
    }
    Decision::Ready { open }
}

/// Whether a held pull request is checked again before its hold is
/// recorded: a check line written by code other than `version` holds it
/// (see `recheck`). Never for a pull request a person put back to draft, or
/// one that isn't held.
pub fn recheck_due(f: &Facts, d: &Decision, version: &str) -> bool {
    matches!(d, Decision::Held { .. } | Decision::Ready { .. })
        && f.draft
        && !f.closed
        && f.put_back_by.is_none()
        && super::proof::holds_on_other_version(&f.body, f.ci.green, version)
}

/// What the description says while the checks run again.
pub const RECHECK_WHY: &str = "CoderHelm's checks run again on this head: the check listed under                                Open items was written by an earlier version of them";

/// The description's draft status for a decision; empty when it is ready.
pub fn status_section(d: &Decision) -> String {
    match d {
        Decision::Held { reasons } => {
            let items: Vec<String> = reasons.iter().map(|r| format!("- {}", r.line())).collect();
            format!(
                "{STATUS_START}\n**This pull request stays a draft.** CoderHelm finished its \
                 work and holds it on what is below, each with what settles it:\n{}\n{STATUS_END}",
                items.join("\n")
            )
        }
        Decision::Wait { why, .. } => format!(
            "{STATUS_START}\n**This pull request stays a draft for now:** {}. CoderHelm checks \
             again by itself and marks it ready when that is done.\n{STATUS_END}",
            why.trim().trim_end_matches('.')
        ),
        Decision::Proving { why, reasons } if reasons.is_empty() => format!(
            "{STATUS_START}\n{PROVING_MARK}\n**Marked ready so its checks run; it is still being \
             proven:** {}. Don't merge it yet: CoderHelm checks again by itself and removes this \
             note once they pass.\n{STATUS_END}",
            why.trim().trim_end_matches('.')
        ),
        Decision::Proving { reasons, .. } => {
            let items: Vec<String> = reasons.iter().map(|r| format!("- {}", r.line())).collect();
            format!(
                "{STATUS_START}\n{PROVING_MARK}\n**Marked ready so its checks run, and it isn't \
                 proven.** Don't merge it yet; it is held on what is below, each with what settles \
                 it:\n{}\n{STATUS_END}",
                items.join("\n")
            )
        }
        Decision::Retry { why, attempt } => format!(
            "{STATUS_START}\n**This pull request stays a draft for now:** {}, and that hadn't \
             changed in {} hours, so CoderHelm runs its checks on this head again (attempt {attempt} \
             of {MAX_STALL_RETRIES}). It marks it ready when that is done, with anything still \
             open listed as its note.\n{STATUS_END}",
            why.trim().trim_end_matches('.'),
            common::draft_hold::WAIT_LIMIT_SECS / 3600
        ),
        Decision::Ready { .. } | Decision::Closed => String::new(),
    }
}

/// The description once CoderHelm couldn't mark it ready after every try.
fn failed_section(why: &str) -> String {
    format!(
        "{STATUS_START}\n**This pull request should be ready, but CoderHelm couldn't mark it:** \
         {}. CoderHelm tries again within the hour.\n\
         {STATUS_END}",
        why.trim().trim_end_matches('.')
    )
}

/// The Open items lines for what CoderHelm's checks found on a pull request
/// it marked ready anyway, leaving out what the section already says.
pub fn open_item_lines(body: &str, open: &[String]) -> Vec<String> {
    let (owned, _) = super::completeness::take_owned(body);
    open.iter()
        .filter(|o| {
            let core = o
                .trim_start_matches("CoderHelm's sandbox check failed: ")
                .trim_start_matches("Verification checklist: ");
            // Already listed (with its old mark, or by the rules at the PR).
            !owned
                .open_items
                .lines()
                .any(|l| !l.contains(super::proof::READY_OPEN_MARK) && l.contains(core))
        })
        .map(|o| {
            if o.starts_with(NOTE_PREFIX) {
                return format!(
                    "- {}. CoderHelm finished what its own access reaches and lists this for the \
                     review; it doesn't keep the draft. {}",
                    o.trim().trim_end_matches('.'),
                    super::proof::READY_OPEN_MARK
                );
            }
            format!(
                "- {}. CI is green and the review approved, so this doesn't keep the draft: \
                 look at it before merging. {}",
                o.trim().trim_end_matches('.'),
                super::proof::READY_OPEN_MARK
            )
        })
        .collect()
}

/// The description with its draft status (and, when ready, the open items)
/// set for a decision. `None` when nothing changes.
pub fn body_for(body: &str, d: &Decision) -> Option<String> {
    let mut out = super::completeness::with_section(
        body,
        super::completeness::Section::DraftStatus,
        status_section(d),
    );
    if let Decision::Ready { open } = d {
        // A check CoderHelm's own tools couldn't run no longer holds once CI
        // is green (the only way a description with one reaches Ready): its
        // line goes, so the description doesn't say it still holds.
        if let Some(b) = super::proof::without_settled_blocked(&out, true) {
            out = b;
        }
        if let Some(b) = super::proof::with_marked_items(
            &out,
            super::proof::READY_OPEN_MARK,
            open_item_lines(&out, open),
        ) {
            out = b;
        }
    }
    (out != body).then_some(out)
}

// ── settling one pull request ───────────────────────────────────────────

/// One pull request to decide.
pub struct Ctx<'a> {
    pub state: &'a WorkerState,
    pub github: &'a GitHubClient,
    pub team_id: &'a str,
    pub owner: &'a str,
    pub repo: &'a str,
    pub pr: u64,
    /// The run whose pull request it is; looked up when empty.
    pub run_id: String,
    /// Squash before marking ready, under the first commit's message when
    /// true (the run's own completion). `None`: no squash.
    pub squash_keep_first: Option<bool>,
    /// The end-to-end proof passed (its repeat runs held).
    pub proven: bool,
    pub e2e: E2e,
    /// Tries GitHub refused so far.
    pub attempt: u32,
    /// The run's own completion decides (`resume::mark_pr_ready`): the run
    /// ends right after, so no fix round runs on its own review's findings
    /// (`own_review::run_ended`).
    pub finishing: bool,
}

impl<'a> Ctx<'a> {
    pub fn new(
        state: &'a WorkerState,
        github: &'a GitHubClient,
        team_id: &'a str,
        owner: &'a str,
        repo: &'a str,
        pr: u64,
    ) -> Self {
        Ctx {
            state,
            github,
            team_id,
            owner,
            repo,
            pr,
            run_id: String::new(),
            squash_keep_first: None,
            proven: false,
            e2e: E2e::None,
            attempt: 0,
            finishing: false,
        }
    }
}

/// GitHub didn't answer a read or the mark-ready the decision needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    /// What failed, in plain words.
    pub what: String,
    /// How long to wait before the next try.
    pub wait_secs: u64,
}

impl Refused {
    fn of(what: &str, e: &(dyn std::error::Error + 'static), attempt: u32) -> Self {
        let wait_secs = match crate::clients::github::outside_wait(e) {
            Some((_, w)) => w,
            None => backoff_secs(attempt),
        };
        // No GitHub token from CoderHelm's broker (a hybrid install): its
        // own reason, never "GitHub refused", and no sooner than the broker
        // is asked again.
        if let Some(b) = hosted_error(e) {
            let wait = common::hybrid::client::retry_after_secs(b, 1).max(wait_secs as i64);
            return Refused {
                what: format!("{what} (no GitHub token from CoderHelm: {})", b.code),
                wait_secs: wait as u64,
            };
        }
        let reason = match crate::clients::github::outside_wait(e) {
            Some((common::github_wait::Cause::RateLimit, _)) => "GitHub's rate limit",
            Some((common::github_wait::Cause::Outage, _)) => "GitHub not answering",
            None => "GitHub refused the request",
        };
        Refused {
            what: format!("{what} ({reason})"),
            wait_secs,
        }
    }
}

/// The broker's error inside `e`, when the GitHub token couldn't be had.
fn hosted_error<'a>(
    e: &'a (dyn std::error::Error + 'static),
) -> Option<&'a common::hybrid::client::CallError> {
    let mut cur = Some(e);
    while let Some(err) = cur {
        if let Some(c) = err.downcast_ref::<common::hybrid::client::CallError>() {
            return Some(c);
        }
        cur = err.source();
    }
    None
}

/// A refused mark-ready is logged as a warning on its first try only: the
/// tries after it (every few minutes while the PR stays a draft or GitHub
/// stays unreachable) repeat the same thing, so they are info.
pub fn refusal_is_news(attempt: u32) -> bool {
    attempt <= 1
}

/// The wait before try `attempt + 1` when GitHub named no reset: one minute,
/// doubling, at most one SQS delay.
pub fn backoff_secs(attempt: u32) -> u64 {
    BASE_RETRY_SECS
        .saturating_mul(1u64 << attempt.min(10))
        .min(MAX_DELAY_SECS)
}

/// What happened, for the caller's log and the tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Ready,
    Held,
    Waiting,
    /// Held on a check older code wrote: the run checks it again.
    Rechecking,
    /// Marked ready so its checks run; still being proven.
    Proving,
    Closed,
    /// Sent again for later (GitHub refused for a while).
    Retrying,
    /// Every try was refused; recorded on the run.
    GaveUp,
}

/// Decides one pull request and does what the decision says: marks it
/// ready, or records why it stays a draft on the description, the run and
/// the log. Never silent, never lost.
pub async fn settle(ctx: &Ctx<'_>) -> Outcome {
    if ctx.pr == 0 {
        return Outcome::Closed;
    }
    let run_id = if ctx.run_id.is_empty() {
        super::review_pr::lookup_run_by_pr(ctx.state, ctx.team_id, ctx.owner, ctx.repo, ctx.pr)
            .await
            .unwrap_or_default()
    } else {
        ctx.run_id.clone()
    };
    let pr_url = format!(
        "https://github.com/{}/{}/pull/{}",
        ctx.owner, ctx.repo, ctx.pr
    );
    let mut facts = match gather(ctx).await {
        Ok(f) => f,
        Err(r) => return retry_or_give_up(ctx, &run_id, &pr_url, r).await,
    };
    // One of two attempts at a ticket: only the one that is kept is offered,
    // and none is reviewed or marked ready before the pair is chosen.
    if !facts.closed {
        facts.pair_hold = super::two_attempts::ready_hold(ctx.state, ctx.team_id, &run_id).await;
        // A pull request whose run could not be found still carries its
        // label until the pair chooses it.
        if facts.pair_hold.is_none() && run_id.is_empty() && facts.attempt_labelled {
            facts.pair_hold = Some(
                "this is one of two attempts at the ticket, and only the one that is kept is marked ready"
                    .to_string(),
            );
        }
    }
    ask_for_review(ctx, &mut facts).await;
    offer_checks(ctx, &run_id, &mut facts).await;
    fix_own_findings(ctx, &run_id, &mut facts).await;
    if !run_id.is_empty() && !facts.closed {
        facts.prior = run_hold(ctx.state, ctx.team_id, &run_id)
            .await
            .and_then(|(_, h)| h);
    }
    facts.now = Some(chrono::Utc::now());
    let decision = decide(&facts);
    let on_head = |mut h: DraftHold| {
        h.head = facts.head.clone();
        h
    };
    match &decision {
        Decision::Closed => {
            info!(pr = ctx.pr, "PR is closed — not marking ready");
            record_settled(ctx.state, ctx.team_id, &run_id, "closed").await;
            Outcome::Closed
        }
        Decision::Held { .. } | Decision::Ready { .. }
            if recheck_due(&facts, &decision, super::proof::checks_version())
                && super::recheck::start(
                    ctx.state,
                    ctx.team_id,
                    &run_id,
                    ctx.pr,
                    &facts.body,
                    super::proof::checks_version(),
                )
                .await =>
        {
            info!(pr = ctx.pr, run_id = %run_id, "The PR's hold was written by older checks: checking it again");
            let wait = Decision::Wait {
                why: RECHECK_WHY.to_string(),
                until: None,
            };
            write_body(ctx, &facts.body, &wait).await;
            if let Some(h) = made_hold(
                Kind::Waiting,
                vec![Reason::new(RECHECK_WHY, "")],
                ctx.pr,
                &pr_url,
                common::wait_model::Required::decided(),
            ) {
                record_hold(ctx.state, ctx.team_id, &run_id, h).await;
            }
            Outcome::Rechecking
        }
        Decision::Ready { open } => {
            if facts.draft {
                info!(pr = ctx.pr, open = ?open, "Marking PR ready");
                if let Err(r) = make_ready(ctx, &facts).await {
                    return retry_or_give_up(ctx, &run_id, &pr_url, r).await;
                }
                info!(pr = ctx.pr, open = open.len(), "PR marked ready");
            } else {
                info!(pr = ctx.pr, "PR already not a draft");
            }
            write_body(ctx, &facts.body, &decision).await;
            record_settled(ctx.state, ctx.team_id, &run_id, "ready").await;
            Outcome::Ready
        }
        Decision::Held { reasons } => {
            let lines: Vec<String> = reasons.iter().map(Reason::line).collect();
            // The sweep decides a held pull request again every hour: the
            // same hold is said at warn once, then at info.
            let again = facts
                .prior
                .as_ref()
                .is_some_and(|p| p.kind == Kind::Held && &p.reasons == reasons);
            if again {
                info!(pr = ctx.pr, run_id = %run_id, reasons = ?lines, "The PR stays a draft (unchanged)");
            } else {
                warn!(pr = ctx.pr, run_id = %run_id, reasons = ?lines, "The PR stays a draft");
            }
            write_body(ctx, &facts.body, &decision).await;
            if let Some(h) = made_hold(
                Kind::Held,
                reasons.clone(),
                ctx.pr,
                &pr_url,
                common::wait_model::Required::decided(),
            ) {
                record_hold(ctx.state, ctx.team_id, &run_id, on_head(h)).await;
            }
            Outcome::Held
        }
        Decision::Wait { why, .. } => {
            info!(pr = ctx.pr, run_id = %run_id, why = %why, "The PR stays a draft for now");
            write_body(ctx, &facts.body, &decision).await;
            if let Some(mut h) = made_hold(
                Kind::Waiting,
                vec![Reason::new(why, "")],
                ctx.pr,
                &pr_url,
                required_for(why, &facts),
            ) {
                h = due_with_preview(h, &facts);
                // CoderHelm's attempts on this head carry over the wait.
                h.retried = carried_retries(facts.prior.as_ref(), &facts.head);
                record_hold(ctx.state, ctx.team_id, &run_id, on_head(h)).await;
            }
            Outcome::Waiting
        }
        Decision::Retry { why, attempt } => {
            // CoderHelm's own next action on a wait that stalled: its checks
            // run on the head again in a fresh step (once per attempt), and
            // the wait starts over. Never a person's to-do.
            let started = super::recheck::start(
                ctx.state,
                ctx.team_id,
                &run_id,
                ctx.pr,
                &facts.body,
                &format!("{}#stall{attempt}", super::proof::checks_version()),
            )
            .await;
            info!(pr = ctx.pr, run_id = %run_id, why = %why, attempt, started, "A wait stalled on this head: CoderHelm acts again");
            write_body(ctx, &facts.body, &decision).await;
            if let Some(mut h) = made_hold(
                Kind::Waiting,
                vec![Reason::new(
                    format!("CoderHelm acts again on a stalled wait ({why})"),
                    "",
                )],
                ctx.pr,
                &pr_url,
                required_for(why, &facts),
            ) {
                h.retried = *attempt;
                record_hold(ctx.state, ctx.team_id, &run_id, on_head(h)).await;
            }
            Outcome::Waiting
        }
        Decision::Proving { why, reasons } => {
            if facts.draft {
                info!(pr = ctx.pr, why = %why, "Marking PR ready so the checks that skip drafts run");
                if let Err(r) = make_ready(ctx, &facts).await {
                    return retry_or_give_up(ctx, &run_id, &pr_url, r).await;
                }
            }
            write_body(ctx, &facts.body, &decision).await;
            let (kind, reasons) = if reasons.is_empty() {
                info!(pr = ctx.pr, run_id = %run_id, why = %why, "The PR is ready and still being proven");
                (Kind::Waiting, vec![Reason::new(why, "")])
            } else {
                let lines: Vec<String> = reasons.iter().map(Reason::line).collect();
                warn!(pr = ctx.pr, run_id = %run_id, reasons = ?lines, "The PR was marked ready to be proven and isn't");
                (Kind::Held, reasons.clone())
            };
            if let Some(mut h) = made_hold(
                kind,
                reasons,
                ctx.pr,
                &pr_url,
                common::wait_model::Required::decided(),
            ) {
                h.ready = true;
                if kind == Kind::Waiting {
                    h = due_with_preview(h, &facts);
                }
                record_hold(ctx.state, ctx.team_id, &run_id, on_head(h)).await;
            }
            if kind == Kind::Waiting {
                Outcome::Proving
            } else {
                Outcome::Held
            }
        }
    }
}

/// The fact that makes a wait required, read from the facts the decision
/// was made on: the end-to-end waits only exist for a change that
/// requires an end-to-end test (`common::wait_model`).
fn required_for(why: &str, f: &Facts) -> common::wait_model::Required {
    use common::wait_model::Required;
    if why == TWO_WAY_WAIT || why == E2E_WAIT {
        let on = f.preview.as_ref().is_some_and(|p| p.e2e_required);
        return Required::fact("e2e_required", on);
    }
    Required::decided()
}

/// A draft hold, made the one way (`common::wait_model::hold`): with what
/// wakes it, a deadline and what happens at it. A refusal is logged and no
/// hold is made.
fn made_hold(
    kind: Kind,
    reasons: Vec<Reason>,
    pr: u64,
    pr_url: &str,
    required: common::wait_model::Required,
) -> Option<DraftHold> {
    match common::wait_model::hold(common::wait_model::spec(
        kind, reasons, pr, pr_url, required,
    )) {
        Ok(h) => Some(h),
        Err(e) => {
            warn!(pr, refused = ?e, "No hold is made for a wait that is not required");
            None
        }
    }
}

/// A wait on a head whose preview is still pending is due when that
/// preview's own wait ends (`preview::State::due_at`).
pub fn due_with_preview(h: DraftHold, f: &Facts) -> DraftHold {
    match f.preview.as_ref().filter(|p| p.pending()) {
        Some(p) => common::wait_model::due_by(h, &p.due_at),
        None => h,
    }
}

/// The stalled-wait attempts a new wait on `head` keeps from the last hold.
pub fn carried_retries(prior: Option<&DraftHold>, head: &str) -> u32 {
    prior
        .filter(|p| !head.is_empty() && p.head == head)
        .map_or(0, |p| p.retried)
}

/// What keeps a draft from being offered for review before anything else:
/// the run's plan still owes a repository (built now, `plan_continue`), and
/// the diff's placeholders (`common::stub_check`), which go to CoderHelm's
/// coder as findings of its own. Only a draft is read.
async fn offer_checks(ctx: &Ctx<'_>, run_id: &str, f: &mut Facts) {
    if f.closed || !f.draft {
        return;
    }
    if !run_id.is_empty() {
        if let Ok(Some(item)) = ctx
            .state
            .dynamo
            .get_item()
            .table_name(&ctx.state.config.runs_table_name)
            .key("team_id", super::attr_s(ctx.team_id))
            .key("run_id", super::attr_s(run_id))
            .consistent_read(true)
            .send()
            .await
            .map(|o| o.item)
        {
            if let Some(plan) = super::plan_continue::of_item(&item) {
                f.plan_owed = plan.owed();
            }
        }
        if !f.plan_owed.is_empty() {
            super::plan_continue::continue_if_owed(
                ctx.state,
                ctx.team_id,
                run_id,
                "its pull request waits for the rest of the plan",
            )
            .await;
            return;
        }
    }
    // Every changed file with its status (a removed placeholder ships
    // nothing), every page of them.
    let files: Vec<common::stub_check::Changed> = match ctx
        .github
        .list_pull_files_all(ctx.owner, ctx.repo, ctx.pr)
        .await
    {
        Ok(v) => v
            .iter()
            .filter_map(common::stub_check::Changed::of_github)
            .collect(),
        Err(e) => {
            warn!(pr = ctx.pr, error = %e, "Could not list the pull request's files to look for placeholders: it waits for the next read");
            f.diff_unread = true;
            return;
        }
    };
    f.stubs = common::stub_check::stubs(&files)
        .iter()
        .map(common::stub_check::Stub::line)
        .collect();
    if f.stubs.is_empty() || run_id.is_empty() || f.head.is_empty() {
        return;
    }
    // CoderHelm's coder replaces each one: a round of its own, never a
    // person's to-do and never deferred.
    if matches!(
        super::resume::queue_own_review_round(
            ctx.state,
            ctx.github,
            ctx.team_id,
            run_id,
            &f.head,
            &f.stubs,
        )
        .await,
        super::resume::OwnRound::Fixing | super::resume::OwnRound::Later(_)
    ) {
        f.own_fixing = true;
    }
}

/// Reads what [`decide`] needs. A closed or ready pull request is decided
/// from the pull request alone, so nothing with side effects runs for it
/// (the failing-test check starts workflow runs, the link check rewrites
/// the description).
async fn gather(ctx: &Ctx<'_>) -> Result<Facts, Refused> {
    let gh = ctx.github;
    let read_pr = || async {
        gh.get_pull_request(ctx.owner, ctx.repo, ctx.pr)
            .await
            .map_err(|e| Refused::of("the pull request couldn't be read", &*e, ctx.attempt))
    };
    let pr = read_pr().await?;
    let mut f = Facts {
        closed: pr["state"].as_str() == Some("closed"),
        draft: pr["draft"].as_bool().unwrap_or(false),
        proven: ctx.proven,
        e2e: ctx.e2e,
        ..Default::default()
    };
    f.head = pr["head"]["sha"].as_str().unwrap_or("").to_string();
    f.attempt_labelled = pr["labels"].as_array().is_some_and(|l| {
        l.iter()
            .any(|x| x["name"].as_str() == Some(common::two_attempts::LABEL))
    });
    // A ready pull request is decided from the pull request alone, unless
    // CoderHelm marked it ready while it is still being proven.
    let proving = !f.draft && is_proving(pr["body"].as_str().unwrap_or(""));
    if f.closed || (!f.draft && !proving) {
        f.body = pr["body"].as_str().unwrap_or("").to_string();
        f.title = pr["title"].as_str().unwrap_or("").to_string();
        return Ok(f);
    }
    // A person putting it back to draft is their call. A timeline that
    // can't be read is tried again, never taken as "leave it".
    if f.draft {
        let timeline = gh
            .list_issue_timeline(ctx.owner, ctx.repo, ctx.pr)
            .await
            .map_err(|e| {
                Refused::of(
                    "the pull request's timeline couldn't be read",
                    &*e,
                    ctx.attempt,
                )
            })?;
        f.put_back_by = crate::clients::github::human_converted_to_draft(&timeline);
    }
    if f.put_back_by.is_none() {
        // Asking people to merge: the redirects and links are checked again
        // and the description's table updated.
        f.links_blocking = super::link_checks::refresh_pr(
            ctx.state,
            gh,
            ctx.team_id,
            ctx.owner,
            ctx.repo,
            ctx.pr,
            "",
            true,
        )
        .await
        .ok()
        .flatten()
        .map(|r| r.blocking)
        .unwrap_or_default();
        f.test_fix = match super::test_fix::ready_gate(
            ctx.state,
            gh,
            ctx.team_id,
            ctx.owner,
            ctx.repo,
            ctx.pr,
        )
        .await
        {
            TestHold::Go => None,
            h => Some(h),
        };
        f.feature =
            super::feature::ready_hold(ctx.state, gh, ctx.team_id, ctx.owner, ctx.repo, ctx.pr)
                .await;
        f.preview = preview_of(ctx, &pr).await;
        let run_id = if ctx.run_id.is_empty() {
            super::review_pr::lookup_run_by_pr(ctx.state, ctx.team_id, ctx.owner, ctx.repo, ctx.pr)
                .await
                .unwrap_or_default()
        } else {
            ctx.run_id.clone()
        };
        f.two_way = super::e2e_proof::standing(
            ctx.state,
            ctx.team_id,
            &run_id,
            &f.head,
            f.preview.as_ref(),
        )
        .await;
    }
    // The description as it is now (the link check may have rewritten it).
    let pr = read_pr().await?;
    // An end-to-end fix's proof that waits on checks skipping this draft.
    let e2e_waits = f.e2e == E2e::Running
        || (f.e2e == E2e::None
            && !f.proven
            && super::resume::is_e2e_proof_pr(pr["title"].as_str().unwrap_or("")));
    if f.draft && f.put_back_by.is_none() && f.test_fix.is_none() && e2e_waits {
        f.runs_when_ready = super::skipped_checks::draft_gated_on_head(
            ctx.state,
            gh,
            ctx.team_id,
            (ctx.owner, ctx.repo),
            &pr,
        )
        .await;
    }
    f.closed = pr["state"].as_str() == Some("closed");
    f.draft = pr["draft"].as_bool().unwrap_or(f.draft);
    f.body = pr["body"].as_str().unwrap_or("").to_string();
    f.title = pr["title"].as_str().unwrap_or("").to_string();
    if f.draft && !f.closed {
        let on = (ctx.pr, pr["base"]["ref"].as_str().unwrap_or(""));
        f.body = super::stack::let_go(gh, ctx.owner, ctx.repo, on, f.body).await;
    }
    // Before it is called ready: each criterion of the linked tickets, and
    // each address a pull request closed in favor of this one moved, is
    // checked where it can be or listed as not covered with why.
    if f.draft && !f.closed {
        let section = related_section(ctx, &pr, f.preview.as_ref()).await;
        if !section.is_empty() || f.body.contains(common::related_tickets::MARKER) {
            f.body = common::related_tickets::with_section(&f.body, &section);
        }
    }
    f.security = f.body.contains(common::security_fixes::MARKER);
    if reads_ci(&f) {
        let sha = pr["head"]["sha"].as_str().unwrap_or("");
        f.ci = ci_on(gh, ctx.owner, ctx.repo, sha).await.map_err(|e| {
            Refused::of(
                "the pull request's checks couldn't be read",
                &*e,
                ctx.attempt,
            )
        })?;
        let verdict = common::merge_gate::bot_verdict_at_head(
            &ctx.state.dynamo,
            &ctx.state.config.settings_table_name,
            ctx.team_id,
            ctx.owner,
            ctx.repo,
            ctx.pr,
            sha,
        )
        .await;
        f.approved = matches!(&verdict, Ok(Some(v)) if v == "APPROVE");
        // A failure the base branch has too is not this change's: it holds
        // nothing (`outcome::CiState::RedOnBase`), for every pull request.
        if f.ci.failing() {
            f.red_on_base = red_on_base(ctx).await;
        }
        // Only a read that found no review: a failed read never queues one.
        f.review_missing = matches!(verdict, Ok(None)) && !sha.is_empty();
    }
    f.head = pr["head"]["sha"].as_str().unwrap_or("").to_string();
    Ok(f)
}

/// The description's related-tickets section for the head
/// (`passes::related`): empty when the run took on no criterion and no
/// pull request was closed in favor of this one.
async fn related_section(
    ctx: &Ctx<'_>,
    pr: &serde_json::Value,
    preview: Option<&common::preview::State>,
) -> String {
    let run_id = if ctx.run_id.is_empty() {
        super::review_pr::lookup_run_by_pr(ctx.state, ctx.team_id, ctx.owner, ctx.repo, ctx.pr)
            .await
            .unwrap_or_default()
    } else {
        ctx.run_id.clone()
    };
    let criteria = if run_id.is_empty() {
        Vec::new()
    } else {
        super::related::kept(ctx.state, ctx.team_id, &run_id).await
    };
    let results = super::related::check(
        ctx.state,
        ctx.github,
        ctx.owner,
        ctx.repo,
        ctx.pr,
        pr["head"]["sha"].as_str().unwrap_or(""),
        preview.map(|p| p.url.as_str()).unwrap_or(""),
        &criteria,
    )
    .await;
    common::related_tickets::section(&results)
}

/// The head's preview, moved on now (`preview::advance`): its labels added,
/// its checks read. None for a pull request no run of CoderHelm's opened.
async fn preview_of(ctx: &Ctx<'_>, pr: &serde_json::Value) -> Option<common::preview::State> {
    let run_id = if ctx.run_id.is_empty() {
        super::review_pr::lookup_run_by_pr(ctx.state, ctx.team_id, ctx.owner, ctx.repo, ctx.pr)
            .await?
    } else {
        ctx.run_id.clone()
    };
    super::preview::advance(
        ctx.state,
        ctx.github,
        super::preview::Pr {
            team_id: ctx.team_id,
            run_id: &run_id,
            owner: ctx.owner,
            repo: ctx.repo,
            number: ctx.pr,
        },
        pr,
    )
    .await
}

/// Whether the run's CI fix loop ended because its failing checks aren't
/// the change's: every one fails on the base branch too, or the failing
/// test was shown to be outside the change (`common::ci_unrelated::not_ours`),
/// or a failing test waits on the change's own content step before merge
/// (`common::content_gap::allows_done`).
async fn red_on_base(ctx: &Ctx<'_>) -> bool {
    let run_id = if ctx.run_id.is_empty() {
        super::review_pr::lookup_run_by_pr(ctx.state, ctx.team_id, ctx.owner, ctx.repo, ctx.pr)
            .await
            .unwrap_or_default()
    } else {
        ctx.run_id.clone()
    };
    if run_id.is_empty() {
        return false;
    }
    ctx.state
        .dynamo
        .get_item()
        .table_name(&ctx.state.config.runs_table_name)
        .key("team_id", attr_s(ctx.team_id))
        .key("run_id", attr_s(&run_id))
        .projection_expression("ci_end")
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| i.get("ci_end").and_then(|v| v.as_s().ok()).cloned())
        .is_some_and(|e| common::content_gap::allows_done(&e))
}

/// Asks for the ready decision of a pull request again, now: the preview's
/// checks it waits on moved (`preview`).
pub async fn request_for(
    state: &WorkerState,
    team_id: &str,
    installation_id: u64,
    owner: &str,
    repo: &str,
    pr_number: u64,
) -> bool {
    let m = MarkReadyMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: repo.to_string(),
        pr_number,
        ..Default::default()
    };
    send(state, &m, 0).await
}

/// Asks for the ready decision of a PR again, now: CoderHelm's review of its
/// head just gave the verdict the decision waited for.
pub async fn request(state: &WorkerState, msg: &crate::models::ReviewMessage) {
    let m = MarkReadyMessage {
        team_id: msg.team_id.clone(),
        installation_id: msg.installation_id,
        repo_owner: msg.repo_owner.clone(),
        repo_name: msg.repo_name.clone(),
        pr_number: msg.pr_number,
        ..Default::default()
    };
    if send(state, &m, 0).await {
        info!(
            pr = msg.pr_number,
            "CoderHelm's review gave its verdict: the draft is decided again"
        );
    }
}

/// The decision waits for CoderHelm's approval on the head and no review of
/// it exists: one is queued (once per head). A reviewer that is off means
/// no approval comes, and the hold says so.
async fn ask_for_review(ctx: &Ctx<'_>, f: &mut Facts) {
    if !wants_review(f) {
        return;
    }
    let ask = super::review_pr::review_for_ready(
        ctx.state,
        ctx.team_id,
        ctx.github.installation_id(),
        (ctx.owner, ctx.repo, ctx.pr),
        &f.head,
    )
    .await;
    info!(pr = ctx.pr, head = %f.head, ?ask, "The draft needs CoderHelm's review of its head");
    if ask == super::review_pr::ReadyReviewAsk::ReviewerOff {
        f.reviewer_off = true;
    }
}

/// Whether the draft is held on CoderHelm's own open review findings that a
/// round could take: a draft nobody put back, with findings listed and a
/// head read.
pub fn wants_own_round(f: &Facts) -> bool {
    !f.closed
        && f.draft
        && f.put_back_by.is_none()
        && !f.head.is_empty()
        && !super::own_review::listed(&f.body).is_empty()
}

/// CoderHelm's own open review findings hold the draft: a review-fix round
/// is queued for them while the run has rounds left (once per head), and
/// the decision waits for it. When the run's rounds are over by the
/// supervisor's rule, they are deferred on the pull request with the reason
/// and hold nothing.
async fn fix_own_findings(ctx: &Ctx<'_>, run_id: &str, f: &mut Facts) {
    if !wants_own_round(f) {
        return;
    }
    // A run that ended runs no round: its own review's findings never hold
    // its pull request a draft. They become review notes and its reviewer
    // and the people on it decide. A finished run's pull request once stayed
    // a draft for hours on "CoderHelm is fixing 1 finding" while no round
    // ran, each sweep sending the run back to a review that never came.
    let status = if run_id.is_empty() {
        String::new()
    } else {
        run_hold(ctx.state, ctx.team_id, run_id)
            .await
            .map(|(s, _)| s)
            .unwrap_or_default()
    };
    if super::own_review::run_ended(&status, ctx.finishing) {
        settle_own_as_notes(ctx, run_id, f).await;
        return;
    }
    let items = super::own_review::listed(&f.body);
    match super::resume::queue_own_review_round(
        ctx.state,
        ctx.github,
        ctx.team_id,
        run_id,
        &f.head,
        &items,
    )
    .await
    {
        super::resume::OwnRound::Fixing => f.own_fixing = true,
        // Nothing queued this moment, for a reason that passes by itself:
        // CoderHelm takes them on its next look, a wait and never a
        // person's to-do.
        super::resume::OwnRound::Later(why) => {
            info!(pr = ctx.pr, run_id, why = %why, "No fix round for the own review's findings this moment; the next look takes them");
            f.own_fixing = true;
        }
        // CoderHelm's own limit (alerted): no round runs, so nothing is
        // promised. Never a person's hold and never a wait on a round that
        // won't come: the findings are review notes and its reviewer decides.
        super::resume::OwnRound::Own(lines) => {
            info!(
                pr = ctx.pr,
                run_id,
                open = lines.len(),
                "CoderHelm's own limit on its review's findings: listed as review notes"
            );
            settle_own_as_notes(ctx, run_id, f).await;
        }
        super::resume::OwnRound::Defer(lines) => {
            let lines = lines.into_lines();
            // Every finding left is settled with its own reason (a
            // person-gate reason, or the ticket's words): listed on the pull
            // request and holding nothing, so the draft waits only on what
            // else holds it.
            let why = "each with the reason it is not fixed in the code";
            let body = super::own_review::defer_findings(&f.body, &lines, why);
            match crate::passes::description::save(ctx.github, ctx.owner, ctx.repo, ctx.pr, &body)
                .await
            {
                Ok(_) => {
                    info!(
                        pr = ctx.pr,
                        run_id,
                        deferred = lines.len(),
                        "Own review findings settled with their reasons"
                    );
                    super::add_progress_note(
                        ctx.state,
                        ctx.team_id,
                        run_id,
                        &super::own_review::finish_reason(&lines, why),
                    )
                    .await;
                    f.body = body;
                }
                Err(e) => {
                    warn!(pr = ctx.pr, run_id, error = %e, "Could not defer the own review's findings on the pull request")
                }
            }
        }
    }
}

/// CoderHelm's own open review findings on a run that ended, or that its
/// own rounds can't finish: moved from "Open review findings" (which holds
/// the draft) to "Review notes" (which holds nothing), saved on the pull
/// request and said on the run. Nothing is promised and nothing waits on a
/// round. When the description can't be saved, the facts are left as they
/// were and the next decision tries again.
async fn settle_own_as_notes(ctx: &Ctx<'_>, run_id: &str, f: &mut Facts) {
    let items = super::own_review::listed(&f.body);
    let body = super::own_review::settle_as_notes(&f.body, super::own_review::ENDED_WHY);
    if body == f.body {
        return;
    }
    match crate::passes::description::save(ctx.github, ctx.owner, ctx.repo, ctx.pr, &body).await {
        Ok(_) => {
            info!(
                pr = ctx.pr,
                run_id,
                notes = items.len(),
                "Own review findings of an ended run listed as review notes"
            );
            if !run_id.is_empty() {
                super::add_progress_note(ctx.state, ctx.team_id, run_id, &ended_note(items.len()))
                    .await;
            }
            f.body = body;
        }
        Err(e) => {
            warn!(pr = ctx.pr, run_id, error = %e, "Could not list the own review's findings as review notes; the next decision tries again")
        }
    }
}

/// What the run says when its own review's findings become review notes.
pub fn ended_note(n: usize) -> String {
    let what = if n == 1 {
        "1 finding from CoderHelm's review is".to_string()
    } else {
        format!("{n} findings from CoderHelm's review are")
    };
    format!(
        "{what} listed on the pull request as review notes: {}.",
        super::own_review::ENDED_WHY
    )
}

/// Whether the decision needs the repository's CI on the head: CoderHelm's
/// own feature findings weigh against it, and so does a description line for
/// a check CoderHelm's own tools couldn't run (CI green settles it, see
/// `proof::holds_blocked_on`). CI was once read only for the first: a pull
/// request whose one hold was such a line read CI as "not green" without
/// asking, and stayed a draft on every sweep although its CI had passed.
///
/// Every open draft's CI is read now: a failing check holds any pull
/// request and a running one is waited for (`outcome::ci_blocker`). A pull
/// request with no feature findings once read CI never, and a run whose CI
/// was red end to end had its pull request marked ready.
pub fn reads_ci(f: &Facts) -> bool {
    !f.closed && f.put_back_by.is_none()
        || f.feature.is_some()
        || f.security
        || super::proof::ci_settles_a_hold(&f.body)
}

/// A security fix's hold or wait on its CI: failing CI keeps the draft with
/// the failing checks named (a version bump that breaks the build is never
/// shipped as a fix), running CI is waited for. No CI at all, or a failure
/// the base branch has too, holds nothing.
pub fn security_ci(f: &Facts) -> (Option<Reason>, Option<String>) {
    if !f.security || f.ci.green || f.red_on_base {
        return (None, None);
    }
    if f.ci.failing() {
        return (
            Some(Reason::new(
                format!(
                    "This security fix doesn't pass CI: {}. The version bump broke something \
                     CoderHelm's fixes couldn't repair (\"What to check\" lists the breaking \
                     changes and call sites)",
                    f.ci.why
                        .trim_start_matches("CI fails on this head: ")
                        .trim_end_matches('.')
                ),
                "Fix the failing checks on this branch (CoderHelm decides again on the push), or \
                 close the pull request if the upgrade needs more work than a fix.",
            )),
            None,
        );
    }
    if f.ci.running() {
        return (
            None,
            Some(format!(
                "this security fix waits for its CI: {}",
                f.ci.why
                    .trim_start_matches("CI is still running on this head: ")
            )),
        );
    }
    (None, None)
}

/// The repository's CI as a hold (failing, with the checks named and what
/// to do) or a wait (running), from the one rule in `outcome`.
pub fn repo_ci(f: &Facts) -> (Option<Reason>, Option<String>) {
    use super::outcome::CiState;
    match CiState::of(&f.ci, f.red_on_base) {
        CiState::Failing(checks) => (
            Some(Reason::new(
                format!("CI is failing on this head: {checks}"),
                "Fix the failing checks on this branch (CoderHelm decides again on the push), or \
                 re-run them if the failure isn't the change's; the pull request leaves draft once \
                 CI is green.",
            )),
            None,
        ),
        CiState::Pending(checks) => (None, Some(format!("its CI is still running: {checks}"))),
        CiState::NoChecks | CiState::Green | CiState::RedOnBase => (None, None),
    }
}

/// Whether a check is CoderHelm's own (its review check, or any check its
/// app reports): never the repository's CI.
fn own_check(c: &serde_json::Value) -> bool {
    let name = c["name"].as_str().or(c["context"].as_str()).unwrap_or("");
    name == common::review_check::CHECK_NAME
        || super::is_own_login(name)
        || super::is_own_login(c["app"]["slug"].as_str().unwrap_or(""))
}

/// The repository's own CI on a head, from its check runs and statuses.
pub fn ci_standing(check_runs: &[serde_json::Value], statuses: &[serde_json::Value]) -> Ci {
    let runs: Vec<serde_json::Value> = check_runs
        .iter()
        .filter(|c| !own_check(c))
        .cloned()
        .collect();
    let statuses: Vec<serde_json::Value> =
        statuses.iter().filter(|c| !own_check(c)).cloned().collect();
    let checks = common::e2e::check_gate::checks(&runs, &statuses);
    if checks.is_empty() {
        return Ci {
            green: false,
            why: "the repository reports no CI checks on this head".into(),
        };
    }
    let names = |v: Vec<&str>| {
        v.iter()
            .map(|n| format!("`{n}`"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let failed: Vec<&str> = checks
        .iter()
        .filter(|c| {
            c.status == "completed"
                && !matches!(c.conclusion.as_str(), "success" | "skipped" | "neutral")
        })
        .map(|c| c.name.as_str())
        .collect();
    if !failed.is_empty() {
        return Ci {
            green: false,
            why: format!("CI fails on this head: {}", names(failed)),
        };
    }
    let running: Vec<&str> = checks
        .iter()
        .filter(|c| c.status != "completed")
        .map(|c| c.name.as_str())
        .collect();
    if !running.is_empty() {
        return Ci {
            green: false,
            why: format!("CI is still running on this head: {}", names(running)),
        };
    }
    Ci {
        green: true,
        why: String::new(),
    }
}

/// Why CI isn't green, when commit statuses couldn't be read: a head with no
/// check runs may still have CI that reports through statuses.
fn without_statuses(ci: &Ci) -> String {
    if ci.green || ci.why.is_empty() {
        return ci.why.clone();
    }
    format!(
        "{}. {}",
        ci.why,
        common::github_grants::limit_note("statuses", "CI was read from check runs only")
    )
}

pub(crate) async fn ci_on(
    gh: &GitHubClient,
    owner: &str,
    repo: &str,
    sha: &str,
) -> Result<Ci, Box<dyn std::error::Error + Send + Sync>> {
    let runs = gh.list_check_runs_for_ref(owner, repo, sha).await?;
    let statuses = gh.commit_statuses(owner, repo, sha).await?;
    let mut ci = ci_standing(
        runs["check_runs"].as_array().map_or(&[][..], |a| a),
        statuses
            .as_ref()
            .and_then(|s| s["statuses"].as_array())
            .map_or(&[][..], |a| a),
    );
    if statuses.is_none() {
        ci.why = without_statuses(&ci);
    }
    Ok(ci)
}

/// Marks the draft ready: the "Partial" title marker goes, the run's
/// history is squashed when asked (only while it is still CoderHelm's
/// draft), then GitHub's ready-for-review.
async fn make_ready(ctx: &Ctx<'_>, f: &Facts) -> Result<(), Refused> {
    let gh = ctx.github;
    let pr = gh
        .get_pull_request(ctx.owner, ctx.repo, ctx.pr)
        .await
        .map_err(|e| Refused::of("the pull request couldn't be read", &*e, ctx.attempt))?;
    // A PR reaching ready is no longer "partial".
    if let Some(clean) = f.title.strip_prefix("⚠️ Partial: ") {
        let _ = gh.update_pr_title(ctx.owner, ctx.repo, ctx.pr, clean).await;
    }
    // A file changed and put back never leaves commits of its own, even
    // when a person's commit keeps the whole history from being squashed.
    if let Some(head) = pr["head"]["ref"].as_str() {
        super::round::fold_churn(gh, ctx.owner, ctx.repo, head).await;
    }
    // Final squash: the run's whole history (the implementation and every
    // fix round) as one clean commit, best-effort. A path that didn't ask
    // for it still squashes fix-round churn (more than
    // `common::git_conventions::MAX_READY_COMMITS` commits); `squash_branch`
    // never rewrites a branch holding a person's commits.
    let squash = match ctx.squash_keep_first {
        Some(k) => Some(k),
        None => gh
            .list_pr_commits(ctx.owner, ctx.repo, ctx.pr)
            .await
            .ok()
            .filter(|c| common::git_conventions::churn(c.len()))
            .map(|_| false),
    };
    if let (Some(keep_first), Some(head), Some(base)) = (
        squash,
        pr["head"]["ref"].as_str(),
        pr["base"]["ref"].as_str(),
    ) {
        let title = if f.title.is_empty() {
            "Apply changes"
        } else {
            f.title.as_str()
        };
        let mut squash_msg = title
            .strip_prefix("⚠️ Partial: ")
            .unwrap_or(title)
            .to_string();
        if keep_first {
            if let Ok(commits) = gh.list_pr_commits(ctx.owner, ctx.repo, ctx.pr).await {
                if let Some(m) = super::resume::first_own_commit_message(&commits) {
                    squash_msg = m;
                }
            }
        }
        // A commit message an agent wrote may carry a stand-in key (`ABC-0`);
        // the PR title carries the real one.
        let squash_msg = common::git_conventions::normalize_message(
            &squash_msg,
            common::git_conventions::subject_key(title).as_deref(),
        );
        if let Err(e) = gh
            .squash_branch(ctx.owner, ctx.repo, head, base, &squash_msg)
            .await
        {
            warn!(pr = ctx.pr, error = %e, "Final squash before mark-ready failed — proceeding with full history");
        }
    }
    let Some(node_id) = pr["node_id"].as_str() else {
        return Err(Refused {
            what: "GitHub's answer for the pull request had no node id".into(),
            wait_secs: backoff_secs(ctx.attempt),
        });
    };
    // The mechanical check, right before GitHub is asked: never ready over
    // a placeholder or an unbuilt part of the plan.
    if let Some(why) = offer_blocked(f) {
        return Err(Refused {
            what: why,
            wait_secs: backoff_secs(ctx.attempt),
        });
    }
    gh.mark_pr_ready(node_id)
        .await
        .map(|_| ())
        .map_err(|e| Refused::of("GitHub didn't mark it ready", &*e, ctx.attempt))
}

async fn write_body(ctx: &Ctx<'_>, body: &str, d: &Decision) {
    let Some(new) = body_for(body, d) else {
        return;
    };
    if let Err(e) =
        crate::passes::description::save(ctx.github, ctx.owner, ctx.repo, ctx.pr, &new).await
    {
        warn!(pr = ctx.pr, error = %e, "Could not write the draft status to the description");
    }
}

/// GitHub refused for a while: the decision is sent again after its reset,
/// or, once every try is taken (or it can't be sent), recorded on the run.
async fn retry_or_give_up(ctx: &Ctx<'_>, run_id: &str, pr_url: &str, r: Refused) -> Outcome {
    let attempt = ctx.attempt + 1;
    if attempt <= common::github_wait::MAX_WAITS {
        let now = chrono::Utc::now().timestamp().max(0) as u64;
        let msg = MarkReadyMessage {
            team_id: ctx.team_id.to_string(),
            installation_id: ctx.github.installation_id(),
            repo_owner: ctx.owner.to_string(),
            repo_name: ctx.repo.to_string(),
            pr_number: ctx.pr,
            run_id: run_id.to_string(),
            attempt,
            not_before: common::github_wait::until(now, r.wait_secs),
            squash_keep_first: ctx.squash_keep_first,
        };
        let delay = r.wait_secs.clamp(1, MAX_DELAY_SECS);
        if send(ctx.state, &msg, delay).await {
            if refusal_is_news(attempt) {
                warn!(pr = ctx.pr, attempt, wait_secs = r.wait_secs, what = %r.what, "Mark-ready refused by GitHub — trying again later");
            } else {
                info!(pr = ctx.pr, attempt, wait_secs = r.wait_secs, what = %r.what, "Mark-ready still refused — trying again later");
            }
            if let Some(mut h) = made_hold(
                Kind::Waiting,
                vec![Reason::new(
                    format!(
                        "{}; CoderHelm tries again at {}",
                        r.what,
                        common::github_wait::clock(msg.not_before)
                    ),
                    "",
                )],
                ctx.pr,
                pr_url,
                common::wait_model::Required::decided(),
            ) {
                // Its wake is the delayed mark-ready message just sent.
                h.wake = common::wait_model::Wake::Timer(delay).label();
                record_hold(ctx.state, ctx.team_id, run_id, h).await;
            }
            return Outcome::Retrying;
        }
    }
    error!(pr = ctx.pr, attempt = ctx.attempt, what = %r.what, "Could not mark the PR ready after every try");
    let what = format!("{} on each of {} tries", r.what, ctx.attempt.max(1));
    if let Ok(pr) = ctx
        .github
        .get_pull_request(ctx.owner, ctx.repo, ctx.pr)
        .await
    {
        let body = pr["body"].as_str().unwrap_or("");
        let new = super::completeness::with_section(
            body,
            super::completeness::Section::DraftStatus,
            failed_section(&what),
        );
        if new != body {
            let _ = crate::passes::description::save(ctx.github, ctx.owner, ctx.repo, ctx.pr, &new)
                .await;
        }
    }
    if let Some(h) = made_hold(
        Kind::Failed,
        vec![Reason::new(what, "CoderHelm tries again within the hour.")],
        ctx.pr,
        pr_url,
        common::wait_model::Required::decided(),
    ) {
        record_hold(ctx.state, ctx.team_id, run_id, h).await;
    }
    Outcome::GaveUp
}

async fn send(state: &WorkerState, msg: &MarkReadyMessage, delay: u64) -> bool {
    let Ok(body) = serde_json::to_string(&WorkerMessage::MarkReady(MarkReadyMessage {
        team_id: msg.team_id.clone(),
        installation_id: msg.installation_id,
        repo_owner: msg.repo_owner.clone(),
        repo_name: msg.repo_name.clone(),
        pr_number: msg.pr_number,
        run_id: msg.run_id.clone(),
        attempt: msg.attempt,
        not_before: msg.not_before,
        squash_keep_first: msg.squash_keep_first,
    })) else {
        return false;
    };
    match state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .delay_seconds(delay as i32)
        .send()
        .await
    {
        Ok(_) => true,
        Err(e) => {
            warn!(pr = msg.pr_number, error = %e, "Could not queue the next mark-ready try");
            false
        }
    }
}

/// The mark-ready message: CI passed on a finished run's branch, a
/// failing-test fix's recheck, or a try GitHub refused earlier.
pub async fn on_message(state: &WorkerState, msg: MarkReadyMessage) {
    // A wait longer than one SQS delay goes on in hops until its time.
    let now = chrono::Utc::now().timestamp().max(0) as u64;
    if let Some(hop) = common::github_wait::hop(msg.not_before, now) {
        let pr = msg.pr_number;
        if !send(state, &msg, hop).await {
            error!(pr, "Could not send the mark-ready wait on; deciding now");
        } else {
            return;
        }
    }
    let github = match GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    ) {
        Ok(g) => g,
        Err(e) => {
            error!(pr = msg.pr_number, error = %e, "No GitHub client for mark-ready");
            return;
        }
    };
    let mut ctx = Ctx::new(
        state,
        &github,
        &msg.team_id,
        &msg.repo_owner,
        &msg.repo_name,
        msg.pr_number,
    );
    ctx.run_id = msg.run_id.clone();
    ctx.attempt = msg.attempt;
    ctx.squash_keep_first = msg.squash_keep_first;
    let outcome = settle(&ctx).await;
    info!(pr = msg.pr_number, ?outcome, "Mark-ready decided");
}

// ── the run record ──────────────────────────────────────────────────────

fn conditional_failed<E: std::fmt::Debug>(e: &aws_sdk_dynamodb::error::SdkError<E>) -> bool {
    format!("{e:?}").contains("ConditionalCheckFailed")
}

/// The run's status and hold, `None` when it can't be read.
async fn run_hold(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Option<(String, Option<DraftHold>)> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#s, draft_hold")
        .expression_attribute_names("#s", "status")
        .consistent_read(true)
        .send()
        .await
        .ok()?
        .item?;
    let status = item
        .get("status")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    Some((status, DraftHold::of_item(&item)))
}

/// Records a hold on the run. A hold a person must act on sets a finished
/// run to `needs_input`, naming what to do; a run still working keeps its
/// status and gets the hold when it finishes (`after_completion`).
async fn record_hold(state: &WorkerState, team_id: &str, run_id: &str, hold: DraftHold) {
    if run_id.is_empty() {
        warn!(pr = hold.pr_number, summary = %hold.summary(), "No run found for the PR; the hold is in the description and the log only");
        return;
    }
    let before = run_hold(state, team_id, run_id).await;
    let mut hold = hold.continuing(before.as_ref().and_then(|(_, h)| h.as_ref()));
    // Which code decided it: another version decides it again at once.
    hold.version = super::proof::checks_version().to_string();
    let now = chrono::Utc::now().to_rfc3339();
    // `:held` is a condition value, never a status written here: the write
    // goes through `NeedsInput::needs_input`.
    let held = AttributeValue::S(common::run_status::NEEDS_INPUT.to_string());
    let (was, same) = match &before {
        Some((status, prev)) => (
            status.clone(),
            prev.as_ref()
                .is_some_and(|p| p.kind == hold.kind && p.reasons == hold.reasons),
        ),
        None => (String::new(), false),
    };
    let finished = matches!(
        was.as_str(),
        common::run_status::COMPLETED | common::run_status::SUCCESS
    );
    let rewaiting = was == common::run_status::NEEDS_INPUT && !same;
    if hold.needs_person() && (finished || rewaiting) {
        // Handing the finished run to a person is a costly decision, so it
        // goes through the stop judge's record. Nothing a model could weigh
        // is left: `decide` already kept only what a person must act on.
        let judged = super::stop_judge::cannot_proceed(
            state,
            team_id,
            &super::stop_judge::run_subject(run_id),
            super::stop_judge::Kind::Handoff,
            "draft_hold",
            &hold.summary(),
        )
        .await;
        if wait_on_person(state, team_id, run_id, &hold, &was, &judged).await {
            return;
        }
    } else if hold.needs_person() {
        // Still working (the run writes its status next and
        // `after_completion` picks the hold up), or already waiting on
        // these same reasons: the hold alone, below.
    } else {
        // A wait: a run a hold had set to needs_input is finished again.
        let res = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(team_id))
            .key("run_id", attr_s(run_id))
            .update_expression(
                "SET #s = :done, status_run_id = :sri, draft_hold = :h, updated_at = :t \
                 REMOVE waiting_on, draft_settled",
            )
            .condition_expression("#s = :held AND attribute_exists(draft_hold)")
            .expression_attribute_names("#s", "status")
            .run_status(
                ":done",
                &super::resume::delivered_now(state, team_id, run_id).await,
            )
            .expression_attribute_values(":h", hold.to_attr())
            .expression_attribute_values(":t", attr_s(&now))
            .expression_attribute_values(":held", held)
            .send()
            .await;
        match res {
            Ok(_) => return,
            Err(e) if conditional_failed(&e) => {}
            Err(e) => {
                warn!(run_id, error = %e, "Could not record the draft wait on the run");
                return;
            }
        }
    }
    // Still working, or a status nothing here changes: the hold alone.
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET draft_hold = :h, updated_at = :t REMOVE draft_settled")
        .condition_expression(format!(
            "attribute_exists(run_id) AND {}",
            common::run_status::not_ended("#s")
        ))
        .expression_attribute_names("#s", "status")
        .ended_values()
        .expression_attribute_values(":h", hold.to_attr())
        .expression_attribute_values(":t", attr_s(&now))
        .send()
        .await;
    if let Err(e) = res {
        if !conditional_failed(&e) {
            warn!(run_id, error = %e, "Could not record the draft hold on the run");
        }
    }
}

/// Why a finished run's held draft may wait on a person: a person put it
/// back to draft, or a reason on the human-only list. `None` for every
/// other hold (red checks, open findings, planned work): those are
/// CoderHelm's, the hold stays recorded and named on the pull request, and
/// the run's status isn't turned into a wait.
fn draft_hand_back(
    hold: &DraftHold,
    judged: &super::stop_judge::Judged,
) -> Option<super::supervisor::HandBack> {
    use super::supervisor::{HandBack, HumanOnly};
    let summary = hold.summary();
    if summary.contains("put it back to draft") {
        return Some(
            HandBack::new(HumanOnly::PersonAction, &summary)
                .unwrap_or(HandBack::of(HumanOnly::PersonAction)),
        );
    }
    super::supervisor::hand_back_for(judged, &summary)
}

/// Sets a finished run to `needs_input` on its draft hold, naming what to
/// do. `false` when the run's status isn't one this changes.
async fn wait_on_person(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    hold: &DraftHold,
    was: &str,
    judged: &super::stop_judge::Judged,
) -> bool {
    let Some(hand_back) = draft_hand_back(hold, judged) else {
        return false;
    };
    let now = chrono::Utc::now().to_rfc3339();
    // `:held` is a condition value, never a status written here: the write
    // goes through `NeedsInput::needs_input`.
    let held = AttributeValue::S(common::run_status::NEEDS_INPUT.to_string());
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :s, status_run_id = :sri, waiting_on = :wo, draft_hold = :h, updated_at = :t \
             REMOVE draft_settled",
        )
        .condition_expression(
            "#s IN (:done, :old_done) OR (#s = :held AND attribute_exists(draft_hold))",
        )
        .expression_attribute_names("#s", "status")
        .needs_input(run_id, &hold.waiting_on(), &hand_back)
        .expression_attribute_values(":h", hold.to_attr())
        .expression_attribute_values(":t", attr_s(&now))
        .expression_attribute_values(":done", attr_s(common::run_status::COMPLETED))
        .expression_attribute_values(":old_done", attr_s(common::run_status::SUCCESS))
        .expression_attribute_values(":held", held)
        .send()
        .await;
    match res {
        Ok(_) => {
            if was != common::run_status::NEEDS_INPUT {
                super::webhooks::emit_run(state, team_id, run_id, common::run_status::NEEDS_INPUT)
                    .await;
            }
            true
        }
        Err(e) if conditional_failed(&e) => false,
        Err(e) => {
            warn!(run_id, error = %e, "Could not record the draft hold on the run");
            true
        }
    }
}

/// The pull request left draft (`ready`) or was closed: the hold goes, and
/// a run a hold had set to needs_input is finished again.
async fn record_settled(state: &WorkerState, team_id: &str, run_id: &str, how: &str) {
    if run_id.is_empty() {
        return;
    }
    let now = chrono::Utc::now().to_rfc3339();
    let held = AttributeValue::S(common::run_status::NEEDS_INPUT.to_string());
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :done, status_run_id = :sri, draft_settled = :ds, updated_at = :t \
             REMOVE draft_hold, waiting_on",
        )
        .condition_expression("#s = :held AND attribute_exists(draft_hold)")
        .expression_attribute_names("#s", "status")
        .run_status(
            ":done",
            &super::resume::delivered_now(state, team_id, run_id).await,
        )
        .expression_attribute_values(":ds", attr_s(how))
        .expression_attribute_values(":t", attr_s(&now))
        .expression_attribute_values(":held", held)
        .send()
        .await;
    match res {
        Ok(_) => {
            super::run_notice::on_run(state, team_id, run_id, common::run_status::COMPLETED).await;
            return;
        }
        Err(e) if conditional_failed(&e) => {}
        Err(e) => {
            warn!(run_id, error = %e, "Could not record that the PR is settled");
            return;
        }
    }
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET draft_settled = :ds REMOVE draft_hold")
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_values(":ds", attr_s(how))
        .send()
        .await;
    match res {
        // Finished while its pull request was held as a draft: ready now.
        Ok(_) => {
            super::run_notice::on_run(state, team_id, run_id, common::run_status::COMPLETED).await;
        }
        Err(e) if conditional_failed(&e) => {}
        Err(e) => warn!(run_id, error = %e, "Could not record that the PR is settled"),
    }
}

/// A run just finished as `completed`: a hold recorded while it was still
/// working (the decision runs before the status is written) sets it to
/// `needs_input` now.
pub async fn after_completion(state: &WorkerState, team_id: &str, run_id: &str) {
    let Some((status, Some(hold))) = run_hold(state, team_id, run_id).await else {
        return;
    };
    if status != common::run_status::COMPLETED || !hold.needs_person() {
        return;
    }
    warn!(run_id, summary = %hold.summary(), "Run finished with its PR held as a draft");
    record_hold(state, team_id, run_id, hold).await;
}

// ── the sweep ───────────────────────────────────────────────────────────

/// One finished run the sweep looks at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub team_id: String,
    pub run_id: String,
    pub status: String,
    pub owner: String,
    pub repo: String,
    pub pr: u64,
    pub installation_id: u64,
    pub hold: Option<DraftHold>,
}

/// What the sweep does with a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SweepStep {
    /// Decide again in full.
    Decide,
    /// Its hold is recent: only look whether the pull request left draft or
    /// was closed (a person marked it ready, or closed it).
    Peek,
    /// Nothing to do (waiting on a person for something else).
    Skip,
}

/// Pure: what the sweep does with a candidate at `now`, run by the code of
/// `version` (`proof::checks_version`). A hold that other code decided is
/// decided again on this sweep, whatever its age: after a release a held
/// draft once waited out the hour since its last decision, the one sweep
/// that hour skipped it for GitHub's budget, and a person reset the run
/// before the fix that would have finished it ever looked.
pub fn sweep_step(c: &Candidate, now: chrono::DateTime<chrono::Utc>, version: &str) -> SweepStep {
    let finished = matches!(
        c.status.as_str(),
        common::run_status::COMPLETED | common::run_status::SUCCESS
    );
    match (
        &c.hold,
        finished,
        c.status == common::run_status::NEEDS_INPUT,
    ) {
        // Finished with no recorded reason: the silent case. Decide.
        (None, true, _) => SweepStep::Decide,
        // Waiting on a person for something that isn't the draft.
        (None, false, _) => SweepStep::Skip,
        (Some(h), _, _) if h.stale(RECHECK_HELD_SECS, now) => SweepStep::Decide,
        (Some(h), true, _) | (Some(h), _, true) if h.other_version(version) => SweepStep::Decide,
        // A wait whose time is over (the preview's budget, a grace) is
        // decided now, not an hour after its last decision: every decision
        // in between moved that hour on, up to the wait's two hour limit.
        (Some(h), true, _) | (Some(h), _, true)
            if h.kind == Kind::Waiting
                && !h.deadline.is_empty()
                && common::wait_model::deadline_passed(h, now) =>
        {
            SweepStep::Decide
        }
        (Some(_), true, _) | (Some(_), _, true) => SweepStep::Peek,
        (Some(_), false, false) => SweepStep::Skip,
    }
}

/// Pure: whether a peek at the pull request finds it as the hold left it, so
/// the sweep decides nothing again. A draft the hold keeps a draft is
/// unchanged while it is still open and a draft. A pull request CoderHelm
/// marked ready so its checks run (`ready` on the hold) is no draft by
/// design: it is unchanged while it is open, not a draft, and on the head the
/// hold was decided on, and the hold is a held one (a wait is decided again
/// each sweep: that is how it ends). Without that, every sweep (and each
/// follow-up sweep after a short GitHub budget) decided a held, ready pull
/// request again and again, whatever had not changed since.
pub fn peek_unchanged(hold: Option<&DraftHold>, pr: &serde_json::Value) -> bool {
    if pr["state"].as_str() != Some("open") {
        return false;
    }
    match pr["draft"].as_bool() {
        Some(true) => !hold.is_some_and(|h| h.ready),
        Some(false) => {
            let head = pr["head"]["sha"].as_str().unwrap_or_default();
            hold.is_some_and(|h| {
                h.ready && h.kind == Kind::Held && !h.head.is_empty() && h.head == head
            })
        }
        None => false,
    }
}

fn candidate_of(item: &HashMap<String, AttributeValue>) -> Option<Candidate> {
    let s = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
    let n = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0)
    };
    let pr = n("pr_number");
    let (owner, repo) = s("pr_url")
        .and_then(|u| common::pr_outcome::parse_pr_url(&u))
        .filter(|(_, _, num)| *num == pr)
        .map(|(o, r, _)| (o, r))
        .or_else(|| {
            let full = s("repo")?;
            let (o, r) = full.split_once('/')?;
            Some((o.to_string(), r.to_string()))
        })?;
    (pr > 0).then(|| Candidate {
        team_id: s("team_id").unwrap_or_default(),
        run_id: s("run_id").unwrap_or_default(),
        status: s("status").unwrap_or_default(),
        owner,
        repo,
        pr,
        installation_id: n("installation_id"),
        hold: DraftHold::of_item(item),
    })
}

/// What one sweep did.
#[derive(Debug, Default)]
pub struct SweepReport {
    pub looked_at: usize,
    pub decided: usize,
    /// `owner/repo#pr: outcome` for each one decided.
    pub settled: Vec<String>,
    /// GitHub's budget skipped an installation this sweep: seconds until it
    /// may spend again (`SweepGate::retry_in`).
    pub retry_in: Option<u64>,
}

/// Finished runs (in the last [`SWEEP_WINDOW_DAYS`]) whose pull request
/// isn't settled: each is decided again, so a pull request left a draft
/// with no recorded reason heals by itself. Runs with a recent hold are
/// only looked at, to notice a person marking the pull request ready.
pub async fn sweep(state: &WorkerState) -> SweepReport {
    let mut report = SweepReport::default();
    let now = chrono::Utc::now();
    let cutoff = (now - chrono::Duration::days(SWEEP_WINDOW_DAYS)).to_rfc3339();
    // Each team's runs, read by key to the last page: a capped scan of the
    // runs table stopped before the later runs.
    let filter = super::team_runs::Filter {
        expr: "#s IN (:done, :old_done, :held) AND pr_number > :zero AND updated_at >= :cut \
               AND attribute_not_exists(draft_settled)",
        names: vec![("#s", "status")],
        values: vec![
            (":done", attr_s(common::run_status::COMPLETED)),
            (":old_done", attr_s(common::run_status::SUCCESS)),
            (
                ":held",
                AttributeValue::S(common::run_status::NEEDS_INPUT.to_string()),
            ),
            (":zero", attr_n(0)),
            (":cut", attr_s(&cutoff)),
        ],
        projection: Some(
            "team_id, run_id, #s, pr_number, pr_url, repo, installation_id, draft_hold",
        ),
    };
    let candidates: Vec<_> = super::team_runs::matching(state, "Draft sweep", &filter)
        .await
        .iter()
        .filter_map(candidate_of)
        .collect();
    let mut clients: HashMap<u64, GitHubClient> = HashMap::new();
    // Asked before each pull request: a peek is one read, a decision up to
    // `SWEEP_DECISION_REQUESTS`. The sweep never spends the runs' share of
    // GitHub's budget and says a skip once per installation.
    let mut budget =
        crate::clients::github_budget::SweepGate::new(common::github_budget::caller::SWEEP_DRAFTS);
    let version = super::proof::checks_version();
    // Decisions first, so a short budget goes to the drafts that need one.
    let candidates = sweep_order(candidates, now, version);
    for c in candidates {
        if report.decided >= SWEEP_MAX_DECISIONS {
            break;
        }
        let step = sweep_step(&c, now, version);
        if step == SweepStep::Skip || c.installation_id == 0 || c.team_id.is_empty() {
            continue;
        }
        let need = if step == SweepStep::Peek {
            1
        } else {
            SWEEP_DECISION_REQUESTS
        };
        if !budget.allows(state, c.installation_id, need).await {
            continue;
        }
        report.looked_at += 1;
        if let std::collections::hash_map::Entry::Vacant(v) = clients.entry(c.installation_id) {
            match GitHubClient::new(
                &state.secrets.github_app_id,
                &state.secrets.github_private_key,
                c.installation_id,
                &state.http,
            ) {
                Ok(g) => {
                    v.insert(g);
                }
                Err(e) => {
                    warn!(installation = c.installation_id, error = %e, "Draft sweep: no GitHub client");
                    continue;
                }
            }
        }
        let gh = &clients[&c.installation_id];
        if step == SweepStep::Peek {
            match gh.get_pull_request(&c.owner, &c.repo, c.pr).await {
                Ok(p) if peek_unchanged(c.hold.as_ref(), &p) => continue,
                Ok(_) => {}
                Err(_) => continue,
            }
            if !budget
                .allows(state, c.installation_id, SWEEP_DECISION_REQUESTS)
                .await
            {
                continue;
            }
        }
        let mut ctx = Ctx::new(state, gh, &c.team_id, &c.owner, &c.repo, c.pr);
        ctx.run_id = c.run_id.clone();
        let outcome = settle(&ctx).await;
        report.decided += 1;
        report
            .settled
            .push(format!("{}/{}#{}: {outcome:?}", c.owner, c.repo, c.pr));
    }
    report.retry_in = budget.retry_in();
    report
}

/// How often the sweeps run (the `review_sweep` schedule), in seconds.
pub const SWEEP_EVERY_SECS: u64 = 15 * 60;
/// The settings item a follow-up sweep is claimed under, once per gap.
const FOLLOW_UP_PK: &str = "SWEEP";
const FOLLOW_UP_SK: &str = "review_sweep#follow_up";

/// When to run the sweeps again after GitHub's budget skipped an
/// installation (`waits`: each sweep's `retry_in`): the shortest wait, when
/// it ends well before the next scheduled sweep. A skip at a quarter past
/// once waited fifteen minutes for a budget that refilled ten seconds later.
pub fn follow_up_delay(waits: &[Option<u64>]) -> Option<u64> {
    let soonest = waits.iter().flatten().copied().min()?;
    (soonest + 60 < SWEEP_EVERY_SECS).then_some(soonest.clamp(30, SWEEP_EVERY_SECS - 60))
}

/// Runs the sweeps again once the budget that skipped them refills
/// ([`follow_up_delay`]): one delayed `review_sweep` per gap, claimed so
/// several workers never send more than one.
pub async fn sweep_follow_up(state: &WorkerState, waits: &[Option<u64>]) {
    let Some(delay) = follow_up_delay(waits) else {
        return;
    };
    if state.config.ticket_queue_url.is_empty() {
        return;
    }
    let claimed = common::claim::claim(
        &state.dynamo,
        &state.config.settings_table_name,
        FOLLOW_UP_PK,
        FOLLOW_UP_SK,
        delay + 60,
    )
    .await;
    if !matches!(claimed, common::claim::Claim::Won) {
        return;
    }
    let sent = state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(serde_json::json!({"type": "review_sweep"}).to_string())
        .delay_seconds(delay as i32)
        .send()
        .await;
    match sent {
        Ok(_) => info!(
            delay_secs = delay,
            "GitHub's budget skipped a sweep: the sweeps run again once it refills"
        ),
        Err(e) => warn!(error = %e, "Could not send the follow-up sweep"),
    }
}

/// The candidates in the order the sweep takes them: those it decides
/// first (in their scan order), then those it only peeks at.
pub fn sweep_order(
    candidates: Vec<Candidate>,
    now: chrono::DateTime<chrono::Utc>,
    version: &str,
) -> Vec<Candidate> {
    let (mut decide, peek): (Vec<Candidate>, Vec<Candidate>) = candidates
        .into_iter()
        .partition(|c| sweep_step(c, now, version) == SweepStep::Decide);
    decide.extend(peek);
    decide
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unread_statuses_are_named_where_ci_reads_as_missing() {
        let ci = ci_standing(&[], &[]);
        assert!(!ci.green);
        let why = without_statuses(&ci);
        assert!(why.starts_with("the repository reports no CI checks on this head. "));
        assert!(why.contains(
            "CI was read from check runs only because CoderHelm can't read Commit statuses"
        ));
        assert!(why.contains("add Commit statuses: read"));
        let green = Ci {
            green: true,
            why: String::new(),
        };
        assert_eq!(without_statuses(&green), "");
    }

    #[test]
    fn a_red_commit_status_keeps_ci_from_green() {
        let runs = vec![
            serde_json::json!({"name": "lint", "status": "completed", "conclusion": "success"}),
        ];
        let statuses = vec![serde_json::json!({"context": "ci/jenkins", "state": "failure"})];
        let ci = ci_standing(&runs, &statuses);
        assert!(!ci.green);
        assert!(ci.why.contains("`ci/jenkins`"));
    }
    use serde_json::json;

    fn green_approved() -> Facts {
        Facts {
            draft: true,
            ci: Ci {
                green: true,
                why: String::new(),
            },
            approved: true,
            ..Default::default()
        }
    }

    #[test]
    fn one_of_two_attempts_is_never_marked_ready_before_the_pair_chooses() {
        let mut f = green_approved();
        // Green and approved: ready.
        assert!(matches!(decide(&f), Decision::Ready { .. }));
        // The same pull request as one of two attempts waits for the choice,
        // a wait of CoderHelm's own (never a person's hold), and is not sent
        // to review.
        f.pair_hold = Some("one of two attempts".into());
        match decide(&f) {
            Decision::Wait { why, .. } => assert!(why.contains("two attempts")),
            other => panic!("{other:?}"),
        }
        f.review_missing = true;
        f.approved = false;
        f.feature = Some(FeatureHold::default());
        assert!(!wants_review(&f));
        f.pair_hold = None;
        assert!(wants_review(&f));
    }

    fn preview(stage: common::preview::Stage) -> common::preview::State {
        common::preview::State {
            head: "abc".into(),
            stage,
            draft_gated: vec!["Deploy Preview".into(), "E2E on preview".into()],
            ..Default::default()
        }
    }

    fn deploy_check(name: &str, outcome: common::preview::Outcome) -> common::preview::CheckResult {
        common::preview::CheckResult {
            name: name.into(),
            outcome,
            url: format!("https://github.com/o/r/actions/runs/7/job/{}", name.len()),
            environment: String::new(),
            no_jobs: false,
        }
    }

    fn deploy_preview(
        stage: common::preview::Stage,
        checks: Vec<common::preview::CheckResult>,
    ) -> common::preview::State {
        common::preview::State {
            head: "abc".into(),
            stage,
            covers: vec![common::preview::Covering {
                check: "Deploy app".into(),
                workflow: ".github/workflows/deploy.yml".into(),
                label: "CI:DEPLOY_PREVIEW".into(),
                ..Default::default()
            }],
            checks,
            ..Default::default()
        }
    }

    /// The deploy label's workflow is also a failing CI check: one hold for
    /// it, never one from CI and one from the preview.
    #[test]
    fn a_failed_deploy_label_check_is_held_once() {
        use common::preview::{Outcome as O, Stage};
        let failing = deploy_preview(Stage::Failed, vec![deploy_check("Deploy app", O::Failed)]);
        // CI names it: only CI's hold.
        let f = Facts {
            head: "abc".into(),
            ci: Ci {
                green: false,
                why: "CI fails on this head: `Deploy app`".into(),
            },
            preview: Some(failing.clone()),
            ..green_approved()
        };
        match found(&f) {
            Decision::Held { reasons } => {
                assert_eq!(reasons.len(), 1, "{reasons:?}");
                assert!(reasons[0].line().starts_with("CI is failing on this head"));
            }
            d => panic!("{d:?}"),
        }
        // A later skipped run hides it from CI, which reads green: the
        // preview's hold names it, with the fix loop's words.
        let f = Facts {
            head: "abc".into(),
            preview: Some(failing),
            ..green_approved()
        };
        match found(&f) {
            Decision::Held { reasons } => {
                assert_eq!(reasons.len(), 1, "{reasons:?}");
                assert!(reasons[0]
                    .line()
                    .starts_with("The deploy label's checks failed: `Deploy app`"));
                assert!(reasons[0].line().contains("CoderHelm fixes the cause"));
            }
            d => panic!("{d:?}"),
        }
    }

    /// A deploy workflow that failed before any job ran has nothing on the
    /// branch to fix: a person re-runs it, and the hold says so.
    #[test]
    fn a_deploy_workflow_that_failed_to_start_is_a_persons_hold() {
        use common::preview::{Outcome as O, Stage};
        let mut c = deploy_check("Deploy app", O::Failed);
        c.no_jobs = true;
        let f = Facts {
            head: "abc".into(),
            preview: Some(deploy_preview(Stage::Failed, vec![c])),
            ..green_approved()
        };
        match decide(&f) {
            Decision::Held { reasons } => {
                assert_eq!(reasons.len(), 1, "{reasons:?}");
                let l = reasons[0].line();
                assert!(l.contains("`Deploy app` failed to start ([run](https://github.com/o/r/actions/runs/7/job/10))"), "{l}");
                assert!(l.contains("nothing on this branch to fix"), "{l}");
                assert!(!l.contains("CoderHelm fixes the cause"), "{l}");
            }
            d => panic!("{d:?}"),
        }
    }

    /// A check held for a protected environment asks for that approval,
    /// naming the environment, instead of waiting on time.
    #[test]
    fn a_check_held_for_an_environment_asks_for_that_approval() {
        use common::preview::{Outcome as O, Stage};
        let mut c = deploy_check("Deploy app", O::Waiting);
        c.environment = "preview".into();
        let f = Facts {
            head: "abc".into(),
            preview: Some(deploy_preview(Stage::Approval, vec![c.clone()])),
            ..green_approved()
        };
        match decide(&f) {
            Decision::Held { reasons } => {
                let l = reasons[0].line();
                assert!(l.starts_with("A check is waiting for an environment's approval: `Deploy app` waiting for an approval ([run]("), "{l}");
                assert!(
                    l.contains("Approve the deployment to `preview` on the workflow run"),
                    "{l}"
                );
            }
            d => panic!("{d:?}"),
        }
        c.environment.clear();
        let f = Facts {
            head: "abc".into(),
            preview: Some(deploy_preview(Stage::Approval, vec![c])),
            ..green_approved()
        };
        match decide(&f) {
            Decision::Held { reasons } => {
                assert!(reasons[0]
                    .line()
                    .contains("Approve the waiting deployment on the workflow run"))
            }
            d => panic!("{d:?}"),
        }
    }

    /// A web change was once marked ready with its preview deploy and
    /// preview end-to-end checks skipped (they skip drafts), and nothing
    /// waited for them. Now the draft is marked ready for them and stays
    /// "being proven" until they pass.
    #[test]
    fn a_draft_web_change_is_proven_on_its_preview_before_it_is_ready() {
        let f = Facts {
            head: "abc".into(),
            preview: Some(preview(common::preview::Stage::Triggered)),
            ..green_approved()
        };
        let d = decide(&f);
        let Decision::Proving { why, reasons } = &d else {
            panic!("proving expected, got {d:?}");
        };
        assert!(reasons.is_empty());
        assert!(
            why.contains("`Deploy Preview`") && why.contains("`E2E on preview`"),
            "{why}"
        );
        // Marked ready and still deploying: it waits, never plain ready.
        let running = Facts {
            draft: false,
            body: PROVING_MARK.into(),
            preview: Some(preview(common::preview::Stage::Deploying)),
            ..f.clone()
        };
        assert_eq!(
            decide(&running),
            Decision::Proving {
                why: PREVIEW_WAIT.into(),
                reasons: Vec::new()
            }
        );
        // Checked: ready.
        let checked = Facts {
            preview: Some(preview(common::preview::Stage::Checked)),
            ..running.clone()
        };
        assert!(matches!(decide(&checked), Decision::Ready { .. }));
    }

    #[test]
    fn a_visible_change_with_no_e2e_spec_is_not_ready() {
        let mut p = preview(common::preview::Stage::Checked);
        p.e2e_required = true;
        let f = Facts {
            head: "abc".into(),
            preview: Some(p.clone()),
            ..green_approved()
        };
        // CoderHelm's own work: a wait while it writes the spec, never a
        // person's hold.
        assert!(
            matches!(decide(&f), Decision::Wait { ref why, .. } if why == E2E_WAIT),
            "{:?}",
            decide(&f)
        );
        p.e2e_covered = true;
        let ok = Facts {
            preview: Some(p),
            ..f
        };
        assert!(matches!(decide(&ok), Decision::Ready { .. }));
    }

    /// A security fix whose CI the fix loop couldn't get green (it handed
    /// the pull request off): it stays a draft, and the hold names the
    /// failing checks at the top of the description.
    #[test]
    fn a_security_fix_with_failing_ci_stays_a_draft_and_says_what_broke() {
        let runs = vec![
            json!({"name": "build", "status": "completed", "conclusion": "success"}),
            json!({"name": "test", "status": "completed", "conclusion": "failure"}),
        ];
        let f = Facts {
            draft: true,
            security: true,
            body: format!("{}\n## Summary\nFixes it.", common::security_fixes::MARKER),
            ci: ci_standing(&runs, &[]),
            ..Default::default()
        };
        assert!(reads_ci(&f));
        // The description's own marker is not an open security item.
        assert!(!super::super::proof::holds_security_items(&f.body));
        assert!(super::super::proof::holds_security_items(
            "- Token logged in plain text <!-- coderhelm:security -->"
        ));
        // CoderHelm's note on a ready pull request (incident bv); the
        // reason as found names the checks.
        assert!(matches!(decide(&f), Decision::Ready { open }
            if open.iter().any(|o| o.starts_with(NOTE_PREFIX))));
        let d = found(&f);
        let Decision::Held { reasons } = &d else {
            panic!("held expected, got {d:?}");
        };
        assert_eq!(reasons.len(), 1);
        assert!(reasons[0]
            .line()
            .contains("This security fix doesn't pass CI: `test`"));
        let section = status_section(&d);
        assert!(section.contains("**This pull request stays a draft.**"));
        assert!(section.contains("`test`"));
        // The same pull request without the marker is any other run's: its
        // failing check is found the same way (`outcome::ci_blocker`).
        let plain = Facts {
            security: false,
            ..f.clone()
        };
        let Decision::Held { reasons } = found(&plain) else {
            panic!("held expected");
        };
        assert!(reasons[0]
            .line()
            .contains("CI is failing on this head: `test`"));
        // Green CI: ready.
        let green = Facts {
            ci: Ci {
                green: true,
                why: String::new(),
            },
            ..f.clone()
        };
        assert!(matches!(decide(&green), Decision::Ready { .. }));
        // Running CI: a wait, never a ready.
        let running = Facts {
            ci: ci_standing(
                &[json!({"name": "test", "status": "in_progress", "conclusion": null})],
                &[],
            ),
            ..f.clone()
        };
        assert!(matches!(decide(&running), Decision::Wait { .. }));
        // Failing only on what the base branch fails too: not this change's.
        let base = Facts {
            red_on_base: true,
            ..f.clone()
        };
        assert!(matches!(decide(&base), Decision::Ready { .. }));
        // A repository without CI isn't held for it.
        let none = Facts {
            ci: ci_standing(&[], &[]),
            ..f
        };
        assert!(matches!(decide(&none), Decision::Ready { .. }));
    }

    fn sandbox_fails() -> FeatureHold {
        FeatureHold {
            sandbox_failed: vec![
                "npm run test:unit: 2 failed".into(),
                "npm run lint: 1 error".into(),
            ],
            checklist_fails: vec![],
        }
    }

    #[test]
    fn sandbox_failures_dont_hold_a_pr_whose_ci_is_green_and_review_approved() {
        let f = Facts {
            feature: Some(sandbox_fails()),
            ..green_approved()
        };
        match decide(&f) {
            Decision::Ready { open } => {
                assert_eq!(open.len(), 2);
                assert!(open[0].starts_with("CoderHelm's sandbox check failed: npm run test:unit"));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_checklist_item_doesnt_hold_either() {
        let f = Facts {
            feature: Some(FeatureHold {
                sandbox_failed: vec![],
                checklist_fails: vec!["test map entry: not listed: e2e/map.json: a.spec.ts".into()],
            }),
            ..green_approved()
        };
        assert!(matches!(decide(&f), Decision::Ready { open } if open.len() == 1));
    }

    #[test]
    fn without_green_ci_or_an_approval_coderhelms_own_findings_hold_with_the_reason_named() {
        let f = Facts {
            feature: Some(sandbox_fails()),
            ci: Ci {
                green: false,
                why: "CI fails on this head: `test`".into(),
            },
            approved: true,
            draft: true,
            ..Default::default()
        };
        match found(&f) {
            Decision::Held { reasons } => {
                assert_eq!(reasons.len(), 1);
                assert!(reasons[0].what.contains("npm run test:unit"));
                assert!(reasons[0].what.contains("CI fails on this head: `test`"));
                // CoderHelm marks it ready itself: nothing is handed to a person.
                assert!(reasons[0].todo.contains("CoderHelm marks it ready"));
                assert_eq!(common::rendered::person_text(&reasons[0].todo), None);
            }
            other => panic!("{other:?}"),
        }
        let f = Facts {
            feature: Some(sandbox_fails()),
            approved: false,
            ..green_approved()
        };
        assert!(matches!(found(&f), Decision::Held { reasons }
            if reasons[0].what.contains("review hasn't approved")));
    }

    #[test]
    fn what_a_person_must_decide_keeps_the_draft_even_with_green_ci_and_an_approval() {
        let security = format!(
            "## Summary\nx\n\n{}\n## Open items\n- The token check. {}\n{}",
            crate::passes::proof::UNVERIFIED_START,
            crate::passes::proof::SECURITY_MARK,
            crate::passes::proof::UNVERIFIED_END
        );
        let f = Facts {
            body: security,
            ..green_approved()
        };
        // Found as a hold, and listed as CoderHelm's note: not a person's.
        assert!(matches!(found(&f), Decision::Held { reasons }
            if reasons[0].what.contains("Security items")));
        assert!(matches!(decide(&f), Decision::Ready { open }
            if open.iter().any(|o| o.contains("Security items"))));

        let f = Facts {
            put_back_by: Some("dana".into()),
            ..green_approved()
        };
        assert!(matches!(decide(&f), Decision::Held { reasons }
            if reasons[0].what == "`dana` put it back to draft"));

        let f = Facts {
            test_fix: Some(TestHold::Refused(
                "it adds what the failing-test rules refuse: a wait".into(),
            )),
            ..green_approved()
        };
        assert!(matches!(found(&f), Decision::Held { .. }));

        let f = Facts {
            links_blocking: vec!["/old redirects to a 404".into()],
            ..green_approved()
        };
        assert!(matches!(found(&f), Decision::Held { reasons }
            if reasons[0].what.contains("/old redirects to a 404")));

        let f = Facts {
            e2e: E2e::Refused,
            ..green_approved()
        };
        assert!(matches!(found(&f), Decision::Held { .. }));

        let f = Facts {
            test_fix: Some(TestHold::GaveUp("the repeat run never passed".into())),
            ..green_approved()
        };
        assert!(matches!(found(&f), Decision::Held { reasons }
            if reasons[0].todo.contains("mark it ready yourself")));
    }

    #[test]
    fn what_settles_by_itself_is_a_wait() {
        let f = Facts {
            test_fix: Some(TestHold::Wait("the repeat run hasn't passed yet".into())),
            ..green_approved()
        };
        assert!(matches!(decide(&f), Decision::Wait { why, .. } if why.contains("repeat run")));
        let f = Facts {
            e2e: E2e::Running,
            ..green_approved()
        };
        assert!(matches!(decide(&f), Decision::Wait { .. }));
        let f = Facts {
            title: format!("{}flaky login test", crate::passes::e2e::FIX_TICKET_PREFIX),
            ..green_approved()
        };
        assert!(matches!(decide(&f), Decision::Wait { .. }));
        let f = Facts { proven: true, ..f };
        assert!(matches!(decide(&f), Decision::Ready { .. }));
    }

    #[test]
    fn a_closed_pr_is_left_alone_and_a_ready_one_stays_ready() {
        let f = Facts {
            closed: true,
            put_back_by: Some("dana".into()),
            ..green_approved()
        };
        assert_eq!(decide(&f), Decision::Closed);
        let f = Facts {
            draft: false,
            ..green_approved()
        };
        assert_eq!(decide(&f), Decision::Ready { open: vec![] });
    }

    #[test]
    fn every_hold_is_named_on_the_description_and_goes_once_ready() {
        let held = Decision::Held {
            reasons: vec![Reason::new(
                "Security items are open under Open items",
                "Fix them.",
            )],
        };
        let body = body_for("## Summary\nx", &held).unwrap();
        assert!(body.starts_with(STATUS_START), "{body}");
        assert!(body.contains("**This pull request stays a draft.**"));
        assert!(body.contains("- Security items are open under Open items. Fix them."));
        // Written once.
        assert_eq!(body_for(&body, &held), None);
        // The status never reads as a hold marker of its own.
        assert!(body_holds(&body).is_empty());
        let ready = Decision::Ready {
            open: vec!["CoderHelm's sandbox check failed: npm test: 2 failed".into()],
        };
        let after = body_for(&body, &ready).unwrap();
        assert!(!after.contains(STATUS_START));
        assert!(after.contains("## Open items"));
        assert!(after.contains("npm test: 2 failed. CI is green and the review approved"));
        assert!(after.contains(crate::passes::proof::READY_OPEN_MARK));
        // Again: the same open item, once.
        assert_eq!(body_for(&after, &ready), None);
        let wait = Decision::Wait {
            why: "its repeat runs are going".into(),
            until: None,
        };
        assert!(body_for("x", &wait)
            .unwrap()
            .contains("stays a draft for now:** its repeat runs are going."));
    }

    #[test]
    fn an_open_item_the_rules_already_listed_isnt_listed_twice() {
        let body = format!(
            "{}\n## Open items\n- npm test: 2 failed Fix it on this branch.\n{}",
            crate::passes::proof::UNVERIFIED_START,
            crate::passes::proof::UNVERIFIED_END
        );
        let lines = open_item_lines(
            &body,
            &["CoderHelm's sandbox check failed: npm test: 2 failed".into()],
        );
        assert!(lines.is_empty());
    }

    #[test]
    fn ci_leaves_out_coderhelms_own_checks() {
        let run = |name: &str, conclusion: &str, slug: &str| {
            json!({"name": name, "status": "completed", "conclusion": conclusion,
                   "started_at": "2026-11-06T22:10:00Z", "app": {"slug": slug}})
        };
        let ci = ci_standing(
            &[
                run("build", "success", "github-actions"),
                run(common::review_check::CHECK_NAME, "failure", "coderhelm"),
            ],
            &[],
        );
        assert!(ci.green, "{ci:?}");
        let ci = ci_standing(&[run("build", "failure", "github-actions")], &[]);
        assert!(!ci.green && ci.why.contains("`build`"));
        let ci = ci_standing(
            &[run(
                common::review_check::CHECK_NAME,
                "success",
                "coderhelm",
            )],
            &[],
        );
        assert!(!ci.green && ci.why.contains("no CI checks"));
        let pending = json!({"name": "e2e", "status": "in_progress", "conclusion": null});
        assert!(ci_standing(&[pending], &[]).why.contains("still running"));
    }

    #[test]
    fn a_refusal_from_coderhelms_broker_says_so_and_waits_for_it() {
        let e = common::hybrid::client::answer_error(502, &serde_json::Value::Null);
        let boxed: Box<dyn std::error::Error + Send + Sync> = Box::new(e);
        let r = Refused::of("the pull request couldn't be read", &*boxed, 0);
        assert!(
            r.what.contains("no GitHub token from CoderHelm"),
            "{}",
            r.what
        );
        assert!(!r.what.contains("GitHub refused"), "{}", r.what);
        assert!(r.wait_secs >= 30);
        // GitHub's own refusal still reads as GitHub's.
        let gh: Box<dyn std::error::Error + Send + Sync> = "422 Unprocessable".into();
        assert!(Refused::of("x", &*gh, 0).what.contains("GitHub refused"));
        // Only the first try of a series is a warning.
        assert!(refusal_is_news(1));
        assert!(!refusal_is_news(2) && !refusal_is_news(7));
    }

    #[test]
    fn refused_tries_wait_longer_each_time_up_to_one_delay() {
        assert_eq!(backoff_secs(0), 60);
        assert_eq!(backoff_secs(1), 120);
        assert_eq!(backoff_secs(3), 480);
        assert_eq!(backoff_secs(4), MAX_DELAY_SECS);
        assert_eq!(backoff_secs(30), MAX_DELAY_SECS);
        // A rate limit waits for GitHub's reset.
        let e: Box<dyn std::error::Error + Send + Sync> =
            "HTTP status client error (403 Forbidden) for url (https://api.github.com/graphql): \
             API rate limit exceeded"
                .into();
        let r = Refused::of("GitHub didn't mark it ready", &*e, 0);
        assert!(r.what.contains("GitHub's rate limit"), "{r:?}");
        assert_eq!(r.wait_secs, 60);
    }

    #[test]
    fn the_mark_ready_message_carries_its_tries_and_stays_compatible() {
        let old = r#"{"type":"mark_ready","team_id":"T","installation_id":1,"repo_owner":"o","repo_name":"r","pr_number":5}"#;
        match serde_json::from_str::<WorkerMessage>(old).unwrap() {
            WorkerMessage::MarkReady(m) => {
                assert_eq!(m.attempt, 0);
                assert_eq!(m.not_before, 0);
                assert!(m.run_id.is_empty());
                assert_eq!(m.squash_keep_first, None);
            }
            other => panic!("{other:?}"),
        }
        let m = WorkerMessage::MarkReady(MarkReadyMessage {
            team_id: "T".into(),
            pr_number: 5,
            run_id: "01R".into(),
            attempt: 3,
            not_before: 99,
            squash_keep_first: Some(true),
            ..Default::default()
        });
        let back: WorkerMessage =
            serde_json::from_str(&serde_json::to_string(&m).unwrap()).unwrap();
        match back {
            WorkerMessage::MarkReady(b) => {
                assert_eq!((b.attempt, b.not_before, b.run_id.as_str()), (3, 99, "01R"));
                assert_eq!(b.squash_keep_first, Some(true));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_peek_finds_a_held_ready_pull_request_unchanged_until_its_head_moves() {
        let mut held = DraftHold::new(Kind::Held, vec![Reason::new("a", "")], 9, "").unwrap();
        held.ready = true;
        held.head = "abc".into();
        let pr = |state: &str, draft: bool, sha: &str| serde_json::json!({ "state": state, "draft": draft, "head": { "sha": sha } });
        // Marked ready by CoderHelm, held, same head: nothing to decide.
        assert!(peek_unchanged(Some(&held), &pr("open", false, "abc")));
        // A new commit, a closed pull request, or a person's draft again.
        assert!(!peek_unchanged(Some(&held), &pr("open", false, "def")));
        assert!(!peek_unchanged(Some(&held), &pr("closed", false, "abc")));
        assert!(!peek_unchanged(Some(&held), &pr("open", true, "abc")));
        // A wait is how a proof ends: decided again each sweep.
        let mut waiting = held.clone();
        waiting.kind = Kind::Waiting;
        assert!(!peek_unchanged(Some(&waiting), &pr("open", false, "abc")));
        // A hold of a draft that stays a draft, as before.
        let draft_hold = DraftHold::new(Kind::Held, vec![Reason::new("a", "")], 9, "").unwrap();
        assert!(peek_unchanged(Some(&draft_hold), &pr("open", true, "abc")));
        assert!(!peek_unchanged(
            Some(&draft_hold),
            &pr("open", false, "abc")
        ));
        // No head on the hold: never taken for unchanged.
        held.head.clear();
        assert!(!peek_unchanged(Some(&held), &pr("open", false, "")));
    }

    #[test]
    fn the_sweep_decides_silent_drafts_and_peeks_at_recent_holds() {
        let now = chrono::Utc::now();
        let c = Candidate {
            team_id: "T".into(),
            run_id: "01R".into(),
            status: "completed".into(),
            owner: "o".into(),
            repo: "r".into(),
            pr: 583,
            installation_id: 1,
            hold: None,
        };
        assert_eq!(sweep_step(&c, now, ""), SweepStep::Decide);
        let held = DraftHold::new(Kind::Held, vec![Reason::new("a", "")], 583, "").unwrap();
        let c2 = Candidate {
            status: "needs_input".into(),
            hold: Some(held.clone()),
            ..c.clone()
        };
        assert_eq!(sweep_step(&c2, now, ""), SweepStep::Peek);
        assert_eq!(
            sweep_step(
                &c2,
                now + chrono::Duration::seconds(RECHECK_HELD_SECS + 1),
                ""
            ),
            SweepStep::Decide
        );
        // Waiting on a person for something that isn't the draft.
        let c3 = Candidate {
            status: "needs_input".into(),
            hold: None,
            ..c.clone()
        };
        assert_eq!(sweep_step(&c3, now, ""), SweepStep::Skip);
    }

    #[test]
    fn a_candidate_is_read_from_its_pull_request_url() {
        let item: HashMap<String, AttributeValue> = [
            ("team_id", attr_s("T")),
            ("run_id", attr_s("01R")),
            ("status", attr_s("completed")),
            ("pr_number", attr_n(583)),
            ("pr_url", attr_s("https://github.com/acme/api/pull/583")),
            ("repo", attr_s("acme/web")),
            ("installation_id", attr_n(9)),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
        let c = candidate_of(&item).unwrap();
        assert_eq!(
            (c.owner.as_str(), c.repo.as_str(), c.pr),
            ("acme", "api", 583)
        );
        assert_eq!(c.installation_id, 9);
    }
}
