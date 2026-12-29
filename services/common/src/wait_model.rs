//! One model for every wait a run or its pull request sits in.
//!
//! A run's pull request stayed a draft for a wait nothing required (an
//! end-to-end proof for a change with nothing a person sees), and nothing
//! was set to end it. The same shape turned up elsewhere: finished
//! runs still named checks as running (`ci_wait` never cleared), and holds
//! outlived the run or pull request they were for. Each wait was
//! made by its own code, so each could forget a way out.
//!
//! A wait is now made one way ([`hold`] for a draft hold) and says:
//!
//! - **what it waits for** (its reasons);
//! - **why it is required**, checked against the facts the caller names
//!   ([`Required`]): a wait whose fact is false is refused
//!   ([`Refused::NotRequired`]), so it is never made;
//! - **what wakes it** ([`Wake`]): an event, a timer, or the sweep;
//! - **a deadline** and **what happens at it** ([`AtDeadline`]): release,
//!   retry, or hand to a person with one question.
//!
//! The sweep settles what no longer applies ([`stale_waits`]): a check wait
//! or hold on a run that ended, a check wait the run's green result
//! already answered. A test reads the sources and fails if code makes a
//! draft hold any other way, or writes the check wait from a place that
//! is not listed.

use crate::ci_watch::Wait;
use crate::draft_hold::{DraftHold, Kind, Reason, WAIT_LIMIT_SECS};

/// What wakes a wait to be looked at again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Wake {
    /// The scheduled sweep (every held draft is decided again by it, and
    /// on its first pass after a release).
    Sweep,
    /// A webhook or message of this name.
    Event(&'static str),
    /// A delayed message due in this many seconds.
    Timer(u64),
}

impl Wake {
    pub fn label(&self) -> String {
        match self {
            Wake::Sweep => "sweep".into(),
            Wake::Event(e) => format!("event:{e}"),
            Wake::Timer(s) => format!("timer:{s}"),
        }
    }
}

/// What happens when a wait reaches its deadline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AtDeadline {
    /// The wait ends: what it waited for no longer matters.
    Release,
    /// CoderHelm acts again (checks the pull request in a fresh step) and
    /// waits once more, a bounded number of times.
    Retry,
    /// A person is asked this one question, with a notification.
    AskPerson(String),
}

impl AtDeadline {
    pub fn label(&self) -> String {
        match self {
            AtDeadline::Release => "release".into(),
            AtDeadline::Retry => "retry".into(),
            AtDeadline::AskPerson(q) => format!("ask:{q}"),
        }
    }
}

/// The fact that makes a wait required, as the caller read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Required {
    /// The fact's name ("e2e_required").
    pub fact: &'static str,
    /// Whether it is true now.
    pub holds: bool,
}

impl Required {
    /// A wait the decision itself derived from the facts it just read.
    pub fn decided() -> Self {
        Required {
            fact: "decision",
            holds: true,
        }
    }
    pub fn fact(fact: &'static str, holds: bool) -> Self {
        Required { fact, holds }
    }
}

/// Everything a draft hold needs before it exists.
#[derive(Debug, Clone)]
pub struct HoldSpec {
    pub kind: Kind,
    pub reasons: Vec<Reason>,
    pub pr_number: u64,
    pub pr_url: String,
    pub required: Required,
    pub wake: Wake,
    /// Seconds from now to the deadline; must be positive.
    pub deadline_secs: i64,
    pub at_deadline: AtDeadline,
}

/// Why a wait was not made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    /// The fact that would make it required is false.
    NotRequired(&'static str),
    /// It names nothing it waits for.
    NoReason,
    /// No deadline.
    NoDeadline,
    /// It hands to a person with no question.
    NoQuestion,
}

/// Default deadline for a kind: a wait CoderHelm settles itself is looked
/// at again after [`WAIT_LIMIT_SECS`]; a person's hold is reminded after a
/// day; a failed mark-ready tries again within the hour.
pub fn default_deadline(kind: Kind) -> (i64, AtDeadline) {
    match kind {
        Kind::Waiting => (WAIT_LIMIT_SECS, AtDeadline::Retry),
        Kind::Failed => (3600, AtDeadline::Retry),
        Kind::Held => (
            24 * 3600,
            AtDeadline::AskPerson("What should happen to this pull request?".into()),
        ),
    }
}

/// The one way a draft hold is made.
pub fn hold(spec: HoldSpec) -> Result<DraftHold, Refused> {
    if !spec.required.holds {
        return Err(Refused::NotRequired(spec.required.fact));
    }
    if spec.deadline_secs <= 0 {
        return Err(Refused::NoDeadline);
    }
    if matches!(&spec.at_deadline, AtDeadline::AskPerson(q) if q.trim().is_empty()) {
        return Err(Refused::NoQuestion);
    }
    let mut h = DraftHold::new(spec.kind, spec.reasons, spec.pr_number, &spec.pr_url)
        .ok_or(Refused::NoReason)?;
    h.wake = spec.wake.label();
    h.deadline = (chrono::Utc::now() + chrono::Duration::seconds(spec.deadline_secs)).to_rfc3339();
    h.at_deadline = spec.at_deadline.label();
    Ok(h)
}

/// The hold with its deadline brought forward to `at` (RFC 3339), when what
/// it waits for ends sooner than the kind's own deadline: a wait counted in
/// minutes is looked at again when they are over. Never moved later.
pub fn due_by(mut h: DraftHold, at: &str) -> DraftHold {
    let time = |s: &str| chrono::DateTime::parse_from_rfc3339(s).ok();
    if let Some(sooner) = time(at) {
        if time(&h.deadline).is_none_or(|d| sooner < d) {
            h.deadline = at.to_string();
        }
    }
    h
}

/// A spec with the kind's own deadline, woken by the sweep.
pub fn spec(
    kind: Kind,
    reasons: Vec<Reason>,
    pr_number: u64,
    pr_url: &str,
    required: Required,
) -> HoldSpec {
    let (deadline_secs, at_deadline) = default_deadline(kind);
    HoldSpec {
        kind,
        reasons,
        pr_number,
        pr_url: pr_url.to_string(),
        required,
        wake: Wake::Sweep,
        deadline_secs,
        at_deadline,
    }
}

/// Whether the hold's deadline has passed at `now`. A hold with none is
/// treated as due once its last decision is old (the sweep's own limit).
pub fn deadline_passed(h: &DraftHold, now: chrono::DateTime<chrono::Utc>) -> bool {
    match chrono::DateTime::parse_from_rfc3339(&h.deadline) {
        Ok(t) => now >= t.with_timezone(&chrono::Utc),
        Err(_) => h.stale(WAIT_LIMIT_SECS, now),
    }
}

/// What a hold is until, in one sentence: when it is looked at again and
/// what happens then. `None` for a hold with no deadline recorded.
pub fn until_words(h: &DraftHold) -> Option<String> {
    if h.deadline.is_empty() {
        return None;
    }
    let then = match h.at_deadline.split_once(':') {
        Some(("ask", q)) => format!("a person is asked: {q}"),
        None if h.at_deadline == "release" => "the wait ends".to_string(),
        _ => "CoderHelm acts again on the pull request".to_string(),
    };
    Some(format!(
        "CoderHelm looks again by {}; then {then}.",
        h.deadline
    ))
}

/// Run statuses after which nothing waits on the run's pull request: the
/// run's work is over or a newer run took it.
pub const ENDED: &[&str] = &[
    "merged",
    "closed",
    "failed",
    "cancelled",
    "retried",
    "covered_by_pr",
    "no_change",
];

/// What a run record keeps of its waits, as the sweep reads it.
#[derive(Debug, Clone, Default)]
pub struct RunWaits {
    pub status: String,
    /// `ci_last` ("passed", "failed", ...).
    pub ci_last: String,
    /// The run's last write (unix seconds).
    pub updated: i64,
    pub ci_wait: Option<Wait>,
    pub has_hold: bool,
    /// The hold already carries `draft_settled`.
    pub settled: bool,
}

/// A wait the run still carries that no longer applies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StaleWait {
    /// Remove `ci_wait` (and its due check): why.
    CiWait(&'static str),
    /// Remove `draft_hold` and mark it settled: why.
    Hold(&'static str),
}

/// How long after a check wait was kept a red final result must have been
/// seen on the run before the wait is called stale.
pub const RED_WAIT_SECS: i64 = 3600;

/// The waits of a run that no longer apply. Pure; the sweep removes them.
pub fn stale_waits(r: &RunWaits) -> Vec<StaleWait> {
    let mut out = Vec::new();
    let ended = ENDED.contains(&r.status.as_str());
    if let Some(w) = &r.ci_wait {
        if ended {
            out.push(StaleWait::CiWait("the run ended"));
        } else if r.status != "awaiting_ci"
            && r.status != "running"
            && r.status != "queued"
            && w.since <= r.updated
            && (r.ci_last == "passed"
                // A red result ends the wait too, once the run has been
                // written an hour or more after the wait was kept (a fresh
                // wait for a fix just pushed is not this one).
                || (r.ci_last == "failed" && r.updated - w.since >= RED_WAIT_SECS))
        {
            // A final result, green or red, is the end of the wait: the
            // checks it names are no longer what the run waits on (a red
            // one is the run's own failure to deal with, and a check that
            // GitHub never closes would otherwise be named for ever).
            out.push(StaleWait::CiWait(
                "the run's final check result came after this wait was kept",
            ));
        }
    }
    if r.has_hold && ended && !r.settled {
        out.push(StaleWait::Hold("the run ended"));
    }
    out
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_deadline_is_only_brought_forward() {
        let h = hold(spec(
            Kind::Waiting,
            vec![Reason::new("the deploy is running", "")],
            1,
            "",
            Required::decided(),
        ))
        .unwrap();
        let in_mins = |m: i64| (chrono::Utc::now() + chrono::Duration::minutes(m)).to_rfc3339();
        let soon = in_mins(6);
        assert_eq!(due_by(h.clone(), &soon).deadline, soon);
        assert_eq!(due_by(h.clone(), &in_mins(600)).deadline, h.deadline);
        assert_eq!(due_by(h.clone(), "").deadline, h.deadline);
    }

    use super::*;

    fn reasons() -> Vec<Reason> {
        vec![Reason::new("the preview is deploying", "")]
    }

    #[test]
    fn a_wait_is_made_with_its_wake_and_deadline() {
        let h = hold(spec(Kind::Waiting, reasons(), 7, "", Required::decided())).unwrap();
        assert_eq!(h.wake, "sweep");
        assert_eq!(h.at_deadline, "retry");
        assert!(!h.deadline.is_empty());
        assert!(!deadline_passed(&h, chrono::Utc::now()));
        assert!(deadline_passed(
            &h,
            chrono::Utc::now() + chrono::Duration::seconds(WAIT_LIMIT_SECS + 5)
        ));
    }

    #[test]
    fn every_kind_has_a_wake_a_deadline_and_a_deadline_action() {
        for kind in [Kind::Held, Kind::Waiting, Kind::Failed] {
            let h = hold(spec(kind, reasons(), 1, "", Required::decided())).unwrap();
            assert!(!h.wake.is_empty(), "{kind:?} has no wake");
            assert!(!h.deadline.is_empty(), "{kind:?} has no deadline");
            assert!(!h.at_deadline.is_empty(), "{kind:?} has no deadline action");
        }
    }

    #[test]
    fn a_wait_nothing_requires_is_never_made() {
        let r = hold(spec(
            Kind::Waiting,
            reasons(),
            7,
            "",
            Required::fact("e2e_required", false),
        ));
        assert_eq!(r.unwrap_err(), Refused::NotRequired("e2e_required"));
        let mut s = spec(Kind::Waiting, reasons(), 7, "", Required::decided());
        s.deadline_secs = 0;
        assert_eq!(hold(s).unwrap_err(), Refused::NoDeadline);
        let mut s = spec(Kind::Held, reasons(), 7, "", Required::decided());
        s.at_deadline = AtDeadline::AskPerson("  ".into());
        assert_eq!(hold(s).unwrap_err(), Refused::NoQuestion);
        let s = spec(Kind::Held, vec![], 7, "", Required::decided());
        assert_eq!(hold(s).unwrap_err(), Refused::NoReason);
    }

    #[test]
    fn waits_a_run_no_longer_has_are_stale() {
        let wait = Wait {
            head: "abc".into(),
            pending: vec!["Plan prod (in_progress)".into()],
            since: 100,
            ..Wait::default()
        };
        let base = RunWaits {
            status: "completed".into(),
            ci_last: "passed".into(),
            updated: 200,
            ci_wait: Some(wait.clone()),
            has_hold: true,
            settled: false,
        };
        // The finished run whose green result came after the wait.
        assert_eq!(
            stale_waits(&base),
            vec![StaleWait::CiWait(
                "the run's final check result came after this wait was kept"
            )]
        );
        // A red final result ends it too: checks GitHub never closed are
        // not what a run with a failed result waits on.
        let red = RunWaits {
            ci_last: "failed".into(),
            status: "needs_input".into(),
            updated: 100 + RED_WAIT_SECS,
            ..base.clone()
        };
        assert_eq!(
            stale_waits(&red),
            vec![StaleWait::CiWait(
                "the run's final check result came after this wait was kept"
            )]
        );
        // But not a fresh wait for a fix just pushed.
        let fresh = RunWaits {
            updated: 100 + RED_WAIT_SECS - 1,
            ..red.clone()
        };
        assert!(stale_waits(&fresh).is_empty());
        // A wait kept after the run's last write is a live one (webhooks).
        let later = RunWaits {
            updated: 50,
            ..base.clone()
        };
        assert!(stale_waits(&later).is_empty());
        // A merged run keeps neither.
        let merged = RunWaits {
            status: "merged".into(),
            ..base.clone()
        };
        assert_eq!(
            stale_waits(&merged),
            vec![
                StaleWait::CiWait("the run ended"),
                StaleWait::Hold("the run ended")
            ]
        );
        // Already settled, nothing to do; and a run still waiting on CI
        // keeps its wait.
        let done = RunWaits {
            ci_wait: None,
            settled: true,
            ..merged
        };
        assert!(stale_waits(&done).is_empty());
        let waiting = RunWaits {
            status: "awaiting_ci".into(),
            ..base
        };
        assert!(stale_waits(&waiting).is_empty());
    }
}
