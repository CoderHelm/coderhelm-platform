//! A run that waits on a person goes on by itself once the person's input
//! arrives.
//!
//! A run that stopped for a person used to say "... then press Retry", and
//! a comment on its ticket was only kept as context for some later run. The
//! person answered and the run went on waiting. Now what the run waits for
//! wakes it, the way a person's Retry would (`POST /api/runs/{id}/retry`):
//!
//! - [`Wake::Comment`]: a person's comment or reply on the run's ticket
//!   (a Jira comment, or a comment on the GitHub issue);
//! - [`Wake::Access`]: GitHub reports access granted to the CoderHelm app
//!   (a repository added to its installation, a permission accepted, the
//!   app installed again);
//! - [`Wake::Limit`]: the team's usage limit raised or cleared so runs may
//!   start again, or a new month that resets it (the worker's 15-minute
//!   sweep reads each waiting team's limit: `passes::run_wake`);
//! - [`Wake::Approval`]: the approval the run's agent policy asked for was
//!   answered: the same run goes on, so the one-time grant (kept for that
//!   run) applies ([`approval_resumes`]);
//! - an alert run (no ticket thread): the alert firing again resumes it,
//!   and the alert clearing closes it ([`alert_wake`], [`for_alert`]).
//!
//! Every wait names one of these in its action ([`CONTINUES`]), so what a
//! person reads is what happens. Only a decision a person makes about the
//! run itself (an approval its policy asks for) waits for that decision,
//! where it is made.

use crate::handback::HumanOnly;

/// What a waiting run's action ends with: the run goes on by itself.
pub const CONTINUES: &str = "the run continues by itself when the comment arrives";

/// The action of a wait a comment on the ticket answers: `what` a person
/// does, then that a comment says so, then that the run goes on by itself.
pub fn by_comment(what: &str) -> String {
    format!(
        "{}, then say so in a comment on the ticket; {CONTINUES}",
        what.trim().trim_end_matches('.')
    )
}

/// What wakes a waiting run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wake {
    /// A person's comment or reply on the run's ticket.
    Comment,
    /// Access granted to the CoderHelm GitHub app.
    Access,
    /// The team's usage limit raised or cleared, or reset by a new month.
    Limit,
    /// The approval the run waited for was answered.
    Approval,
}

/// What a run waiting on its agent policy's approval asks. The answer
/// resumes the same run by itself (the grant is kept for that run).
pub const APPROVAL_ACTION: &str = "Answer the approval request this run is waiting on (Agents, \
    Approvals, or the link sent with it); the run goes on by itself once it is answered";

/// The status of a run that waits on a person.
pub const WAITING: &str = "needs_input";

/// Whether `wake` starts a run that waits on a person for `why` (the wait's
/// `handback`; `None` when the wait names none). A comment answers every
/// wait but the two a comment can't settle: the usage limit (only the
/// setting lifts it) and an approval the team's policy asks for (answered
/// where the policy asks).
pub fn wakes(why: Option<HumanOnly>, wake: Wake) -> bool {
    match wake {
        Wake::Comment => !matches!(why, Some(HumanOnly::UsageLimit | HumanOnly::Approval)),
        Wake::Access => matches!(why, Some(HumanOnly::MissingAccess | HumanOnly::Credential)),
        Wake::Limit => why == Some(HumanOnly::UsageLimit),
        Wake::Approval => why == Some(HumanOnly::Approval),
    }
}

/// Whether the answer to approval `approval_id` resumes the run with
/// `status` that waited on `handback` for `waited_for` (its
/// `policy_approval`): only that run, only while it still waits.
pub fn approval_resumes(status: &str, handback: &str, waited_for: &str, approval_id: &str) -> bool {
    !approval_id.is_empty()
        && waited_for == approval_id
        && wakes_run(status, handback, Wake::Approval)
}

/// What an alert's delivery does to its run that waits on a person.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlertWake {
    /// The alert fired again: the run goes on, as Retry would.
    Resume,
    /// The alert cleared by itself: nothing is left to fix, the run closes.
    Close,
}

/// [`AlertWake`] for a run with `status` waiting on `handback`, when its
/// alert fires again (`cleared` false) or clears. `None` for a run that
/// doesn't wait, or waits on the usage limit or an approval (only those
/// lift it; a clear still closes it).
pub fn alert_wake(status: &str, handback: &str, cleared: bool) -> Option<AlertWake> {
    if status != WAITING {
        return None;
    }
    if cleared {
        return Some(AlertWake::Close);
    }
    wakes(HumanOnly::from_code(handback), Wake::Comment).then_some(AlertWake::Resume)
}

/// What an alert run's wait asks: an alert has no ticket thread, so a
/// comment can't answer it. The person does what `action` names, then
/// presses Retry on the run page; the run also goes on by itself when the
/// alert fires again, and closes by itself when it clears.
pub fn for_alert(action: &str) -> String {
    let what = match action.find(", then say so in a comment on the ticket") {
        Some(i) => &action[..i],
        None => match action.find("; the run continues by itself") {
            Some(i) => &action[..i],
            None => action,
        },
    };
    // No thread to comment on: the decision is the person's to act on.
    let what = what
        .replace("Say in a comment on the ticket ", "Decide ")
        .replace(" in a comment on the ticket", "");
    let what = what.trim().trim_end_matches('.');
    format!(
        "{what}. Once that is done, press Retry on the run page; the run also goes on by itself \
         when the alert fires again, and closes by itself when it clears"
    )
}

/// [`wakes`] for a run with `status` whose wait recorded `handback` (its
/// code, `HumanOnly::code`): only a run that waits on a person is woken.
pub fn wakes_run(status: &str, handback: &str, wake: Wake) -> bool {
    status == WAITING && wakes(HumanOnly::from_code(handback), wake)
}

/// Whether a run waiting for access in `repo` (`owner/name`, the run's own;
/// empty when it has none) is the one access granted to `added` repositories
/// wakes: its own repository was added, or its wait names one that was.
/// Access granted without a repository list (a permission accepted, the app
/// installed again) wakes every run waiting for access.
pub fn access_reaches(repo: &str, wait_text: &str, added: &[String]) -> bool {
    if added.is_empty() {
        return true;
    }
    let text = wait_text.to_ascii_lowercase();
    added.iter().any(|a| {
        let a = a.trim().to_ascii_lowercase();
        !a.is_empty() && (repo.eq_ignore_ascii_case(&a) || text.contains(&a))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_comment_wakes_every_wait_a_comment_can_answer() {
        for why in [
            HumanOnly::ProductDecision,
            HumanOnly::AmbiguousTicket,
            HumanOnly::Credential,
            HumanOnly::MissingAccess,
            HumanOnly::HeldByAnother,
            HumanOnly::PersonAction,
            HumanOnly::Unrepaired,
        ] {
            assert!(wakes(Some(why), Wake::Comment), "{why:?}");
        }
        assert!(wakes(None, Wake::Comment));
        assert!(!wakes(Some(HumanOnly::UsageLimit), Wake::Comment));
        assert!(!wakes(Some(HumanOnly::Approval), Wake::Comment));
    }

    #[test]
    fn access_and_the_limit_wake_only_their_own_waits() {
        assert!(wakes(Some(HumanOnly::MissingAccess), Wake::Access));
        assert!(wakes(Some(HumanOnly::Credential), Wake::Access));
        assert!(!wakes(Some(HumanOnly::ProductDecision), Wake::Access));
        assert!(wakes(Some(HumanOnly::UsageLimit), Wake::Limit));
        assert!(!wakes(Some(HumanOnly::MissingAccess), Wake::Limit));
        assert!(wakes_run("needs_input", "usage_limit", Wake::Limit));
        assert!(!wakes_run("completed", "usage_limit", Wake::Limit));
        assert!(wakes_run("needs_input", "", Wake::Comment));
    }

    #[test]
    fn access_to_a_repository_wakes_the_runs_that_wait_for_it() {
        let added = vec!["acme/bookstore-web".to_string()];
        assert!(access_reaches("acme/bookstore-web", "", &added));
        assert!(access_reaches(
            "",
            "This ticket is for acme/bookstore-web, which isn't connected",
            &added
        ));
        assert!(!access_reaches("acme/bookstore-api", "", &added));
        assert!(access_reaches("acme/bookstore-api", "", &[]));
    }

    #[test]
    fn an_answer_resumes_only_the_run_that_waited_for_it() {
        assert!(approval_resumes("needs_input", "approval", "ap1", "ap1"));
        assert!(!approval_resumes("needs_input", "approval", "ap1", "ap2"));
        assert!(!approval_resumes("completed", "approval", "ap1", "ap1"));
        assert!(!approval_resumes(
            "needs_input",
            "product_decision",
            "ap1",
            "ap1"
        ));
        assert!(!approval_resumes("needs_input", "approval", "", ""));
    }

    #[test]
    fn an_alert_firing_again_resumes_and_clearing_closes() {
        let w = "needs_input";
        assert_eq!(
            alert_wake(w, "unrepaired_error", false),
            Some(AlertWake::Resume)
        );
        assert_eq!(alert_wake(w, "usage_limit", false), None);
        assert_eq!(alert_wake(w, "usage_limit", true), Some(AlertWake::Close));
        assert_eq!(alert_wake("running", "", true), None);
        let a = for_alert(&by_comment(
            "Restore the branch `main` in acme/bookstore-ops",
        ));
        assert_eq!(
            a,
            "Restore the branch `main` in acme/bookstore-ops. Once that is done, press Retry on \
             the run page; the run also goes on by itself when the alert fires again, and closes \
             by itself when it clears"
        );
        assert_eq!(crate::rendered::person_text(&a), None, "{a}");
        let c = for_alert("Say in a comment on the ticket which reading is meant; the run continues by itself when the comment arrives");
        assert!(
            c.starts_with("Decide which reading is meant. Once that is done"),
            "{c}"
        );
        assert!(!c.contains("comment"), "{c}");
        let b = for_alert("Raise or clear the team's usage limit in Settings; the run continues by itself once the new limit is saved and allows it");
        assert!(
            b.starts_with("Raise or clear the team's usage limit in Settings. Once"),
            "{b}"
        );
    }

    #[test]
    fn the_action_says_the_run_goes_on_by_itself() {
        let a = by_comment("Restore the branch `main` in acme/bookstore-web.");
        assert_eq!(
            a,
            "Restore the branch `main` in acme/bookstore-web, then say so in a comment on the \
             ticket; the run continues by itself when the comment arrives"
        );
        assert_eq!(crate::rendered::person_text(&a), None, "{a}");
    }
}
