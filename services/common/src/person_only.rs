//! The typed hand-off: the only value that lets CoderHelm hand work to a
//! person.
//!
//! A fix round once ended "NEEDS A PERSON ... outside_reach: add the hosts to
//! CoderHelm's sandbox network allowlist, or run the command yourself", and
//! its pull request sat for days. The same shape came back from other
//! limits CoderHelm owns itself: its time budget, its tools, a workflow's
//! triggers it hadn't read, a proof its own review asked for. Each time the
//! default was to stop and hand the job to a person.
//!
//! [`PersonOnly`] is a closed set of things only a person has. Every variant
//! carries the exact named thing (the permission, the secret, the rule, the
//! question) as a [`Named`], whose text field is private: a `Named` is made
//! only by this module, after [`own_subject`] found nothing of CoderHelm's
//! own in it. There is no variant for CoderHelm's sandbox, its network
//! allowlist, its budgets or time, its tools, its use of CI (repeats,
//! reruns, dispatches), labels, tests or reads, so a hand-off about any of
//! them can't be built:
//!
//! ```compile_fail
//! use common::person_only::{Named, PersonOnly};
//! // The text field is private: a hand-off can't be built from loose words.
//! let p = PersonOnly::Credential { secret: Named("add the hosts to the allowlist".into()) };
//! ```
//!
//! Free text (a model's `NEEDS A PERSON` line, a gate reason code, an
//! outside step) goes through [`parse`] or [`admit`], which return
//! `Result<PersonOnly, OwnProblem>`. An [`OwnProblem`] is CoderHelm's: the
//! caller tries its other routes, records an internal alert for CoderHelm's
//! maintainers and writes one plain line on the run page
//! ([`OwnProblem::line`]). It never reaches a person as a to-do.

use std::fmt;

/// Who grants a permission only a person can grant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Grantor {
    /// The GitHub organization's owner.
    OrgOwner,
    /// The repository's admin.
    RepoAdmin,
    /// The team's admin in CoderHelm's settings (a connection, a role).
    TeamAdmin,
}

impl Grantor {
    pub fn words(self) -> &'static str {
        match self {
            Grantor::OrgOwner => "an organization owner",
            Grantor::RepoAdmin => "a repository admin",
            Grantor::TeamAdmin => "a team admin",
        }
    }
}

/// The exact thing a person is asked for, in one line. Made only here,
/// after [`own_subject`] found nothing CoderHelm owns in it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Named(String);

impl Named {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Named {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The only things a person is handed.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PersonOnly {
    /// A permission only an owner or admin can grant, named (`actions:
    /// write on the GitHub App`, `connect the ticket tracker`).
    Grant { permission: Named, by: Grantor },
    /// A product or business decision nothing settles: one yes/no question.
    ProductDecision { question: Named },
    /// An approval the repository's or team's own rules require, named.
    Approval { rule: Named },
    /// A credential only the person holds, named.
    Credential { secret: Named },
    /// Someone else already holds the work: CoderHelm waits on them.
    HeldByAnother { holder: Named },
    /// An action in the physical or paying world (a purchase with real
    /// money, a real device), named.
    RealWorld { action: Named },
}

/// What kind of hand-off a writer asks for, before its words are checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Want {
    Grant(Grantor),
    ProductDecision,
    Approval,
    Credential,
    HeldByAnother,
    RealWorld,
}

impl PersonOnly {
    /// The reason code kept on the run and in the team's counts.
    pub fn code(&self) -> &'static str {
        match self {
            PersonOnly::Grant { .. } => "grant",
            PersonOnly::ProductDecision { .. } => "product_decision",
            PersonOnly::Approval { .. } => "approval",
            PersonOnly::Credential { .. } => "credential",
            PersonOnly::HeldByAnother { .. } => "held_by_another",
            PersonOnly::RealWorld { .. } => "real_world",
        }
    }

    /// The named thing.
    pub fn named(&self) -> &Named {
        match self {
            PersonOnly::Grant { permission: n, .. }
            | PersonOnly::ProductDecision { question: n }
            | PersonOnly::Approval { rule: n }
            | PersonOnly::Credential { secret: n }
            | PersonOnly::HeldByAnother { holder: n }
            | PersonOnly::RealWorld { action: n } => n,
        }
    }

    /// One line a person reads: who, and exactly what.
    pub fn line(&self) -> String {
        match self {
            PersonOnly::Grant { permission, by } => {
                format!("Needs {} to grant: {permission}", by.words())
            }
            PersonOnly::ProductDecision { question } => format!("Your call: {question}"),
            PersonOnly::Approval { rule } => {
                format!("Needs the approval your rules require: {rule}")
            }
            PersonOnly::Credential { secret } => {
                format!("Needs a credential only you hold: {secret}")
            }
            PersonOnly::HeldByAnother { holder } => format!("Held by someone else: {holder}"),
            PersonOnly::RealWorld { action } => {
                format!("Needs a person in the real world: {action}")
            }
        }
    }
}

/// What CoderHelm owns itself: never a person's to-do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum OwnSubject {
    /// Its sandbox: a browser, a package, a build that won't start there.
    Sandbox,
    /// Its sandbox's network allowlist.
    Egress,
    /// Its own time, turns, spend or round budgets.
    Budget,
    /// A tool it lacks or that failed.
    Tooling,
    /// Its use of CI: repeats, reruns, dispatches, a workflow's inputs.
    CiUsage,
    /// Labels on its pull request.
    Labels,
    /// Running tests, suites or end-to-end checks.
    Testing,
    /// Reading a log, a result, an artifact or a page.
    Reads,
    /// Words that name no reason a person has: CoderHelm finds another
    /// route.
    Unnamed,
}

/// Every CoderHelm-owned subject.
pub const OWN_SUBJECTS: &[OwnSubject] = &[
    OwnSubject::Sandbox,
    OwnSubject::Egress,
    OwnSubject::Budget,
    OwnSubject::Tooling,
    OwnSubject::CiUsage,
    OwnSubject::Labels,
    OwnSubject::Testing,
    OwnSubject::Reads,
    OwnSubject::Unnamed,
];

impl OwnSubject {
    pub fn code(self) -> &'static str {
        match self {
            OwnSubject::Sandbox => "sandbox",
            OwnSubject::Egress => "egress",
            OwnSubject::Budget => "budget",
            OwnSubject::Tooling => "tooling",
            OwnSubject::CiUsage => "ci_usage",
            OwnSubject::Labels => "labels",
            OwnSubject::Testing => "testing",
            OwnSubject::Reads => "reads",
            OwnSubject::Unnamed => "unnamed",
        }
    }

    fn words(self) -> &'static str {
        match self {
            OwnSubject::Sandbox => "its sandbox",
            OwnSubject::Egress => "its sandbox's network allowlist",
            OwnSubject::Budget => "its own time or budget",
            OwnSubject::Tooling => "its tools",
            OwnSubject::CiUsage => "how it runs CI",
            OwnSubject::Labels => "labels on its pull request",
            OwnSubject::Testing => "running the tests",
            OwnSubject::Reads => "reading a result",
            OwnSubject::Unnamed => "a step it has no route for yet",
        }
    }
}

/// A limit CoderHelm owns, met while it worked: tried another way, sent to
/// CoderHelm's maintainers as an internal alert, and said on the run page
/// in one plain line. Never a person's step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnProblem {
    pub subject: OwnSubject,
    /// The writer's words, one line.
    pub text: String,
}

impl OwnProblem {
    /// The run page's one line.
    pub fn line(&self) -> String {
        format!(
            "CoderHelm met a limit in {} and is taking another route; its maintainers were alerted: {}",
            self.subject.words(),
            crate::truncate_str(&self.text, 240)
        )
    }
}

fn one_line(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn any(t: &str, marks: &[&str]) -> bool {
    marks.iter().any(|m| t.contains(m))
}

/// A refusal GitHub sent on a named API, recorded with the permission it
/// needs: a permission a person grants, whatever CI words come with it.
fn recorded_refusal(t: &str) -> bool {
    !t.contains(&crate::github_grants::INSTALL_LEVEL.to_lowercase())
        && crate::github_grants::Denial::parse(t).is_some()
}

/// The CoderHelm-owned subject the words name, if any.
pub fn own_subject(text: &str) -> Option<OwnSubject> {
    let t = one_line(text).to_lowercase();
    if t.is_empty() {
        return Some(OwnSubject::Unnamed);
    }
    if any(
        &t,
        &[
            "allowlist",
            "allow list",
            "egress",
            "err_tunnel_connection_failed",
            "coderhelm_egress_blocked",
        ],
    ) {
        return Some(OwnSubject::Egress);
    }
    if crate::stop_rules::tooling::names_own_tooling(&t) {
        return Some(OwnSubject::Sandbox);
    }
    if any(
        &t,
        &[
            "time budget",
            "time limit",
            "step's time",
            "ran out of time",
            "spend cap",
            "spend ceiling",
            "fix budget",
            "its budget",
            "turn limit",
            "fix rounds",
            "out of turns",
        ],
    ) {
        return Some(OwnSubject::Budget);
    }
    if any(
        &t,
        &[
            // A tool missing in its sandbox; never "the app isn't
            // installed" on a repository, which is a person's grant.
            "isn't installed in",
            "is not installed in",
            "command not found",
            "missing tool",
            "a tool failed",
            "tool error",
        ],
    ) {
        return Some(OwnSubject::Tooling);
    }
    // A recorded refusal names a real permission, even about a workflow.
    if recorded_refusal(&t) {
        return None;
    }
    if any(
        &t,
        &[
            "repeat-each",
            "repeat run",
            "repeat input",
            "repeat_each",
            "repeats",
            "re-run the",
            "rerun the",
            "dispatch the",
            "a ci change",
            "outside this ticket",
            "run the workflow",
            "start the workflow",
        ],
    ) {
        return Some(OwnSubject::CiUsage);
    }
    if any(
        &t,
        &[
            "add the label",
            "add a label",
            "add labels",
            "label the pull request",
        ],
    ) && !t.contains("deploy")
    {
        return Some(OwnSubject::Labels);
    }
    if any(
        &t,
        &[
            "run the test",
            "run the e2e",
            "run the end-to-end",
            "run the suite",
            "run playwright",
            "npx playwright",
            "npx cypress",
            "yourself",
        ],
    ) {
        return Some(OwnSubject::Testing);
    }
    if crate::stop_rules::tooling::names_own_read(&t) {
        return Some(OwnSubject::Reads);
    }
    None
}

/// The hand-off `want` asks for, if its words name nothing CoderHelm owns.
pub fn admit(want: Want, text: &str) -> Result<PersonOnly, OwnProblem> {
    let line = one_line(text);
    if let Some(subject) = own_subject(&line) {
        return Err(OwnProblem {
            subject,
            text: line,
        });
    }
    let n = Named(crate::truncate_str(&line, 600).to_string());
    Ok(match want {
        Want::Grant(by) => PersonOnly::Grant { permission: n, by },
        Want::ProductDecision => PersonOnly::ProductDecision { question: n },
        Want::Approval => PersonOnly::Approval { rule: n },
        Want::Credential => PersonOnly::Credential { secret: n },
        Want::HeldByAnother => PersonOnly::HeldByAnother { holder: n },
        Want::RealWorld => PersonOnly::RealWorld { action: n },
    })
}

/// A gate reason (`person_gate::Reason`) with the item's words. The
/// catch-all "outside every system" is a person's only when the words name
/// a real-world action (real money, a real device); else it is CoderHelm's
/// to find a route for.
pub fn of_reason(reason: crate::person_gate::Reason, text: &str) -> Result<PersonOnly, OwnProblem> {
    use crate::person_gate::Reason as R;
    let t = text.to_lowercase();
    let want = match reason {
        R::Credential => Want::Credential,
        R::Grant => Want::Grant(grantor_in(&t)),
        R::Irreversible => Want::ProductDecision,
        R::HeldByAnother => Want::HeldByAnother,
        R::Approval => Want::Approval,
        R::OutsideReach if real_world(&t) => Want::RealWorld,
        R::OutsideReach => match want_in(&t) {
            Some(w) => w,
            None => {
                return Err(OwnProblem {
                    subject: own_subject(&t).unwrap_or(OwnSubject::Unnamed),
                    text: one_line(text),
                })
            }
        },
    };
    admit(want, text)
}

/// A hand-back reason (`handback::HumanOnly`) with its need.
pub fn of_human_only(
    why: crate::handback::HumanOnly,
    need: &str,
) -> Result<PersonOnly, OwnProblem> {
    use crate::handback::HumanOnly as H;
    let t = need.to_lowercase();
    let want = match why {
        H::Credential => Want::Credential,
        H::MissingAccess => Want::Grant(grantor_in(&t)),
        H::ProductDecision | H::AmbiguousTicket => Want::ProductDecision,
        H::HeldByAnother | H::PersonAction => Want::HeldByAnother,
        H::Approval | H::UsageLimit => Want::Approval,
        // An error CoderHelm couldn't get past is its own problem.
        H::Unrepaired => {
            return Err(OwnProblem {
                subject: own_subject(&t).unwrap_or(OwnSubject::Unnamed),
                text: one_line(need),
            })
        }
    };
    admit(want, need)
}

/// A model's line `<reason code> :: <what the person does>` (the fix
/// round's `NEEDS A PERSON` line): the one parser for written hand-offs.
pub fn parse(code: &str, what: &str) -> Result<PersonOnly, OwnProblem> {
    let reason = crate::person_gate::REASONS
        .iter()
        .copied()
        .find(|r| r.code() == code.trim());
    match reason {
        Some(r) => of_reason(r, what),
        None => match want_in(&what.to_lowercase()) {
            Some(w) => admit(w, what),
            None => Err(OwnProblem {
                subject: own_subject(what).unwrap_or(OwnSubject::Unnamed),
                text: one_line(what),
            }),
        },
    }
}

/// What a person must do that words ask for outright ("only an org owner
/// can grant ...", "needs the production credentials", "a manual check on a
/// real device"), as a typed hand-off. `None` when they ask nothing only a
/// person has, or name a CoderHelm-owned subject.
pub fn person_need_in(text: &str) -> Option<PersonOnly> {
    let t = one_line(text).to_lowercase();
    let asks = any(
        &t,
        &[
            "only a person",
            "a person must",
            "needs a person",
            "needs someone",
            "only an org owner",
            "only an organization owner",
            "only an admin",
            "an admin must",
            "requires approval",
            "needs approval",
            "credentials only",
            "credentials to",
            "access to production",
            "manual check on a real device",
            "real device",
            "product decision",
            "business decision",
        ],
    );
    if !asks {
        return None;
    }
    admit(want_in(&t)?, text).ok()
}

fn real_world(t: &str) -> bool {
    crate::person_gate::paid_action(t)
        || any(
            t,
            &[
                "physical device",
                "real device",
                "real-device",
                "in person",
                "phone call",
                "by phone",
                "on site",
            ],
        )
}

fn grantor_in(t: &str) -> Grantor {
    if any(
        t,
        &["org owner", "organization owner", "organisation owner"],
    ) {
        Grantor::OrgOwner
    } else if any(t, &["settings", "connect ", "team admin"]) {
        Grantor::TeamAdmin
    } else {
        Grantor::RepoAdmin
    }
}

/// The kind of hand-off plain words ask for, when they name one.
fn want_in(t: &str) -> Option<Want> {
    if any(t, &["api key", "secret", "token", "password", "credential"]) {
        return Some(Want::Credential);
    }
    if recorded_refusal(t)
        || any(
            t,
            &[
                "org owner",
                "organization owner",
                "repository admin",
                "grant the app",
                "not turned on",
                "app isn't installed",
                "connect ",
            ],
        )
    {
        return Some(Want::Grant(grantor_in(t)));
    }
    if any(
        t,
        &["product decision", "business decision", "product choice"],
    ) {
        return Some(Want::ProductDecision);
    }
    if any(t, &["approv"]) && any(t, &["policy", "rule", "codeowners", "required review"]) {
        return Some(Want::Approval);
    }
    if real_world(t) {
        return Some(Want::RealWorld);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::person_gate::Reason;

    /// Words about CoderHelm's own limits, as fix rounds and passes wrote
    /// them (invented: the acme bookstore).
    pub(crate) const OWN: &[&str] = &[
        "Add staging.acme-books.example and *.preview-web.acme-books.example to CoderHelm's sandbox network allowlist, or run the command yourself",
        "The sandbox's network allowlist blocks the preview",
        "net::ERR_TUNNEL_CONNECTION_FAILED on every repeat run",
        "The e2e workflow runs each test once and has no repeat input; adding one would be a CI change outside this ticket",
        "Run `npx playwright test tests/cart.spec.ts --repeat-each=20` yourself",
        "The step reached its time limit before the repeat run finished",
        "CoderHelm's fix budget for this run is spent",
        "`terraform` isn't installed in CoderHelm's sandbox",
        "Add the label run-e2e to the pull request",
        "Re-run the end-to-end workflow on the head",
        "Read the end-to-end result in the workflow's log",
    ];

    #[test]
    fn coderhelms_own_limits_never_become_a_person_hand_off() {
        for t in OWN {
            assert!(own_subject(t).is_some(), "{t}");
            for r in crate::person_gate::REASONS {
                assert!(of_reason(*r, t).is_err(), "{:?}: {t}", r);
            }
            for w in [
                Want::Grant(Grantor::OrgOwner),
                Want::ProductDecision,
                Want::Approval,
                Want::Credential,
                Want::HeldByAnother,
                Want::RealWorld,
            ] {
                assert!(admit(w, t).is_err(), "{:?}: {t}", w);
            }
            assert!(parse("outside_reach", t).is_err(), "{t}");
        }
    }

    #[test]
    fn what_only_a_person_has_is_named_exactly() {
        let p = parse(
            "credential",
            "Add the BOOKSTORE_PAYMENTS_KEY secret in the repository's settings",
        )
        .unwrap();
        assert_eq!(p.code(), "credential");
        assert!(p.line().contains("BOOKSTORE_PAYMENTS_KEY"));
        let g = of_reason(
            Reason::Grant,
            "An organization owner grants the CoderHelm app access to the catalog repository",
        )
        .unwrap();
        assert!(matches!(
            g,
            PersonOnly::Grant {
                by: Grantor::OrgOwner,
                ..
            }
        ));
        let paid = of_reason(Reason::OutsideReach, "complete a purchase on the preview").unwrap();
        assert_eq!(paid.code(), "real_world");
    }

    #[test]
    fn outside_reach_with_no_named_reason_is_coderhelms() {
        let e = parse("outside_reach", "Ask someone to look at the cart page").unwrap_err();
        assert_eq!(e.subject, OwnSubject::Unnamed);
        assert!(e.line().contains("maintainers were alerted"));
        // An unknown code with no named reason is CoderHelm's too.
        assert!(parse("nonsense", "do the thing").is_err());
    }

    #[test]
    fn an_unrepaired_error_is_coderhelms_own_problem() {
        assert!(of_human_only(crate::handback::HumanOnly::Unrepaired, "the build fails").is_err());
        assert!(of_human_only(
            crate::handback::HumanOnly::Credential,
            "the API key for the shipping sandbox"
        )
        .is_ok());
    }
}
