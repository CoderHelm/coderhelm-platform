//! What an open pull request needs next, and from whom: one state, one
//! turn, one sentence. Any pull request in the team's repositories, people's
//! as much as CoderHelm's.
//!
//! The run page once had a standing for CoderHelm's own pull requests
//! ([`merge_standing`]) and the reviewer's auto-merge gate had its own
//! decision (`await_merge::decide_gate`), while a person's pull request
//! CoderHelm never touched had no answer at all. A list of every open pull
//! request built a third reading would have said "ready" where the gate
//! held, or "needs review" where the run page said CoderHelm merges it.
//!
//! [`decide`] is the one reading. It takes the facts in the order they hold
//! the merge, first match wins, and returns exactly one [`State`] with its
//! [`Turn`] and a [`Next`] that names the block, who acts, and the source of
//! the rule when a rule is the reason (the repository's rule, CODEOWNERS, a
//! required check, the team's own rule). No fact set falls through: what
//! isn't known yet is [`State::Unknown`], shown, never dropped.
//!
//! - For CoderHelm's own pull request with a run, the standing is
//!   [`merge_standing::decide`]'s (the worker's pull request watch stores
//!   [`Needs::standing`] from here), so the run page, the gate and the list
//!   read one decision.
//! - The reviewer's auto-merge gate merges only when [`decide`] says the
//!   pull request is ready (`await_merge::decide_gate`).
//! - A typed hand-off ([`crate::person_only::PersonOnly`]) is shown as the
//!   line it is; CoderHelm's own limit ([`crate::person_only::OwnProblem`])
//!   stays CoderHelm's turn, never a person's to-do.

use serde::{Deserialize, Serialize};

use crate::merge_standing::{self, Standing};

/// The one state a pull request is in, in the order [`decide`] tries them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum State {
    #[serde(rename = "merged")]
    Merged,
    #[serde(rename = "closed")]
    Closed,
    #[serde(rename = "in_queue")]
    InQueue,
    #[serde(rename = "left_queue")]
    LeftQueue,
    #[serde(rename = "coderhelm_working")]
    CoderHelmWorking,
    #[serde(rename = "needs_decision")]
    NeedsDecision,
    #[serde(rename = "draft")]
    Draft,
    #[serde(rename = "waiting_on_pr")]
    WaitingOnPr,
    #[serde(rename = "conflicts")]
    Conflicts,
    #[serde(rename = "checks_failing")]
    ChecksFailing,
    #[serde(rename = "changes_requested")]
    ChangesRequested,
    #[serde(rename = "re_review")]
    ReReview,
    #[serde(rename = "needs_reviewer")]
    NeedsReviewer,
    #[serde(rename = "needs_review")]
    NeedsReview,
    #[serde(rename = "needs_code_owner")]
    NeedsCodeOwner,
    #[serde(rename = "open_threads")]
    OpenThreads,
    #[serde(rename = "checks_running")]
    ChecksRunning,
    #[serde(rename = "ready_auto_merge")]
    ReadyAutoMerge,
    #[serde(rename = "ready_to_merge")]
    ReadyToMerge,
    #[serde(rename = "unknown")]
    Unknown,
}

/// Every state, in precedence order.
pub const ALL: &[State] = &[
    State::Merged,
    State::Closed,
    State::InQueue,
    State::LeftQueue,
    State::CoderHelmWorking,
    State::NeedsDecision,
    State::Draft,
    State::WaitingOnPr,
    State::Conflicts,
    State::ChecksFailing,
    State::ChangesRequested,
    State::ReReview,
    State::NeedsReviewer,
    State::NeedsReview,
    State::NeedsCodeOwner,
    State::OpenThreads,
    State::ChecksRunning,
    State::ReadyAutoMerge,
    State::ReadyToMerge,
    State::Unknown,
];

impl State {
    /// The stable code (the API's `state`).
    pub fn code(self) -> &'static str {
        match self {
            State::Merged => "merged",
            State::Closed => "closed",
            State::InQueue => "in_queue",
            State::LeftQueue => "left_queue",
            State::CoderHelmWorking => "coderhelm_working",
            State::NeedsDecision => "needs_decision",
            State::Draft => "draft",
            State::WaitingOnPr => "waiting_on_pr",
            State::Conflicts => "conflicts",
            State::ChecksFailing => "checks_failing",
            State::ChangesRequested => "changes_requested",
            State::ReReview => "re_review",
            State::NeedsReviewer => "needs_reviewer",
            State::NeedsReview => "needs_review",
            State::NeedsCodeOwner => "needs_code_owner",
            State::OpenThreads => "open_threads",
            State::ChecksRunning => "checks_running",
            State::ReadyAutoMerge => "ready_auto_merge",
            State::ReadyToMerge => "ready_to_merge",
            State::Unknown => "unknown",
        }
    }

    /// The short label shown on the state chip.
    pub fn label(self) -> &'static str {
        match self {
            State::Merged => "Merged",
            State::Closed => "Closed",
            State::InQueue => "In merge queue",
            State::LeftQueue => "Left the queue",
            State::CoderHelmWorking => "CoderHelm working",
            State::NeedsDecision => "Needs a decision",
            State::Draft => "Draft",
            State::WaitingOnPr => "Waiting on a pull request",
            State::Conflicts => "Conflicts",
            State::ChecksFailing => "Checks failing",
            State::ChangesRequested => "Changes requested",
            State::ReReview => "Re-review",
            State::NeedsReviewer => "Needs a reviewer",
            State::NeedsReview => "Needs review",
            State::NeedsCodeOwner => "Needs a code owner",
            State::OpenThreads => "Open conversations",
            State::ChecksRunning => "Checks running",
            State::ReadyAutoMerge => "Ready, auto-merge on",
            State::ReadyToMerge => "Ready to merge",
            State::Unknown => "Not synced yet",
        }
    }

    pub fn from_code(code: &str) -> Option<State> {
        ALL.iter().copied().find(|s| s.code() == code)
    }

    /// Ready means every requirement is met; nothing else is called ready.
    pub fn is_ready(self) -> bool {
        matches!(self, State::ReadyAutoMerge | State::ReadyToMerge)
    }
}

/// Where an open pull request is, in the words everyone reads: the overview,
/// the list, the detail, For you, Chat, the API and the weekly summary. One
/// per pull request, so the counts add up to the open total. Worked out from
/// the [`State`] ([`status_of`]); [`Status::Forgotten`] also needs how long
/// nobody has touched it ([`crate::pr_view::status_of_record`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// Nothing holds it: a person can merge it now.
    Ready,
    /// CoderHelm asked something and waits.
    NeedsAnswer,
    /// Someone has to review it.
    Review,
    /// A reviewer wants something changed, or a conversation settled.
    Changes,
    ChecksFailing,
    Conflicts,
    /// It merges after another pull request that is still open.
    WaitingOnPr,
    ChecksRunning,
    /// CoderHelm is working on it now.
    CoderHelm,
    /// GitHub or CoderHelm merges it without anyone doing more.
    Merging,
    Draft,
    /// Nobody has touched it for a month and nothing is moving it.
    Forgotten,
    /// What GitHub says about it hasn't been read: said, never guessed.
    Unknown,
}

/// Every status, the ones a person can act on first.
pub const STATUSES: &[Status] = &[
    Status::Ready,
    Status::NeedsAnswer,
    Status::Review,
    Status::Changes,
    Status::ChecksFailing,
    Status::Conflicts,
    Status::WaitingOnPr,
    Status::ChecksRunning,
    Status::CoderHelm,
    Status::Merging,
    Status::Draft,
    Status::Forgotten,
    Status::Unknown,
];

impl Status {
    pub fn code(self) -> &'static str {
        match self {
            Status::Ready => "ready",
            Status::NeedsAnswer => "needs_answer",
            Status::Review => "review",
            Status::Changes => "changes",
            Status::ChecksFailing => "checks_failing",
            Status::Conflicts => "conflicts",
            Status::WaitingOnPr => "waiting_on_pr",
            Status::ChecksRunning => "checks_running",
            Status::CoderHelm => "coderhelm",
            Status::Merging => "merging",
            Status::Draft => "draft",
            Status::Forgotten => "forgotten",
            Status::Unknown => "unknown",
        }
    }

    /// The one label of the state, wherever it is shown.
    pub fn label(self) -> &'static str {
        match self {
            Status::Ready => "Ready to merge",
            Status::NeedsAnswer => "CoderHelm needs an answer",
            Status::Review => "Waiting for a review",
            Status::Changes => "Changes asked for",
            Status::ChecksFailing => "Checks failing",
            Status::Conflicts => "Has conflicts",
            Status::WaitingOnPr => "Waiting on another pull request",
            Status::ChecksRunning => "Checks running",
            Status::CoderHelm => "CoderHelm is working on it",
            Status::Merging => "Merging on its own",
            Status::Draft => "Draft",
            Status::Forgotten => "Forgotten",
            Status::Unknown => "Not read yet",
        }
    }

    pub fn from_code(code: &str) -> Option<Status> {
        STATUSES.iter().copied().find(|s| s.code() == code)
    }

    /// Something has to be fixed or answered before it can go on.
    pub fn is_stuck(self) -> bool {
        matches!(
            self,
            Status::NeedsAnswer
                | Status::Changes
                | Status::ChecksFailing
                | Status::Conflicts
                | Status::WaitingOnPr
        )
    }

    /// It moves without a person.
    pub fn is_moving(self) -> bool {
        matches!(
            self,
            Status::ChecksRunning | Status::CoderHelm | Status::Merging
        )
    }

    /// The statuses an old `?stage=` link of the overview meant.
    pub fn of_stage(stage: &str) -> Option<&'static [Status]> {
        Some(match stage {
            "draft" => &[Status::Draft],
            "first_review" => &[Status::Review],
            "in_review" => &[Status::Review, Status::Changes],
            "blocked" => &[
                Status::NeedsAnswer,
                Status::ChecksFailing,
                Status::Conflicts,
                Status::WaitingOnPr,
                Status::Unknown,
            ],
            "coderhelm_working" => &[Status::CoderHelm],
            "approved" => &[Status::Ready, Status::Merging, Status::ChecksRunning],
            _ => return None,
        })
    }
}

/// A label inside a sentence: its first letter small, names kept.
pub fn inline(label: &str) -> String {
    let mut c = label.chars();
    match c.next() {
        Some(f) if !label.starts_with("CoderHelm") => {
            f.to_lowercase().collect::<String>() + c.as_str()
        }
        _ => label.to_string(),
    }
}

/// The status of an open pull request in `state` alone (a past state, from
/// the change log); `None` once it is merged or closed. `merges_itself`:
/// CoderHelm merges it when it is ready.
pub fn status_of(state: State, merges_itself: bool) -> Option<Status> {
    Some(match state {
        State::Merged | State::Closed => return None,
        State::Draft => Status::Draft,
        State::NeedsReviewer | State::NeedsReview | State::ReReview | State::NeedsCodeOwner => {
            Status::Review
        }
        State::ChangesRequested | State::OpenThreads => Status::Changes,
        State::Conflicts => Status::Conflicts,
        // Out of the merge queue: what it ran there failed.
        State::ChecksFailing | State::LeftQueue => Status::ChecksFailing,
        State::WaitingOnPr => Status::WaitingOnPr,
        State::NeedsDecision => Status::NeedsAnswer,
        State::CoderHelmWorking => Status::CoderHelm,
        State::ChecksRunning => Status::ChecksRunning,
        State::InQueue | State::ReadyAutoMerge => Status::Merging,
        State::ReadyToMerge if merges_itself => Status::Merging,
        State::ReadyToMerge => Status::Ready,
        State::Unknown => Status::Unknown,
    })
}

impl Needs {
    /// The plain status of this decision. A pull request out of the merge
    /// queue is what put it out: its conflict, its failing checks, or
    /// neither (someone took it out, and it can still be merged).
    pub fn status(&self, f: &Facts) -> Option<Status> {
        if self.state == State::LeftQueue {
            let why = f.left_queue.as_deref().unwrap_or("").to_ascii_lowercase();
            return Some(if f.conflict == Some(true) || why.contains("conflict") {
                Status::Conflicts
            } else if !f.checks.blocking().0.is_empty()
                || ["fail", "check", "ci ", "timed out", "timeout"]
                    .iter()
                    .any(|w| why.contains(w))
            {
                Status::ChecksFailing
            } else {
                Status::Ready
            });
        }
        status_of(self.state, self.turn == Turn::CoderHelm)
    }
}

/// Who holds the next move.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Turn {
    #[serde(rename = "person")]
    Person,
    #[serde(rename = "coderhelm")]
    CoderHelm,
    #[serde(rename = "machines")]
    Machines,
    #[serde(rename = "done")]
    Done,
}

impl Turn {
    pub fn code(self) -> &'static str {
        match self {
            Turn::Person => "person",
            Turn::CoderHelm => "coderhelm",
            Turn::Machines => "machines",
            Turn::Done => "done",
        }
    }
}

/// Where a rule that holds the merge is set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Rule {
    /// The repository's review rule (branch protection or a ruleset).
    #[serde(rename = "repo_rule")]
    RepoRule,
    /// The repository's CODEOWNERS file.
    #[serde(rename = "codeowners")]
    Codeowners,
    /// A check the branch's rules require.
    #[serde(rename = "required_check")]
    RequiredCheck,
    /// The team's own rule in CoderHelm (auto-merge off, a person's
    /// approval before CoderHelm merges).
    #[serde(rename = "team_rule")]
    TeamRule,
    /// A branch rule GitHub enforces without naming it.
    #[serde(rename = "branch_rule")]
    BranchRule,
}

impl Rule {
    /// The words in brackets after the block.
    pub fn words(self) -> &'static str {
        match self {
            Rule::RepoRule => "repo rule",
            Rule::Codeowners => "CODEOWNERS",
            Rule::RequiredCheck => "required check",
            Rule::TeamRule => "team rule",
            Rule::BranchRule => "branch rule",
        }
    }
}

/// Who an actor in [`Next::from`] is: `coderhelm`, `ci`, `queue`,
/// `nobody`, `anyone` (a person has to, and the record names none),
/// `person:<login>` or `team:<org>/<slug>`.
pub fn person(login: &str) -> String {
    format!("person:{}", login.trim_start_matches('@'))
}
pub const CODERHELM: &str = "coderhelm";
pub const CI: &str = "ci";
pub const QUEUE: &str = "queue";
pub const NOBODY: &str = "nobody";
pub const ANYONE: &str = "anyone";

/// The next step: what, from whom, since when, and the rule's source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Next {
    /// Stable code: the state's code, or for CoderHelm's own pull request
    /// the standing's ([`merge_standing::Standing::code`]).
    pub code: String,
    /// One sentence: the block first, then who.
    pub text: String,
    /// Who acts ([`person`], [`CODERHELM`], [`CI`], [`QUEUE`], [`NOBODY`]).
    pub from: Vec<String>,
    /// When the situation began (epoch seconds; 0 when not known).
    pub since: i64,
    /// Where the rule is set, when a rule is the reason.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule: Option<Rule>,
}

/// One line of the path to merge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Step {
    /// `checks`, `approvals`, `conflicts`, `threads`, `coderhelm_review`,
    /// `draft`, `queue`.
    pub key: String,
    /// `done`, `waiting`, `blocked` or `none` (doesn't apply).
    pub mark: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Rule>,
}

/// The decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Needs {
    pub state: State,
    pub turn: Turn,
    pub next: Next,
    /// For CoderHelm's own pull request with its run's facts: the standing
    /// the run page shows (the same decision, in its words).
    pub standing: Option<Standing>,
}

/// The checks on the head.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Checks {
    /// Any check was read for the head (a check event, or the sync).
    pub known: bool,
    pub total: u32,
    pub passed: u32,
    pub failed: Vec<String>,
    pub running: Vec<String>,
    /// The checks the base branch's rules require, when read.
    pub required: Vec<String>,
}

impl Checks {
    /// Failing checks that hold the merge: the required ones when the
    /// branch's list is known, every failing one when it isn't.
    pub fn blocking(&self) -> (Vec<String>, Option<Rule>) {
        if self.required.is_empty() {
            return (self.failed.clone(), None);
        }
        let req: Vec<String> = self
            .failed
            .iter()
            .filter(|f| self.required.iter().any(|r| r.eq_ignore_ascii_case(f)))
            .cloned()
            .collect();
        (req, Some(Rule::RequiredCheck))
    }
}

/// CoderHelm stopped and waits on a person through a typed hand-off.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Stop {
    /// The hand-off's code (`person_only::PersonOnly::code`, or the run's
    /// `handback` reason).
    pub code: String,
    /// The hand-off's own line, as the run shows it.
    pub text: String,
    /// The person it names, when it names one.
    pub person: String,
}

/// CoderHelm's own pull request's standing: decided here from its facts
/// (the worker's watch), or as the watch stored it (the list reads it).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnStanding {
    Facts(merge_standing::Facts),
    Decided(Standing),
}

/// CoderHelm's run on this pull request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Own {
    pub run_id: String,
    /// The person who asked CoderHelm (the pull request is "for" them).
    pub requester: String,
    /// A run or round works on it now.
    pub active: bool,
    /// What it does now ("fixing CI", "addressing 3 review comments").
    pub what: String,
    /// The fix round, from 1; 0 when not counted.
    pub round: u32,
    /// The run waits on a person, through a typed hand-off.
    pub stopped: Option<Stop>,
    /// CoderHelm met a limit of its own: its line, CoderHelm's turn.
    pub own_problem: Option<String>,
    pub standing: Option<OwnStanding>,
}

/// Everything known about one pull request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Facts {
    /// The pull request itself was read (a webhook or the sync).
    pub known: bool,
    pub merged: bool,
    pub closed: bool,
    pub draft: bool,
    pub head: String,
    pub base: String,
    pub author: String,
    pub author_is_coderhelm: bool,
    pub merged_by: String,
    /// In a merge queue, with its position when known.
    pub in_queue: bool,
    pub queue_position: Option<(u32, u32)>,
    /// Removed from the merge queue since the last push: the reason.
    pub left_queue: Option<String>,
    pub own: Option<Own>,
    /// CoderHelm's reviewer is reviewing the head now.
    pub reviewing: bool,
    /// CoderHelm's latest review verdict and the commit it is on.
    pub coderhelm_verdict: Option<(String, String)>,
    /// Pull requests that merge first and are still open (`owner/repo#n`).
    pub waits_on: Vec<String>,
    /// `Some(true)` conflicts, `Some(false)` merges cleanly, `None` GitHub
    /// hasn't said.
    pub conflict: Option<bool>,
    pub checks: Checks,
    /// GitHub's `reviewDecision`, when read.
    pub review_decision: Option<String>,
    /// People whose latest review asks for changes.
    pub changes_requested_by: Vec<String>,
    /// The author pushed after the latest request for changes.
    pub pushed_since_changes: bool,
    /// People whose approval counts on the head.
    pub approved_by: Vec<String>,
    pub requested: Vec<String>,
    pub requested_teams: Vec<String>,
    /// Approvals the repository's rule requires (0 none or not known).
    pub approvals_required: u32,
    /// The team's rule: a person approves before CoderHelm merges.
    pub team_requires_approval: bool,
    pub codeowners_required: bool,
    pub threads_required: bool,
    pub open_threads: u32,
    pub thread_authors: Vec<String>,
    /// The sync read only the first conversations: more may be open.
    pub threads_unread: bool,
    /// GitHub's auto-merge is on.
    pub auto_merge: bool,
    /// CoderHelm's auto-merge gate is armed on it: CoderHelm merges.
    pub coderhelm_merges: bool,
    /// GitHub reports the merge blocked with nothing above explaining it.
    pub blocked_by_rules: bool,
    /// When the current situation began (epoch seconds).
    pub since: i64,
}

fn short(sha: &str) -> &str {
    sha.get(..7).unwrap_or(sha)
}

fn at(list: &[String]) -> String {
    let names: Vec<String> = list
        .iter()
        .map(|l| format!("@{}", l.trim_start_matches('@')))
        .collect();
    match names.len() {
        0 => String::new(),
        1 => names[0].clone(),
        2 => format!("{} and {}", names[0], names[1]),
        _ => format!(
            "{} and {}",
            names[..names.len() - 1].join(", "),
            names[names.len() - 1]
        ),
    }
}

fn names(list: &[String], max: usize) -> String {
    let mut out: Vec<String> = list.iter().take(max).cloned().collect();
    if list.len() > max {
        out.push(format!("{} more", list.len() - max));
    }
    out.join(", ")
}

/// Reviews asked for that no rule requires: said, never a hold.
fn optional_asks(f: &Facts) -> String {
    let mut who: Vec<String> = f.requested.clone();
    who.extend(f.requested_teams.iter().cloned());
    if who.is_empty() {
        return String::new();
    }
    format!(
        " {} {} also asked to review; no rule waits on it.",
        at(&who),
        if who.len() == 1 { "is" } else { "are" }
    )
}

fn rule_tag(rule: Option<Rule>) -> String {
    rule.map(|r| format!(" ({})", r.words()))
        .unwrap_or_default()
}

/// Turn for a list of actors: CoderHelm's when it's CoderHelm, the
/// machines' when it's CI, the queue or nobody, a person's otherwise.
pub fn turn_of(from: &[String]) -> Turn {
    if from.iter().any(|f| f == CODERHELM) {
        Turn::CoderHelm
    } else if from
        .iter()
        .any(|f| f == ANYONE || f.starts_with("person:") || f.starts_with("team:"))
    {
        Turn::Person
    } else {
        Turn::Machines
    }
}

fn need(state: State, text: String, from: Vec<String>, since: i64, rule: Option<Rule>) -> Needs {
    let turn = match state {
        State::Merged | State::Closed => Turn::Done,
        State::InQueue | State::ChecksRunning | State::ReadyAutoMerge | State::Unknown => {
            Turn::Machines
        }
        State::CoderHelmWorking => Turn::CoderHelm,
        _ => turn_of(&from),
    };
    Needs {
        state,
        turn,
        next: Next {
            code: state.code().to_string(),
            text,
            from,
            since,
            rule,
        },
        standing: None,
    }
}

/// Whether a login can act: a person, not CoderHelm and not another bot.
fn can_act(login: &str) -> bool {
    !login.is_empty() && !crate::pr_record::is_bot(login)
}

/// The person a step waits on when it is the author's: the author, or for
/// CoderHelm's pull request the one who asked for it. A bot can't act, so a
/// bot's pull request waits on anyone on the team; so does CoderHelm's once
/// it isn't working on it (its work is [`State::CoderHelmWorking`]).
fn author_from(f: &Facts) -> Vec<String> {
    if f.author_is_coderhelm {
        return match f.own.as_ref().map(|o| o.requester.as_str()) {
            Some(r) if can_act(r) => vec![person(r)],
            _ => vec![ANYONE.to_string()],
        };
    }
    if f.author.is_empty() {
        vec![NOBODY.to_string()]
    } else if can_act(&f.author) {
        vec![person(&f.author)]
    } else {
        vec![ANYONE.to_string()]
    }
}

fn author_words(f: &Facts) -> String {
    match author_from(f).first().map(String::as_str) {
        Some(ANYONE) => "someone on the team".to_string(),
        Some(p) if p.starts_with("person:") => format!("@{}", p.trim_start_matches("person:")),
        _ => "the author".to_string(),
    }
}

/// The state of `repo`'s pull request from its facts, first match wins.
pub fn decide(repo: &str, f: &Facts) -> Needs {
    let mut n = decide_state(repo, f);
    if n.standing.is_none() {
        n.standing = f.own.as_ref().and_then(|o| own_standing(repo, o));
    }
    n
}

/// The standing of CoderHelm's own run's pull request, through [`decide`]:
/// what the worker's pull request watch stores on the run, so the run page
/// shows the decision this module makes.
pub fn run_standing(repo: &str, facts: &merge_standing::Facts) -> Standing {
    let f = Facts {
        known: true,
        merged: facts.merged,
        closed: facts.closed,
        draft: facts.draft,
        head: facts.head.clone(),
        author_is_coderhelm: true,
        own: Some(Own {
            standing: Some(OwnStanding::Facts(facts.clone())),
            ..Default::default()
        }),
        ..Default::default()
    };
    decide(repo, &f)
        .standing
        .unwrap_or_else(|| merge_standing::decide(repo, facts))
}

fn decide_state(repo: &str, f: &Facts) -> Needs {
    let since = f.since;
    if !f.known {
        return need(
            State::Unknown,
            "Not synced yet: CoderHelm has events for this pull request but not the pull \
             request itself; the next sync reads it."
                .into(),
            vec![NOBODY.into()],
            since,
            None,
        );
    }
    if f.merged {
        let by = if f.merged_by.is_empty() {
            String::new()
        } else if f.merged_by.contains("coderhelm") {
            " by CoderHelm".to_string()
        } else {
            format!(" by @{}", f.merged_by)
        };
        return need(State::Merged, format!("Merged{by}."), vec![], since, None);
    }
    if f.closed {
        return need(
            State::Closed,
            "Closed without merging.".into(),
            vec![],
            since,
            None,
        );
    }
    if f.in_queue {
        let pos = f
            .queue_position
            .map(|(p, n)| format!(": {p} of {n}"))
            .unwrap_or_default();
        return need(
            State::InQueue,
            format!("In the merge queue{pos}; GitHub merges it when its turn comes."),
            vec![QUEUE.into()],
            since,
            None,
        );
    }
    let own_active = f.own.as_ref().is_some_and(|o| o.active);
    if let Some(reason) = &f.left_queue {
        let (who, words) = if own_active {
            (
                vec![CODERHELM.to_string()],
                "CoderHelm is fixing it".to_string(),
            )
        } else {
            (author_from(f), format!("{} to push a fix", author_words(f)))
        };
        return need(
            State::LeftQueue,
            format!(
                "Left the merge queue: {}; {words}.",
                reason.trim_end_matches('.')
            ),
            who,
            since,
            None,
        );
    }
    if let Some(own) = &f.own {
        if own.active || own.own_problem.is_some() {
            let round = if own.round > 1 {
                format!(", round {}", own.round)
            } else {
                String::new()
            };
            let what = if own.what.is_empty() {
                "working on it".to_string()
            } else {
                own.what.clone()
            };
            let text = match &own.own_problem {
                Some(line) if !own.active => line.clone(),
                _ => format!("CoderHelm is {what}{round}."),
            };
            let mut n = need(
                State::CoderHelmWorking,
                text,
                vec![CODERHELM.into()],
                since,
                None,
            );
            n.standing = own_standing(repo, own);
            return n;
        }
        if let Some(stop) = &own.stopped {
            let who = [&stop.person, &own.requester, &f.author]
                .into_iter()
                .find(|p| !p.is_empty() && !p.contains("coderhelm"))
                .map(|p| person(p))
                .unwrap_or_else(|| ANYONE.to_string());
            let rule = (stop.code == "approval").then_some(Rule::TeamRule);
            let named = if who == ANYONE {
                String::new()
            } else {
                format!(
                    " for {}",
                    at(&[who.trim_start_matches("person:").to_string()])
                )
            };
            let mut n = need(
                State::NeedsDecision,
                format!(
                    "CoderHelm stopped{named}: {}",
                    stop.text.trim().trim_end_matches('.').to_string() + "."
                ),
                vec![who],
                since,
                rule,
            );
            n.standing = own_standing(repo, own);
            return n;
        }
        if let Some(standing) = own_standing(repo, own).filter(|s| still_outside(f, s)) {
            return from_standing(f, own, standing);
        }
    }
    if f.reviewing {
        return need(
            State::CoderHelmWorking,
            format!("CoderHelm is reviewing the head `{}`.", short(&f.head)),
            vec![CODERHELM.into()],
            since,
            None,
        );
    }
    if f.draft {
        return need(
            State::Draft,
            format!(
                "Still a draft: {} marks it ready for review when it is.",
                author_words(f)
            ),
            author_from(f),
            since,
            None,
        );
    }
    if !f.waits_on.is_empty() {
        return need(
            State::WaitingOnPr,
            format!(
                "Merges after {}, still open; {} follows it.",
                names(&f.waits_on, 3),
                author_words(f)
            ),
            author_from(f),
            since,
            None,
        );
    }
    if f.conflict == Some(true) {
        let base = if f.base.is_empty() {
            "its base"
        } else {
            &f.base
        };
        let tail = format!(
            "{} resolves them, or asks CoderHelm with `@coderhelm fix conflicts`",
            author_words(f)
        );
        return need(
            State::Conflicts,
            format!("Conflicts with `{base}`: {tail}."),
            author_from(f),
            since,
            None,
        );
    }
    let (blocking, check_rule) = f.checks.blocking();
    if !blocking.is_empty() {
        let tail = format!(
            "{} fixes them, or asks CoderHelm with `@coderhelm fix ci`",
            author_words(f)
        );
        return need(
            State::ChecksFailing,
            format!(
                "Checks fail on `{}`{}: {}; {tail}.",
                short(&f.head),
                rule_tag(check_rule),
                names(&blocking, 4)
            ),
            author_from(f),
            since,
            check_rule,
        );
    }
    if !f.changes_requested_by.is_empty() {
        if f.pushed_since_changes {
            return need(
                State::ReReview,
                format!(
                    "{} pushed since the request for changes: {} reviews again.",
                    author_words(f),
                    at(&f.changes_requested_by)
                ),
                f.changes_requested_by.iter().map(|p| person(p)).collect(),
                since,
                None,
            );
        }
        return need(
            State::ChangesRequested,
            format!(
                "Changes requested by {}: {} takes them.",
                at(&f.changes_requested_by),
                author_words(f)
            ),
            author_from(f),
            since,
            None,
        );
    }
    // CoderHelm's auto-merge merges only on its own approval of the head.
    if f.coderhelm_merges {
        match &f.coderhelm_verdict {
            Some((v, sha)) if sha == &f.head && v == "APPROVE" => {}
            Some((v, sha)) if sha == &f.head && v == "REQUEST_CHANGES" => {
                return need(
                    State::ChangesRequested,
                    format!(
                        "CoderHelm's review asks for changes on `{}`: {} takes them, or asks \
                         CoderHelm with `@coderhelm fix`.",
                        short(&f.head),
                        author_words(f)
                    ),
                    author_from(f),
                    since,
                    None,
                );
            }
            _ => {
                return need(
                    State::CoderHelmWorking,
                    format!(
                        "CoderHelm reviews the head `{}` before its auto-merge merges it.",
                        short(&f.head)
                    ),
                    vec![CODERHELM.into()],
                    since,
                    None,
                );
            }
        }
    }
    // Approvals: GitHub's requirement and the team's own rule, apart, and
    // never stricter than GitHub. GitHub's review decision is the authority
    // on the repository's rule (it counts every approval that counts there,
    // an app's included); without one, the rule's count against people's
    // approvals stands in. A review someone is asked for but no rule
    // requires never holds the merge.
    let people = f.approved_by.len() as u32;
    let repo_required = if f.approvals_required > 0 {
        f.approvals_required
    } else if f.review_decision.as_deref() == Some("REVIEW_REQUIRED") {
        1
    } else {
        0
    };
    let repo_have = match f.review_decision.as_deref() {
        Some("APPROVED") => repo_required,
        _ => people,
    };
    let codeowner_gap = f.codeowners_required
        && f.review_decision.as_deref() == Some("REVIEW_REQUIRED")
        && repo_have >= repo_required.max(1);
    let (missing, approval_rule) = if repo_have < repo_required && !codeowner_gap {
        (repo_required - repo_have, Some(Rule::RepoRule))
    } else if f.team_requires_approval && people == 0 && !codeowner_gap {
        (1, Some(Rule::TeamRule))
    } else {
        (0, None)
    };
    if missing > 0 {
        let words = merge_standing::approvals_words(missing);
        let asked: Vec<String> = f
            .requested
            .iter()
            .map(|p| person(p))
            .chain(f.requested_teams.iter().map(|t| format!("team:{t}")))
            .collect();
        if asked.is_empty() {
            return need(
                State::NeedsReviewer,
                format!(
                    "Needs {words}{} and nobody is asked to review: {} asks a reviewer.",
                    rule_tag(approval_rule),
                    author_words(f)
                ),
                author_from(f),
                since,
                approval_rule,
            );
        }
        let mut who: Vec<String> = f.requested.clone();
        who.extend(f.requested_teams.iter().cloned());
        return need(
            State::NeedsReview,
            format!(
                "Needs {words}{}: {} {} asked to review.",
                rule_tag(approval_rule),
                at(&who),
                if who.len() == 1 { "is" } else { "are" }
            ),
            asked,
            since,
            approval_rule,
        );
    }
    if codeowner_gap {
        let owners: Vec<String> = f.requested_teams.clone();
        let who = if owners.is_empty() {
            "a code owner of the changed files".to_string()
        } else {
            at(&owners)
        };
        let from = if owners.is_empty() {
            author_from(f)
        } else {
            owners.iter().map(|t| format!("team:{t}")).collect()
        };
        return need(
            State::NeedsCodeOwner,
            format!("Needs a code owner's approval (CODEOWNERS): {who}."),
            from,
            since,
            Some(Rule::Codeowners),
        );
    }
    if f.threads_required && f.open_threads == 0 && f.threads_unread {
        return need(
            State::Unknown,
            "Not synced yet: the pull request has more conversations than the sync reads, \
             and the repo rule needs them resolved; the next event or sync settles it."
                .into(),
            vec![NOBODY.into()],
            since,
            Some(Rule::RepoRule),
        );
    }
    if f.threads_required && f.open_threads > 0 {
        let who = if f.thread_authors.is_empty() {
            author_words(f)
        } else {
            at(&f.thread_authors)
        };
        let from = if f.thread_authors.is_empty() {
            author_from(f)
        } else {
            f.thread_authors.iter().map(|p| person(p)).collect()
        };
        return need(
            State::OpenThreads,
            format!(
                "{} open conversation{} hold the merge (repo rule): {who} to resolve.",
                f.open_threads,
                if f.open_threads == 1 { "" } else { "s" }
            ),
            from,
            since,
            Some(Rule::RepoRule),
        );
    }
    if !f.checks.running.is_empty() {
        let done = f.checks.total.saturating_sub(f.checks.running.len() as u32);
        return need(
            State::ChecksRunning,
            format!(
                "Checks running on `{}`: {done} of {} done.",
                short(&f.head),
                f.checks.total.max(f.checks.running.len() as u32)
            ),
            vec![CI.into()],
            since,
            None,
        );
    }
    if !f.checks.known {
        return need(
            State::Unknown,
            format!(
                "Not synced yet: no check result for `{}` has reached CoderHelm; the next sync \
                 reads them.",
                short(&f.head)
            ),
            vec![NOBODY.into()],
            since,
            None,
        );
    }
    if f.conflict.is_none() {
        return need(
            State::Unknown,
            "Not synced yet: GitHub hasn't said whether it merges cleanly; the next sync reads \
             it."
            .into(),
            vec![NOBODY.into()],
            since,
            None,
        );
    }
    if f.blocked_by_rules {
        return need(
            State::NeedsReview,
            format!(
                "The branch's rules still hold the merge (branch rule) and GitHub doesn't say \
                 which: {} reads them on the pull request.",
                author_words(f)
            ),
            author_from(f),
            since,
            Some(Rule::BranchRule),
        );
    }
    if f.coderhelm_merges {
        return need(
            State::ReadyToMerge,
            "Ready to merge: every rule is met, and CoderHelm's auto-merge merges it.".into(),
            vec![CODERHELM.into()],
            since,
            None,
        );
    }
    if f.auto_merge {
        return need(
            State::ReadyAutoMerge,
            "Ready: every rule is met, and GitHub's auto-merge merges it.".into(),
            vec![QUEUE.into()],
            since,
            None,
        );
    }
    need(
        State::ReadyToMerge,
        format!(
            "Ready to merge: every rule is met; {} merges it.{}",
            author_words(f),
            optional_asks(f)
        ),
        author_from(f),
        since,
        None,
    )
}

fn own_standing(repo: &str, own: &Own) -> Option<Standing> {
    match own.standing.as_ref()? {
        OwnStanding::Facts(facts) => Some(merge_standing::decide(repo, facts)),
        OwnStanding::Decided(s) => Some(s.clone()),
    }
}

/// Whether a standing that names a cause outside the code is still about
/// the pull request as it is now: the same head, and a check it is about
/// failing or running. Any other standing always is.
fn still_outside(f: &Facts, s: &Standing) -> bool {
    let Some(c) = &s.outside else {
        return true;
    };
    let live = |v: &[String]| v.iter().any(|n| c.checks.contains(n));
    (f.head.is_empty() || f.head == c.head)
        && (!f.checks.known || live(&f.checks.failed) || !f.checks.running.is_empty())
}

/// CoderHelm's own pull request: the standing's one reason, as a state.
fn from_standing(f: &Facts, own: &Own, s: Standing) -> Needs {
    let requester = [&own.requester, &f.author]
        .into_iter()
        .find(|p| !p.is_empty() && !p.contains("coderhelm"))
        .map(|p| person(p));
    let people = || {
        let asked: Vec<String> = f.requested.iter().map(|p| person(p)).collect();
        if !asked.is_empty() {
            asked
        } else {
            requester
                .clone()
                .map(|p| vec![p])
                .unwrap_or_else(|| vec![ANYONE.to_string()])
        }
    };
    // Whose move it is when no reviewer's is: who asked for the change.
    let asker = || {
        requester
            .clone()
            .map_or_else(|| vec![ANYONE.to_string()], |p| vec![p])
    };
    let ch = || vec![CODERHELM.to_string()];
    let (state, from, rule) = match s.code.as_str() {
        "merged" => (State::Merged, vec![], None),
        "closed" => (State::Closed, vec![], None),
        "building_plan" | "reviewing" | "fixing_review" => (State::CoderHelmWorking, ch(), None),
        "conflict" => (State::Conflicts, ch(), None),
        "conflict_refused" => (State::Conflicts, people(), None),
        // Shown as failing checks: the code says why, and who acts. An
        // ended round is never CoderHelm's turn.
        crate::outside_cause::CODE if !s.needs_person => (State::ChecksFailing, ch(), None),
        crate::outside_cause::CODE => (State::ChecksFailing, asker(), None),
        "checks_failing" if s.ended => (State::ChecksFailing, asker(), None),
        "checks_failing" => (State::ChecksFailing, ch(), None),
        "review_changes_requested" => (State::ChangesRequested, people(), None),
        "checks_running" => (State::ChecksRunning, vec![CI.to_string()], None),
        "draft" => (State::Draft, ch(), None),
        "plan_needs_access" => (State::NeedsDecision, people(), None),
        "auto_merge_off" => (State::ReadyToMerge, people(), Some(Rule::TeamRule)),
        "needs_person_approval" => (State::NeedsReview, people(), Some(Rule::TeamRule)),
        "repo_requires_person_review" => (State::NeedsReview, people(), Some(Rule::RepoRule)),
        "merging" => (State::ReadyToMerge, ch(), None),
        _ => (State::Unknown, vec![NOBODY.to_string()], None),
    };
    let text = match rule {
        Some(r) if !s.text.contains(r.words()) && r != Rule::RepoRule => {
            format!(
                "{} ({}) {}",
                s.text.trim_end_matches('.'),
                r.words(),
                s.next
            )
        }
        _ => format!("{} {}", s.text, s.next),
    };
    let mut n = need(state, text, from, f.since, rule);
    n.next.code = s.code.clone();
    n.standing = Some(s);
    n
}

/// The path to merge: one line per requirement, from the same facts.
pub fn checklist(f: &Facts) -> Vec<Step> {
    let step = |key: &str, mark: &str, text: String, source: Option<Rule>| Step {
        key: key.into(),
        mark: mark.into(),
        text,
        source,
    };
    let mut out = Vec::new();
    let c = &f.checks;
    let (blocking, rule) = c.blocking();
    out.push(if !c.known {
        step(
            "checks",
            "waiting",
            "Checks: no result read yet".into(),
            None,
        )
    } else if !blocking.is_empty() {
        step(
            "checks",
            "blocked",
            format!(
                "Checks {} of {} pass; failing: {}",
                c.passed,
                c.total,
                names(&blocking, 4)
            ),
            rule,
        )
    } else if !c.running.is_empty() {
        step(
            "checks",
            "waiting",
            format!(
                "Checks {} of {} done; running: {}",
                c.total.saturating_sub(c.running.len() as u32),
                c.total,
                names(&c.running, 4)
            ),
            rule,
        )
    } else {
        step(
            "checks",
            "done",
            format!("Checks {} of {} pass", c.passed, c.total),
            rule,
        )
    });
    let (required, src) = if f.approvals_required > 0 {
        (f.approvals_required, Some(Rule::RepoRule))
    } else if f.team_requires_approval {
        (1, Some(Rule::TeamRule))
    } else {
        (0, None)
    };
    // GitHub's decision counts every approval that counts there.
    let have = if f.review_decision.as_deref() == Some("APPROVED") {
        (f.approved_by.len() as u32).max(f.approvals_required)
    } else {
        f.approved_by.len() as u32
    };
    out.push(if !f.changes_requested_by.is_empty() {
        step(
            "approvals",
            "blocked",
            format!("Changes requested by {}", at(&f.changes_requested_by)),
            None,
        )
    } else if required == 0 {
        step(
            "approvals",
            if have > 0 { "done" } else { "none" },
            if have > 0 {
                format!("Approved by {}", at(&f.approved_by))
            } else {
                "No approval required".into()
            },
            None,
        )
    } else if have >= required {
        step(
            "approvals",
            "done",
            format!("Approvals {have} of {required}: {}", at(&f.approved_by)),
            src,
        )
    } else {
        let waiting = if f.requested.is_empty() {
            "nobody asked yet".to_string()
        } else {
            format!("waiting on {}", at(&f.requested))
        };
        step(
            "approvals",
            "waiting",
            format!("Approvals {have} of {required}; {waiting}"),
            src,
        )
    });
    if f.codeowners_required {
        let pending = f.review_decision.as_deref() == Some("REVIEW_REQUIRED");
        out.push(step(
            "code_owners",
            if pending { "waiting" } else { "done" },
            if pending {
                "A code owner's approval is still needed".into()
            } else {
                "Code owners approved".into()
            },
            Some(Rule::Codeowners),
        ));
    }
    out.push(match f.conflict {
        Some(true) => step(
            "conflicts",
            "blocked",
            format!(
                "Conflicts with `{}`",
                if f.base.is_empty() {
                    "its base"
                } else {
                    &f.base
                }
            ),
            None,
        ),
        Some(false) => step("conflicts", "done", "No conflicts".into(), None),
        None => step(
            "conflicts",
            "waiting",
            "Conflicts: GitHub hasn't said yet".into(),
            None,
        ),
    });
    if f.threads_required || f.open_threads > 0 {
        out.push(if f.open_threads == 0 {
            step(
                "threads",
                "done",
                "Conversations resolved".into(),
                f.threads_required.then_some(Rule::RepoRule),
            )
        } else {
            step(
                "threads",
                if f.threads_required {
                    "blocked"
                } else {
                    "waiting"
                },
                format!("{} open conversation(s)", f.open_threads),
                f.threads_required.then_some(Rule::RepoRule),
            )
        });
    }
    if let Some((verdict, sha)) = &f.coderhelm_verdict {
        let on_head = sha == &f.head;
        out.push(step(
            "coderhelm_review",
            match (verdict.as_str(), on_head) {
                ("APPROVE", true) => "done",
                ("REQUEST_CHANGES", true) => "blocked",
                _ => "waiting",
            },
            match (verdict.as_str(), on_head) {
                ("APPROVE", true) => "CoderHelm's review: approved this commit".into(),
                ("REQUEST_CHANGES", true) => "CoderHelm's review: asks for changes".into(),
                (_, false) => format!("CoderHelm's review is of `{}`, not the head", short(sha)),
                _ => "CoderHelm's review: commented".into(),
            },
            None,
        ));
    }
    if f.draft {
        out.push(step("draft", "waiting", "Still a draft".into(), None));
    }
    out.push(if f.in_queue {
        step("queue", "waiting", "In the merge queue".into(), None)
    } else if f.coderhelm_merges {
        step(
            "queue",
            "none",
            "CoderHelm's auto-merge merges it once everything above is done".into(),
            None,
        )
    } else if f.auto_merge {
        step("queue", "none", "GitHub's auto-merge is on".into(), None)
    } else {
        step("queue", "none", "Not queued; merged by hand".into(), None)
    });
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEAD: &str = "9f8e7d6c5b4a39281706f5e4d3c2b1a098765432";

    /// A person's pull request with every requirement met.
    fn ready() -> Facts {
        Facts {
            known: true,
            head: HEAD.into(),
            base: "main".into(),
            author: "octocat".into(),
            conflict: Some(false),
            checks: Checks {
                known: true,
                total: 3,
                passed: 3,
                ..Default::default()
            },
            approvals_required: 1,
            approved_by: vec!["mara".into()],
            since: 1_700_000_000,
            ..Default::default()
        }
    }

    #[test]
    fn a_pull_request_with_every_rule_met_is_ready_and_names_who_merges() {
        let n = decide("acme/web", &ready());
        assert_eq!(n.state, State::ReadyToMerge);
        assert_eq!(n.turn, Turn::Person);
        assert_eq!(n.next.from, vec!["person:octocat"]);
        assert!(
            n.next.text.contains("@octocat merges it"),
            "{}",
            n.next.text
        );
    }

    #[test]
    fn every_state_is_reached_and_each_has_one_turn() {
        let mut seen = std::collections::BTreeSet::new();
        let mut cases: Vec<Facts> = vec![Facts::default(), ready()];
        let mut push = |m: &dyn Fn(&mut Facts)| {
            let mut f = ready();
            m(&mut f);
            cases.push(f);
        };
        push(&|f| f.merged = true);
        push(&|f| f.closed = true);
        push(&|f| f.in_queue = true);
        push(&|f| f.left_queue = Some("tests failed on the merge commit".into()));
        push(&|f| f.reviewing = true);
        push(&|f| {
            f.own = Some(Own {
                stopped: Some(Stop {
                    code: "product_decision".into(),
                    text: "Your call: keep the old stock counts?".into(),
                    person: "jun".into(),
                }),
                ..Default::default()
            })
        });
        push(&|f| f.draft = true);
        push(&|f| f.waits_on = vec!["acme/api#12".into()]);
        push(&|f| f.conflict = Some(true));
        push(&|f| f.checks.failed = vec!["lint".into()]);
        push(&|f| f.changes_requested_by = vec!["mara".into()]);
        push(&|f| {
            f.changes_requested_by = vec!["mara".into()];
            f.pushed_since_changes = true
        });
        push(&|f| f.approved_by.clear());
        push(&|f| {
            f.approved_by.clear();
            f.requested = vec!["mara".into()]
        });
        push(&|f| {
            f.codeowners_required = true;
            f.review_decision = Some("REVIEW_REQUIRED".into());
            f.requested_teams = vec!["acme/payments".into()]
        });
        push(&|f| {
            f.threads_required = true;
            f.open_threads = 2
        });
        push(&|f| f.checks.running = vec!["unit".into()]);
        push(&|f| f.auto_merge = true);
        for f in &cases {
            let n = decide("acme/web", f);
            assert!(!n.next.text.is_empty(), "{n:?}");
            assert_eq!(n.next.code, n.state.code());
            seen.insert(n.state);
        }
        for s in ALL {
            assert!(seen.contains(s), "{s:?} is never reached");
            assert_eq!(State::from_code(s.code()), Some(*s));
        }
    }

    #[test]
    fn what_is_not_known_yet_is_unknown_never_ready() {
        let mut f = ready();
        f.conflict = None;
        assert_eq!(decide("acme/web", &f).state, State::Unknown);
        let mut f = ready();
        f.checks.known = false;
        assert_eq!(decide("acme/web", &f).state, State::Unknown);
        assert_eq!(decide("acme/web", &Facts::default()).turn, Turn::Machines);
    }

    #[test]
    fn a_rule_that_is_the_reason_is_named_with_its_source() {
        let mut f = ready();
        f.approved_by.clear();
        f.requested = vec!["mara".into()];
        let n = decide("acme/web", &f);
        assert_eq!(n.state, State::NeedsReview);
        assert_eq!(n.next.rule, Some(Rule::RepoRule));
        assert!(n.next.text.contains("(repo rule)"), "{}", n.next.text);
        let mut f = ready();
        f.checks.failed = vec!["lint".into()];
        f.checks.required = vec!["lint".into()];
        let n = decide("acme/web", &f);
        assert!(n.next.text.contains("(required check)"), "{}", n.next.text);
        // A failing check the branch doesn't require holds nothing.
        f.checks.required = vec!["unit".into()];
        assert_eq!(decide("acme/web", &f).state, State::ReadyToMerge);
    }

    #[test]
    fn coderhelms_own_pull_request_reads_its_runs_standing() {
        let mut f = ready();
        f.author = "coderhelm[bot]".into();
        f.author_is_coderhelm = true;
        let standing = merge_standing::Facts {
            head: HEAD.into(),
            reviewer_on: true,
            own_verdict: Some(("APPROVE".into(), HEAD.into())),
            auto_merge: true,
            require_human_approval: true,
            ..Default::default()
        };
        f.own = Some(Own {
            requester: "octocat".into(),
            standing: Some(OwnStanding::Facts(standing.clone())),
            ..Default::default()
        });
        let n = decide("acme/web", &f);
        let s = merge_standing::decide("acme/web", &standing);
        assert_eq!(n.standing.as_ref(), Some(&s));
        assert_eq!(n.next.code, "needs_person_approval");
        assert_eq!(n.state, State::NeedsReview);
        assert_eq!(n.next.from, vec!["person:octocat"]);
        assert_eq!(n.next.rule, Some(Rule::TeamRule));
        // The stored standing gives the same decision.
        if let Some(o) = f.own.as_mut() {
            o.standing = Some(OwnStanding::Decided(s));
        }
        assert_eq!(decide("acme/web", &f), n);
    }

    #[test]
    fn coderhelms_own_limit_stays_its_turn() {
        let mut f = ready();
        f.own = Some(Own {
            own_problem: Some(
                "CoderHelm met a limit in its tools and is taking another route".into(),
            ),
            ..Default::default()
        });
        let n = decide("acme/web", &f);
        assert_eq!(n.state, State::CoderHelmWorking);
        assert_eq!(n.turn, Turn::CoderHelm);
    }

    #[test]
    fn a_hand_off_names_the_person_and_shows_its_own_line() {
        let mut f = ready();
        f.own = Some(Own {
            requester: "theo".into(),
            stopped: Some(Stop {
                code: "product_decision".into(),
                text: "Your call: keep the old stock counts?".into(),
                person: String::new(),
            }),
            ..Default::default()
        });
        let n = decide("acme/web", &f);
        assert_eq!(n.state, State::NeedsDecision);
        assert_eq!(n.next.from, vec!["person:theo"]);
        assert!(n
            .next
            .text
            .contains("Your call: keep the old stock counts?"));
    }

    #[test]
    fn no_sentence_uses_words_the_copy_rules_ban() {
        let banned = [
            "please review",
            "complete manually",
            "re-trigger",
            "a person should",
            "handed off for human review",
            "mergeable",
        ];
        for s in ALL {
            assert!(!s.label().to_lowercase().contains("mergeable"));
        }
        let mut f = ready();
        for m in 0..6 {
            match m {
                0 => f.draft = true,
                1 => f.conflict = Some(true),
                2 => f.checks.failed = vec!["lint".into()],
                3 => f.changes_requested_by = vec!["mara".into()],
                4 => f.blocked_by_rules = true,
                _ => f.approved_by.clear(),
            }
            let t = decide("acme/web", &f).next.text.to_lowercase();
            for b in banned {
                assert!(!t.contains(b), "{t}");
            }
        }
    }

    #[test]
    fn the_checklist_covers_each_requirement() {
        let mut f = ready();
        f.codeowners_required = true;
        f.threads_required = true;
        let keys: Vec<String> = checklist(&f).into_iter().map(|s| s.key).collect();
        for k in [
            "checks",
            "approvals",
            "code_owners",
            "conflicts",
            "threads",
            "queue",
        ] {
            assert!(keys.iter().any(|x| x == k), "{k}");
        }
    }

    #[test]
    fn a_review_no_rule_requires_never_holds_the_merge() {
        let mut f = ready();
        f.approvals_required = 0;
        f.approved_by.clear();
        f.requested = vec!["mara".into()];
        let n = decide("acme/web", &f);
        assert_eq!(n.state, State::ReadyToMerge, "{n:?}");
        assert!(
            n.next.text.contains("no rule waits on it"),
            "{}",
            n.next.text
        );
    }

    #[test]
    fn githubs_decision_counts_every_approval_that_counts_there() {
        // An app's approval counted toward the rule: GitHub says approved,
        // and nothing here is stricter.
        let mut f = ready();
        f.approved_by.clear();
        f.approvals_required = 1;
        f.review_decision = Some("APPROVED".into());
        assert!(decide("acme/web", &f).state.is_ready());
        // The team's own rule still wants a person.
        f.team_requires_approval = true;
        let n = decide("acme/web", &f);
        assert_eq!(n.next.rule, Some(Rule::TeamRule), "{n:?}");
    }
}
