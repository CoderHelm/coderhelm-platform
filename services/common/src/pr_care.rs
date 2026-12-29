//! Keeping a pull request ready to merge, whoever or whatever opened it.
//!
//! Someone who may push to the repository asks; CoderHelm then stays
//! with the pull request until it merges or closes: conflicts with the base
//! resolved, checks green, review comments answered. This module is the
//! rules both the gateway and the worker decide with, and the one record
//! ([`Care`]) they share. The fixing itself is done by the rounds CoderHelm
//! already has (`worker::passes::{resume, feedback, round}`), on a run
//! record of its own marked [`RUN_FIELD`]; `worker::passes::pr_care` picks
//! which round comes next.
//!
//! What holds whatever a round does:
//! - a person's push is read before anything else is pushed, and nothing is
//!   ever force pushed;
//! - a change never makes a check pass by asking less of it ([`weakened`]);
//! - stopping is written on the record, and every push reads it first
//!   ([`Care::may_push`]);
//! - it never merges: the team's own auto-merge setting decides.

use std::collections::BTreeMap;

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client as DynamoClient;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::e2e::integrity;
use crate::own_pr::PrFacts;

type Err = Box<dyn std::error::Error + Send + Sync>;

/// The attribute on a run record that works on a kept pull request. Every
/// lookup of "CoderHelm's run for this pull request" leaves such a run out:
/// the pull request is a person's, and stays theirs.
pub const RUN_FIELD: &str = "kept_pr";
/// Joined to a runs-table filter: leaves kept runs out.
pub const NOT_KEPT: &str = "attribute_not_exists(kept_pr)";

pub const SK_PREFIX: &str = "PRCARE#";
pub const REPO_PREFIX: &str = "PRCARE_REPO#";
pub const MINE_PREFIX: &str = "PRCARE_MINE#";

/// Fixes CoderHelm pushes to one pull request with no push by a person in
/// between; after that it says what it tried and hands over.
pub const MAX_PUSHES: u32 = 8;
/// Rounds started for the same failing checks without the checks turning
/// green; after that the same failure is a person's to look at.
pub const MAX_SAME_FAILURE: u32 = 3;
/// Rounds a review comment goes to before it is a person's to answer.
pub const MAX_ANSWER_ROUNDS: usize = 2;
/// Events that arrive together become one look.
pub const SETTLE_SECS: i64 = 20;
/// Starts one person may ask for in an hour.
pub const MAX_STARTS_PER_HOUR: u32 = 30;
/// A record is kept this long after its pull request finished.
const KEEP_DAYS: i64 = 90;

/// The status comment's hidden first line: how CoderHelm finds its own one.
pub const MARKER: &str = "<!-- coderhelm:pr-care -->";

pub fn sk(repo: &str, number: u64) -> String {
    format!("{SK_PREFIX}{}#{number:06}", repo.to_ascii_lowercase())
}

pub fn repo_sk(repo: &str) -> String {
    format!("{REPO_PREFIX}{}", repo.to_ascii_lowercase())
}

/// A person's own setting, keyed by the GitHub login their pull requests
/// carry.
pub fn mine_sk(login: &str) -> String {
    format!("{MINE_PREFIX}{}", login.to_ascii_lowercase())
}

// ── The record ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// CoderHelm is with the pull request.
    #[default]
    On,
    /// A person stopped it, or it may no longer push here.
    Stopped,
    /// CoderHelm can't take it further without an answer. A new push, or
    /// asking again, starts it again.
    HandedOver,
    /// The pull request merged or closed.
    Finished,
}

/// What CoderHelm is doing on a pull request it keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    #[default]
    Reading,
    Conflict,
    FixingChecks,
    AnsweringReview,
    WaitingChecks,
    /// Every red check is red on the base branch too.
    BaseRed,
    /// The team's token limit is reached.
    Paused,
    Ready,
}

impl Phase {
    /// The phase in a person's words.
    pub fn words(self) -> &'static str {
        match self {
            Phase::Reading => "Reading the pull request",
            Phase::Conflict => "Resolving the conflict with the base branch",
            Phase::FixingChecks => "Fixing the failing checks",
            Phase::AnsweringReview => "Working through the review comments",
            Phase::WaitingChecks => "Waiting for the checks to finish",
            Phase::BaseRed => "The base branch is red on the same checks",
            Phase::Paused => "Paused at the team's token limit",
            Phase::Ready => "Ready to merge",
        }
    }
}

/// One pull request CoderHelm keeps ready.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Care {
    pub repo: String,
    pub number: u64,
    pub title: String,
    pub url: String,
    pub author: String,
    pub installation_id: u64,
    pub state: State,
    pub phase: Phase,
    /// The run whose rounds work on it.
    pub run_id: String,
    /// Who asked: their GitHub login, and how (`dashboard`, `comment`,
    /// `mcp`, `api`, `setting`).
    pub started_by: String,
    pub started_via: String,
    /// The team member who asked ("" when a login no member is linked to):
    /// whose machine the rounds run on.
    pub member_id: String,
    pub started_at: i64,
    pub branch: String,
    pub base: String,
    /// The head the last look read.
    pub head: String,
    /// CoderHelm's own commits on the branch, newest last.
    pub own_commits: Vec<String>,
    /// CoderHelm's pushes since a person last pushed.
    pub pushes: u32,
    /// Checks red because of this pull request.
    pub red: Vec<String>,
    /// Checks red on the base branch too.
    pub base_red: Vec<String>,
    /// Review comments waiting for an answer.
    pub comments: u32,
    /// What only a person can answer ("" when nothing).
    pub needs: String,
    /// What was tried, newest last.
    pub tried: Vec<String>,
    /// The round on the failing checks said it can't get further on this
    /// commit, and the question it was left with ("" when none).
    pub gave_up: bool,
    pub question: String,
    /// The last round ended before it was finished: what it was for is
    /// still to do.
    pub unfinished: bool,
    /// Why a fix that is written isn't pushed yet ("" when there is none).
    pub unpushed: String,
    /// What people answered when it was handed over, newest last.
    pub answers: Vec<Answered>,
    /// Rounds started for each set of failing checks, and for each conflict.
    pub tries: BTreeMap<String, u32>,
    /// The review comments already handed to a round.
    pub handed_comments: Vec<u64>,
    /// The one status comment, and what it last said.
    pub comment_id: u64,
    pub comment_said: String,
    /// When the next look was asked for, so a burst of events is one look.
    pub asked_at: i64,
    /// A look holds the record until then, so two never decide at once.
    pub look_until: i64,
    pub looked_at: i64,
    pub updated_at: i64,
}

impl Care {
    pub fn is_on(&self) -> bool {
        self.state == State::On
    }

    /// Read before every push: a stop, a hand over or a finished pull
    /// request holds from the moment it is written.
    pub fn may_push(&self) -> Result<(), String> {
        match self.state {
            State::On => Ok(()),
            State::Stopped => Err(NOT_PUSHED_STOPPED.into()),
            State::HandedOver => Err("Not pushed: this pull request waits for an answer.".into()),
            State::Finished => Err("Not pushed: the pull request has merged or closed.".into()),
        }
    }

    /// A person's push starts the counts again and takes over from what was
    /// going on; CoderHelm's own is counted.
    pub fn note_head(&mut self, head: &str, by_coderhelm: bool) {
        if self.head == head {
            return;
        }
        if by_coderhelm {
            self.pushes += 1;
            self.own_commits.push(head.to_string());
            let over = self.own_commits.len().saturating_sub(50);
            self.own_commits.drain(..over);
        } else if !self.head.is_empty() {
            // A run that already tried on this pull request spent its
            // rounds on the commit before: the next need gets its own.
            if self.pushes > 0 || self.gave_up || self.unfinished || !self.tries.is_empty() {
                self.run_id.clear();
            }
            self.pushes = 0;
            self.tries.clear();
            self.tried.clear();
            self.needs.clear();
        }
        self.gave_up = false;
        self.unfinished = false;
        self.unpushed.clear();
        self.question.clear();
        self.head = head.to_string();
        self.red.clear();
        self.base_red.clear();
    }

    /// A person's answer takes it on from where it was handed over: the
    /// tries start again, and every round from now on is told the answer.
    /// False when nothing waits for one.
    pub fn take_answer(&mut self, by: &str, said: &str) -> bool {
        let said = said.trim();
        if self.state != State::HandedOver || said.is_empty() {
            return false;
        }
        self.answers.push(Answered {
            asked: std::mem::take(&mut self.needs),
            said: crate::truncate_str(said, MAX_ANSWER_CHARS).to_string(),
            by: by.to_string(),
        });
        let over = self.answers.len().saturating_sub(5);
        self.answers.drain(..over);
        self.state = State::On;
        self.phase = Phase::Reading;
        self.run_id.clear();
        self.pushes = 0;
        self.tries.clear();
        self.gave_up = false;
        self.question.clear();
        // A review comment left open after its rounds gets one more, with
        // the answer.
        let mut once = std::collections::BTreeSet::new();
        self.handed_comments.retain(|c| once.insert(*c));
        true
    }

    /// A round ended before it was finished, for `reason`. `written`: a fix
    /// of its waits on its own branch, and the next round goes on from it.
    pub fn note_unfinished(&mut self, reason: &str, written: bool) {
        let reason = reason.trim().trim_end_matches('.');
        self.unfinished = true;
        self.unpushed.clear();
        if written {
            self.unpushed = crate::truncate_str(reason, 300).to_string();
            self.note_tried(&format!("wrote a fix that isn't pushed yet: {reason}"));
        } else if reason.starts_with(TIME_UP) {
            self.note_tried(&format!("{TIME_UP} before it had a change"));
        } else {
            self.note_tried(reason);
        }
    }

    pub fn note_tried(&mut self, what: &str) {
        let what = what.trim().trim_end_matches('.');
        if what.is_empty() || self.tried.iter().any(|t| t == what) {
            return;
        }
        self.tried.push(crate::truncate_str(what, 300).to_string());
        let over = self.tried.len().saturating_sub(8);
        self.tried.drain(..over);
    }
}

/// How a round that used its time says so.
pub const TIME_UP: &str = "ran out of time";

/// The longest answer kept, the same as a run's question takes.
pub const MAX_ANSWER_CHARS: usize = 4000;

/// One question CoderHelm was left with, and what a person who may push
/// answered.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Answered {
    pub asked: String,
    pub said: String,
    pub by: String,
}

const NOT_PUSHED_STOPPED: &str = "Not pushed: CoderHelm was asked to stop on this pull request.";

/// The words a refused push carries, so a round that met one ends quietly.
pub fn is_stop(error: &str) -> bool {
    error.contains("Not pushed: ")
}

// ── What a person asks ─────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    Start,
    Stop,
}

/// The words after `@coderhelm` on a pull request that start or stop
/// keeping it ready. Only the whole comment counts: "stop using this
/// helper" is a review comment.
pub fn parse_command(text: &str) -> Option<Command> {
    let t = text
        .trim()
        .trim_end_matches(['.', '!'])
        .to_lowercase()
        .replace('’', "'");
    let t = t.split_whitespace().collect::<Vec<_>>().join(" ");
    let t = t.strip_prefix("please ").unwrap_or(&t);
    let t = t.strip_suffix(" please").unwrap_or(t);
    let t = t
        .replace("this pull request", "this")
        .replace("this pr", "this");
    match t.as_str() {
        "keep ready"
        | "keep this ready"
        | "keep it ready"
        | "keep this ready to merge"
        | "get this ready"
        | "get this ready to merge"
        | "make this ready to merge"
        | "keep this green"
        | "get this green"
        | "take this"
        | "take over this" => Some(Command::Start),
        "stop"
        | "stop working on this"
        | "stop on this"
        | "stop keeping this ready"
        | "stop this"
        | "leave this alone" => Some(Command::Stop),
        _ => None,
    }
}

/// Whether `login` may ask for it: only someone who may push to the
/// repository, as GitHub says now (`can_write`). Opening the pull request
/// is not enough: anyone who can read a public repository can open one.
pub fn may_ask(login: &str, can_write: bool) -> bool {
    !login.is_empty() && can_write
}

/// Whether `login` may stop it: who asked for it, the pull request's
/// author, or someone who may push.
pub fn may_stop(login: &str, started_by: &str, author: &str, can_write: bool) -> bool {
    !login.is_empty()
        && (can_write
            || login.eq_ignore_ascii_case(started_by)
            || login.eq_ignore_ascii_case(author))
}

/// Why CoderHelm doesn't take a pull request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    NotAllowed,
    RepoOff,
    Finished,
    Fork,
    SharedBranch(String),
    Archived,
    Own,
    OverLimit(String),
    TooMany,
    /// CoderHelm doesn't work on the repository.
    NotConnected,
    /// GitHub knows no such pull request here.
    NotFound,
    /// Asked to stop where nothing goes on.
    NotOn,
    /// An answer where nothing is asked.
    NoQuestion,
    Unread,
}

impl Refusal {
    pub fn code(&self) -> &'static str {
        match self {
            Refusal::NotAllowed => "not_allowed",
            Refusal::RepoOff => "repository_off",
            Refusal::Finished => "finished",
            Refusal::Fork => "fork",
            Refusal::SharedBranch(_) => "shared_branch",
            Refusal::Archived => "archived",
            Refusal::Own => "already_kept",
            Refusal::OverLimit(_) => "token_limit",
            Refusal::TooMany => "too_many",
            Refusal::NotConnected => "not_connected",
            Refusal::NotFound => "not_found",
            Refusal::NotOn => "not_on",
            Refusal::NoQuestion => "no_question",
            Refusal::Unread => "unread",
        }
    }

    pub fn say(&self) -> String {
        match self {
            Refusal::NotAllowed => "Only someone with write access to the repository can ask CoderHelm to keep this pull request ready.".into(),
            Refusal::RepoOff => "An admin turned this off for the repository. Admins change it in the Reviewer settings.".into(),
            Refusal::Finished => "This pull request is already merged or closed.".into(),
            Refusal::Fork => "This branch lives in a fork. GitHub doesn't let CoderHelm push there, and running a fork's code beside this repository's secrets isn't safe. Push the branch to this repository and open the pull request from it.".into(),
            Refusal::SharedBranch(b) => format!("`{b}` is a branch others work from (the default one, a protected one, or one kept for releases or a stage), so CoderHelm doesn't write to it. Open the pull request from its own branch."),
            Refusal::Archived => "This repository is archived, so nothing can be pushed to it.".into(),
            Refusal::Own => "CoderHelm opened this pull request and already keeps it ready.".into(),
            Refusal::OverLimit(why) => why.clone(),
            Refusal::TooMany => "Too many pull requests were started in the last hour. Try again in a while.".into(),
            Refusal::NotConnected => "CoderHelm isn't turned on for this repository. Admins turn it on under Settings, Repositories.".into(),
            Refusal::NotFound => "CoderHelm can't see that pull request.".into(),
            Refusal::NotOn => "CoderHelm isn't working on this pull request.".into(),
            Refusal::NoQuestion => "CoderHelm isn't waiting for an answer here any more.".into(),
            Refusal::Unread => "GitHub didn't answer, so nothing was started. Try again in a minute.".into(),
        }
    }
}

/// Whether the pull request is one CoderHelm can safely push to, from
/// GitHub's own answer. `protected`: the head branch has protection rules.
pub fn eligible(pr: &Value, protected: bool, bot: Option<&str>) -> Result<PrFacts, Refusal> {
    let f = PrFacts::from_github(pr).ok_or(Refusal::Unread)?;
    if f.state != "open" || f.merged {
        return Err(Refusal::Finished);
    }
    let repo = &pr["base"]["repo"];
    if repo["archived"].as_bool() == Some(true) {
        return Err(Refusal::Archived);
    }
    // A deleted fork reads as no head repository at all.
    if f.head_repo.is_empty() || !f.head_repo.eq_ignore_ascii_case(&f.repo) {
        return Err(Refusal::Fork);
    }
    if f.head.is_empty()
        || protected
        || repo["default_branch"].as_str() == Some(f.head.as_str())
        || crate::shared_names::kept(&f.head)
        || crate::shared_names::of_a_release(&f.head)
    {
        return Err(Refusal::SharedBranch(f.head.clone()));
    }
    if crate::own_pr::is_coderhelm_bot(&f.author, &f.author_type, bot) {
        return Err(Refusal::Own);
    }
    Ok(f)
}

// ── What comes next ────────────────────────────────────────────────────────

/// One review comment a person who may push left, still without an answer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OpenComment {
    pub id: u64,
    /// Who wrote it.
    pub by: String,
    /// GitHub says that is a person's account.
    pub person: bool,
    pub path: String,
    pub line: Option<u64>,
    pub body: String,
}

/// What a look read of the pull request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Seen {
    pub open: bool,
    pub merged: bool,
    pub head: String,
    pub base_sha: String,
    pub conflict: bool,
    /// Failing here and not on the base branch.
    pub red: Vec<String>,
    /// Failing on the base branch too.
    pub base_red: Vec<String>,
    pub checks_running: bool,
    pub comments: Vec<OpenComment>,
    /// A round is being worked now.
    pub busy: bool,
    /// The run waits for CI on what a round pushed; `resume` owns it.
    pub awaiting_ci: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Next {
    /// The pull request merged or closed.
    Finish,
    /// Nothing to start; say this.
    Rest(Phase),
    ResolveConflict,
    FixChecks,
    Answer(Vec<OpenComment>),
    HandOver {
        needs: String,
    },
}

/// The key a set of failing checks is counted under.
pub fn failure_key(red: &[String]) -> String {
    let mut r: Vec<&str> = red.iter().map(String::as_str).collect();
    r.sort_unstable();
    r.dedup();
    r.join(", ")
}

/// The one next thing, first need first: a conflict (nothing can be judged
/// on a branch that can't merge), then the checks this pull request turned
/// red, then what reviewers asked. One round at a time.
pub fn next(care: &Care, seen: &Seen) -> Next {
    if !seen.open || seen.merged {
        return Next::Finish;
    }
    if seen.busy {
        return Next::Rest(care.phase);
    }
    if care.pushes >= MAX_PUSHES {
        return Next::HandOver {
            needs: format!(
                "CoderHelm pushed {} times and the pull request still isn't ready. Say how you want to go on, or push a change.",
                care.pushes
            ),
        };
    }
    if seen.conflict {
        let tries = care.tries.get(&conflict_key(seen)).copied().unwrap_or(0);
        return if !care.question.is_empty() || tries >= MAX_SAME_FAILURE {
            Next::HandOver {
                needs: if care.question.is_empty() {
                    "The conflict with the base branch didn't resolve with every check still in place. Resolve it on the branch, or say which side is right.".into()
                } else {
                    care.question.clone()
                },
            }
        } else {
            Next::ResolveConflict
        };
    }
    if !seen.red.is_empty() {
        // The full set of results first: a fix read from half of them
        // misses the other half.
        if seen.awaiting_ci {
            return Next::Rest(Phase::FixingChecks);
        }
        if seen.checks_running {
            return Next::Rest(Phase::WaitingChecks);
        }
        let tries = care
            .tries
            .get(&failure_key(&seen.red))
            .copied()
            .unwrap_or(0);
        return if care.gave_up || tries >= MAX_SAME_FAILURE {
            Next::HandOver {
                needs: if care.question.is_empty() && !care.unpushed.is_empty() {
                    format!(
                        "CoderHelm wrote a fix for {} that isn't pushed yet: {}. Say whether it should go on with it, or push a change.",
                        names(&seen.red),
                        care.unpushed
                    )
                } else if care.question.is_empty() {
                    format!(
                        "{} still {} after what CoderHelm tried. Say what the right behavior is, or push a change.",
                        names(&seen.red),
                        if seen.red.len() == 1 { "fails" } else { "fail" }
                    )
                } else {
                    care.question.clone()
                },
            }
        } else {
            Next::FixChecks
        };
    }
    if !seen.awaiting_ci {
        let went = |c: &OpenComment| care.handed_comments.iter().filter(|h| **h == c.id).count();
        let (new, left): (Vec<OpenComment>, Vec<OpenComment>) = seen
            .comments
            .iter()
            .cloned()
            .partition(|c| went(c) < MAX_ANSWER_ROUNDS);
        if !new.is_empty() {
            return Next::Answer(new);
        }
        if !left.is_empty() && !care.unpushed.is_empty() {
            return Next::HandOver {
                needs: format!(
                    "CoderHelm wrote a change for the open review comments that isn't pushed yet: {}. Say whether it should go on with it, or resolve them.",
                    care.unpushed
                ),
            };
        }
        if !left.is_empty() {
            return Next::HandOver {
                needs: format!(
                    "{} still open after CoderHelm worked on {}. Say there what the answer is, or resolve {}.",
                    if left.len() == 1 { "One review comment is".to_string() } else { format!("{} review comments are", left.len()) },
                    if left.len() == 1 { "it" } else { "them" },
                    if left.len() == 1 { "it" } else { "them" },
                ),
            };
        }
    }
    if seen.checks_running || seen.awaiting_ci {
        return Next::Rest(Phase::WaitingChecks);
    }
    if !seen.base_red.is_empty() {
        return Next::Rest(Phase::BaseRed);
    }
    Next::Rest(Phase::Ready)
}

pub fn conflict_key(seen: &Seen) -> String {
    format!("{}..{}", seen.base_sha, seen.head)
}

/// `a`, `b` and 2 more.
pub fn names(checks: &[String]) -> String {
    let shown: Vec<String> = checks
        .iter()
        .take(3)
        .map(|c| format!("`{}`", c.replace('`', "")))
        .collect();
    let more = checks.len().saturating_sub(shown.len());
    match (shown.as_slice(), more) {
        ([], _) => String::new(),
        ([one], 0) => one.clone(),
        (all, 0) => format!(
            "{} and {}",
            all[..all.len() - 1].join(", "),
            all[all.len() - 1]
        ),
        (all, n) => format!("{} and {n} more", all.join(", ")),
    }
}

/// The files where a person took CoderHelm's fix back out: most of the
/// lines CoderHelm's commit added are among the ones their push removed.
/// Each side is `(path, patch)`. A fix a person took back is never made
/// again; it is their answer.
pub fn took_back(ours: &[(String, String)], theirs: &[(String, String)]) -> Vec<String> {
    let lines = |patch: &str, sign: char| -> Vec<String> {
        patch
            .lines()
            .filter(|l| !l.starts_with("+++") && !l.starts_with("---"))
            .filter_map(|l| l.strip_prefix(sign))
            .map(|l| l.trim().to_string())
            .filter(|l| l.len() > 2)
            .collect()
    };
    ours.iter()
        .filter(|(path, patch)| {
            let added = lines(patch, '+');
            let removed: Vec<String> = theirs
                .iter()
                .filter(|(p, _)| p == path)
                .flat_map(|(_, t)| lines(t, '-'))
                .collect();
            let gone = added.iter().filter(|l| removed.contains(l)).count();
            !added.is_empty() && gone * 2 > added.len()
        })
        .map(|(p, _)| p.clone())
        .collect()
}

// ── Never weaker checks ────────────────────────────────────────────────────

/// Words that switch a rule off for a line or a file, by what they silence.
const SILENCERS: &[(&str, &str)] = &[
    ("@ts-ignore", "switches the type checker off for a line"),
    ("@ts-nocheck", "switches the type checker off for a file"),
    (
        "@ts-expect-error",
        "switches the type checker off for a line",
    ),
    ("eslint-disable", "switches a lint rule off"),
    ("biome-ignore", "switches a lint rule off"),
    ("stylelint-disable", "switches a lint rule off"),
    ("# noqa", "switches a lint rule off"),
    ("# type: ignore", "switches the type checker off for a line"),
    ("# pylint: disable", "switches a lint rule off"),
    (
        "# pyright: ignore",
        "switches the type checker off for a line",
    ),
    ("#[allow(", "switches a lint rule off"),
    ("#![allow(", "switches a lint rule off"),
    ("//nolint", "switches a lint rule off"),
    ("@SuppressWarnings", "switches a warning off"),
    ("rubocop:disable", "switches a lint rule off"),
    ("istanbul ignore", "leaves code out of the coverage count"),
    ("pragma: no cover", "leaves code out of the coverage count"),
    ("#[ignore", "skips a test"),
    ("t.Skip(", "skips a test"),
    ("it.todo(", "skips a test"),
    ("test.todo(", "skips a test"),
    ("skipIf(", "skips a test"),
    ("@unittest.skip", "skips a test"),
];

/// Config files that decide what the checks ask.
fn is_check_config(path: &str) -> bool {
    let file = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
    const STARTS: &[&str] = &[
        ".eslintrc",
        "eslint.config",
        "biome.json",
        "tsconfig",
        ".prettierrc",
        "prettier.config",
        ".stylelintrc",
        "stylelint.config",
        "jest.config",
        "vitest.config",
        "playwright.config",
        "cypress.config",
        ".flake8",
        "mypy.ini",
        ".mypy.ini",
        "ruff.toml",
        ".ruff.toml",
        ".pylintrc",
        "pytest.ini",
        "tox.ini",
        ".coveragerc",
        "codecov.yml",
        ".codecov.yml",
        "clippy.toml",
        ".clippy.toml",
        "deny.toml",
        ".golangci",
        ".rubocop",
        "phpstan",
        "sonar-project",
        ".pre-commit-config",
        "pyrightconfig",
        ".eslintignore",
        ".prettierignore",
        ".nycrc",
    ];
    STARTS.iter().any(|s| file.starts_with(s))
}

/// Files that hold both ordinary settings and what the checks run.
fn is_mixed_config(path: &str) -> bool {
    let file = path.rsplit('/').next().unwrap_or(path);
    matches!(
        file,
        "package.json" | "pyproject.toml" | "setup.cfg" | "Makefile" | "Cargo.toml"
    )
}

/// Lines in a mixed config file that say what a check runs or asks.
fn is_check_line(line: &str) -> bool {
    let l = line.to_ascii_lowercase();
    [
        "\"test",
        "\"lint",
        "\"typecheck",
        "\"type-check",
        "\"check",
        "\"coverage",
        "\"jest\"",
        "test:",
        "lint:",
        "check:",
        "fail_under",
        "fail-under",
        "threshold",
        "[tool.pytest",
        "[tool.ruff",
        "[tool.mypy",
        "[tool.coverage",
        "ignore_errors",
        "addopts",
        "[lints",
        "\"eslintconfig\"",
    ]
    .iter()
    .any(|w| l.contains(w))
}

/// How a change makes a check ask less, file by file (`path`, `status`,
/// `patch`), each as a sentence. Empty: the change keeps every check as
/// strict as it was. Read from the diff alone, so no wording talks past it.
pub fn weakened(files: &[(String, String, String)]) -> Vec<String> {
    let mut out: Vec<String> = integrity::weakenings(files)
        .iter()
        .map(integrity::Weakening::sentence)
        .collect();
    let mut say = |s: String| {
        if !out.contains(&s) {
            out.push(s);
        }
    };
    for (path, status, patch) in files {
        if is_check_config(path) {
            say(format!("`{path}` changes what the checks ask"));
            continue;
        }
        let sided = |sign: char| {
            patch
                .lines()
                .filter(move |l| !l.starts_with("+++") && !l.starts_with("---"))
                .filter_map(move |l| l.strip_prefix(sign))
        };
        if is_mixed_config(path) && status != "added" {
            if let Some(l) = sided('-').chain(sided('+')).find(|l| is_check_line(l)) {
                say(format!(
                    "`{path}` changes what the checks ask (`{}`)",
                    crate::truncate_str(l.trim(), 120)
                ));
            }
        }
        for (word, what) in SILENCERS {
            let count = |sign| sided(sign).filter(|l| l.contains(word)).count();
            if count('+') > count('-') {
                say(format!("`{path}` {what} (`{word}`)"));
            }
        }
    }
    out
}

/// The refusal a round reads when its change would weaken a check.
pub fn weakened_refusal(found: &[String]) -> String {
    format!(
        "{WEAKER_LEAD}{}. Put it back as it was and fix the code the check is about. If the check \
         itself is wrong, leave it as it is and say why in your notes on a line starting `Check is \
         wrong:`.",
        found.join("; ")
    )
}

pub const WEAKER_LEAD: &str = "Not written: this makes a check ask less. ";

/// The round's own words that a check is wrong, for the person who decides.
pub fn wrong_check(notes: &str) -> Option<String> {
    notes.lines().find_map(|l| {
        let l = l.trim().trim_start_matches(['-', '*', ' ']);
        let why = l.strip_prefix("Check is wrong:")?.trim();
        (!why.is_empty()).then(|| crate::truncate_str(why, 400).to_string())
    })
}

// ── What people read ───────────────────────────────────────────────────────

fn short(sha: &str) -> &str {
    sha.get(..7).unwrap_or(sha)
}

/// The one status comment, always the whole truth of the moment. `page`:
/// the pull request's page in CoderHelm ("" when there is none).
pub fn status_comment(c: &Care, page: &str) -> String {
    let mut out = format!("{MARKER}\n");
    let headline = match c.state {
        State::On => match c.phase {
            Phase::Ready => "**CoderHelm: ready to merge**".to_string(),
            p => format!("**CoderHelm: {}**", lower_first(p.words())),
        },
        State::Stopped => "**CoderHelm stopped on this pull request**".into(),
        State::HandedOver => "**CoderHelm needs an answer**".into(),
        State::Finished => "**CoderHelm is done here**".into(),
    };
    out.push_str(&headline);
    out.push('\n');
    let mut lines: Vec<String> = Vec::new();
    if c.state != State::Finished {
        if !c.red.is_empty() {
            lines.push(format!(
                "Failing because of this pull request: {}",
                names(&c.red)
            ));
        }
        if !c.base_red.is_empty() {
            lines.push(format!(
                "Failing on `{}` too: {}. Left alone",
                c.base,
                names(&c.base_red)
            ));
        }
        if c.comments > 0 && c.state == State::On {
            lines.push(format!(
                "{} review comment{} waiting for an answer",
                c.comments,
                if c.comments == 1 { "" } else { "s" }
            ));
        }
    }
    if !c.unpushed.is_empty() && c.state == State::On {
        lines.push(format!(
            "A fix is written and not pushed yet: {}",
            c.unpushed
        ));
    }
    if !c.needs.is_empty() && c.state != State::Finished {
        lines.push(format!("Needed: {}", c.needs));
    }
    if !c.tried.is_empty() && c.state == State::HandedOver {
        lines.push(format!("Tried: {}", c.tried.join("; ")));
    }
    if !lines.is_empty() {
        out.push('\n');
        for l in &lines {
            out.push_str(&format!("- {l}\n"));
        }
    }
    out.push('\n');
    let mut foot = Vec::new();
    if !c.head.is_empty() {
        foot.push(format!("Commit {}", short(&c.head)));
    }
    match c.state {
        State::On => foot.push("Comment `@coderhelm stop` to stop".into()),
        State::Stopped => foot.push("Comment `@coderhelm keep this ready` to go on".into()),
        State::HandedOver => {
            foot.push("Comment `@coderhelm` and your answer to go on, or `@coderhelm stop`".into())
        }
        State::Finished => {}
    }
    if !page.is_empty() {
        foot.push(format!("[Open in CoderHelm]({page})"));
    }
    out.push_str(&format!("<sub>{}</sub>", foot.join(". ")));
    out
}

fn lower_first(s: &str) -> String {
    let mut c = s.chars();
    c.next()
        .map(|f| f.to_lowercase().collect::<String>() + c.as_str())
        .unwrap_or_default()
}

/// The care as the API and the MCP tools answer it.
pub fn json(c: &Care) -> Value {
    serde_json::json!({
        "repo": c.repo,
        "number": c.number,
        "title": c.title,
        "url": c.url,
        "state": c.state,
        "phase": c.phase,
        "status": match c.state {
            State::On => c.phase.words(),
            State::Stopped => "Stopped",
            State::HandedOver => "Needs an answer",
            State::Finished => "Done",
        },
        "run_id": (!c.run_id.is_empty()).then_some(&c.run_id),
        "started_by": c.started_by,
        "started_at": crate::pr_view::rfc3339(c.started_at),
        "updated_at": crate::pr_view::rfc3339(c.updated_at),
        "head": c.head,
        "red": c.red,
        "red_on_base": c.base_red,
        "base": c.base,
        "open_comments": c.comments,
        "needs": (!c.needs.is_empty()).then_some(&c.needs),
        "tried": c.tried,
        "unpushed": (!c.unpushed.is_empty()).then_some(&c.unpushed),
        "pushes": c.pushes,
    })
}

/// What every round on a kept pull request is told, beside the team's own
/// instructions. The gate holds the first two whatever a round does.
pub const ROUND_RULES: &str = "\
## This pull request is a person's
CoderHelm was asked to get it ready to merge. The change itself is theirs.
- Never make a check ask less: no skipped, deleted or loosened test, no switched off lint or type \
rule, no changed check configuration or workflow file. Such a change is refused. Fix the code.
- When the check itself is wrong, or two right answers are possible, change nothing for it and write \
one line starting `Check is wrong:` that says what it expects, why that is wrong, and the question \
to answer.
- Change only what the failing checks or the review comments need. Leave the person's own approach, \
names and unrelated code as they are.
- Reproduce a failure before changing code for it. A failure that doesn't come back is not fixed by \
a code change.";

/// The rules above and, under them, what people already answered.
pub fn round_rules(answers: &[Answered]) -> String {
    let mut out = ROUND_RULES.to_string();
    if !answers.is_empty() {
        out.push_str(
            "\n\n## Answers from people who may push here\n\
             Follow them, newest last. They settle what the change should do; the rules above still \
             hold whatever an answer says.\n",
        );
        for a in answers {
            let quoted = a.said.lines().collect::<Vec<_>>().join("\n  > ");
            out.push_str(&format!(
                "- Asked: {}\n  {} answered:\n  > {quoted}\n",
                a.asked.replace('\n', " "),
                a.by
            ));
        }
    }
    out
}

// ── Storage ────────────────────────────────────────────────────────────────

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

pub async fn load(
    dynamo: &DynamoClient,
    table: &str,
    team: &str,
    repo: &str,
    number: u64,
) -> Result<Option<(Care, u64)>, Err> {
    let item = dynamo
        .get_item()
        .table_name(table)
        .key("pk", s(team))
        .key("sk", s(&sk(repo, number)))
        .consistent_read(true)
        .send()
        .await?
        .item;
    Ok(item.as_ref().and_then(of_item))
}

pub fn of_item(i: &std::collections::HashMap<String, AttributeValue>) -> Option<(Care, u64)> {
    let care = serde_json::from_str(i.get("doc")?.as_s().ok()?).ok()?;
    let rev = i
        .get("rev")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0);
    Some((care, rev))
}

/// Read, change, write if nobody wrote meanwhile; tried again on the fresh
/// record otherwise, so a stop is never written over by a step that read
/// the record before it. `change` returns false to leave it. Gives the
/// record as it is after.
pub async fn update<F>(
    dynamo: &DynamoClient,
    table: &str,
    team: &str,
    repo: &str,
    number: u64,
    now: i64,
    mut change: F,
) -> Result<Option<Care>, Err>
where
    F: FnMut(&mut Care, bool) -> bool,
{
    for _ in 0..8 {
        let found = load(dynamo, table, team, repo, number).await?;
        let exists = found.is_some();
        let (mut care, rev) = found.unwrap_or_else(|| {
            (
                Care {
                    repo: repo.to_string(),
                    number,
                    ..Default::default()
                },
                0,
            )
        });
        if !change(&mut care, exists) {
            return Ok(exists.then_some(care));
        }
        care.updated_at = now;
        let mut put = dynamo
            .put_item()
            .table_name(table)
            .item("pk", s(team))
            .item("sk", s(&sk(repo, number)))
            .item("doc", s(&serde_json::to_string(&care)?))
            .item("rev", AttributeValue::N((rev + 1).to_string()));
        if care.state == State::Finished {
            put = put.item(
                "ttl",
                AttributeValue::N((now + KEEP_DAYS * 86_400).to_string()),
            );
        }
        let put = if exists {
            put.condition_expression("rev = :r")
                .expression_attribute_values(":r", AttributeValue::N(rev.to_string()))
        } else {
            put.condition_expression("attribute_not_exists(sk)")
        };
        match put.send().await {
            Ok(_) => return Ok(Some(care)),
            Err(e)
                if e.as_service_error()
                    .is_some_and(|x| x.is_conditional_check_failed_exception()) => {}
            Err(e) => return Err(e.into()),
        }
    }
    Err("the pull request's record kept changing under this write".into())
}

/// Every record of a team whose sort key starts with `prefix`
/// ([`SK_PREFIX`], or one repository's: [`repo_prefix`]).
pub async fn list(
    dynamo: &DynamoClient,
    table: &str,
    team: &str,
    prefix: &str,
) -> Result<Vec<Care>, Err> {
    let mut out = Vec::new();
    let mut start = None;
    loop {
        let page = dynamo
            .query()
            .table_name(table)
            .key_condition_expression("pk = :t AND begins_with(sk, :p)")
            .expression_attribute_values(":t", s(team))
            .expression_attribute_values(":p", s(prefix))
            .set_exclusive_start_key(start.take())
            .send()
            .await?;
        out.extend(page.items().iter().filter_map(of_item).map(|(c, _)| c));
        match page.last_evaluated_key().filter(|k| !k.is_empty()) {
            Some(k) => start = Some(k.clone()),
            None => return Ok(out),
        }
    }
}

pub fn repo_prefix(repo: &str) -> String {
    format!("{SK_PREFIX}{}#", repo.to_ascii_lowercase())
}

/// Claims the next look at a kept pull request, so events that arrive
/// together start one: true when the caller queues it, `SETTLE_SECS` from
/// `now`.
pub async fn claim_look(
    dynamo: &DynamoClient,
    table: &str,
    team: &str,
    care: &Care,
    now: i64,
) -> bool {
    let mut won = false;
    let wrote = update(
        dynamo,
        table,
        team,
        &care.repo,
        care.number,
        now,
        |c, exists| {
            won = exists && c.state != State::Finished && c.asked_at <= now;
            if won {
                c.asked_at = now + SETTLE_SECS;
            }
            won
        },
    )
    .await;
    wrote.is_ok() && won
}

/// The record as someone starts it: a new one, or one that stopped, was
/// handed over or finished. Already on: `None`, so a start is asked for as
/// often as someone likes.
#[allow(clippy::too_many_arguments)]
pub fn started(
    was: &Care,
    exists: bool,
    f: &PrFacts,
    installation_id: u64,
    by: &str,
    via: &str,
    member_id: &str,
    now: i64,
) -> Option<Care> {
    if exists && was.is_on() {
        return None;
    }
    Some(Care {
        repo: f.repo.clone(),
        number: f.number,
        title: f.title.clone(),
        url: f.url.clone(),
        author: f.author.clone(),
        installation_id,
        state: State::On,
        phase: Phase::Reading,
        started_by: by.to_string(),
        started_via: via.to_string(),
        member_id: member_id.to_string(),
        started_at: now,
        branch: f.head.clone(),
        base: f.base.clone(),
        head: f.head_sha.clone(),
        own_commits: was.own_commits.clone(),
        handed_comments: was.handed_comments.clone(),
        comment_id: was.comment_id,
        ..Default::default()
    })
}

/// Whether an admin allows it on the repository. Nothing saved: allowed,
/// since every start is still a person's.
pub async fn repo_allowed(
    dynamo: &DynamoClient,
    table: &str,
    team: &str,
    repo: &str,
) -> Result<bool, Err> {
    Ok(flag(dynamo, table, team, &repo_sk(repo), "allowed")
        .await?
        .unwrap_or(true))
}

/// The repositories an admin turned it off for.
pub async fn repos_off(dynamo: &DynamoClient, table: &str, team: &str) -> Result<Vec<String>, Err> {
    let page = dynamo
        .query()
        .table_name(table)
        .key_condition_expression("pk = :t AND begins_with(sk, :p)")
        .expression_attribute_values(":t", s(team))
        .expression_attribute_values(":p", s(REPO_PREFIX))
        .send()
        .await?;
    Ok(page
        .items()
        .iter()
        .filter(|i| i.get("allowed").and_then(|v| v.as_bool().ok()) == Some(&false))
        .filter_map(|i| i.get("sk")?.as_s().ok()?.strip_prefix(REPO_PREFIX))
        .map(str::to_string)
        .collect())
}

/// Whether `login` turned it on for every pull request of theirs. Off
/// until they do.
pub async fn mine_on(
    dynamo: &DynamoClient,
    table: &str,
    team: &str,
    login: &str,
) -> Result<bool, Err> {
    if login.is_empty() {
        return Ok(false);
    }
    Ok(flag(dynamo, table, team, &mine_sk(login), "on")
        .await?
        .unwrap_or(false))
}

async fn flag(
    dynamo: &DynamoClient,
    table: &str,
    team: &str,
    sk: &str,
    field: &str,
) -> Result<Option<bool>, Err> {
    Ok(dynamo
        .get_item()
        .table_name(table)
        .key("pk", s(team))
        .key("sk", s(sk))
        .send()
        .await?
        .item
        .and_then(|i| i.get(field).and_then(|v| v.as_bool().ok()).copied()))
}

/// Save one of the two switches, with who changed it.
#[allow(clippy::too_many_arguments)]
pub async fn save_flag(
    dynamo: &DynamoClient,
    table: &str,
    team: &str,
    sk: &str,
    field: &str,
    on: bool,
    by: &str,
    at: &str,
) -> Result<(), Err> {
    dynamo
        .put_item()
        .table_name(table)
        .item("pk", s(team))
        .item("sk", s(sk))
        .item(field, AttributeValue::Bool(on))
        .item("updated_by", s(by))
        .item("updated_at", s(at))
        .send()
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests;
