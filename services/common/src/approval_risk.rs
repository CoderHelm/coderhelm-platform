//! Approval by risk: how risky a pull request is at its exact commit, and
//! whether the team's policy lets it be approved without a person.
//!
//! The worker (`passes::approval_risk`) reads GitHub into [`Evidence`]; the
//! rating ([`rate`]) and the decision ([`decide`]) are made here from that
//! alone, so both are plain functions anyone can check.
//!
//! What holds:
//! - **Nothing written in the pull request counts.** Its title, description,
//!   labels, comments and commit messages are not in [`Evidence`]: there is
//!   no field for them, so no words can lower a rating.
//! - **The policy is the base branch's** ([`POLICY_PATH`]), read at the base
//!   branch's own commit. A pull request that changes the policy is rated
//!   high.
//! - **What can't be read never helps.** A diff GitHub cut short, owners or
//!   history that couldn't be read, a policy that doesn't parse: each stands
//!   in the way of an approval and says so.
//! - **Code owners are never stood in for**, and neither are the
//!   repository's own rules: an approval is one review like any other, and
//!   GitHub decides what it is worth.
//! - **It starts by watching** ([`Mode::Watch`]): the rating and what the
//!   policy would have done show in CoderHelm, beside what people did. Real
//!   approvals are off until an admin turns them on for a repository.

use std::collections::{BTreeMap, HashMap};

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client as DynamoClient;
use serde::{Deserialize, Serialize};

use crate::push_gate::outgoing::{guarded_path, is_lockfile};

type Err = Box<dyn std::error::Error + Send + Sync>;

/// The team's policy, in the repository it is about.
pub const POLICY_PATH: &str = ".coderhelm/approvals.yml";

pub const SK_PREFIX: &str = "APPRISK#";
/// Events that arrive together become one look.
pub const SETTLE_SECS: i64 = 20;
pub const MODE_PREFIX: &str = "APPRISK_MODE#";
/// A rating is kept this long after it was last written.
const KEEP_DAYS: i64 = 180;

/// Changed lines and files over which a change is never low, and over which
/// it is high.
pub const MEDIUM_LINES: u64 = 400;
pub const HIGH_LINES: u64 = 1500;
pub const MEDIUM_FILES: usize = 20;
pub const HIGH_FILES: usize = 60;
/// How far back a revert of a change to the same files counts.
pub const REVERT_DAYS: i64 = 90;

pub fn sk(repo: &str, number: u64) -> String {
    format!("{}{number:06}", repo_prefix(repo))
}

pub fn repo_prefix(repo: &str) -> String {
    format!("{SK_PREFIX}{}#", repo.to_ascii_lowercase())
}

pub fn mode_sk(repo: &str) -> String {
    format!("{MODE_PREFIX}{}", repo.to_ascii_lowercase())
}

/// A risk level, lowest first.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Level {
    Low,
    Medium,
    /// Also what a rating nobody could make is.
    #[default]
    High,
}

impl Level {
    pub fn word(self) -> &'static str {
        match self {
            Level::Low => "Low",
            Level::Medium => "Medium",
            Level::High => "High",
        }
    }
}

// ── The setting ────────────────────────────────────────────────────────────

/// What CoderHelm does with a rating on a repository.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    /// Nothing is rated.
    Off,
    /// Rated and shown in CoderHelm beside what people did. Nothing is
    /// posted on GitHub.
    #[default]
    Watch,
    /// CoderHelm approves what the policy allows. An admin's choice only.
    Approve,
}

impl Mode {
    pub fn parse(v: &str) -> Option<Mode> {
        match v {
            "off" => Some(Mode::Off),
            "watch" => Some(Mode::Watch),
            "approve" => Some(Mode::Approve),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Off => "off",
            Mode::Watch => "watch",
            Mode::Approve => "approve",
        }
    }
}

// ── The policy ─────────────────────────────────────────────────────────────

/// Which low risk pull requests may be approved without a person. A name
/// this doesn't know is an error, never ignored: a misspelled `never` must
/// not quietly allow what it was written to keep out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Policy {
    /// Most changed lines (added and removed), lockfiles left out.
    pub max_lines: u64,
    /// Most changed files.
    pub max_files: usize,
    /// Only pull requests whose every file matches one of these. Empty: any.
    pub only: Vec<String>,
    /// Never one that touches a file matching one of these.
    pub never: Vec<String>,
}

impl Default for Policy {
    fn default() -> Self {
        Policy {
            max_lines: 200,
            max_files: 10,
            only: Vec::new(),
            never: Vec::new(),
        }
    }
}

/// Longest policy file read, in bytes.
const MAX_POLICY: usize = 20_000;

/// The policy a file holds. `Err` is said to the team in these words.
pub fn parse_policy(text: &str) -> Result<Policy, String> {
    if text.len() > MAX_POLICY {
        return Err(format!("`{POLICY_PATH}` is longer than {MAX_POLICY} bytes"));
    }
    if text
        .lines()
        .all(|l| l.trim().is_empty() || l.trim_start().starts_with('#'))
    {
        return Ok(Policy::default());
    }
    let p: Policy =
        serde_yaml::from_str(text).map_err(|e| format!("`{POLICY_PATH}` can't be read: {e}"))?;
    if let Some(bad) = p.only.iter().chain(&p.never).find(|g| {
        g.trim_matches('/').is_empty()
            || g.trim() != g.as_str()
            || g.starts_with('!')
            || g.contains(['?', '{', '}', '\\'])
    }) {
        return Err(format!(
            "`{POLICY_PATH}` has a path that isn't understood: `{bad}`. Use names, `*` and `**`"
        ));
    }
    Ok(p)
}

/// The hidden first line of an approval by risk: how CoderHelm tells it from
/// its own review.
pub const MARKER: &str = "<!-- coderhelm:approval-by-risk -->";

/// A review's body is an approval by risk.
pub fn is_risk_approval(body: &str) -> bool {
    body.contains(MARKER)
}

/// What the approval says on GitHub: one line. The reasons are in CoderHelm.
pub fn approval_body(r: &Rating) -> String {
    let size = r
        .reasons
        .iter()
        .find(|x| x.about == About::Size)
        .map(|x| format!(": {}", x.text))
        .unwrap_or_default();
    format!("{MARKER}\nApproved as low risk{size}. A new commit takes this back.")
}

/// Whether a policy path covers a file: the file itself, or a folder it is
/// in (`infra`, `infra/` and `infra/**` are the same; a name without a `/`
/// counts at any depth, as in `.gitignore`).
pub fn covers(pattern: &str, path: &str) -> bool {
    let p = pattern.trim_matches('/');
    let deep = if p.contains('/') {
        format!("{p}/**")
    } else {
        format!("**/{p}/**")
    };
    crate::pr_settings::glob_match(p, path) || crate::pr_settings::glob_match(&deep, path)
}

/// The policy in force on a base branch, and where it came from.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PolicyRead {
    pub policy: Policy,
    /// The file is there. Without one, [`Policy::default`] applies.
    pub from_file: bool,
    /// The base branch's commit it was read at.
    pub sha: String,
    /// Why it couldn't be used: nothing is approved then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl PolicyRead {
    /// From what GitHub answered for the file: its text, `None` when it
    /// isn't there, or an error.
    pub fn of(text: Result<Option<String>, String>, sha: &str) -> PolicyRead {
        let mut out = PolicyRead {
            sha: sha.to_string(),
            ..Default::default()
        };
        match text {
            Ok(None) => {}
            Ok(Some(t)) => {
                out.from_file = true;
                match parse_policy(&t) {
                    Ok(p) => out.policy = p,
                    Err(e) => out.error = Some(e),
                }
            }
            Err(e) => out.error = Some(format!("GitHub didn't give `{POLICY_PATH}`: {e}")),
        }
        out
    }
}

// ── What the rating is made from ───────────────────────────────────────────

/// One changed file, as GitHub lists it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Changed {
    pub path: String,
    /// Its path before a rename; empty otherwise.
    pub from: String,
    pub status: String,
    pub additions: u64,
    pub deletions: u64,
    /// GitHub gave the lines themselves (a binary or very large file comes
    /// without).
    pub has_patch: bool,
}

/// Where the head's checks stand.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Checks {
    Green,
    Running,
    Red,
    /// None ran, or they couldn't be read.
    #[default]
    None,
}

/// What CoderHelm read about a pull request at one commit. Everything here
/// is GitHub's or the repository's own: there is no field for the title, the
/// description, labels, comments or commit messages, on purpose.
#[derive(Debug, Clone, Default)]
pub struct Evidence {
    pub head: String,
    pub base_ref: String,
    pub base_sha: String,
    pub files: Vec<Changed>,
    /// GitHub listed every file and every commit.
    pub complete: bool,
    /// The lowest level the diff itself allows, and why (`worker`'s
    /// `pr_risk::floor` and `review_risk::classify_sensitive`).
    pub floor: Level,
    pub floor_reasons: Vec<String>,
    /// Owned files, with their owners from the base branch's CODEOWNERS.
    pub owned: BTreeMap<String, String>,
    pub owners_read: bool,
    /// Changes to the same files that were reverted lately: pull request
    /// numbers.
    pub reverted: Vec<u64>,
    pub history_read: bool,
    pub draft: bool,
    pub fork: bool,
    /// The base is the default branch, or a protected one.
    pub base_guarded: bool,
    /// CoderHelm opened it or pushed to it: nobody approves their own.
    pub own: bool,
    pub checks: Checks,
    /// Whose latest review asks for changes (people, and CoderHelm's own
    /// review).
    pub changes_asked: Vec<String>,
}

// ── The rating ─────────────────────────────────────────────────────────────

/// What a reason is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum About {
    Touches,
    Size,
    Tests,
    History,
    Owners,
    /// Something CoderHelm couldn't read.
    Unread,
}

/// One reason, and the lowest level it allows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reason {
    pub about: About,
    pub level: Level,
    pub text: String,
}

fn reason(about: About, level: Level, text: impl Into<String>) -> Reason {
    Reason {
        about,
        level,
        text: text.into(),
    }
}

fn is_test(path: &str) -> bool {
    let l = path.to_ascii_lowercase();
    let base = l.rsplit('/').next().unwrap_or(&l);
    l.split('/')
        .any(|d| matches!(d, "test" | "tests" | "__tests__" | "e2e" | "spec" | "specs"))
        || base.contains(".test.")
        || base.contains(".spec.")
        || base.contains("_test.")
        || base.starts_with("test_")
}

/// Prose: nothing runs it. A path names what a file is only here, so what
/// isn't clearly prose counts as code.
fn is_prose(path: &str) -> bool {
    let l = path.to_ascii_lowercase();
    [".md", ".rst", ".adoc"].iter().any(|e| l.ends_with(e))
}

/// Files that tell a coding agent what to do: words that act.
fn instructs_agents(path: &str) -> bool {
    let l = path.to_ascii_lowercase();
    let base = l.rsplit('/').next().unwrap_or(&l);
    matches!(
        base,
        "claude.md" | "agents.md" | "gemini.md" | ".cursorrules" | "copilot-instructions.md"
    ) || l
        .split('/')
        .any(|d| matches!(d, ".claude" | ".coderhelm" | ".cursor"))
}

/// Files that decide which packages are installed.
fn installs(path: &str) -> bool {
    let l = path.to_ascii_lowercase();
    let base = l.rsplit('/').next().unwrap_or(&l);
    is_lockfile(path)
        || matches!(
            base,
            "package.json"
                | "cargo.toml"
                | "go.mod"
                | "gemfile"
                | "pyproject.toml"
                | "pipfile"
                | "setup.py"
                | "composer.json"
                | "pom.xml"
                | "build.gradle"
                | "build.gradle.kts"
                | ".npmrc"
        )
        || (base.starts_with("requirements") && base.ends_with(".txt"))
}

fn list(items: &[String], most: usize) -> String {
    let mut s = items
        .iter()
        .take(most)
        .map(|p| format!("`{}`", p.replace('`', "")))
        .collect::<Vec<_>>()
        .join(", ");
    if items.len() > most {
        s.push_str(&format!(" and {} more", items.len() - most));
    }
    s
}

/// Changed lines, lockfiles left out.
pub fn changed_lines(files: &[Changed]) -> u64 {
    files
        .iter()
        .filter(|f| !is_lockfile(&f.path))
        .map(|f| f.additions + f.deletions)
        .sum()
}

/// Every reason behind the rating. The level is the highest of them; a
/// change with none that raises it is low.
pub fn reasons(e: &Evidence) -> Vec<Reason> {
    let mut out = Vec::new();
    // What it touches.
    let guarded: Vec<String> = e
        .files
        .iter()
        .flat_map(|f| [&f.path, &f.from])
        .filter(|p| guarded_path(p).is_some() || p.eq_ignore_ascii_case(POLICY_PATH))
        .cloned()
        .collect();
    if !guarded.is_empty() {
        out.push(reason(
            About::Touches,
            Level::High,
            format!(
                "Changes who reviews or what runs on CI: {}",
                list(&guarded, 3)
            ),
        ));
    }
    if e.floor > Level::Low {
        for why in &e.floor_reasons {
            out.push(reason(About::Touches, e.floor, why.clone()));
        }
        if e.floor_reasons.is_empty() {
            out.push(reason(About::Touches, e.floor, "What the diff touches"));
        }
    }
    for (is, words) in [
        (
            installs as fn(&str) -> bool,
            "Changes which packages are installed",
        ),
        (instructs_agents, "Changes what coding agents are told"),
    ] {
        let found: Vec<String> = e
            .files
            .iter()
            .filter(|f| is(&f.path) || is(&f.from))
            .map(|f| f.path.clone())
            .collect();
        if !found.is_empty() {
            out.push(reason(
                About::Touches,
                Level::Medium,
                format!("{words}: {}", list(&found, 3)),
            ));
        }
    }
    let gone: Vec<String> = e
        .files
        .iter()
        .filter(|f| f.status == "removed")
        .map(|f| f.path.clone())
        .collect();
    if !gone.is_empty() {
        out.push(reason(
            About::Touches,
            Level::Medium,
            format!("Deletes {}", list(&gone, 3)),
        ));
    }
    // Its size.
    let (lines, files) = (changed_lines(&e.files), e.files.len());
    let size = if lines > HIGH_LINES || files > HIGH_FILES {
        Level::High
    } else if lines > MEDIUM_LINES || files > MEDIUM_FILES {
        Level::Medium
    } else {
        Level::Low
    };
    out.push(reason(
        About::Size,
        size,
        format!(
            "{lines} changed line{} in {files} file{}",
            if lines == 1 { "" } else { "s" },
            if files == 1 { "" } else { "s" }
        ),
    ));
    // Its tests.
    let code: Vec<&Changed> = e
        .files
        .iter()
        .filter(|f| !is_test(&f.path) && !is_prose(&f.path) && !is_lockfile(&f.path))
        .collect();
    let tests = e
        .files
        .iter()
        .any(|f| is_test(&f.path) && f.status != "removed" && f.additions > 0);
    let (added, taken) = e
        .files
        .iter()
        .filter(|f| is_test(&f.path))
        .fold((0, 0), |(a, d), f| (a + f.additions, d + f.deletions));
    out.push(if taken > added {
        reason(
            About::Tests,
            Level::Medium,
            "Takes more out of the tests than it adds",
        )
    } else if code.is_empty() {
        reason(About::Tests, Level::Low, "No code changes that need a test")
    } else if tests {
        reason(About::Tests, Level::Low, "Changes tests with the code")
    } else {
        reason(
            About::Tests,
            Level::Medium,
            "Changes code and adds nothing to a test",
        )
    });
    // What happened here before.
    if !e.history_read {
        out.push(reason(
            About::Unread,
            Level::Medium,
            "Past reverts of these files couldn't be read",
        ));
    } else if e.reverted.is_empty() {
        out.push(reason(
            About::History,
            Level::Low,
            format!("No revert of a change to these files is known in the last {REVERT_DAYS} days"),
        ));
    } else {
        let prs = e
            .reverted
            .iter()
            .take(3)
            .map(|n| format!("#{n}"))
            .collect::<Vec<_>>()
            .join(", ");
        out.push(reason(
            About::History,
            if e.reverted.len() > 1 {
                Level::High
            } else {
                Level::Medium
            },
            format!("A change to these files was reverted in the last {REVERT_DAYS} days: {prs}"),
        ));
    }
    // Who owns it: said here, decided in [`decide`].
    if !e.owners_read {
        out.push(reason(
            About::Unread,
            Level::Medium,
            "The repository's code owners couldn't be read",
        ));
    } else if e.owned.is_empty() {
        out.push(reason(
            About::Owners,
            Level::Low,
            "No code owner is set for these files",
        ));
    } else {
        let mut who: Vec<&str> = e
            .owned
            .values()
            .flat_map(|o| o.split_whitespace())
            .collect();
        who.sort_unstable();
        who.dedup();
        out.push(reason(
            About::Owners,
            Level::Low,
            format!("Owned by {}", who.join(", ").replace('@', "")),
        ));
    }
    // What GitHub didn't show.
    let hidden: Vec<String> = e
        .files
        .iter()
        .filter(|f| {
            !f.has_patch
                && !is_lockfile(&f.path)
                && !(f.additions == 0 && f.deletions == 0 && f.status == "renamed")
        })
        .map(|f| f.path.clone())
        .collect();
    if !e.complete || e.files.is_empty() {
        out.push(reason(
            About::Unread,
            Level::High,
            "GitHub didn't list everything it changes",
        ));
    } else if !hidden.is_empty() {
        out.push(reason(
            About::Unread,
            Level::Medium,
            format!("GitHub didn't show the lines of {}", list(&hidden, 3)),
        ));
    }
    out.sort_by_key(|r| std::cmp::Reverse(r.level));
    out
}

/// The level the reasons give.
pub fn rate(reasons: &[Reason]) -> Level {
    reasons.iter().map(|r| r.level).max().unwrap_or(Level::High)
}

// ── The decision ───────────────────────────────────────────────────────────

const CHECKS_RUNNING: &str = "Its checks are still running.";

/// What stands between this pull request and an approval without a person,
/// in the team's words. Empty: the policy allows it.
pub fn decide(level: Level, e: &Evidence, p: &PolicyRead) -> Vec<String> {
    let mut no = Vec::new();
    if let Some(why) = &p.error {
        no.push(format!("The policy can't be used: {why}."));
    }
    if level != Level::Low {
        no.push(format!(
            "Its risk is {}. Only low risk changes are approved without a person.",
            level.word().to_ascii_lowercase()
        ));
    }
    if p.error.is_none() {
        let (lines, files) = (changed_lines(&e.files), e.files.len());
        if lines > p.policy.max_lines {
            no.push(format!(
                "It changes {lines} lines. The policy allows {}.",
                p.policy.max_lines
            ));
        }
        if files > p.policy.max_files {
            no.push(format!(
                "It changes {files} files. The policy allows {}.",
                p.policy.max_files
            ));
        }
        let hits = |globs: &[String], path: &str| globs.iter().any(|g| covers(g, path));
        let paths: Vec<String> = e
            .files
            .iter()
            .flat_map(|f| [f.path.clone(), f.from.clone()])
            .filter(|x| !x.is_empty())
            .collect();
        let kept_out: Vec<String> = paths
            .iter()
            .filter(|x| hits(&p.policy.never, x))
            .cloned()
            .collect();
        if !kept_out.is_empty() {
            no.push(format!(
                "The policy keeps {} for a person.",
                list(&kept_out, 3)
            ));
        }
        let outside: Vec<String> = paths
            .iter()
            .filter(|x| !p.policy.only.is_empty() && !hits(&p.policy.only, x))
            .cloned()
            .collect();
        if !outside.is_empty() {
            no.push(format!(
                "{} {} outside the paths the policy covers.",
                list(&outside, 3),
                if outside.len() == 1 { "is" } else { "are" }
            ));
        }
    }
    if !e.owned.is_empty() {
        let files: Vec<String> = e.owned.keys().cloned().collect();
        no.push(format!("{} has code owners. They decide.", list(&files, 3)));
    }
    if !e.owners_read {
        no.push("The repository's code owners couldn't be read.".into());
    }
    if e.fork {
        no.push("It comes from a fork.".into());
    }
    if e.own {
        no.push("CoderHelm wrote some of it, and doesn't approve its own work.".into());
    }
    if !e.base_guarded {
        no.push(format!(
            "`{}` is neither the default branch nor a protected one, so its policy could be anyone's.",
            e.base_ref.replace('`', "")
        ));
    }
    if e.draft {
        no.push("It is a draft.".into());
    }
    if !e.changes_asked.is_empty() {
        no.push(format!("{} asked for changes.", e.changes_asked.join(", ")));
    }
    match e.checks {
        Checks::Green => {}
        Checks::Running => no.push(CHECKS_RUNNING.into()),
        Checks::Red => no.push("Its checks are red.".into()),
        Checks::None => no.push("No check has passed on this commit.".into()),
    }
    no
}

// ── The record ─────────────────────────────────────────────────────────────

/// An approval CoderHelm posted, on one commit.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Approval {
    /// The review on GitHub. 0 while it is being posted: written down
    /// first, so one whose answer was lost is still found and taken back.
    pub review_id: u64,
    pub head: String,
    pub base_ref: String,
    pub at: i64,
    /// Taken back since (a new commit, a new base, the mode turned off), and
    /// why. An approval not taken back yet has 0.
    pub taken_back_at: i64,
    pub taken_back_why: String,
}

impl Approval {
    pub fn stands(&self) -> bool {
        self.at != 0 && self.taken_back_at == 0
    }
}

/// Why an approval ended that a person dismissed on GitHub: the same commit
/// is never approved again.
pub const DISMISSED: &str = "Someone dismissed it on GitHub.";

/// A pull request's rating at one commit.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Rating {
    pub repo: String,
    pub number: u64,
    /// The commit it is about, and the base it was read against.
    pub head: String,
    pub base_ref: String,
    pub level: Level,
    pub reasons: Vec<Reason>,
    /// What stands in the way of an approval; empty when the policy allows
    /// it.
    pub blocked_by: Vec<String>,
    pub policy: PolicyRead,
    /// The mode at that time.
    pub mode: Mode,
    pub rated_at: i64,
    /// When the policy first allowed this commit (0: it hasn't).
    pub allowed_at: i64,
    pub approval: Option<Approval>,
    /// Asked for until this time, so events that arrive together make one
    /// look.
    pub asked_at: i64,
}

impl Rating {
    pub fn allowed(&self) -> bool {
        !self.head.is_empty() && self.blocked_by.is_empty()
    }

    /// Someone dismissed CoderHelm's approval of this very commit.
    pub fn dismissed(&self) -> bool {
        self.approval
            .as_ref()
            .is_some_and(|a| a.head == self.head && a.taken_back_why == DISMISSED)
    }

    /// The rating as the page, the API and MCP show it.
    pub fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "repo": self.repo,
            "number": self.number,
            "head_sha": self.head,
            "base": self.base_ref,
            "risk": self.level,
            "reasons": self.reasons,
            "would_approve": self.allowed(),
            "blocked_by": self.blocked_by,
            "policy": {
                "from_file": self.policy.from_file,
                "base_sha": self.policy.sha,
                "error": self.policy.error,
            },
            "mode": self.mode,
            "rated_at": crate::voyage_pm::iso(self.rated_at),
            "approved_by_coderhelm": self.approval.as_ref().is_some_and(|a| a.stands() && a.review_id != 0),
        })
    }
}

/// Why an approval that stands is taken back now; `None` when it still
/// holds. Checks running again don't take it back: GitHub waits for them.
pub fn take_back(a: &Approval, r: &Rating, mode: Mode) -> Option<String> {
    if !a.stands() {
        return None;
    }
    if mode != Mode::Approve {
        return Some("Approvals by risk were turned off for this repository.".into());
    }
    if a.head != r.head {
        return Some("The pull request has a new commit.".into());
    }
    if a.base_ref != r.base_ref {
        return Some("The pull request goes into another branch now.".into());
    }
    r.blocked_by
        .iter()
        .find(|b| *b != CHECKS_RUNNING)
        .map(|b| b.to_string())
}

/// How what CoderHelm would have done sits beside what people did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Beside {
    /// Nobody has decided yet.
    Open,
    /// It would have approved, and a person approved or merged it.
    Same,
    /// It would have approved; a person asked for changes, or the change was
    /// closed or reverted.
    PeopleDisagreed,
    /// It left it to a person.
    LeftToPeople,
}

/// What people did with a pull request.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct People {
    pub approved_by: Vec<String>,
    /// Asked for changes at any time.
    pub changes_by: Vec<String>,
    pub merged: bool,
    pub closed: bool,
    pub reverted_by: Option<u64>,
}

impl People {
    /// From a pull request's review log: people only, the author and bots
    /// left out.
    pub fn of_log(log: &[crate::pr_record::ReviewEvent]) -> People {
        let mut p = People::default();
        for r in log.iter().filter(|r| r.human) {
            let into = match r.state.as_str() {
                "APPROVED" => &mut p.approved_by,
                "CHANGES_REQUESTED" => &mut p.changes_by,
                _ => continue,
            };
            if !into.contains(&r.who) {
                into.push(r.who.clone());
            }
        }
        p
    }
}

pub fn beside(r: &Rating, p: &People) -> Beside {
    if !r.allowed() {
        Beside::LeftToPeople
    } else if !p.changes_by.is_empty() || p.reverted_by.is_some() || (p.closed && !p.merged) {
        Beside::PeopleDisagreed
    } else if p.merged || !p.approved_by.is_empty() {
        Beside::Same
    } else {
        Beside::Open
    }
}

// ── Storage ────────────────────────────────────────────────────────────────

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn of_item(i: &HashMap<String, AttributeValue>) -> Option<(Rating, u64)> {
    let r = serde_json::from_str(i.get("doc")?.as_s().ok()?).ok()?;
    let rev = i.get("rev")?.as_n().ok()?.parse().ok()?;
    Some((r, rev))
}

pub async fn load(
    dynamo: &DynamoClient,
    table: &str,
    team: &str,
    repo: &str,
    number: u64,
) -> Result<Option<(Rating, u64)>, Err> {
    let item = dynamo
        .get_item()
        .table_name(table)
        .key("pk", s(team))
        .key("sk", s(&sk(repo, number)))
        .consistent_read(true)
        .send()
        .await?
        .item;
    match item {
        None => Ok(None),
        // One that can't be read is never treated as absent: it may hold an
        // approval to take back.
        Some(i) => of_item(&i)
            .map(Some)
            .ok_or_else(|| "a rating that can't be read".into()),
    }
}

/// Read, change, write if nobody wrote meanwhile. `change` returns false to
/// leave it. Gives the record as it is after.
pub async fn update<F>(
    dynamo: &DynamoClient,
    table: &str,
    team: &str,
    repo: &str,
    number: u64,
    now: i64,
    mut change: F,
) -> Result<Option<Rating>, Err>
where
    F: FnMut(&mut Rating) -> bool,
{
    for _ in 0..8 {
        let found = load(dynamo, table, team, repo, number).await?;
        let exists = found.is_some();
        let (mut r, rev) = found.unwrap_or_else(|| {
            (
                Rating {
                    repo: repo.to_string(),
                    number,
                    ..Default::default()
                },
                0,
            )
        });
        if !change(&mut r) {
            return Ok(exists.then_some(r));
        }
        let put = dynamo
            .put_item()
            .table_name(table)
            .item("pk", s(team))
            .item("sk", s(&sk(repo, number)))
            .item("doc", s(&serde_json::to_string(&r)?))
            .item("rev", AttributeValue::N((rev + 1).to_string()))
            .item(
                "ttl",
                AttributeValue::N((now + KEEP_DAYS * 86_400).to_string()),
            );
        let put = if exists {
            put.condition_expression("rev = :r")
                .expression_attribute_values(":r", AttributeValue::N(rev.to_string()))
        } else {
            put.condition_expression("attribute_not_exists(sk)")
        };
        match put.send().await {
            Ok(_) => return Ok(Some(r)),
            Err(e)
                if e.as_service_error()
                    .is_some_and(|x| x.is_conditional_check_failed_exception()) => {}
            Err(e) => return Err(e.into()),
        }
    }
    Err("the rating kept changing under this write".into())
}

/// Claims the next look, so events that arrive together start one: true when
/// the caller queues it. A pull request whose approval stands is always
/// looked at.
pub async fn claim_look(
    dynamo: &DynamoClient,
    table: &str,
    team: &str,
    repo: &str,
    number: u64,
    now: i64,
) -> Result<bool, Err> {
    let mut won = false;
    update(dynamo, table, team, repo, number, now, |r| {
        won = r.asked_at <= now || r.approval.as_ref().is_some_and(Approval::stands);
        if won {
            r.asked_at = now + SETTLE_SECS;
        }
        won
    })
    .await?;
    Ok(won)
}

async fn query(
    dynamo: &DynamoClient,
    table: &str,
    team: &str,
    prefix: &str,
) -> Result<Vec<HashMap<String, AttributeValue>>, Err> {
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
        out.extend(page.items().iter().cloned());
        match page.last_evaluated_key().filter(|k| !k.is_empty()) {
            Some(k) => start = Some(k.clone()),
            None => return Ok(out),
        }
    }
}

/// The ratings under `prefix` ([`SK_PREFIX`], or one repository's:
/// [`repo_prefix`]).
pub async fn list_ratings(
    dynamo: &DynamoClient,
    table: &str,
    team: &str,
    prefix: &str,
) -> Result<Vec<Rating>, Err> {
    Ok(query(dynamo, table, team, prefix)
        .await?
        .iter()
        .filter_map(of_item)
        .map(|(r, _)| r)
        .filter(|r| !r.head.is_empty())
        .collect())
}

/// A repository's mode. Nothing saved: [`Mode::Watch`]. A value that can't
/// be read is [`Mode::Off`], never an approval.
pub async fn mode(dynamo: &DynamoClient, table: &str, team: &str, repo: &str) -> Result<Mode, Err> {
    let item = dynamo
        .get_item()
        .table_name(table)
        .key("pk", s(team))
        .key("sk", s(&mode_sk(repo)))
        .consistent_read(true)
        .send()
        .await?
        .item;
    Ok(item.as_ref().map(mode_of).unwrap_or_default())
}

fn mode_of(i: &HashMap<String, AttributeValue>) -> Mode {
    i.get("mode")
        .and_then(|v| v.as_s().ok())
        .and_then(|v| Mode::parse(v))
        .unwrap_or(Mode::Off)
}

/// Every repository whose mode someone set, by its lower case name.
pub async fn modes(
    dynamo: &DynamoClient,
    table: &str,
    team: &str,
) -> Result<BTreeMap<String, Mode>, Err> {
    Ok(query(dynamo, table, team, MODE_PREFIX)
        .await?
        .iter()
        .filter_map(|i| {
            let repo = i.get("sk")?.as_s().ok()?.strip_prefix(MODE_PREFIX)?;
            Some((repo.to_string(), mode_of(i)))
        })
        .collect())
}

pub async fn save_mode(
    dynamo: &DynamoClient,
    table: &str,
    team: &str,
    repo: &str,
    mode: Mode,
    by: &str,
    at: &str,
) -> Result<(), Err> {
    dynamo
        .put_item()
        .table_name(table)
        .item("pk", s(team))
        .item("sk", s(&mode_sk(repo)))
        .item("mode", s(mode.as_str()))
        .item("updated_by", s(by))
        .item("updated_at", s(at))
        .send()
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests;
