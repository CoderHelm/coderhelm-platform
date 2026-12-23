//! One durable record per open pull request in the team's repositories,
//! people's as much as CoderHelm's, written from the GitHub events
//! CoderHelm already receives and kept honest by a bounded sync.
//!
//! The gateway once dropped every event of a pull request CoderHelm hadn't
//! opened ("Only track our PRs"), so nothing could say which pull requests
//! were open in a team's repositories, who worked on them, or what each one
//! needed next. The reviewer's and the merge gate's records cover only the
//! pull requests they handle, and they expire after 30 days.
//!
//! - One settings-table item per pull request (`pk` = team id, `sk` =
//!   [`record_sk`]), its body a JSON document ([`PrRecord`]) written with a
//!   version check, so two events at once never lose each other's facts.
//! - Every webhook of a pull request updates it: `pull_request`,
//!   `pull_request_review`, review and issue comments, `check_run`,
//!   `check_suite`, `status` and `push` (the last two find their pull
//!   request through a pointer item by head commit or branch).
//! - The sync (one GraphQL search per organization, under the shared GitHub
//!   budget) fills what events don't carry: the review decision, the
//!   branch's rules, conflicts, open conversations; it also adds pull
//!   requests opened before the install, and removes the ones no longer
//!   open.
//! - No expiry while the pull request is open: a closed or merged one is
//!   kept for [`CLOSED_KEEP_SECS`], so "recently merged" can be shown.
//!
//! The pure parts ([`PrRecord::apply_event`], [`PrRecord::apply_node`],
//! [`PrRecord::facts`], [`PrRecord::note_needs`]) are what the tests and the
//! incident cases drive.

use std::collections::BTreeMap;

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client as DynamoClient;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::pr_needs::{self, Facts, Needs};

/// Sort-key prefix of every record.
pub const SK_PREFIX: &str = "PRREC#";
/// The pointer items that find a pull request from an event that doesn't
/// name it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pointer {
    /// Head commit to its pull request (`status` events).
    Head,
    /// Head branch to its pull request (`push` events to the branch).
    Ref,
    /// Base branch to each pull request based on it (`push` events to the
    /// base: drift). One item per pull request.
    Base,
}

impl Pointer {
    pub fn prefix(self) -> &'static str {
        match self {
            Pointer::Head => "PRRECHEAD#",
            Pointer::Ref => "PRRECREF#",
            Pointer::Base => "PRRECBASE#",
        }
    }
}
/// How long a closed or merged pull request's record is kept.
pub const CLOSED_KEEP_SECS: i64 = 3 * 86_400;
/// How long a pointer item is kept after its last write.
pub const POINTER_KEEP_SECS: i64 = 30 * 86_400;
/// Most timeline events kept on a record (the newest).
pub const MAX_EVENTS: usize = 120;
/// Most wait-ledger spans kept on a record (the newest).
pub const MAX_SPANS: usize = 80;
/// Most check names kept for one head.
pub const MAX_CHECKS: usize = 100;

/// Settings-table sort key of a pull request's record.
pub fn record_sk(repo: &str, number: u64) -> String {
    format!("{SK_PREFIX}{repo}#{number:06}")
}

/// `owner/repo` and the number from a record's sort key.
pub fn parse_sk(sk: &str) -> Option<(String, u64)> {
    let (repo, n) = sk.strip_prefix(SK_PREFIX)?.rsplit_once('#')?;
    Some((repo.to_string(), n.parse().ok()?))
}

/// A pointer's sort key: `key` is the commit or the branch.
pub fn pointer_sk(kind: Pointer, repo: &str, key: &str) -> String {
    format!("{}{repo}#{key}", kind.prefix())
}

/// A GitHub login is CoderHelm's own (its app, under any install's name).
pub fn is_coderhelm(login: &str) -> bool {
    login.to_ascii_lowercase().contains("coderhelm")
}

/// One person's latest review.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Review {
    /// `APPROVED`, `CHANGES_REQUESTED`, `COMMENTED`, `DISMISSED`.
    pub state: String,
    pub sha: String,
    pub at: i64,
}

/// One check on the head.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Check {
    /// `queued`, `in_progress`, `completed`.
    pub status: String,
    /// GitHub's conclusion once completed (`success`, `failure`, ...).
    #[serde(default)]
    pub conclusion: String,
    pub at: i64,
}

impl Check {
    fn failed(&self) -> bool {
        self.status == "completed"
            && matches!(
                self.conclusion.as_str(),
                "failure" | "timed_out" | "startup_failure" | "action_required" | "error"
            )
    }
    fn running(&self) -> bool {
        self.status != "completed"
    }
}

/// A link to another pull request.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Link {
    /// `stack_base` (this one is based on it), `plan` (the same run's plan,
    /// in merge order), `depends` (merges after it), `contract` (named
    /// under the description's Compatibility heading).
    pub kind: String,
    pub repo: String,
    pub number: u64,
}

/// CoderHelm's work on the pull request.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoderHelmLink {
    /// The run that opened it or worked on it last.
    #[serde(default)]
    pub run_id: String,
    /// The reviewer's latest session on it.
    #[serde(default)]
    pub session_id: String,
    /// Every run on it, oldest first (its findings and cost are the runs'
    /// and the review sessions').
    #[serde(default)]
    pub run_ids: Vec<String>,
    /// Every review session on it, oldest first.
    #[serde(default)]
    pub session_ids: Vec<String>,
}

/// One review submitted, as it happened (people's and CoderHelm's).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ReviewEvent {
    pub who: String,
    /// `APPROVED`, `CHANGES_REQUESTED`, `COMMENTED`, `DISMISSED`.
    pub state: String,
    pub sha: String,
    pub at: i64,
    /// A person who isn't the author: CoderHelm, other bots and the author
    /// never count as human review.
    pub human: bool,
    /// The review carried words of its own.
    pub has_body: bool,
}

/// One review request: who, when asked, when taken back (0 never).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RequestEvent {
    /// A login, or `org/slug` for a team.
    pub who: String,
    pub at: i64,
    pub removed_at: i64,
}

/// The head's checks turning `red`, `pending` or `green`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CheckTransition {
    pub rollup: String,
    pub at: i64,
}

/// One completed attempt of a check on a commit.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CheckAttempt {
    pub name: String,
    pub sha: String,
    pub conclusion: String,
    pub at: i64,
}

/// Most of a pull request's files kept as the ones the base moved.
pub const MAX_DRIFT_FILES: usize = 20;

/// Checks that failed and then passed on the same commit.
pub fn flaky_checks(attempts: &[CheckAttempt]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for (i, a) in attempts.iter().enumerate() {
        let failed = matches!(a.conclusion.as_str(), "failure" | "timed_out" | "error");
        if failed
            && attempts[i + 1..]
                .iter()
                .any(|b| b.name == a.name && b.sha == a.sha && b.conclusion == "success")
            && !out.contains(&a.name)
        {
            out.push(a.name.clone());
        }
    }
    out
}

/// The pull request's kind from its author, labels and title.
pub fn category_of(author: &str, labels: &[String], title: &str) -> (&'static str, &'static str) {
    let t = title.to_ascii_lowercase();
    let has = |w: &str| labels.iter().any(|l| l.to_ascii_lowercase().contains(w)) || t.contains(w);
    let severity = ["critical", "high", "moderate", "low"]
        .into_iter()
        .find(|w| {
            labels.iter().any(|l| l.to_ascii_lowercase().contains(w))
                || t.contains(&format!("[{w}]"))
                || t.contains(&format!("{w} severity"))
        })
        .unwrap_or("");
    let a = author.to_ascii_lowercase();
    let category =
        if has("security") || has("vulnerab") || t.contains("cve-") || t.contains("ghsa-") {
            "security"
        } else if a.starts_with("dependabot") || a.starts_with("renovate") || has("dependenc") {
            "dependency"
        } else {
            "feature"
        };
    (category, severity)
}

/// Most review, request and check transitions kept on a record.
pub const MAX_LOG: usize = 150;

/// A login is a bot's (GitHub apps end in `[bot]`).
pub fn is_bot(login: &str) -> bool {
    login.ends_with("[bot]") || is_coderhelm(login)
}

fn bounded<T>(v: &mut Vec<T>) {
    if v.len() > MAX_LOG {
        let cut = v.len() - MAX_LOG;
        v.drain(..cut);
    }
}

/// One timeline event.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub at: i64,
    /// A GitHub login, `coderhelm`, or `ci`.
    pub actor: String,
    /// opened, pushed, review, comment, check, queue, run, label, ready,
    /// draft, merged, closed, reviewers, state.
    pub kind: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
}

/// One span of the wait ledger: who held the turn from `from` until the
/// next span began.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Span {
    /// `person:<login>`, `team:<slug>`, `coderhelm`, `ci`, `queue`,
    /// `nobody` (the first actor of the step).
    pub who: String,
    pub state: String,
    pub from: i64,
    /// Whose turn it was, for the time a person was waited on.
    #[serde(default)]
    pub turn: String,
}

impl Span {
    /// The plain status it was in (`pr_needs::Status`), from its state.
    pub fn status(&self) -> Option<pr_needs::Status> {
        pr_needs::status_of(
            pr_needs::State::from_code(&self.state)?,
            self.turn == "coderhelm",
        )
    }
}

/// The record's body.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PrRecord {
    pub repo: String,
    pub number: u64,
    /// The pull request itself was read (an event that carries it, or the
    /// sync).
    pub known: bool,
    pub title: String,
    pub url: String,
    pub author: String,
    /// `open`, `closed` or `merged`.
    pub status: String,
    pub draft: bool,
    pub head_sha: String,
    pub head_ref: String,
    /// The repository the head branch lives in (a fork's for a pull request
    /// from a fork).
    pub head_repo: String,
    pub base_ref: String,
    pub created_at: i64,
    /// When it was first ready for review: its creation when it never was
    /// a draft, else when it left draft. Every duration starts here.
    pub ready_at: i64,
    pub updated_at: i64,
    pub closed_at: i64,
    pub merged_by: String,
    /// The commit the merge made on the base branch (GitHub's
    /// `merge_commit_sha`), once merged.
    pub merge_sha: String,
    pub additions: u32,
    pub deletions: u32,
    pub labels: Vec<String>,
    pub requested: Vec<String>,
    pub requested_teams: Vec<String>,
    /// Each person's latest review that took a side (approved or changes),
    /// or their latest comment review when they took none.
    pub reviews: BTreeMap<String, Review>,
    /// CoderHelm's latest verdict (`APPROVE`, `REQUEST_CHANGES`, `COMMENT`)
    /// and the commit it is on.
    pub coderhelm_verdict: Option<(String, String)>,
    pub review_decision: Option<String>,
    /// When the review decision was read (the sync) or worked out (a review
    /// or review request event); 0 never.
    pub decision_at: i64,
    pub approvals_required: u32,
    pub codeowners_required: bool,
    pub threads_required: bool,
    pub required_checks: Vec<String>,
    /// The commit `checks` are for.
    pub checks_sha: String,
    pub checks: BTreeMap<String, Check>,
    pub conflict: Option<bool>,
    /// GitHub's `mergeStateStatus` / `mergeable_state`, lower case.
    pub merge_state: String,
    /// The sync's lists were cut short by their page size: the checks it
    /// read are not all of them, and neither are the conversations.
    pub checks_partial: bool,
    pub threads_partial: bool,
    pub open_threads: u32,
    pub thread_authors: Vec<String>,
    pub auto_merge: bool,
    pub in_queue: bool,
    pub left_queue: Option<String>,
    /// Who worked on it: login to roles (author, committer, reviewer,
    /// commenter, requester, requested).
    pub people: BTreeMap<String, Vec<String>>,
    /// The person who asked CoderHelm for it.
    pub requester: String,
    pub links: Vec<Link>,
    pub coderhelm: CoderHelmLink,
    pub events: Vec<Event>,
    pub spans: Vec<Span>,
    /// Every review, request and check transition (the newest
    /// [`MAX_LOG`]): what the history and the overview's durations read.
    pub review_log: Vec<ReviewEvent>,
    pub request_log: Vec<RequestEvent>,
    pub check_log: Vec<CheckTransition>,
    /// Every completed attempt of each check on each head: a check that
    /// failed and then passed on the same commit is flaky, not fixed.
    pub check_attempts: Vec<CheckAttempt>,
    /// The last action of the author (a person), of a person reviewing,
    /// and of any bot or CI. Bot and agent activity never moves the first
    /// two, so a pull request only bots touch still reads as idle.
    pub last_author_action_at: i64,
    pub last_reviewer_action_at: i64,
    pub last_bot_event_at: i64,
    /// The files it changes (the sync reads them), and how far the base
    /// moved under it since its last push: commits on the base, and those of
    /// them touching its files.
    pub files: Vec<String>,
    pub drift_behind: u32,
    pub drift_overlap: u32,
    /// Which of its files the base moved (the first [`MAX_DRIFT_FILES`]).
    pub drift_files: Vec<String>,
    /// `feature`, `dependency` or `security`, and a severity when the
    /// labels or title name one (`critical`, `high`, `moderate`, `low`).
    pub category: String,
    pub severity: String,
    /// When the sync last read it (epoch seconds; 0 never).
    pub synced_at: i64,
    /// When an event last changed it.
    pub event_at: i64,
    /// When an event last wrote each field ([`Field`]): the sync writes a
    /// field only when its search was read after that.
    pub field_at: BTreeMap<String, i64>,
    /// What GitHub would not give, so a number built from it is "not
    /// available", never zero: `reviews` (who reviewed), `checks` (the
    /// head's checks) and `rules` (the base branch's protection rule). Set
    /// by a read that came without the field and nothing else supplied it;
    /// cleared by the read that has it ([`Self::mark_unread`]).
    pub unread: Vec<String>,
    /// The pull request's `updatedAt` when its reviews were last filled
    /// from REST ([`rest_reviews`]): the next sync fills them again only
    /// when GitHub says the pull request changed since.
    pub rest_updated_at: i64,
}

/// The fields both events and the sync write, each with its own time, so a
/// search read before an event never undoes that event's field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Field {
    /// Status, when it closed and who merged it.
    State,
    /// Title and link.
    Title,
    Draft,
    /// Head commit, branch and the repository it lives in.
    Head,
    Base,
    Labels,
    /// People and teams asked to review.
    Requested,
    /// Each person's latest review and CoderHelm's verdict.
    Reviews,
    ReviewDecision,
    Checks,
    /// Mergeability and GitHub's merge state.
    Conflict,
    AutoMerge,
    Queue,
    Size,
}

impl Field {
    fn key(self) -> &'static str {
        match self {
            Field::State => "state",
            Field::Title => "title",
            Field::Draft => "draft",
            Field::Head => "head",
            Field::Base => "base",
            Field::Labels => "labels",
            Field::Requested => "requested",
            Field::Reviews => "reviews",
            Field::ReviewDecision => "review_decision",
            Field::Checks => "checks",
            Field::Conflict => "conflict",
            Field::AutoMerge => "auto_merge",
            Field::Queue => "queue",
            Field::Size => "size",
        }
    }
}

fn ts(v: &Value) -> i64 {
    v.as_str()
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.timestamp())
        .unwrap_or(0)
}

fn s(v: &Value) -> String {
    v.as_str().unwrap_or("").to_string()
}

fn login(v: &Value) -> String {
    let l = v["login"].as_str().unwrap_or("");
    // GraphQL names a bot without its `[bot]` suffix ("dependabot") where
    // webhooks and REST have it ("dependabot[bot]"): one spelling, so a bot
    // is never counted as a person.
    let bot = v["__typename"].as_str() == Some("Bot") || v["type"].as_str() == Some("Bot");
    if bot && !l.is_empty() && !l.ends_with("[bot]") {
        format!("{l}[bot]")
    } else {
        l.to_string()
    }
}

fn push_unique(list: &mut Vec<String>, v: &str) {
    if !v.is_empty() && !list.iter().any(|x| x.eq_ignore_ascii_case(v)) {
        list.push(v.to_string());
    }
}

/// `owner/repo#n` references under the description's `## Compatibility`
/// heading (the contracts index's link between pull requests).
pub fn compatibility_links(body: &str) -> Vec<(String, u64)> {
    let mut out = Vec::new();
    let mut inside = false;
    for line in body.lines() {
        let t = line.trim();
        if t.starts_with('#') {
            inside = t
                .trim_start_matches('#')
                .trim()
                .eq_ignore_ascii_case("compatibility");
            continue;
        }
        if !inside {
            continue;
        }
        for word in t.split(|c: char| c.is_whitespace() || "()[],;`".contains(c)) {
            let word = word
                .trim_start_matches("https://github.com/")
                .replace("/pull/", "#");
            let Some((repo, n)) = word.rsplit_once('#') else {
                continue;
            };
            let ok = repo.split('/').count() == 2
                && repo
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "-_./".contains(c));
            if let (true, Ok(n)) = (ok, n.parse::<u64>()) {
                if !out.contains(&(repo.to_string(), n)) {
                    out.push((repo.to_string(), n));
                }
            }
        }
    }
    out.truncate(10);
    out
}

/// The pull request a revert reverts: GitHub's own revert writes "Reverts
/// owner/repo#n" in the description.
pub fn reverted(title: &str, body: &str, repo: &str) -> Option<(String, u64)> {
    if !title.trim_start().starts_with("Revert") {
        return None;
    }
    references(body, repo)
        .into_iter()
        .find(|_| body.contains("Reverts "))
}

/// Pull requests a description names (`owner/repo#n`, or `#n` in the same
/// repository), the first few.
pub fn references(body: &str, repo: &str) -> Vec<(String, u64)> {
    let mut out: Vec<(String, u64)> = Vec::new();
    for word in body.split(|c: char| c.is_whitespace() || "()[],;`:".contains(c)) {
        let word = word
            .trim_start_matches("https://github.com/")
            .replace("/pull/", "#")
            .trim_end_matches('.')
            .to_string();
        let Some((r, n)) = word.rsplit_once('#') else {
            continue;
        };
        let Ok(n) = n.parse::<u64>() else { continue };
        let r = if r.is_empty() {
            repo.to_string()
        } else {
            r.to_string()
        };
        let ok = r.split('/').count() == 2
            && r.chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_./".contains(c));
        if ok && !out.contains(&(r.clone(), n)) {
            out.push((r, n));
        }
        if out.len() >= 5 {
            break;
        }
    }
    out
}

impl PrRecord {
    pub fn new(repo: &str, number: u64) -> PrRecord {
        PrRecord {
            repo: repo.to_string(),
            number,
            status: "open".into(),
            ..Default::default()
        }
    }

    pub fn org(&self) -> &str {
        self.repo.split('/').next().unwrap_or("")
    }

    pub fn is_open(&self) -> bool {
        self.status == "open"
    }

    pub fn author_is_coderhelm(&self) -> bool {
        is_coderhelm(&self.author)
    }

    fn role(&mut self, who: &str, role: &str) {
        if who.is_empty() {
            return;
        }
        let who = if is_coderhelm(who) { "coderhelm" } else { who };
        let roles = self.people.entry(who.to_string()).or_default();
        if !roles.iter().any(|r| r == role) {
            roles.push(role.to_string());
        }
        if self.people.len() > 40 {
            // Keep the author and the first people seen.
            let keep: Vec<String> = self.people.keys().take(40).cloned().collect();
            self.people.retain(|k, _| keep.contains(k));
        }
    }

    fn event(&mut self, at: i64, actor: &str, kind: &str, text: String) {
        if is_bot(actor) || actor == "ci" || actor.is_empty() {
            self.last_bot_event_at = self.last_bot_event_at.max(at);
        } else if actor.eq_ignore_ascii_case(&self.author) {
            self.last_author_action_at = self.last_author_action_at.max(at);
        } else {
            self.last_reviewer_action_at = self.last_reviewer_action_at.max(at);
        }
        let actor = if is_coderhelm(actor) {
            "coderhelm".to_string()
        } else {
            actor.to_string()
        };
        // A redelivered event is the same event.
        if self
            .events
            .iter()
            .rev()
            .take(5)
            .any(|e| e.at == at && e.kind == kind && e.text == text && e.actor == actor)
        {
            return;
        }
        self.events.push(Event {
            at,
            actor,
            kind: kind.into(),
            text,
            run_id: String::new(),
        });
        self.events.sort_by_key(|e| e.at);
        if self.events.len() > MAX_EVENTS {
            let cut = self.events.len() - MAX_EVENTS;
            self.events.drain(..cut);
        }
    }

    /// An event wrote `field` at `now`.
    fn stamp(&mut self, field: Field, now: i64) {
        let t = self.field_at.entry(field.key().into()).or_insert(0);
        *t = (*t).max(now);
    }

    /// A search read at `read_at` may write `field`: no event wrote it at or
    /// after the read.
    fn sync_may(&self, field: Field, read_at: i64) -> bool {
        self.field_at.get(field.key()).is_none_or(|&t| t < read_at)
    }

    fn new_head(&mut self, sha: &str) {
        if !sha.is_empty() && sha != self.head_sha {
            self.head_sha = sha.to_string();
            self.left_queue = None;
        }
    }

    /// The pull request object (webhook or REST shape).
    fn take_pr(&mut self, pr: &Value, now: i64) {
        if pr["number"].as_u64().is_none() {
            return;
        }
        self.known = true;
        for f in [Field::State, Field::Title, Field::Draft, Field::Base] {
            self.stamp(f, now);
        }
        self.title = s(&pr["title"]);
        self.url = s(&pr["html_url"]);
        let author = login(&pr["user"]);
        if !author.is_empty() {
            self.author = author.clone();
            self.role(&author, "author");
        }
        self.draft = pr["draft"].as_bool().unwrap_or(false);
        let merged = pr["merged"].as_bool().unwrap_or(false) || !pr["merged_at"].is_null();
        self.status = match (pr["state"].as_str(), merged) {
            (_, true) => "merged",
            (Some("closed"), _) => "closed",
            _ => "open",
        }
        .into();
        self.new_head(pr["head"]["sha"].as_str().unwrap_or(""));
        if pr["head"].is_object() {
            self.stamp(Field::Head, now);
        }
        self.head_ref = s(&pr["head"]["ref"]);
        self.head_repo = s(&pr["head"]["repo"]["full_name"]);
        self.base_ref = s(&pr["base"]["ref"]);
        self.created_at = ts(&pr["created_at"]);
        self.updated_at = ts(&pr["updated_at"]).max(self.updated_at);
        if let Some(t) = [ts(&pr["merged_at"]), ts(&pr["closed_at"])]
            .into_iter()
            .find(|t| *t > 0)
        {
            self.closed_at = t;
        }
        if let Some(by) = pr["merged_by"]["login"].as_str() {
            self.merged_by = by.to_string();
        }
        if pr["merged"] == true || !pr["merged_at"].is_null() {
            if let Some(sha) = pr["merge_commit_sha"].as_str().filter(|s| !s.is_empty()) {
                self.merge_sha = sha.to_string();
            }
        }
        if let Some(a) = pr["additions"].as_u64() {
            self.stamp(Field::Size, now);
            self.additions = a as u32;
            self.deletions = pr["deletions"].as_u64().unwrap_or(0) as u32;
        }
        if let Some(labels) = pr["labels"].as_array() {
            self.stamp(Field::Labels, now);
            self.labels = labels.iter().map(|l| s(&l["name"])).collect();
        }
        let (category, severity) = category_of(&self.author, &self.labels, &self.title);
        self.category = category.into();
        self.severity = severity.into();
        if let Some(r) = pr["requested_reviewers"].as_array() {
            self.stamp(Field::Requested, now);
            self.requested = r.iter().map(login).filter(|l| !l.is_empty()).collect();
        }
        if let Some(t) = pr["requested_teams"].as_array() {
            let org = self.org().to_string();
            self.requested_teams = t
                .iter()
                .map(|t| format!("{org}/{}", s(&t["slug"])))
                .collect();
        }
        for r in self.requested.clone() {
            self.role(&r, "requested");
        }
        if let Some(m) = pr["mergeable"].as_bool() {
            self.stamp(Field::Conflict, now);
            self.conflict = Some(!m);
        }
        if let Some(st) = pr["mergeable_state"].as_str() {
            self.stamp(Field::Conflict, now);
            self.merge_state = st.to_ascii_lowercase();
            if st == "dirty" {
                self.conflict = Some(true);
            }
        }
        if pr.get("auto_merge").is_some() {
            self.stamp(Field::AutoMerge, now);
            self.auto_merge = !pr["auto_merge"].is_null();
        }
        if let Some(body) = pr["body"].as_str() {
            self.links.retain(|l| l.kind != "reverts");
            if let Some((repo, n)) = reverted(&self.title, body, &self.repo) {
                self.links.push(Link {
                    kind: "reverts".into(),
                    repo,
                    number: n,
                });
            }
            self.links.retain(|l| l.kind != "references");
            for (repo, n) in references(body, &self.repo) {
                if repo != self.repo || n != self.number {
                    self.links.push(Link {
                        kind: "references".into(),
                        repo,
                        number: n,
                    });
                }
            }
            self.links.retain(|l| l.kind != "contract");
            for (repo, n) in compatibility_links(body) {
                self.links.push(Link {
                    kind: "contract".into(),
                    repo,
                    number: n,
                });
            }
        }
    }

    /// Apply one GitHub webhook. Returns false when it says nothing about
    /// this pull request.
    pub fn apply_event(&mut self, event_type: &str, payload: &Value, now: i64) -> bool {
        let action = payload["action"].as_str().unwrap_or("");
        let sender = login(&payload["sender"]);
        let at = |v: &Value| {
            let t = ts(v);
            if t > 0 {
                t
            } else {
                now
            }
        };
        match event_type {
            "pull_request" => {
                let pr = &payload["pull_request"];
                let before = self.head_sha.clone();
                self.take_pr(pr, now);
                let when = at(&pr["updated_at"]);
                if self.ready_at == 0 {
                    if action == "ready_for_review" {
                        self.ready_at = when;
                    } else if !self.draft && self.created_at > 0 {
                        self.ready_at = self.created_at;
                    }
                }
                match action {
                    "opened" => self.event(
                        at(&pr["created_at"]),
                        &self.author.clone(),
                        "opened",
                        "opened it".into(),
                    ),
                    "reopened" => self.event(when, &sender, "opened", "reopened it".into()),
                    "closed" if self.status == "merged" => {
                        let by = if self.merged_by.is_empty() {
                            sender.clone()
                        } else {
                            self.merged_by.clone()
                        };
                        self.event(when, &by, "merged", "merged it".into())
                    }
                    "closed" => {
                        self.event(when, &sender, "closed", "closed it without merging".into())
                    }
                    "synchronize" => {
                        let short = self.head_sha.get(..7).unwrap_or("").to_string();
                        self.role(&sender, "committer");
                        self.event(
                            when,
                            &sender,
                            "pushed",
                            format!("pushed; the head is now {short}"),
                        );
                        if before != self.head_sha {
                            self.stamp(Field::Checks, now);
                            self.checks.clear();
                            self.checks_sha = self.head_sha.clone();
                            // A push brings the base in or rebases onto it,
                            // most of the time: the drift counts again.
                            self.drift_behind = 0;
                            self.drift_overlap = 0;
                            self.drift_files.clear();
                        }
                    }
                    "ready_for_review" => {
                        self.event(when, &sender, "ready", "marked it ready for review".into())
                    }
                    "converted_to_draft" => {
                        self.event(when, &sender, "draft", "turned it back into a draft".into())
                    }
                    "review_requested" => {
                        let who = payload["requested_reviewer"]["login"]
                            .as_str()
                            .map(|l| format!("@{l}"))
                            .or_else(|| {
                                payload["requested_team"]["slug"]
                                    .as_str()
                                    .map(|t| format!("@{}/{t}", self.org()))
                            })
                            .unwrap_or_default();
                        let key = who.trim_start_matches('@').to_string();
                        if !key.is_empty() {
                            self.request_log.push(RequestEvent {
                                who: key,
                                at: when,
                                removed_at: 0,
                            });
                            bounded(&mut self.request_log);
                        }
                        self.derive_decision(when, now);
                        self.event(when, &sender, "reviewers", format!("asked {who} to review"))
                    }
                    "review_request_removed" => {
                        let who = payload["requested_reviewer"]["login"]
                            .as_str()
                            .map(str::to_string)
                            .or_else(|| {
                                payload["requested_team"]["slug"]
                                    .as_str()
                                    .map(|t| format!("{}/{t}", self.org()))
                            })
                            .unwrap_or_default();
                        if let Some(r) = self
                            .request_log
                            .iter_mut()
                            .rev()
                            .find(|r| r.who.eq_ignore_ascii_case(&who) && r.removed_at == 0)
                        {
                            r.removed_at = when;
                        }
                        self.derive_decision(when, now);
                        self.event(
                            when,
                            &sender,
                            "reviewers",
                            "removed a review request".into(),
                        )
                    }
                    "labeled" => self.event(
                        when,
                        &sender,
                        "label",
                        format!("added the label `{}`", s(&payload["label"]["name"])),
                    ),
                    "unlabeled" => self.event(
                        when,
                        &sender,
                        "label",
                        format!("took the label `{}` off", s(&payload["label"]["name"])),
                    ),
                    "enqueued" => {
                        self.stamp(Field::Queue, now);
                        self.in_queue = true;
                        self.left_queue = None;
                        self.event(when, &sender, "queue", "added it to the merge queue".into())
                    }
                    "dequeued" => {
                        self.stamp(Field::Queue, now);
                        self.in_queue = false;
                        let reason = payload["reason"]
                            .as_str()
                            .unwrap_or("")
                            .to_ascii_lowercase()
                            .replace('_', " ");
                        if self.status == "open" && reason != "merged" {
                            self.left_queue = Some(if reason.is_empty() {
                                "removed from the queue".into()
                            } else {
                                reason.clone()
                            });
                        }
                        self.event(
                            when,
                            "ci",
                            "queue",
                            format!(
                                "left the merge queue{}",
                                if reason.is_empty() {
                                    String::new()
                                } else {
                                    format!(": {reason}")
                                }
                            ),
                        )
                    }
                    "auto_merge_enabled" => {
                        self.stamp(Field::AutoMerge, now);
                        self.auto_merge = true;
                        self.event(
                            when,
                            &sender,
                            "state",
                            "turned GitHub's auto-merge on".into(),
                        )
                    }
                    "auto_merge_disabled" => {
                        self.stamp(Field::AutoMerge, now);
                        self.auto_merge = false;
                        self.event(
                            when,
                            &sender,
                            "state",
                            "turned GitHub's auto-merge off".into(),
                        )
                    }
                    _ => {}
                }
                if !self.head_sha.is_empty() && self.checks_sha.is_empty() {
                    self.checks_sha = self.head_sha.clone();
                }
                self.event_at = now;
                true
            }
            "pull_request_review" => {
                let r = &payload["review"];
                let who = login(&r["user"]);
                if who.is_empty() {
                    return false;
                }
                // An approval by risk is not CoderHelm's review of the code.
                if is_coderhelm(&who)
                    && crate::approval_risk::is_risk_approval(r["body"].as_str().unwrap_or(""))
                {
                    return false;
                }
                if !self.known {
                    self.take_pr(&payload["pull_request"], now);
                }
                let state = r["state"].as_str().unwrap_or("").to_ascii_uppercase();
                let sha = s(&r["commit_id"]);
                let when = at(&r["submitted_at"]);
                self.stamp(Field::Reviews, now);
                self.stamp(Field::Requested, now);
                if is_coderhelm(&who) {
                    let verdict = match state.as_str() {
                        "APPROVED" => "APPROVE",
                        "CHANGES_REQUESTED" => "REQUEST_CHANGES",
                        _ => "COMMENT",
                    };
                    if action != "dismissed" {
                        self.coderhelm_verdict = Some((verdict.into(), sha.clone()));
                    } else {
                        self.coderhelm_verdict = None;
                    }
                } else {
                    let keep = match self.reviews.get(&who) {
                        // A comment never replaces a side taken.
                        Some(prev) if state == "COMMENTED" => prev.state == "COMMENTED",
                        _ => true,
                    };
                    if keep || action == "dismissed" {
                        self.reviews.insert(
                            who.clone(),
                            Review {
                                state: if action == "dismissed" {
                                    "DISMISSED".into()
                                } else {
                                    state.clone()
                                },
                                sha,
                                at: when,
                            },
                        );
                    }
                    self.requested.retain(|p| !p.eq_ignore_ascii_case(&who));
                }
                self.review_log.push(ReviewEvent {
                    who: who.clone(),
                    state: if action == "dismissed" {
                        "DISMISSED".into()
                    } else {
                        state.clone()
                    },
                    sha: s(&r["commit_id"]),
                    at: when,
                    human: !is_bot(&who) && !who.eq_ignore_ascii_case(&self.author),
                    has_body: r["body"].as_str().is_some_and(|b| !b.trim().is_empty()),
                });
                bounded(&mut self.review_log);
                self.role(&who, "reviewer");
                let words = match (action, state.as_str()) {
                    ("dismissed", _) => "had a review dismissed".to_string(),
                    (_, "APPROVED") => "approved".to_string(),
                    (_, "CHANGES_REQUESTED") => "asked for changes".to_string(),
                    _ => "commented in a review".to_string(),
                };
                self.derive_decision(when, now);
                self.event(when, &who, "review", words);
                self.event_at = now;
                true
            }
            "pull_request_review_comment" | "issue_comment" => {
                if action != "created" {
                    return false;
                }
                let c = &payload["comment"];
                let who = login(&c["user"]);
                if who.is_empty() {
                    return false;
                }
                if event_type == "pull_request_review_comment" && !self.known {
                    self.take_pr(&payload["pull_request"], now);
                }
                let body = c["body"].as_str().unwrap_or("");
                if !is_coderhelm(&who) && body.to_ascii_lowercase().contains("@coderhelm") {
                    self.role(&who, "requester");
                    if self.requester.is_empty() {
                        self.requester = who.clone();
                    }
                    self.event(
                        at(&c["created_at"]),
                        &who,
                        "comment",
                        "asked CoderHelm".into(),
                    );
                } else {
                    self.role(&who, "commenter");
                    self.event(at(&c["created_at"]), &who, "comment", "commented".into());
                }
                self.event_at = now;
                true
            }
            "check_run" => {
                let run = &payload["check_run"];
                let sha = s(&run["head_sha"]);
                if !self.take_check_sha(&sha) {
                    return false;
                }
                let name = s(&run["name"]);
                self.checks.retain(|k, _| !k.starts_with("suite:"));
                let c = Check {
                    status: s(&run["status"]),
                    conclusion: s(&run["conclusion"]),
                    at: at(&run["completed_at"]).max(at(&run["started_at"])),
                };
                if c.status == "completed" && !c.conclusion.is_empty() {
                    let attempt = CheckAttempt {
                        name: name.clone(),
                        sha: sha.clone(),
                        conclusion: c.conclusion.clone(),
                        at: c.at,
                    };
                    if !self.check_attempts.contains(&attempt) {
                        self.check_attempts.push(attempt);
                        bounded(&mut self.check_attempts);
                    }
                }
                if c.failed() && self.checks.get(&name).is_none_or(|p| !p.failed()) {
                    self.event(c.at, "ci", "check", format!("`{name}` failed"));
                }
                self.put_check(name, c);
                self.stamp(Field::Checks, now);
                self.note_checks(now);
                self.event_at = now;
                true
            }
            "check_suite" => {
                let suite = &payload["check_suite"];
                let sha = s(&suite["head_sha"]);
                if !self.take_check_sha(&sha) {
                    return false;
                }
                // Named checks come from check runs; a suite stands in only
                // while no run is known for the head.
                if self.checks.keys().all(|k| k.starts_with("suite:")) {
                    let app = suite["app"]["name"].as_str().unwrap_or("checks");
                    self.put_check(
                        format!("suite:{app}"),
                        Check {
                            status: s(&suite["status"]),
                            conclusion: s(&suite["conclusion"]),
                            at: at(&suite["updated_at"]),
                        },
                    );
                }
                self.stamp(Field::Checks, now);
                if action == "completed" {
                    let concl = s(&suite["conclusion"]);
                    self.event(
                        at(&suite["updated_at"]),
                        "ci",
                        "check",
                        format!("a check suite finished: {concl}"),
                    );
                }
                self.note_checks(now);
                self.event_at = now;
                true
            }
            "status" => {
                let sha = s(&payload["sha"]);
                if !self.take_check_sha(&sha) {
                    return false;
                }
                let state = payload["state"].as_str().unwrap_or("");
                let (status, conclusion) = match state {
                    "pending" => ("in_progress", ""),
                    "success" => ("completed", "success"),
                    "failure" => ("completed", "failure"),
                    _ => ("completed", "error"),
                };
                self.put_check(
                    s(&payload["context"]),
                    Check {
                        status: status.into(),
                        conclusion: conclusion.into(),
                        at: at(&payload["updated_at"]),
                    },
                );
                self.stamp(Field::Checks, now);
                self.note_checks(now);
                self.event_at = now;
                true
            }
            "push" => {
                let after = s(&payload["after"]);
                let pusher = payload["pusher"]["name"].as_str().unwrap_or("").to_string();
                let mut authors: Vec<String> = Vec::new();
                for c in payload["commits"].as_array().into_iter().flatten().take(50) {
                    let a = c["author"]["username"].as_str().unwrap_or("");
                    push_unique(&mut authors, a);
                }
                for a in &authors {
                    self.role(a, "committer");
                }
                if !pusher.is_empty() {
                    self.role(&pusher, "committer");
                }
                if !after.is_empty() && !after.starts_with("0000000") {
                    self.stamp(Field::Head, now);
                    self.stamp(Field::Checks, now);
                    if after != self.head_sha {
                        self.checks.clear();
                        self.checks_sha = after.clone();
                    }
                    self.new_head(&after);
                }
                self.event_at = now;
                true
            }
            _ => false,
        }
    }

    /// A push to its base branch: commits it is now behind, and those that
    /// touch its files (from the push's own file lists). True when this
    /// pull request is based on the pushed branch.
    pub fn note_base_push(&mut self, branch: &str, payload: &Value, now: i64) -> bool {
        if !self.is_open() || self.base_ref != branch {
            return false;
        }
        for c in payload["commits"]
            .as_array()
            .into_iter()
            .flatten()
            .take(100)
        {
            self.drift_behind += 1;
            let mut touched = false;
            for k in ["added", "modified", "removed"] {
                for f in c[k]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|f| f.as_str())
                {
                    if self.files.iter().any(|mine| mine == f) {
                        touched = true;
                        if self.drift_files.len() < MAX_DRIFT_FILES
                            && !self.drift_files.iter().any(|d| d == f)
                        {
                            self.drift_files.push(f.to_string());
                        }
                    }
                }
            }
            if touched {
                self.drift_overlap += 1;
            }
        }
        self.event_at = now;
        true
    }

    /// GitHub's review decision as of a review or review request event,
    /// worked out the way GitHub does from the reviews and the branch's
    /// rule, so a merge right after an approval never reads a decision the
    /// hourly sync read before it. Code owners can't be told from events:
    /// with them required the decision keeps its last read and its time, so
    /// it reads as stale rather than wrong.
    fn derive_decision(&mut self, at: i64, now: i64) {
        if self
            .reviews
            .values()
            .any(|r| r.state == "CHANGES_REQUESTED")
        {
            self.review_decision = Some("CHANGES_REQUESTED".into());
            self.decision_at = at;
            self.stamp(Field::ReviewDecision, now);
            return;
        }
        if self.codeowners_required {
            return;
        }
        let approved = self
            .reviews
            .iter()
            .filter(|(who, r)| r.state == "APPROVED" && !who.eq_ignore_ascii_case(&self.author))
            .count() as u32;
        let decision = match (self.approvals_required, self.review_decision.as_deref()) {
            // Nothing requires a review: GitHub reports no decision.
            (0, None) => None,
            // A rule the sync didn't name (a ruleset) requires one.
            (0, Some(_)) => Some(if approved > 0 {
                "APPROVED"
            } else {
                "REVIEW_REQUIRED"
            }),
            (n, _) => Some(if approved >= n {
                "APPROVED"
            } else {
                "REVIEW_REQUIRED"
            }),
        };
        self.review_decision = decision.map(str::to_string);
        self.decision_at = at;
        self.stamp(Field::ReviewDecision, now);
    }

    /// The review decision was read or worked out after the last review,
    /// review request and push: bypass and coverage may rely on it.
    pub fn decision_fresh(&self) -> bool {
        let last = self
            .review_log
            .iter()
            .map(|r| r.at)
            .chain(self.request_log.iter().map(|r| r.at.max(r.removed_at)))
            .max()
            .unwrap_or(0);
        self.decision_at > 0 && self.decision_at >= last
    }

    /// The head's checks as one word: `red`, `pending` or `green`.
    pub fn check_rollup(&self) -> &'static str {
        if self.checks.is_empty() {
            return "pending";
        }
        if self.checks.values().any(Check::failed) {
            "red"
        } else if self.checks.values().any(Check::running) {
            "pending"
        } else {
            "green"
        }
    }

    fn note_checks(&mut self, at: i64) {
        let rollup = self.check_rollup();
        if self.check_log.last().is_none_or(|c| c.rollup != rollup) {
            self.check_log.push(CheckTransition {
                rollup: rollup.into(),
                at,
            });
            bounded(&mut self.check_log);
        }
    }

    /// The first review by a person who isn't the author (bots never count).
    pub fn first_human_review_at(&self) -> Option<i64> {
        self.review_log
            .iter()
            .filter(|r| r.human && r.state != "DISMISSED")
            .map(|r| r.at)
            .min()
    }

    /// CoderHelm's first review.
    pub fn first_coderhelm_review_at(&self) -> Option<i64> {
        self.review_log
            .iter()
            .filter(|r| is_coderhelm(&r.who))
            .map(|r| r.at)
            .min()
    }

    /// The last approval by a person who isn't the author.
    pub fn final_approval_at(&self) -> Option<i64> {
        self.review_log
            .iter()
            .filter(|r| r.human && r.state == "APPROVED")
            .map(|r| r.at)
            .max()
    }

    /// Rounds of changes requested by people.
    pub fn changes_rounds(&self) -> u32 {
        self.review_log
            .iter()
            .filter(|r| r.human && r.state == "CHANGES_REQUESTED")
            .count() as u32
    }

    /// When every duration starts: ready for review, else its creation.
    pub fn ready_or_created(&self) -> i64 {
        if self.ready_at > 0 {
            self.ready_at
        } else {
            self.created_at
        }
    }

    fn take_check_sha(&mut self, sha: &str) -> bool {
        if sha.is_empty() {
            return false;
        }
        if self.head_sha.is_empty() {
            self.head_sha = sha.to_string();
        }
        if sha != self.head_sha {
            return false;
        }
        if self.checks_sha != sha {
            self.checks.clear();
            self.checks_sha = sha.to_string();
        }
        true
    }

    fn put_check(&mut self, name: String, c: Check) {
        if name.is_empty() {
            return;
        }
        if self.checks.len() >= MAX_CHECKS && !self.checks.contains_key(&name) {
            return;
        }
        // An older report never replaces a newer one.
        if self
            .checks
            .get(&name)
            .is_some_and(|p| p.at > c.at && c.at > 0)
        {
            return;
        }
        self.checks.insert(name, c);
    }

    /// Apply one pull request node from the sync's GraphQL search
    /// ([`SEARCH_QUERY`]), read at `read_at`. The search trails GitHub, so
    /// it never reopens a record an event closed, and it writes each field
    /// only when no event wrote that field at or after the read
    /// ([`Field`]): a queue, auto-merge, review or label change that landed
    /// while the page was in flight survives it. Lists it reads in full
    /// (reviews, review requests) replace what the record held; a list cut
    /// short by its page size is marked partial, never read as complete.
    /// False when it changed nothing.
    pub fn apply_node(&mut self, n: &Value, read_at: i64, now: i64) -> bool {
        let node_open = !matches!(n["state"].as_str(), Some("MERGED") | Some("CLOSED"));
        if self.known && !self.is_open() && node_open {
            return false;
        }
        let was_known = self.known;
        self.take_node_events_part(n, read_at, now);
        self.take_node_sync_part(n, read_at, now);
        self.note_reads(n, was_known);
        true
    }

    /// Whether the record holds what GitHub would not give: a pull request
    /// whose reviews, checks or branch rule never came is "not available",
    /// never "no review" or "no rule" ([`Self::unread`]).
    pub fn is_unread(&self, what: &str) -> bool {
        self.unread.iter().any(|u| u == what)
    }

    fn mark_unread(&mut self, what: &str) {
        if !self.is_unread(what) {
            self.unread.push(what.to_string());
            self.unread.sort();
        }
    }

    fn mark_read(&mut self, what: &str) {
        self.unread.retain(|u| u != what);
    }

    /// After a node: each kind of data the node carried is read; each one
    /// it came without (refused, and not filled from REST) is unread when
    /// the record had never been read before, since events alone don't
    /// carry what happened before they began. A record an earlier read or
    /// events filled keeps what it has.
    fn note_reads(&mut self, n: &Value, was_known: bool) {
        let has = |k: &str| n.get(k).is_some();
        if has("latestOpinionatedReviews") || has("reviews") {
            self.mark_read("reviews");
            if n["_rest"]["reviews"].as_bool() == Some(true) {
                self.rest_updated_at = ts(&n["updatedAt"]);
            }
        } else if !was_known {
            self.mark_unread("reviews");
        }
        if has("commits") {
            // Checks come from two reads (check runs, commit statuses); a
            // node built from one of them is not a read of the checks.
            if n["_rest"]["checks_partial"].as_bool() == Some(true) {
                self.mark_unread("checks");
            } else {
                self.mark_read("checks");
            }
        } else if !was_known && self.checks.is_empty() {
            self.mark_unread("checks");
        }
        if has("baseRef") {
            self.mark_read("rules");
        } else if !was_known {
            self.mark_unread("rules");
        }
    }

    /// One pull request from GitHub's REST list of open pull requests, read
    /// at `read_at`: what fills a pull request the search answered as null.
    /// Never reopens a closed record, and leaves a record an event wrote
    /// after the read as it is. False when it changed nothing.
    pub fn apply_rest_pr(&mut self, pr: &Value, read_at: i64) -> bool {
        if self.known && (!self.is_open() || self.event_at > read_at) {
            return false;
        }
        // Stamped at 0: a list read is not an event.
        self.take_pr(pr, 0);
        self.known
    }

    /// What events also carry: identity, state, head, labels, requests,
    /// each person's latest review and the checks; each only when no event
    /// wrote it after the search was read.
    fn take_node_events_part(&mut self, n: &Value, read_at: i64, now: i64) {
        self.known = true;
        let may = |f: Field| self.sync_may(f, read_at);
        let (title, draft, state, head, base, labels, requested, reviews, checks, size) = (
            may(Field::Title),
            may(Field::Draft),
            may(Field::State),
            may(Field::Head),
            may(Field::Base),
            may(Field::Labels),
            may(Field::Requested),
            may(Field::Reviews),
            may(Field::Checks),
            may(Field::Size),
        );
        if title {
            self.title = s(&n["title"]);
            self.url = s(&n["url"]);
        }
        let author = login(&n["author"]);
        if !author.is_empty() {
            self.author = author.clone();
            self.role(&author, "author");
        }
        if draft {
            self.draft = n["isDraft"].as_bool().unwrap_or(false);
        }
        if state {
            self.status = match n["state"].as_str() {
                Some("MERGED") => "merged",
                Some("CLOSED") => "closed",
                _ => "open",
            }
            .into();
            if let Some(t) = [ts(&n["mergedAt"]), ts(&n["closedAt"])]
                .into_iter()
                .find(|t| *t > 0)
            {
                self.closed_at = t;
            }
            let by = login(&n["mergedBy"]);
            if !by.is_empty() {
                self.merged_by = by;
            }
            if let Some(sha) = n["mergeCommit"]["oid"].as_str().filter(|s| !s.is_empty()) {
                self.merge_sha = sha.to_string();
            }
        }
        // The node's checks are for the node's head: they land only with it.
        let head_sha = s(&n["headRefOid"]);
        let checks = checks && (head || head_sha == self.head_sha);
        if head {
            if head_sha != self.head_sha && checks {
                self.checks.clear();
            }
            self.new_head(&head_sha);
            self.head_ref = s(&n["headRefName"]);
            self.head_repo = s(&n["headRepository"]["nameWithOwner"]);
        }
        if base {
            self.base_ref = s(&n["baseRefName"]);
        }
        self.created_at = ts(&n["createdAt"]);
        self.updated_at = ts(&n["updatedAt"]).max(self.updated_at);
        if size {
            self.additions = n["additions"].as_u64().unwrap_or(0) as u32;
            self.deletions = n["deletions"].as_u64().unwrap_or(0) as u32;
        }
        // A field GitHub refused is absent from the node: what the record
        // holds for it stays (`strip_refused`).
        let has = |k: &str| n.get(k).is_some();
        if labels && has("labels") {
            self.labels = n["labels"]["nodes"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|l| s(&l["name"]))
                .collect();
        }
        if requested && has("reviewRequests") {
            self.take_node_requests(n);
        }
        if reviews && has("latestOpinionatedReviews") {
            self.take_node_reviews(n);
        }
        if checks {
            self.checks_sha = self.head_sha.clone();
            self.take_node_checks(n, now);
        }
    }

    /// The review requests the node lists, replacing the record's.
    fn take_node_requests(&mut self, n: &Value) {
        self.requested.clear();
        self.requested_teams.clear();
        for r in n["reviewRequests"]["nodes"]
            .as_array()
            .into_iter()
            .flatten()
        {
            let rv = &r["requestedReviewer"];
            if let Some(l) = rv["login"].as_str() {
                push_unique(&mut self.requested, l);
            } else if let Some(slug) = rv["slug"].as_str() {
                let t = format!("{}/{slug}", self.org());
                push_unique(&mut self.requested_teams, &t);
            }
        }
        for r in self.requested.clone() {
            self.role(&r, "requested");
        }
    }

    /// Each person's latest review that took a side, as GitHub has it now:
    /// a review dismissed or gone leaves the record too.
    fn take_node_reviews(&mut self, n: &Value) {
        self.reviews.clear();
        self.coderhelm_verdict = None;
        for r in n["latestOpinionatedReviews"]["nodes"]
            .as_array()
            .into_iter()
            .flatten()
        {
            let who = login(&r["author"]);
            if who.is_empty() {
                continue;
            }
            // An approval by risk is not CoderHelm's review of the code: the
            // review before it, if any, still says that.
            let r = match own_review_before_risk(n, r) {
                Some(Some(before)) if is_coderhelm(&who) => before,
                Some(None) if is_coderhelm(&who) => continue,
                _ => r,
            };
            let state = s(&r["state"]);
            let sha = s(&r["commit"]["oid"]);
            if is_coderhelm(&who) {
                let v = match state.as_str() {
                    "APPROVED" => "APPROVE",
                    "CHANGES_REQUESTED" => "REQUEST_CHANGES",
                    _ => "COMMENT",
                };
                self.coderhelm_verdict = Some((v.into(), sha));
            } else if state != "DISMISSED" {
                self.reviews.insert(
                    who.clone(),
                    Review {
                        state,
                        sha,
                        at: ts(&r["submittedAt"]),
                    },
                );
            }
            self.role(&who, "reviewer");
        }
    }

    /// The head's checks the node lists.
    fn take_node_checks(&mut self, n: &Value, now: i64) {
        let rollup = &n["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"];
        if let Some(list) = rollup["nodes"].as_array() {
            let partial = rollup["pageInfo"]["hasNextPage"].as_bool() == Some(true);
            // A list cut short keeps the checks events reported beside it.
            if !partial {
                self.checks.clear();
            }
            self.checks_partial = partial;
            for c in list.iter().take(MAX_CHECKS) {
                let (name, check) = if c["__typename"] == "StatusContext" {
                    let (status, concl) = match c["state"].as_str() {
                        Some("PENDING") | Some("EXPECTED") => ("in_progress", ""),
                        Some("SUCCESS") => ("completed", "success"),
                        Some("FAILURE") => ("completed", "failure"),
                        _ => ("completed", "error"),
                    };
                    (
                        s(&c["context"]),
                        Check {
                            status: status.into(),
                            conclusion: concl.into(),
                            at: now,
                        },
                    )
                } else {
                    (
                        s(&c["name"]),
                        Check {
                            status: s(&c["status"]).to_ascii_lowercase(),
                            conclusion: s(&c["conclusion"]).to_ascii_lowercase(),
                            at: now,
                        },
                    )
                };
                if !name.is_empty() {
                    self.checks.insert(name, check);
                }
            }
        }
    }

    /// What only the search carries.
    fn take_node_sync_part(&mut self, n: &Value, read_at: i64, now: i64) {
        self.known = true;
        let files: Vec<String> = n["files"]["nodes"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|f| f["path"].as_str().map(str::to_string))
            .take(300)
            .collect();
        if !files.is_empty() {
            self.files = files;
        }
        let (category, severity) = category_of(&self.author, &self.labels, &self.title);
        self.category = category.into();
        self.severity = severity.into();
        // Its timeline: when it left draft, and every review request.
        let mut requests: Vec<RequestEvent> = Vec::new();
        for t in n["timelineItems"]["nodes"].as_array().into_iter().flatten() {
            let at = ts(&t["createdAt"]);
            let who = t["requestedReviewer"]["login"]
                .as_str()
                .map(str::to_string)
                .or_else(|| {
                    t["requestedReviewer"]["slug"]
                        .as_str()
                        .map(|s| format!("{}/{s}", self.org()))
                })
                .unwrap_or_default();
            match t["__typename"].as_str() {
                Some("ReadyForReviewEvent") if self.ready_at == 0 || at < self.ready_at => {
                    self.ready_at = at
                }
                Some("ReviewRequestedEvent") if !who.is_empty() => requests.push(RequestEvent {
                    who,
                    at,
                    removed_at: 0,
                }),
                Some("ReviewRequestRemovedEvent") => {
                    if let Some(r) = requests
                        .iter_mut()
                        .rev()
                        .find(|r| r.who.eq_ignore_ascii_case(&who) && r.removed_at == 0)
                    {
                        r.removed_at = at;
                    }
                }
                _ => {}
            }
        }
        if self.request_log.is_empty() {
            self.request_log = requests;
        }
        if self.ready_at == 0 && !self.draft {
            // Never a draft: ready from its creation.
            self.ready_at = self.created_at;
        }
        // Every review, from GitHub, when no event recorded them.
        if self.review_log.is_empty() {
            let author = self.author.clone();
            let nodes: Vec<Value> = n["reviews"]["nodes"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            self.review_log = review_events(&nodes, &author);
            bounded(&mut self.review_log);
        }
        for p in n["participants"]["nodes"].as_array().into_iter().flatten() {
            let l = login(p);
            if !self.people.contains_key(&l) && !l.is_empty() {
                self.role(&l, "commenter");
            }
        }
        let has = |k: &str| n.get(k).is_some();
        if self.sync_may(Field::ReviewDecision, read_at) && has("reviewDecision") {
            self.review_decision = n["reviewDecision"].as_str().map(str::to_string);
            self.decision_at = read_at;
        }
        if self.sync_may(Field::Conflict, read_at) && has("mergeable") {
            self.conflict = match n["mergeable"].as_str() {
                Some("CONFLICTING") => Some(true),
                Some("MERGEABLE") => Some(false),
                _ => None,
            };
            self.merge_state = n["mergeStateStatus"]
                .as_str()
                .unwrap_or("")
                .to_ascii_lowercase();
        }
        if self.sync_may(Field::AutoMerge, read_at) && has("autoMergeRequest") {
            self.auto_merge = !n["autoMergeRequest"].is_null();
        }
        if self.sync_may(Field::Queue, read_at) && has("isInMergeQueue") {
            self.in_queue = n["isInMergeQueue"].as_bool().unwrap_or(false);
        }
        let rule = &n["baseRef"]["branchProtectionRule"];
        if rule.is_object() {
            self.approvals_required =
                rule["requiredApprovingReviewCount"].as_u64().unwrap_or(0) as u32;
            self.codeowners_required = rule["requiresCodeOwnerReviews"].as_bool().unwrap_or(false);
            self.threads_required = rule["requiresConversationResolution"]
                .as_bool()
                .unwrap_or(false);
            self.required_checks = rule["requiredStatusCheckContexts"]
                .as_array()
                .into_iter()
                .flatten()
                .map(s)
                .collect();
        }
        let threads = &n["reviewThreads"];
        if !has("reviewThreads") {
            // Refused: the conversations are unknown, never "none open".
            self.threads_partial = true;
            self.synced_at = now;
            return;
        }
        let mut open = 0;
        let mut authors = Vec::new();
        for t in threads["nodes"].as_array().into_iter().flatten() {
            if t["isResolved"].as_bool() == Some(false) {
                open += 1;
                let a = login(&t["comments"]["nodes"][0]["author"]);
                push_unique(&mut authors, &a);
            }
        }
        self.open_threads = open;
        self.thread_authors = authors;
        self.threads_partial = threads["pageInfo"]["hasNextPage"].as_bool() == Some(true);
        self.synced_at = now;
    }

    /// The facts the needs function reads, from this record alone; the
    /// reader adds CoderHelm's run, its reviewer and stacked pull requests.
    pub fn facts(&self) -> Facts {
        let head = &self.head_sha;
        let mut changes = Vec::new();
        let mut approved = Vec::new();
        for (who, r) in &self.reviews {
            match r.state.as_str() {
                "CHANGES_REQUESTED" => changes.push(who.clone()),
                // An approval of an older commit counts when GitHub's own
                // decision keeps it, or it is on the head.
                "APPROVED"
                    if &r.sha == head || self.review_decision.as_deref() == Some("APPROVED") =>
                {
                    approved.push(who.clone())
                }
                _ => {}
            }
        }
        let pushed_since = !changes.is_empty()
            && self.reviews.iter().any(|(_, r)| {
                r.state == "CHANGES_REQUESTED" && !r.sha.is_empty() && &r.sha != head
            });
        let mut checks = pr_needs::Checks {
            known: !self.checks.is_empty() && self.checks_sha == *head,
            required: self.required_checks.clone(),
            ..Default::default()
        };
        if checks.known {
            for (name, c) in &self.checks {
                let name = name.trim_start_matches("suite:").to_string();
                checks.total += 1;
                if c.running() {
                    checks.running.push(name);
                } else if c.failed() {
                    checks.failed.push(name);
                } else {
                    checks.passed += 1;
                }
            }
        }
        // A required check not reported yet is still to run, unless the
        // sync's list was cut short: then it may be among the checks it
        // didn't read, and the checks are not known.
        if checks.known {
            for r in &self.required_checks {
                if !self.checks.keys().any(|k| k.eq_ignore_ascii_case(r)) {
                    if self.checks_partial {
                        checks.known = false;
                        break;
                    }
                    checks.total += 1;
                    checks.running.push(r.clone());
                }
            }
        }
        let blocked = self.merge_state == "blocked";
        Facts {
            known: self.known,
            merged: self.status == "merged",
            closed: self.status == "closed",
            draft: self.draft,
            head: head.clone(),
            base: self.base_ref.clone(),
            author: self.author.clone(),
            author_is_coderhelm: self.author_is_coderhelm(),
            merged_by: self.merged_by.clone(),
            in_queue: self.in_queue,
            left_queue: self.left_queue.clone(),
            coderhelm_verdict: self.coderhelm_verdict.clone(),
            conflict: self.conflict,
            checks,
            review_decision: self.review_decision.clone(),
            changes_requested_by: changes,
            pushed_since_changes: pushed_since,
            approved_by: approved,
            requested: self
                .requested
                .iter()
                .filter(|p| !is_coderhelm(p))
                .cloned()
                .collect(),
            requested_teams: self.requested_teams.clone(),
            approvals_required: self.approvals_required,
            codeowners_required: self.codeowners_required,
            threads_required: self.threads_required,
            open_threads: self.open_threads,
            thread_authors: self.thread_authors.clone(),
            threads_unread: self.threads_partial,
            auto_merge: self.auto_merge,
            blocked_by_rules: blocked,
            since: self.spans.last().map(|s| s.from).unwrap_or(self.created_at),
            ..Default::default()
        }
    }

    /// Record the decision on the wait ledger: a new span when the step or
    /// who holds it changed. Returns whether it changed.
    pub fn note_needs(&mut self, n: &Needs, now: i64) -> bool {
        let who = n
            .next
            .from
            .first()
            .cloned()
            .unwrap_or_else(|| pr_needs::NOBODY.to_string());
        let state = n.state.code().to_string();
        if self
            .spans
            .last()
            .is_some_and(|s| s.who == who && s.state == state)
        {
            return false;
        }
        let from = if self.spans.is_empty() && self.created_at > 0 {
            self.created_at.min(now)
        } else {
            now
        };
        self.spans.push(Span {
            who,
            state,
            from,
            turn: n.turn.code().to_string(),
        });
        if self.spans.len() > MAX_SPANS {
            let cut = self.spans.len() - MAX_SPANS;
            self.spans.drain(..cut);
        }
        true
    }

    /// When someone last worked on it: a person's push, comment or review,
    /// or CoderHelm's push or review. CoderHelm's comments and labels don't
    /// count (its "this went stale" note is one of them), and neither do
    /// other bots or checks. Its creation when there was nothing since.
    pub fn last_touched_at(&self) -> i64 {
        let coderhelm = self
            .events
            .iter()
            .filter(|e| e.actor == "coderhelm" && matches!(e.kind.as_str(), "pushed" | "review"))
            .map(|e| e.at)
            .max()
            .unwrap_or(0);
        self.last_author_action_at
            .max(self.last_reviewer_action_at)
            .max(coderhelm)
            .max(self.first_human_review_at().unwrap_or(0))
            .max(self.ready_or_created())
            .max(self.created_at)
    }

    /// Whether nobody has worked on it for `secs`. GitHub's own "updated"
    /// time is newer than anything recorded when something happened that
    /// CoderHelm didn't see: it is then not said to be quiet.
    pub fn quiet_for(&self, secs: i64, now: i64) -> bool {
        let touched = self.last_touched_at();
        let seen = self
            .events
            .last()
            .map(|e| e.at)
            .unwrap_or(0)
            .max(self.last_bot_event_at)
            .max(touched);
        let unseen = if self.updated_at > seen + 3_600 {
            self.updated_at
        } else {
            0
        };
        touched > 0 && now - touched.max(unseen) >= secs
    }

    /// When the record expires: never while open.
    pub fn ttl(&self) -> Option<i64> {
        (!self.is_open()).then(|| self.closed_at.max(self.event_at) + CLOSED_KEEP_SECS)
    }
}

/// Totals of the wait ledger: seconds each holder held the turn, up to
/// `now` (or when it closed), largest first.
pub fn ledger_totals(spans: &[Span], end: i64) -> Vec<(String, i64)> {
    let mut by: BTreeMap<String, i64> = BTreeMap::new();
    for (i, s) in spans.iter().enumerate() {
        let to = spans.get(i + 1).map(|n| n.from).unwrap_or(end);
        *by.entry(s.who.clone()).or_default() += (to - s.from).max(0);
    }
    let mut out: Vec<(String, i64)> = by.into_iter().collect();
    out.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    out
}

/// The sync's search: open pull requests of one owner, newest first, with
/// everything the needs function reads. `$q` is the search, `$after` the
/// page cursor.
pub const SEARCH_QUERY: &str = "query($q: String!, $after: String, $first: Int!) {
  search(type: ISSUE, query: $q, first: $first, after: $after) {
    issueCount
    pageInfo { hasNextPage endCursor }
    nodes {
      ... on PullRequest {
        number title url state isDraft createdAt updatedAt additions deletions
        headRefName headRefOid baseRefName reviewDecision mergeable mergeStateStatus
        headRepository { nameWithOwner }
        isInMergeQueue
        repository { nameWithOwner }
        author { login __typename }
        autoMergeRequest { enabledAt }
        labels(first: 20) { nodes { name } }
        reviewRequests(first: 20) { nodes { requestedReviewer { ... on User { login } ... on Team { slug } } } }
        mergedAt closedAt mergedBy { login __typename }
        files(first: 100) { nodes { path } }
        latestOpinionatedReviews(first: 20) { nodes { state submittedAt author { login __typename } commit { oid } } }
        reviews(first: 40) { nodes { state submittedAt body author { login __typename } commit { oid } } }
        timelineItems(first: 40, itemTypes: [READY_FOR_REVIEW_EVENT, REVIEW_REQUESTED_EVENT, REVIEW_REQUEST_REMOVED_EVENT]) { nodes { __typename ... on ReadyForReviewEvent { createdAt } ... on ReviewRequestedEvent { createdAt requestedReviewer { ... on User { login } ... on Team { slug } } } ... on ReviewRequestRemovedEvent { createdAt requestedReviewer { ... on User { login } ... on Team { slug } } } } }
        participants(first: 20) { nodes { login } }
        reviewThreads(first: 100) { pageInfo { hasNextPage } nodes { isResolved comments(first: 1) { nodes { author { login } } } } }
        baseRef { branchProtectionRule { requiredApprovingReviewCount requiresCodeOwnerReviews requiresConversationResolution requiredStatusCheckContexts } }
        commits(last: 1) { nodes { commit { statusCheckRollup { contexts(first: 100) { pageInfo { hasNextPage } nodes { __typename ... on CheckRun { name status conclusion } ... on StatusContext { context state } } } } } } }
      }
    }
  }
}";

/// Pure: [`SEARCH_QUERY`] without the pull request fields in `omit` (by
/// their name in the answer): the fields GitHub refused this installation
/// are left out of its next pages, so a refused field that would null the
/// whole node never costs a pull request.
pub fn search_query(omit: &std::collections::BTreeSet<String>) -> String {
    if omit.is_empty() {
        return SEARCH_QUERY.to_string();
    }
    // A review's commit refused (it needs the repository's contents) leaves
    // the review itself: only its commit is left out of the next pages.
    let no_commit = |line: &str| -> String {
        let t = line.trim_start();
        let first = t.split(['(', ' ']).next().unwrap_or("");
        // Either review list's commit refused is the same cause: both go.
        let reviews = matches!(first, "reviews" | "latestOpinionatedReviews");
        if reviews
            && (omit.contains("reviews.commit") || omit.contains("latestOpinionatedReviews.commit"))
        {
            line.replace(" commit { oid }", "")
        } else {
            line.to_string()
        }
    };
    let mut out = Vec::new();
    let mut inside = false;
    for line in SEARCH_QUERY.lines() {
        let t = line.trim_start();
        if t.starts_with("... on PullRequest") {
            inside = true;
            out.push(line.to_string());
            continue;
        }
        if !inside || t == "}" {
            if t == "}" {
                inside = false;
            }
            out.push(line.to_string());
            continue;
        }
        let first = t.split([' ', '(', '{']).next().unwrap_or("");
        if t.contains('{') || t.contains('(') {
            if !omit.contains(first) {
                out.push(no_commit(line));
            }
        } else {
            let indent = &line[..line.len() - t.len()];
            let kept: Vec<&str> = t
                .split_whitespace()
                .filter(|f| !omit.contains(*f))
                .collect();
            if !kept.is_empty() {
                out.push(format!("{indent}{}", kept.join(" ")));
            }
        }
    }
    out.join("\n")
}

/// Pure: a GraphQL answer as its data and its errors. GitHub answers a
/// field the installation's permissions don't cover with null and a
/// `FORBIDDEN` error ("Resource not accessible by integration") beside the
/// rest of the data; that is a partial answer, not a failed one. Only an
/// answer with no data is an error.
pub fn split_graphql(v: Value) -> Result<(Value, Vec<Value>), String> {
    let errors: Vec<Value> = v["errors"].as_array().cloned().unwrap_or_default();
    let data = v["data"].clone();
    if data.is_null()
        || data
            .as_object()
            .is_some_and(|o| o.values().all(Value::is_null))
    {
        let msg: Vec<&str> = errors
            .iter()
            .filter_map(|e| e["message"].as_str())
            .collect();
        return Err(if msg.is_empty() {
            "GitHub answered with no data".into()
        } else {
            msg.join("; ")
        });
    }
    Ok((data, errors))
}

/// Takes out of the search's nodes each field GitHub refused (its error's
/// path, `search.nodes.<i>.<field>`), so the field reads as absent, which
/// [`PrRecord::apply_node`] keeps as it was, rather than as null, which
/// would read as empty. Returns the refused fields by name, for the log.
///
/// An error deeper inside the reviews (`reviews.nodes.<k>.commit`: a
/// review's commit needs the repository's contents) takes out only that
/// leaf and is named `reviews.commit`: the reviews themselves, who and what
/// and when, were answered and stay.
pub fn strip_refused(data: &mut Value, errors: &[Value]) -> std::collections::BTreeSet<String> {
    let mut refused = std::collections::BTreeSet::new();
    for e in errors {
        let Some(path) = e["path"].as_array() else {
            continue;
        };
        let at = |i: usize| path.get(i);
        if at(0).and_then(Value::as_str) != Some("search")
            || at(1).and_then(Value::as_str) != Some("nodes")
        {
            continue;
        }
        let (Some(i), Some(field)) = (at(2).and_then(Value::as_u64), at(3).and_then(Value::as_str))
        else {
            continue;
        };
        let Some(node) = data["search"]["nodes"]
            .get_mut(i as usize)
            .and_then(Value::as_object_mut)
        else {
            continue;
        };
        let review_leaf = matches!(field, "reviews" | "latestOpinionatedReviews")
            && path.len() == 7
            && at(4).and_then(Value::as_str) == Some("nodes")
            && at(6).and_then(Value::as_str) == Some("commit");
        if review_leaf {
            if let Some(k) = at(5).and_then(Value::as_u64) {
                if let Some(rv) = node
                    .get_mut(field)
                    .and_then(|f| f["nodes"].get_mut(k as usize))
                    .and_then(Value::as_object_mut)
                {
                    rv.remove("commit");
                }
                refused.insert(format!("{field}.commit"));
                continue;
            }
        }
        node.remove(field);
        refused.insert(field.to_string());
    }
    refused
}

/// Pure: the review log of a pull request from its reviews as nodes (the
/// search's `reviews.nodes`, or [`rest_reviews_nodes`]), oldest first: a
/// review by a person other than the author is a human's; every bot's, and
/// the author's own, is not.
pub fn review_events(nodes: &[Value], author: &str) -> Vec<ReviewEvent> {
    let mut log = Vec::new();
    for r in nodes {
        let who = login(&r["author"]);
        // A review not yet submitted (pending) is nobody's yet.
        if who.is_empty() || ts(&r["submittedAt"]) == 0 {
            continue;
        }
        log.push(ReviewEvent {
            human: !is_bot(&who) && !who.eq_ignore_ascii_case(author),
            state: s(&r["state"]),
            sha: s(&r["commit"]["oid"]),
            at: ts(&r["submittedAt"]),
            has_body: r["body"].as_str().is_some_and(|b| !b.trim().is_empty()),
            who,
        });
    }
    log.sort_by_key(|r| r.at);
    log
}

/// Pure: GitHub's REST list of a pull request's reviews
/// (`GET /pulls/{n}/reviews`, which the Pull requests permission covers) as
/// the two nodes the search would have given: `reviews` (every submitted
/// review) and `latestOpinionatedReviews` (each reviewer's latest review
/// that took a side: approved or asked for changes; a dismissed review is
/// no longer one, as GitHub's own list has it).
pub fn rest_reviews_nodes(reviews: &[Value]) -> (Value, Value) {
    let mut all: Vec<Value> = Vec::new();
    for r in reviews {
        let at = s(&r["submitted_at"]);
        let Some(user) = r["user"].as_object().filter(|u| u.contains_key("login")) else {
            continue;
        };
        if at.is_empty() || r["state"].as_str() == Some("PENDING") {
            continue;
        }
        all.push(json_node(&[
            ("state", r["state"].clone()),
            ("submittedAt", Value::String(at)),
            ("body", r["body"].clone()),
            ("author", Value::Object(user.clone())),
            ("commit", json_node(&[("oid", r["commit_id"].clone())])),
        ]));
    }
    all.sort_by_key(|r| ts(&r["submittedAt"]));
    let mut latest: BTreeMap<String, &Value> = BTreeMap::new();
    for r in &all {
        if matches!(
            r["state"].as_str(),
            Some("APPROVED") | Some("CHANGES_REQUESTED")
        ) {
            latest.insert(login(&r["author"]).to_ascii_lowercase(), r);
        }
    }
    let latest: Vec<Value> = latest.into_values().cloned().collect();
    (
        json_node(&[("nodes", Value::Array(all))]),
        json_node(&[("nodes", Value::Array(latest))]),
    )
}

fn json_node(kv: &[(&str, Value)]) -> Value {
    Value::Object(kv.iter().map(|(k, v)| (k.to_string(), v.clone())).collect())
}

/// Puts a head's checks, as REST gives them (`check-runs` and the combined
/// `status`), into `node` in the shape of the search's `commits` field.
/// False (nothing put) when neither could be read: the checks are then
/// unknown, never none. When only one of the two was read the node is
/// marked partial and the record keeps the checks unread.
pub fn fill_checks(node: &mut Value, runs: Option<&Value>, status: Option<&Value>) -> bool {
    let Some(commits) = rest_checks_node(runs, status) else {
        return false;
    };
    node["commits"] = commits;
    if runs.is_none() || status.is_none() {
        node["_rest"]["checks_partial"] = Value::Bool(true);
    }
    true
}

/// Pure: a head's checks as REST gives them, in the search's shape. None
/// when neither read is present.
pub fn rest_checks_node(runs: Option<&Value>, status: Option<&Value>) -> Option<Value> {
    if runs.is_none() && status.is_none() {
        return None;
    }
    let mut nodes: Vec<Value> = Vec::new();
    let mut partial = false;
    if let Some(r) = runs {
        let list = r["check_runs"].as_array().cloned().unwrap_or_default();
        partial = r["total_count"].as_u64().unwrap_or(0) as usize > list.len();
        for c in list {
            nodes.push(json_node(&[
                ("__typename", Value::String("CheckRun".into())),
                ("name", c["name"].clone()),
                ("status", c["status"].clone()),
                ("conclusion", c["conclusion"].clone()),
            ]));
        }
    }
    if let Some(st) = status {
        for c in st["statuses"].as_array().into_iter().flatten() {
            nodes.push(json_node(&[
                ("__typename", Value::String("StatusContext".into())),
                ("context", c["context"].clone()),
                ("state", Value::String(s(&c["state"]).to_ascii_uppercase())),
            ]));
        }
    }
    let contexts = json_node(&[
        (
            "pageInfo",
            json_node(&[("hasNextPage", Value::Bool(partial))]),
        ),
        ("nodes", Value::Array(nodes)),
    ]);
    let rollup = json_node(&[("contexts", contexts)]);
    let commit = json_node(&[("statusCheckRollup", rollup)]);
    Some(json_node(&[(
        "nodes",
        Value::Array(vec![json_node(&[("commit", commit)])]),
    )]))
}

/// Pure: a base branch's protection as REST gives it
/// (`GET /branches/{b}/protection`, which needs the Administration
/// permission) in the shape of the search's `baseRef`. `Some(Null)` is a
/// branch with no protection (GitHub's 404 "Branch not protected"): a read
/// that says there is no rule. None (not given) is not that: it is unknown.
pub fn rest_protection_node(protection: &Value) -> Value {
    if protection.is_null() {
        return json_node(&[("branchProtectionRule", Value::Null)]);
    }
    let rev = &protection["required_pull_request_reviews"];
    let contexts: Vec<Value> = protection["required_status_checks"]["checks"]
        .as_array()
        .map(|c| c.iter().map(|x| x["context"].clone()).collect())
        .filter(|c: &Vec<Value>| !c.is_empty())
        .or_else(|| {
            protection["required_status_checks"]["contexts"]
                .as_array()
                .cloned()
        })
        .unwrap_or_default();
    json_node(&[(
        "branchProtectionRule",
        json_node(&[
            (
                "requiredApprovingReviewCount",
                rev["required_approving_review_count"].clone(),
            ),
            (
                "requiresCodeOwnerReviews",
                rev["require_code_owner_reviews"].clone(),
            ),
            (
                "requiresConversationResolution",
                protection["required_conversation_resolution"]["enabled"].clone(),
            ),
            ("requiredStatusCheckContexts", Value::Array(contexts)),
        ]),
    )])
}

/// Which parts of a search node came without what the record needs, by
/// name: `reviews` (who reviewed), `review_shas` (the reviews are there, the
/// commits they were on are not), `checks` and `rules`. The sync fills each
/// from REST.
pub fn node_lacks(n: &Value) -> Vec<&'static str> {
    let has = |k: &str| n.get(k).is_some();
    let mut v = Vec::new();
    if !(has("latestOpinionatedReviews") && has("reviews")) {
        v.push("reviews");
    } else {
        let bare = |k: &str| {
            n[k]["nodes"]
                .as_array()
                .is_some_and(|r| r.iter().any(|x| x.get("commit").is_none()))
        };
        if bare("reviews") || bare("latestOpinionatedReviews") {
            v.push("review_shas");
        }
    }
    if !has("commits") {
        v.push("checks");
    }
    if !has("baseRef") {
        v.push("rules");
    }
    v
}

/// Pure: what a GraphQL error of the search says, for the log and the page:
/// `permission` (GitHub's FORBIDDEN, "Resource not accessible by
/// integration"), `timeout` (a read too heavy for GitHub to finish) or
/// `other`.
pub fn error_kind(e: &Value) -> &'static str {
    let ty = e["type"].as_str().unwrap_or("").to_ascii_uppercase();
    let msg = e["message"].as_str().unwrap_or("").to_ascii_lowercase();
    if ty == "FORBIDDEN" || msg.contains("not accessible by integration") {
        "permission"
    } else if ty.contains("TIMEOUT")
        || ty == "RESOURCE_LIMITS"
        || msg.contains("timeout")
        || msg.contains("timed out")
    {
        "timeout"
    } else {
        "other"
    }
}

/// Pages of [`SEARCH_QUERY`] one sync reads per owner at most (30 pull
/// requests a page): the bound of one owner's sync.
pub const MAX_PAGES: u32 = 10;

/// The search for an owner's pull requests closed or merged between two
/// days (`YYYY-MM-DD`, inclusive): the history backfill, a month at a time
/// so no window passes the search's 1,000 results.
pub fn closed_search_text(owner: &str, org: bool, from: &str, to: &str) -> String {
    let q = if org { "org" } else { "user" };
    format!("is:pr is:closed {q}:{owner} closed:{from}..{to} sort:updated-desc")
}

/// The search for an owner's open pull requests.
pub fn search_text(owner: &str, org: bool) -> String {
    let q = if org { "org" } else { "user" };
    format!("is:pr is:open archived:false {q}:{owner} sort:updated-desc")
}

// ─── Storage ────────────────────────────────────────────────────────────────

type Err = Box<dyn std::error::Error + Send + Sync>;
pub type Item = std::collections::HashMap<String, AttributeValue>;

/// The record in `item`, with its version.
pub fn from_item(item: &Item) -> Option<(PrRecord, i64)> {
    let doc = item.get("doc")?.as_s().ok()?;
    let rec: PrRecord = serde_json::from_str(doc).ok()?;
    let ver = item
        .get("ver")
        .and_then(|v| v.as_n().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    Some((rec, ver))
}

/// Read one record.
/// One settings item of the team (consistent read), the one read every
/// record, pointer, history row and backfill progress goes through.
pub async fn get_item(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    sk: &str,
) -> Result<Option<Item>, Err> {
    let out = dynamo
        .get_item()
        .table_name(table)
        .key("pk", AttributeValue::S(team_id.into()))
        .key("sk", AttributeValue::S(sk.into()))
        .consistent_read(true)
        .send()
        .await?;
    Ok(out.item().cloned())
}

/// The JSON body (`doc`) of a team's settings item.
pub async fn get_doc<T: serde::de::DeserializeOwned>(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    sk: &str,
) -> Result<Option<T>, Err> {
    Ok(get_item(dynamo, table, team_id, sk)
        .await?
        .as_ref()
        .and_then(|i| i.get("doc"))
        .and_then(|v| v.as_s().ok())
        .and_then(|d| serde_json::from_str(d).ok()))
}

/// The settings-table row of a team's first read of its pull requests.
pub const FIRST_READ_SK: &str = "PRFIRST";
/// How long an ask for the first read holds before the page may ask again
/// (a lost message, or the budget held the read part way).
pub const FIRST_READ_RETRY_SECS: i64 = 600;

/// A team's first read of every open pull request in the repositories the
/// installation can see: asked by the pull requests page when it finds the
/// read never finished, written by the worker as each organization's search
/// is read to its end, so the page can say how far it is.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct FirstRead {
    pub asked_at: i64,
    pub repos_total: u32,
    pub repos_read: u32,
    pub done: bool,
    pub updated_at: i64,
    /// Why it ended with nothing read, in words the page shows ("no
    /// repositories to read", "GitHub is not connected"); empty when it read.
    pub outcome: String,
}

/// The first read's ending when the team has no repositories stored.
pub const NO_REPOSITORIES: &str = "no repositories to read";
/// The first read's ending when CoderHelm can't reach the team's GitHub.
pub const NOT_CONNECTED: &str = "GitHub is not connected";
/// The first read's ending when GitHub refuses the search for want of the
/// app's permission in every organization: a setting a person changes.
pub const NO_PERMISSION: &str =
    "GitHub refused to list pull requests: give the CoderHelm app read access to pull requests";

/// Pure: GitHub refused for want of the app's permission ("Resource not
/// accessible by integration", or a 403 that isn't a rate limit): an answer
/// a person acts on, not a failure to retry or warn about.
pub fn is_refusal(error: &str) -> bool {
    let lower = error.to_ascii_lowercase();
    lower.contains("resource not accessible by integration")
        || (error.contains("(403 Forbidden)") && !lower.contains("rate limit"))
}

impl FirstRead {
    /// A read that ended with nothing to read: done, so the page says why
    /// and stops asking, rather than reading forever.
    pub fn ended(why: &str, now: i64) -> FirstRead {
        FirstRead {
            asked_at: now,
            done: true,
            updated_at: now,
            outcome: why.to_string(),
            ..Default::default()
        }
    }

    /// What the API answers: `reading` until the read finished, and why it
    /// ended with nothing read when it did.
    pub fn json(&self) -> Value {
        serde_json::json!({
            "reading": !self.done,
            "repos_read": self.repos_read.min(self.repos_total),
            "repos_total": self.repos_total,
            "done": self.done,
            "outcome": (!self.outcome.is_empty()).then_some(&self.outcome),
        })
    }
}

/// Pure: a search page GitHub answered whole: no pull request came back
/// null, and every error names one field of one node (a refused field,
/// already taken out by [`strip_refused`], its node kept). Anything else
/// means pull requests may be missing from the page, so the listing is not
/// complete and nothing may be pruned from it.
pub fn page_whole(data: &Value, errors: &[Value]) -> bool {
    let nulls = data["search"]["nodes"]
        .as_array()
        .is_some_and(|n| n.iter().any(Value::is_null));
    let unexplained = errors.iter().any(|e| {
        let p = e["path"].as_array();
        !p.is_some_and(|p| {
            p.len() >= 4 && p[0] == "search" && p[1] == "nodes" && p[2].is_u64() && p[3].is_string()
        })
    });
    !nulls && !unexplained
}

/// Pure: the page should ask for the first read now: it never finished, and
/// no ask or progress is newer than [`FIRST_READ_RETRY_SECS`].
pub fn first_read_due(f: Option<&FirstRead>, now: i64) -> bool {
    match f {
        None => true,
        Some(f) => !f.done && now - f.asked_at.max(f.updated_at) >= FIRST_READ_RETRY_SECS,
    }
}

pub async fn load_first_read(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
) -> Result<Option<FirstRead>, Err> {
    get_doc(dynamo, table, team_id, FIRST_READ_SK).await
}

/// Claim the ask: a conditional write that only one caller wins per
/// [`FIRST_READ_RETRY_SECS`], so two pages (or two gateways) never ask
/// twice. True when this caller should send the read.
pub async fn claim_first_read(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    prev: Option<&FirstRead>,
    now: i64,
) -> Result<bool, Err> {
    let mut f = prev.cloned().unwrap_or_default();
    f.asked_at = now;
    let r = dynamo
        .put_item()
        .table_name(table)
        .item("pk", AttributeValue::S(team_id.into()))
        .item("sk", AttributeValue::S(FIRST_READ_SK.into()))
        .item("doc", AttributeValue::S(serde_json::to_string(&f)?))
        .item("touched", AttributeValue::N(now.to_string()))
        .item("done", AttributeValue::Bool(false))
        .condition_expression("attribute_not_exists(sk) OR (done = :no AND touched < :cut)")
        .expression_attribute_values(":no", AttributeValue::Bool(false))
        .expression_attribute_values(
            ":cut",
            AttributeValue::N((now - FIRST_READ_RETRY_SECS + 1).to_string()),
        )
        .send()
        .await;
    match r {
        Ok(_) => Ok(true),
        Err(e)
            if e.as_service_error()
                .is_some_and(|s| s.is_conditional_check_failed_exception()) =>
        {
            Ok(false)
        }
        Err(e) => Err(e.into()),
    }
}

/// The worker's progress on the first read.
pub async fn save_first_read(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    f: &FirstRead,
) -> Result<(), Err> {
    dynamo
        .put_item()
        .table_name(table)
        .item("pk", AttributeValue::S(team_id.into()))
        .item("sk", AttributeValue::S(FIRST_READ_SK.into()))
        .item("doc", AttributeValue::S(serde_json::to_string(f)?))
        .item(
            "touched",
            AttributeValue::N(f.updated_at.max(f.asked_at).to_string()),
        )
        .item("done", AttributeValue::Bool(f.done))
        .send()
        .await?;
    Ok(())
}

pub async fn load(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    repo: &str,
    number: u64,
) -> Result<Option<(PrRecord, i64)>, Err> {
    Ok(get_item(dynamo, table, team_id, &record_sk(repo, number))
        .await?
        .as_ref()
        .and_then(from_item))
}

/// Write a record when its version is still `ver` (0: not there yet).
/// False when another writer got there first.
async fn put(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    rec: &PrRecord,
    needs: &Needs,
    ver: i64,
) -> Result<bool, Err> {
    let mut req = dynamo
        .put_item()
        .table_name(table)
        .item("pk", AttributeValue::S(team_id.into()))
        .item("sk", AttributeValue::S(record_sk(&rec.repo, rec.number)))
        .item("doc", AttributeValue::S(serde_json::to_string(rec)?))
        .item("ver", AttributeValue::N((ver + 1).to_string()))
        .item("repo", AttributeValue::S(rec.repo.clone()))
        .item("status", AttributeValue::S(rec.status.clone()))
        .item("state", AttributeValue::S(needs.state.code().into()))
        .item("turn", AttributeValue::S(needs.turn.code().into()));
    if let Some(t) = rec.ttl() {
        req = req.item("ttl", AttributeValue::N(t.to_string()));
    }
    req = if ver == 0 {
        req.condition_expression("attribute_not_exists(sk)")
    } else {
        req.condition_expression("ver = :v")
            .expression_attribute_values(":v", AttributeValue::N(ver.to_string()))
    };
    match req.send().await {
        Ok(_) => Ok(true),
        Err(e) => {
            let lost = e
                .as_service_error()
                .is_some_and(|s| s.is_conditional_check_failed_exception());
            if lost {
                Ok(false)
            } else {
                Err(e.into())
            }
        }
    }
}

/// Read, change and write one record, again from a fresh read when
/// another writer got there first (a few times). `change` returns false to
/// write nothing.
pub async fn update<F>(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    repo: &str,
    number: u64,
    now: i64,
    mut change: F,
) -> Result<Option<PrRecord>, Err>
where
    F: FnMut(&mut PrRecord) -> bool,
{
    for _ in 0..4 {
        let (mut rec, ver) = load(dynamo, table, team_id, repo, number)
            .await?
            .unwrap_or_else(|| (PrRecord::new(repo, number), 0));
        if !change(&mut rec) {
            return Ok(None);
        }
        let needs = pr_needs::decide(repo, &rec.facts());
        rec.note_needs(&needs, now);
        if put(dynamo, table, team_id, &rec, &needs, ver).await? {
            return Ok(Some(rec));
        }
    }
    Err("the pull request's record kept changing under this write".into())
}

/// Remove a record (the sync found it no longer open).
pub async fn delete(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    repo: &str,
    number: u64,
) -> Result<(), Err> {
    dynamo
        .delete_item()
        .table_name(table)
        .key("pk", AttributeValue::S(team_id.into()))
        .key("sk", AttributeValue::S(record_sk(repo, number)))
        .send()
        .await?;
    Ok(())
}

/// Point a head commit and a branch at their pull request.
pub async fn point(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    rec: &PrRecord,
    now: i64,
) -> Result<(), Err> {
    let base = format!("{}#{:06}", rec.base_ref, rec.number);
    for sk in [
        (!rec.head_sha.is_empty()).then(|| pointer_sk(Pointer::Head, &rec.repo, &rec.head_sha)),
        (!rec.head_ref.is_empty()).then(|| pointer_sk(Pointer::Ref, &rec.repo, &rec.head_ref)),
        (!rec.base_ref.is_empty() && rec.is_open())
            .then(|| pointer_sk(Pointer::Base, &rec.repo, &base)),
    ]
    .into_iter()
    .flatten()
    {
        dynamo
            .put_item()
            .table_name(table)
            .item("pk", AttributeValue::S(team_id.into()))
            .item("sk", AttributeValue::S(sk))
            .item("pr_number", AttributeValue::N(rec.number.to_string()))
            .item(
                "ttl",
                AttributeValue::N((now + POINTER_KEEP_SECS).to_string()),
            )
            .send()
            .await?;
    }
    Ok(())
}

/// The pull request a pointer names.
pub async fn pointed(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    sk: &str,
) -> Result<Option<u64>, Err> {
    Ok(get_item(dynamo, table, team_id, sk)
        .await?
        .as_ref()
        .and_then(|i| i.get("pr_number"))
        .and_then(|v| v.as_n().ok())
        .and_then(|v| v.parse().ok()))
}

/// The open pull requests a base-branch pointer names: those based on
/// `branch` in `repo` (pointers outlive a base change by up to their
/// expiry; the record's own base decides).
pub async fn based_on(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    repo: &str,
    branch: &str,
) -> Result<Vec<u64>, Err> {
    let prefix = pointer_sk(Pointer::Base, repo, &format!("{branch}#"));
    let out = dynamo
        .query()
        .table_name(table)
        .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
        .expression_attribute_values(":pk", AttributeValue::S(team_id.into()))
        .expression_attribute_values(":p", AttributeValue::S(prefix))
        .projection_expression("pr_number")
        .limit(200)
        .send()
        .await?;
    Ok(out
        .items()
        .iter()
        .filter_map(|i| i.get("pr_number"))
        .filter_map(|v| v.as_n().ok())
        .filter_map(|v| v.parse().ok())
        .collect())
}

/// Every record of a team (one query, paged).
pub async fn all(dynamo: &DynamoClient, table: &str, team_id: &str) -> Result<Vec<PrRecord>, Err> {
    let mut out = Vec::new();
    let mut start: Option<Item> = None;
    loop {
        let page = dynamo
            .query()
            .table_name(table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", AttributeValue::S(team_id.into()))
            .expression_attribute_values(":p", AttributeValue::S(SK_PREFIX.into()))
            .set_exclusive_start_key(start)
            .send()
            .await?;
        let now = chrono::Utc::now().timestamp();
        for item in page.items() {
            // DynamoDB deletes expired items late.
            let expired = item
                .get("ttl")
                .and_then(|v| v.as_n().ok())
                .and_then(|v| v.parse::<i64>().ok())
                .is_some_and(|t| t < now);
            if expired {
                continue;
            }
            if let Some((rec, _)) = from_item(item) {
                out.push(rec);
            }
        }
        start = page.last_evaluated_key().cloned();
        if start.is_none() {
            return Ok(out);
        }
    }
}

/// The pull requests one webhook is about, in `repo`: `None` when the
/// event names none directly (a `status` or `push`: found by pointer).
pub fn event_prs(event_type: &str, payload: &Value) -> Option<Vec<u64>> {
    let one = |v: &Value| v.as_u64().map(|n| vec![n]);
    match event_type {
        "pull_request" | "pull_request_review" | "pull_request_review_comment" => {
            one(&payload["pull_request"]["number"])
        }
        "issue_comment" => payload["issue"]["pull_request"]
            .is_object()
            .then(|| one(&payload["issue"]["number"]))
            .flatten(),
        "check_run" => Some(
            payload["check_run"]["pull_requests"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|p| p["number"].as_u64())
                .take(5)
                .collect(),
        ),
        "check_suite" => Some(
            payload["check_suite"]["pull_requests"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|p| p["number"].as_u64())
                .take(5)
                .collect(),
        ),
        _ => None,
    }
}

/// When `r` is CoderHelm's approval by risk: its newest review of the code
/// itself that took a side (`Some(None)`: there is none). `None` for any
/// other review.
fn own_review_before_risk<'a>(n: &'a Value, r: &Value) -> Option<Option<&'a Value>> {
    let all = || n["reviews"]["nodes"].as_array().into_iter().flatten();
    let own = |x: &Value| is_coderhelm(&login(&x["author"]));
    let risk = |x: &Value| {
        own(x) && crate::approval_risk::is_risk_approval(x["body"].as_str().unwrap_or(""))
    };
    if !own(r) || !all().any(|x| risk(x) && x["submittedAt"] == r["submittedAt"]) {
        return None;
    }
    Some(
        all()
            .filter(|x| own(x) && !risk(x))
            .filter(|x| matches!(x["state"].as_str(), Some("APPROVED" | "CHANGES_REQUESTED")))
            .max_by_key(|x| ts(&x["submittedAt"])),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// CoderHelm's approval by risk never reads as its review of the code.
    #[test]
    fn an_approval_by_risk_is_not_a_verdict() {
        let own = |state: &str, at: &str, body: &str| json!({"state": state, "submittedAt": at, "body": body, "author": {"login": "coderhelm", "__typename": "Bot"}, "commit": {"oid": "a"}});
        let first = own("CHANGES_REQUESTED", "2026-01-05T09:00:00Z", "A bug.");
        let risk = own(
            "APPROVED",
            "2026-01-05T10:00:00Z",
            crate::approval_risk::MARKER,
        );
        let of = |all: Value, latest: &Value| {
            let mut r = PrRecord::default();
            r.take_node_reviews(
                &json!({"reviews": {"nodes": all}, "latestOpinionatedReviews": {"nodes": [latest]}}),
            );
            r.coderhelm_verdict.map(|(v, _)| v)
        };
        assert_eq!(of(json!([risk]), &risk), None);
        assert_eq!(
            of(json!([first, risk]), &risk).as_deref(),
            Some("REQUEST_CHANGES")
        );
        let real = own("APPROVED", "2026-01-05T11:00:00Z", "Good.");
        assert_eq!(of(json!([risk, real]), &real).as_deref(), Some("APPROVE"));
    }

    /// A whole search refused for the app's permissions (every field
    /// "Resource not accessible by integration") is a state a person fixes,
    /// told apart from GitHub failing or a rate limit.
    #[test]
    fn a_refused_search_is_a_permission_not_a_failure() {
        assert!(is_refusal(
            "Resource not accessible by integration; Resource not accessible by integration"
        ));
        assert!(is_refusal(
            "HTTP status client error (403 Forbidden) for url (https://api.github.com/graphql)"
        ));
        assert!(!is_refusal(
            "HTTP status client error (403 Forbidden) for url (u): API rate limit exceeded"
        ));
        assert!(!is_refusal(
            "HTTP status server error (502 Bad Gateway) for url (https://api.github.com/graphql)"
        ));
    }
    use serde_json::json;

    const NOW: i64 = 1_800_000_000;

    fn opened() -> Value {
        json!({
            "action": "opened",
            "sender": {"login": "octocat"},
            "pull_request": {
                "number": 318, "title": "Round cart totals per currency",
                "html_url": "https://github.com/acme/web/pull/318",
                "user": {"login": "octocat"}, "draft": false, "state": "open", "merged": false,
                "head": {"sha": "aaaaaaa1111111", "ref": "fix/cart-rounding"},
                "base": {"ref": "main"},
                "created_at": "2026-01-10T10:00:00Z", "updated_at": "2026-01-10T10:00:00Z",
                "requested_reviewers": [{"login": "mara"}], "requested_teams": [],
                "labels": [{"name": "bookstore"}],
                "body": "Fixes rounding.\n\n## Compatibility\n- acme/api#12 adds the field\n"
            }
        })
    }

    #[test]
    fn a_persons_pull_request_is_recorded_from_its_events() {
        let mut r = PrRecord::new("acme/web", 318);
        assert!(r.apply_event("pull_request", &opened(), NOW));
        assert!(r.known);
        assert_eq!(r.author, "octocat");
        assert_eq!(r.requested, vec!["mara"]);
        assert_eq!(
            r.links
                .iter()
                .filter(|l| l.kind == "contract")
                .cloned()
                .collect::<Vec<_>>(),
            vec![Link {
                kind: "contract".into(),
                repo: "acme/api".into(),
                number: 12
            }]
        );
        // A check run on the head, then a review asking for changes.
        let run = json!({"action": "completed", "check_run": {"name": "lint", "head_sha": "aaaaaaa1111111",
            "status": "completed", "conclusion": "failure", "completed_at": "2026-01-10T10:05:00Z",
            "pull_requests": [{"number": 318}]}});
        assert!(r.apply_event("check_run", &run, NOW));
        let f = r.facts();
        assert_eq!(f.checks.failed, vec!["lint"]);
        let review = json!({"action": "submitted", "review": {"user": {"login": "mara"}, "state": "changes_requested",
            "commit_id": "aaaaaaa1111111", "submitted_at": "2026-01-10T11:00:00Z"}, "pull_request": {"number": 318}});
        assert!(r.apply_event("pull_request_review", &review, NOW));
        assert_eq!(r.facts().changes_requested_by, vec!["mara"]);
        assert!(r.requested.is_empty());
        assert!(r.people["mara"].contains(&"reviewer".to_string()));
        // A check on another commit says nothing about the head.
        let other =
            json!({"check_run": {"name": "unit", "head_sha": "bbbbbbb", "status": "queued"}});
        assert!(!r.apply_event("check_run", &other, NOW));
    }

    #[test]
    fn a_push_after_changes_requested_asks_for_a_re_review() {
        let mut r = PrRecord::new("acme/web", 318);
        r.apply_event("pull_request", &opened(), NOW);
        r.reviews.insert(
            "mara".into(),
            Review {
                state: "CHANGES_REQUESTED".into(),
                sha: "aaaaaaa1111111".into(),
                at: NOW,
            },
        );
        let mut sync = opened();
        sync["action"] = json!("synchronize");
        sync["pull_request"]["head"]["sha"] = json!("ccccccc2222222");
        r.apply_event("pull_request", &sync, NOW);
        assert!(r.facts().pushed_since_changes);
        assert!(r.checks.is_empty(), "checks belong to the old head");
        assert!(r.people["octocat"].contains(&"committer".to_string()));
    }

    #[test]
    fn asking_coderhelm_in_a_comment_names_the_requester() {
        let mut r = PrRecord::new("acme/web", 318);
        let c = json!({"action": "created", "issue": {"number": 318, "pull_request": {}},
            "comment": {"user": {"login": "theo"}, "body": "@coderhelm fix ci", "created_at": "2026-01-10T12:00:00Z"}});
        assert!(r.apply_event("issue_comment", &c, NOW));
        assert_eq!(r.requester, "theo");
        assert_eq!(event_prs("issue_comment", &c), Some(vec![318]));
    }

    #[test]
    fn the_sync_node_fills_what_events_dont_carry() {
        let node = json!({
            "number": 318, "title": "Round cart totals", "url": "https://github.com/acme/web/pull/318",
            "state": "OPEN", "isDraft": false, "createdAt": "2026-01-10T10:00:00Z",
            "updatedAt": "2026-01-10T12:00:00Z", "additions": 40, "deletions": 3,
            "headRefName": "fix/cart-rounding", "headRefOid": "aaaaaaa1111111", "baseRefName": "main",
            "reviewDecision": "REVIEW_REQUIRED", "mergeable": "MERGEABLE", "mergeStateStatus": "BLOCKED",
            "isInMergeQueue": false, "author": {"login": "octocat"}, "autoMergeRequest": null,
            "labels": {"nodes": []},
            "reviewRequests": {"nodes": [{"requestedReviewer": {"slug": "payments"}}]},
            "latestOpinionatedReviews": {"nodes": []},
            "participants": {"nodes": [{"login": "jun"}]},
            "reviewThreads": {"nodes": [{"isResolved": false, "comments": {"nodes": [{"author": {"login": "jun"}}]}}]},
            "baseRef": {"branchProtectionRule": {"requiredApprovingReviewCount": 1, "requiresCodeOwnerReviews": true,
                "requiresConversationResolution": true, "requiredStatusCheckContexts": ["unit"]}},
            "commits": {"nodes": [{"commit": {"statusCheckRollup": {"contexts": {"nodes": [
                {"__typename": "CheckRun", "name": "unit", "status": "COMPLETED", "conclusion": "SUCCESS"}]}}}}]}
        });
        let mut r = PrRecord::new("acme/web", 318);
        r.apply_node(&node, NOW, NOW);
        assert_eq!(r.requested_teams, vec!["acme/payments"]);
        assert_eq!(r.open_threads, 1);
        assert_eq!(r.thread_authors, vec!["jun"]);
        assert_eq!(r.conflict, Some(false));
        let n = pr_needs::decide("acme/web", &r.facts());
        assert_eq!(n.state, pr_needs::State::NeedsReview, "{n:?}");
        assert!(n.next.text.contains("@acme/payments"), "{}", n.next.text);
        assert_eq!(r.synced_at, NOW);
    }

    #[test]
    fn the_ledger_counts_who_held_the_turn() {
        let mut r = PrRecord::new("acme/web", 318);
        r.created_at = NOW - 100;
        let mut n = pr_needs::decide("acme/web", &Facts::default());
        assert!(r.note_needs(&n, NOW));
        assert!(!r.note_needs(&n, NOW + 5), "the same step is one span");
        n.next.from = vec!["person:mara".into()];
        assert!(r.note_needs(&n, NOW + 50));
        let t = ledger_totals(&r.spans, NOW + 80);
        assert_eq!(t[0], ("nobody".to_string(), 150));
        assert_eq!(t[1], ("person:mara".to_string(), 30));
    }

    #[test]
    fn an_open_record_never_expires_and_a_closed_one_does() {
        let mut r = PrRecord::new("acme/web", 318);
        assert_eq!(r.ttl(), None);
        r.status = "merged".into();
        r.closed_at = NOW;
        assert_eq!(r.ttl(), Some(NOW + CLOSED_KEEP_SECS));
    }

    #[test]
    fn health_signals_are_kept_for_every_author() {
        let mut r = PrRecord::new("acme/web", 318);
        r.apply_event("pull_request", &opened(), NOW);
        // A bot's push never moves the people's clocks.
        let author_at = r.last_author_action_at;
        let mut bot = opened();
        bot["action"] = json!("synchronize");
        bot["sender"] = json!({"login": "coderhelm[bot]"});
        bot["pull_request"]["updated_at"] = json!("2026-01-10T15:00:00Z");
        r.apply_event("pull_request", &bot, NOW);
        assert_eq!(r.last_author_action_at, author_at);
        assert!(r.last_bot_event_at > author_at);
        // A check that fails then passes on one commit is flaky.
        for (c, t) in [
            ("failure", "2026-01-10T10:05:00Z"),
            ("success", "2026-01-10T10:09:00Z"),
        ] {
            let run = json!({"check_run": {"name": "unit", "head_sha": r.head_sha, "status": "completed",
                "conclusion": c, "completed_at": t}});
            r.apply_event("check_run", &run, NOW);
        }
        assert_eq!(flaky_checks(&r.check_attempts), vec!["unit"]);
        // The base moving under it: behind, and touching its files.
        r.files = vec!["cart/rounding.ts".into()];
        let push = json!({"ref": "refs/heads/main", "commits": [
            {"modified": ["cart/rounding.ts"]}, {"modified": ["README.md"]}]});
        assert!(r.note_base_push("main", &push, NOW));
        assert_eq!((r.drift_behind, r.drift_overlap), (2, 1));
        // Kinds and severities from the author, labels and title.
        assert_eq!(
            category_of("dependabot[bot]", &[], "Bump lodash"),
            ("dependency", "")
        );
        assert_eq!(
            category_of(
                "octocat",
                &["security".into(), "severity: high".into()],
                "Patch login"
            ),
            ("security", "high")
        );
    }

    fn node(state: &str, decision: &str) -> Value {
        json!({
            "number": 318, "title": "Round cart totals", "url": "https://github.com/acme/web/pull/318",
            "state": state, "isDraft": false, "createdAt": "2026-01-10T10:00:00Z",
            "updatedAt": "2026-01-10T12:00:00Z", "headRefName": "fix/cart-rounding",
            "headRefOid": "aaaaaaa1111111", "baseRefName": "main", "reviewDecision": decision,
            "mergeable": "MERGEABLE", "author": {"login": "octocat"},
            "headRepository": {"nameWithOwner": "acme/web"},
            "latestOpinionatedReviews": {"nodes": []},
            "reviewThreads": {"pageInfo": {"hasNextPage": false}, "nodes": []},
            "commits": {"nodes": [{"commit": {"statusCheckRollup": {"contexts": {
                "pageInfo": {"hasNextPage": false},
                "nodes": [{"__typename": "CheckRun", "name": "unit", "status": "COMPLETED", "conclusion": "SUCCESS"}]}}}}]}
        })
    }

    #[test]
    fn the_sync_never_reopens_a_closed_record_or_overwrites_newer_events() {
        let mut r = PrRecord::new("acme/web", 318);
        r.apply_event("pull_request", &opened(), NOW);
        let mut closed = opened();
        closed["action"] = json!("closed");
        closed["pull_request"]["state"] = json!("closed");
        r.apply_event("pull_request", &closed, NOW);
        assert!(!r.apply_node(&node("OPEN", "APPROVED"), NOW - 60, NOW));
        assert_eq!(r.status, "closed");

        // An event after the search was read wins over the page.
        let mut r = PrRecord::new("acme/web", 318);
        r.apply_event("pull_request", &opened(), NOW);
        r.title = "Newer title from an event".into();
        assert!(r.apply_node(&node("OPEN", "APPROVED"), NOW - 60, NOW));
        assert_eq!(r.title, "Newer title from an event");
        // ...while what only the search carries still lands.
        assert_eq!(r.review_decision.as_deref(), Some("APPROVED"));
    }

    #[test]
    fn the_sync_is_the_authority_for_the_reviews_it_lists() {
        let mut r = PrRecord::new("acme/web", 318);
        r.reviews.insert(
            "mara".into(),
            Review {
                state: "CHANGES_REQUESTED".into(),
                ..Default::default()
            },
        );
        r.coderhelm_verdict = Some(("REQUEST_CHANGES".into(), "aaaaaaa1111111".into()));
        r.apply_node(&node("OPEN", "REVIEW_REQUIRED"), NOW, NOW);
        assert!(
            r.reviews.is_empty(),
            "a review gone from GitHub leaves the record"
        );
        assert_eq!(r.coderhelm_verdict, None);
    }

    #[test]
    fn a_list_cut_short_is_never_read_as_complete() {
        let mut n = node("OPEN", "APPROVED");
        n["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["pageInfo"]
            ["hasNextPage"] = json!(true);
        n["reviewThreads"]["pageInfo"]["hasNextPage"] = json!(true);
        let mut r = PrRecord::new("acme/web", 318);
        r.checks_sha = "aaaaaaa1111111".into();
        r.head_sha = "aaaaaaa1111111".into();
        r.checks.insert(
            "lint".into(),
            Check {
                status: "completed".into(),
                conclusion: "success".into(),
                at: NOW,
            },
        );
        r.apply_node(&n, NOW, NOW);
        assert!(r.checks.contains_key("lint"), "event-fed checks are kept");
        r.required_checks = vec!["e2e".into()];
        let f = r.facts();
        assert!(
            !f.checks.known,
            "a required check maybe on a later page is unknown, not running"
        );
        r.threads_required = true;
        r.required_checks.clear();
        let n = pr_needs::decide("acme/web", &r.facts());
        assert_eq!(n.state, pr_needs::State::Unknown, "{n:?}");
    }

    #[test]
    fn a_review_event_refreshes_the_review_decision() {
        let mut r = PrRecord::new("acme/web", 318);
        r.apply_event("pull_request", &opened(), NOW);
        r.approvals_required = 1;
        r.review_decision = Some("REVIEW_REQUIRED".into());
        r.decision_at = NOW - 3600;
        let review = json!({"action": "submitted", "pull_request": {"number": 318},
            "review": {"user": {"login": "mara"}, "state": "approved", "commit_id": "aaaaaaa1111111",
                "submitted_at": "2026-01-10T11:00:00Z"}});
        r.apply_event("pull_request_review", &review, NOW);
        assert_eq!(r.review_decision.as_deref(), Some("APPROVED"));
        assert!(r.decision_fresh());
    }

    /// A record opened an hour back, then one event at `NOW`; the sync's
    /// page was read 30 seconds before that event and written after it.
    fn event_after_the_read(event_type: &str, payload: Value) -> PrRecord {
        let mut r = PrRecord::new("acme/web", 318);
        r.apply_event("pull_request", &opened(), NOW - 3600);
        assert!(r.apply_event(event_type, &payload, NOW));
        r
    }

    #[test]
    fn a_queue_event_after_the_read_survives_the_sync() {
        let mut enqueued = opened();
        enqueued["action"] = json!("enqueued");
        let mut r = event_after_the_read("pull_request", enqueued);
        assert!(r.in_queue);
        let mut stale = node("OPEN", "APPROVED");
        stale["isInMergeQueue"] = json!(false);
        assert!(r.apply_node(&stale, NOW - 30, NOW + 5));
        assert!(r.in_queue, "the page predates the enqueue");
        // A page read after the event is the authority again.
        r.apply_node(&stale, NOW + 60, NOW + 65);
        assert!(!r.in_queue);
    }

    #[test]
    fn an_auto_merge_event_after_the_read_survives_the_sync() {
        let mut enabled = opened();
        enabled["action"] = json!("auto_merge_enabled");
        let mut r = event_after_the_read("pull_request", enabled);
        assert!(r.auto_merge);
        let mut stale = node("OPEN", "APPROVED");
        stale["autoMergeRequest"] = Value::Null;
        // Labels the same event carried survive too; the decision, which
        // no event wrote, still lands.
        stale["labels"] = json!({"nodes": []});
        assert!(r.apply_node(&stale, NOW - 30, NOW + 5));
        assert!(r.auto_merge, "the page predates turning auto-merge on");
        assert_eq!(r.labels, vec!["bookstore"]);
        assert_eq!(r.review_decision.as_deref(), Some("APPROVED"));
        r.apply_node(&stale, NOW + 60, NOW + 65);
        assert!(!r.auto_merge);
    }

    #[test]
    fn a_review_decision_from_an_event_after_the_read_survives_the_sync() {
        let review = json!({"action": "submitted", "pull_request": {"number": 318},
            "review": {"user": {"login": "mara"}, "state": "approved", "commit_id": "aaaaaaa1111111",
                "submitted_at": "2026-01-10T11:00:00Z"}});
        let mut r = PrRecord::new("acme/web", 318);
        r.apply_event("pull_request", &opened(), NOW - 3600);
        r.approvals_required = 1;
        assert!(r.apply_event("pull_request_review", &review, NOW));
        assert_eq!(r.review_decision.as_deref(), Some("APPROVED"));
        let stale = node("OPEN", "REVIEW_REQUIRED");
        assert!(r.apply_node(&stale, NOW - 30, NOW + 5));
        assert_eq!(
            r.review_decision.as_deref(),
            Some("APPROVED"),
            "the page predates the approval"
        );
        assert!(
            r.reviews.contains_key("mara"),
            "and so does its review list"
        );
        assert!(r.decision_fresh());
        r.apply_node(&stale, NOW + 60, NOW + 65);
        assert_eq!(r.review_decision.as_deref(), Some("REVIEW_REQUIRED"));
    }

    /// GitHub's answer when the installation may not read one field: the
    /// field is null in each node, with one FORBIDDEN error per node.
    fn forbidden(nodes: Vec<Value>, field: &str) -> Value {
        let errors: Vec<Value> = (0..nodes.len())
            .map(|i| {
                json!({"type": "FORBIDDEN", "path": ["search", "nodes", i, field],
                    "extensions": {"saml_failure": false}, "locations": [{"line": 1, "column": 1}],
                    "message": "Resource not accessible by integration"})
            })
            .collect();
        json!({"data": {"search": {"issueCount": nodes.len(),
            "pageInfo": {"hasNextPage": false, "endCursor": null}, "nodes": nodes}},
            "errors": errors})
    }

    #[test]
    fn a_refused_field_keeps_the_page_and_reads_as_unknown() {
        let mut n = node("OPEN", "APPROVED");
        n["reviewThreads"] = Value::Null;
        n["labels"] = Value::Null;
        n["repository"] = json!({"nameWithOwner": "acme/web"});
        let answer = forbidden(vec![n.clone(), n], "reviewThreads");
        let (mut data, errors) = split_graphql(answer).expect("a partial answer is an answer");
        assert_eq!(errors.len(), 2);
        let refused = strip_refused(&mut data, &errors);
        assert_eq!(
            refused.into_iter().collect::<Vec<_>>(),
            vec!["reviewThreads"]
        );
        let nodes = data["search"]["nodes"].as_array().unwrap();
        assert_eq!(nodes.len(), 2, "no pull request is dropped");

        let mut r = PrRecord::new("acme/web", 318);
        r.apply_event("pull_request", &opened(), NOW - 3600);
        r.open_threads = 2;
        assert!(r.apply_node(&nodes[0], NOW, NOW));
        assert_eq!(r.title, "Round cart totals", "the rest of the node lands");
        assert_eq!(r.open_threads, 2, "a refused field keeps what was stored");
        assert!(r.threads_partial, "and reads as unknown");
        r.threads_required = true;
        r.required_checks.clear();
        // Two known open still hold it; none known is unknown, never clear.
        let n = pr_needs::decide("acme/web", &r.facts());
        assert_eq!(n.state, pr_needs::State::OpenThreads, "{n:?}");
        r.open_threads = 0;
        let n = pr_needs::decide("acme/web", &r.facts());
        assert_eq!(n.state, pr_needs::State::Unknown, "{n:?}");
    }

    #[test]
    fn a_page_with_a_null_pull_request_is_never_whole() {
        let mut n = node("OPEN", "APPROVED");
        n["reviewThreads"] = Value::Null;
        // A refused field, its node kept: whole once the field is taken out.
        let (mut d, errors) = split_graphql(forbidden(vec![n.clone()], "reviewThreads")).unwrap();
        strip_refused(&mut d, &errors);
        assert!(page_whole(&d, &errors));
        // A node GitHub nulled (a timeout, a limit, a non-null field refused).
        let nulled = json!({"data": {"search": {"pageInfo": {"hasNextPage": false},
            "nodes": [n, null]}},
            "errors": [{"type": "FORBIDDEN", "path": ["search", "nodes", 1, "commits"],
                "message": "Resource not accessible by integration"}]});
        let (mut d, errors) = split_graphql(nulled).unwrap();
        strip_refused(&mut d, &errors);
        assert!(
            !page_whole(&d, &errors),
            "a null pull request may be missing"
        );
        // An error that names no node's field.
        let odd = json!({"data": {"search": {"nodes": []}},
            "errors": [{"type": "MAX_NODE_LIMIT_EXCEEDED", "message": "too many"}]});
        let (d, errors) = split_graphql(odd).unwrap();
        assert!(!page_whole(&d, &errors));
    }

    #[test]
    fn the_rest_list_fills_a_pull_request_but_never_undoes_one() {
        let pr = opened()["pull_request"].clone();
        let mut r = PrRecord::new("acme/web", 318);
        assert!(r.apply_rest_pr(&pr, NOW));
        assert!(r.known && r.is_open());
        assert_eq!(r.requested, vec!["mara"]);
        assert!(
            r.sync_may(Field::Title, NOW + 1),
            "a list read is not an event"
        );
        // Closed by an event: the open list never reopens it.
        let mut closed = opened();
        closed["action"] = json!("closed");
        closed["pull_request"]["state"] = json!("closed");
        r.apply_event("pull_request", &closed, NOW + 10);
        assert!(!r.apply_rest_pr(&pr, NOW + 20));
        assert_eq!(r.status, "closed");
        // An event after the list was read wins.
        let mut r = PrRecord::new("acme/web", 318);
        r.apply_event("pull_request", &opened(), NOW);
        assert!(!r.apply_rest_pr(&pr, NOW - 30));
    }

    #[test]
    fn a_first_read_with_nothing_to_read_ends_and_says_why() {
        let f = FirstRead::ended(NO_REPOSITORIES, NOW);
        assert!(!first_read_due(Some(&f), NOW + 86_400), "never asked again");
        let j = f.json();
        assert_eq!(j["reading"], false, "never shown as reading");
        assert_eq!(j["outcome"], NO_REPOSITORIES);
        assert_eq!(
            FirstRead::ended(NOT_CONNECTED, NOW).json()["outcome"],
            NOT_CONNECTED
        );
        assert!(FirstRead::default().json()["outcome"].is_null());
    }

    #[test]
    fn an_answer_with_no_data_is_still_an_error() {
        let e = split_graphql(json!({"data": null, "errors": [{"type": "FORBIDDEN",
            "message": "Resource not accessible by integration"}]}))
        .unwrap_err();
        assert!(e.contains("Resource not accessible"));
        assert!(split_graphql(json!({"data": {"search": null}})).is_err());
    }

    #[test]
    fn the_next_pages_leave_refused_fields_out() {
        let omit: std::collections::BTreeSet<String> =
            ["commits", "reviewRequests", "reviewDecision"]
                .into_iter()
                .map(String::from)
                .collect();
        let q = search_query(&omit);
        assert!(!q.contains("statusCheckRollup"));
        assert!(!q.contains("reviewRequests("));
        assert!(!q.contains("reviewDecision"));
        assert!(q.contains("mergeable mergeStateStatus"), "{q}");
        assert!(q.contains("latestOpinionatedReviews"));
        assert!(crate::live::graphql::check_read_only(&q).is_ok());
        assert_eq!(q.matches('{').count(), q.matches('}').count());
        assert_eq!(search_query(&Default::default()), SEARCH_QUERY);
    }

    #[test]
    fn the_first_read_is_asked_until_it_finishes_and_never_twice_at_once() {
        assert!(first_read_due(None, NOW), "never read: ask now");
        let asked = FirstRead {
            asked_at: NOW,
            ..Default::default()
        };
        assert!(!first_read_due(Some(&asked), NOW + 60), "one ask at a time");
        assert!(
            first_read_due(Some(&asked), NOW + FIRST_READ_RETRY_SECS),
            "a lost ask is made again"
        );
        let reading = FirstRead {
            asked_at: NOW,
            repos_total: 5,
            repos_read: 2,
            updated_at: NOW + FIRST_READ_RETRY_SECS - 1,
            ..Default::default()
        };
        assert!(
            !first_read_due(Some(&reading), NOW + FIRST_READ_RETRY_SECS),
            "progress counts as alive"
        );
        assert_eq!(reading.json()["repos_read"], 2);
        assert_eq!(reading.json()["reading"], true);
        let done = FirstRead {
            done: true,
            ..reading
        };
        assert!(!first_read_due(Some(&done), NOW + 86_400));
        assert_eq!(done.json()["reading"], false);
    }

    #[test]
    fn one_pointer_helper_names_every_pointer() {
        assert_eq!(
            pointer_sk(Pointer::Head, "acme/web", "aaa"),
            "PRRECHEAD#acme/web#aaa"
        );
        assert_eq!(
            pointer_sk(Pointer::Ref, "acme/web", "main"),
            "PRRECREF#acme/web#main"
        );
        assert_eq!(
            pointer_sk(Pointer::Base, "acme/web", "main#000318"),
            "PRRECBASE#acme/web#main#000318"
        );
    }

    // ── What GitHub would not give: read from REST, or unread, never zero ──

    fn merged_node() -> Value {
        json!({"number": 7, "state": "MERGED", "isDraft": false, "createdAt": "2026-01-05T09:00:00Z",
            "updatedAt": "2026-01-05T12:00:00Z", "mergedAt": "2026-01-05T11:00:00Z",
            "closedAt": "2026-01-05T11:00:00Z", "baseRefName": "main", "headRefOid": "aaa",
            "author": {"login": "mara", "__typename": "User"},
            "mergedBy": {"login": "dependabot", "__typename": "Bot"},
            "repository": {"nameWithOwner": "acme/web"},
            "title": "Change 7", "url": "https://github.com/acme/web/pull/7"})
    }

    fn rest_review(who: &str, kind: &str, state: &str, at: &str) -> Value {
        json!({"user": {"login": who, "type": kind}, "state": state, "submitted_at": at,
            "commit_id": "aaa", "body": ""})
    }

    #[test]
    fn a_bot_is_one_login_whichever_way_github_spells_it() {
        // GraphQL: "dependabot" with its type; REST and webhooks: "dependabot[bot]".
        assert_eq!(
            login(&json!({"login": "dependabot", "__typename": "Bot"})),
            "dependabot[bot]"
        );
        assert_eq!(
            login(&json!({"login": "dependabot[bot]", "type": "Bot"})),
            "dependabot[bot]"
        );
        assert_eq!(
            login(&json!({"login": "mara", "__typename": "User"})),
            "mara"
        );
        assert_eq!(login(&json!({"login": "mara"})), "mara");
        let mut r = PrRecord::new("acme/web", 7);
        r.apply_node(&merged_node(), NOW, NOW);
        assert_eq!(r.merged_by, "dependabot[bot]");
        assert!(is_bot(&r.merged_by));
    }

    #[test]
    fn rest_reviews_are_the_searchs_reviews() {
        let list = vec![
            rest_review("alice", "User", "COMMENTED", "2026-01-05T09:10:00Z"),
            rest_review("alice", "User", "APPROVED", "2026-01-05T09:30:00Z"),
            rest_review(
                "coderhelm[bot]",
                "Bot",
                "CHANGES_REQUESTED",
                "2026-01-05T09:20:00Z",
            ),
            rest_review("coderhelm[bot]", "Bot", "APPROVED", "2026-01-05T10:00:00Z"),
            // Pending: not submitted, nobody's yet.
            json!({"user": {"login": "theo", "type": "User"}, "state": "PENDING", "submitted_at": null}),
            // A deleted user.
            json!({"user": null, "state": "APPROVED", "submitted_at": "2026-01-05T09:40:00Z"}),
        ];
        let (all, latest) = rest_reviews_nodes(&list);
        assert_eq!(all["nodes"].as_array().unwrap().len(), 4);
        // Each reviewer's latest review that took a side.
        let l: Vec<(String, String)> = latest["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|n| (s(&n["author"]["login"]), s(&n["state"])))
            .collect();
        assert_eq!(
            l,
            vec![
                ("alice".into(), "APPROVED".into()),
                ("coderhelm[bot]".into(), "APPROVED".into())
            ]
        );
        let log = review_events(all["nodes"].as_array().unwrap(), "mara");
        assert_eq!(
            log.iter().filter(|e| e.human).count(),
            2,
            "alice's two reviews"
        );
        assert!(log.iter().all(|e| e.human == !is_bot(&e.who)));
        assert_eq!(log[0].sha, "aaa");
    }

    #[test]
    fn a_node_without_reviews_is_unread_and_rest_ends_it() {
        let mut node = merged_node();
        let mut r = PrRecord::new("acme/web", 7);
        r.apply_node(&node, NOW, NOW);
        assert!(r.is_unread("reviews") && r.is_unread("rules") && r.is_unread("checks"));
        assert_eq!(node_lacks(&node), vec!["reviews", "checks", "rules"]);
        // REST gives the reviews: read, and the log holds them.
        let (all, latest) = rest_reviews_nodes(&[rest_review(
            "alice",
            "User",
            "APPROVED",
            "2026-01-05T09:30:00Z",
        )]);
        node["reviews"] = all;
        node["latestOpinionatedReviews"] = latest;
        node["_rest"] = json!({"reviews": true});
        let mut r = PrRecord::new("acme/web", 7);
        r.apply_node(&node, NOW, NOW);
        assert!(!r.is_unread("reviews") && r.is_unread("rules"));
        assert_eq!(r.review_log.len(), 1);
        assert_eq!(r.rest_updated_at, ts(&node["updatedAt"]));
        assert_eq!(r.reviews["alice"].state, "APPROVED");
    }

    #[test]
    fn a_record_an_earlier_read_filled_keeps_its_reviews_when_a_later_one_lacks_them() {
        let mut node = merged_node();
        let (all, latest) = rest_reviews_nodes(&[rest_review(
            "alice",
            "User",
            "APPROVED",
            "2026-01-05T09:30:00Z",
        )]);
        node["reviews"] = all;
        node["latestOpinionatedReviews"] = latest;
        let mut r = PrRecord::new("acme/web", 7);
        r.apply_node(&node, NOW, NOW);
        let mut bare = merged_node();
        bare["updatedAt"] = json!("2026-01-05T13:00:00Z");
        r.apply_node(&bare, NOW + 1, NOW + 1);
        assert!(!r.is_unread("reviews"));
        assert_eq!(r.reviews.len(), 1, "what it held stays");
    }

    #[test]
    fn checks_from_one_of_the_two_reads_are_never_a_complete_read() {
        let runs = json!({"total_count": 1, "check_runs": [
            {"name": "build", "status": "completed", "conclusion": "failure"}]});
        let status =
            json!({"state": "success", "statuses": [{"context": "deploy", "state": "success"}]});
        let read = |runs: Option<&Value>, status: Option<&Value>| {
            let mut node = merged_node();
            node["state"] = json!("OPEN");
            assert!(fill_checks(&mut node, runs, status));
            let mut r = PrRecord::new("acme/web", 7);
            r.apply_node(&node, NOW, NOW);
            r
        };
        // Both read: complete.
        assert!(!read(Some(&runs), Some(&status)).is_unread("checks"));
        // Statuses alone (check runs refused or failed): unread, not green.
        assert!(read(None, Some(&status)).is_unread("checks"));
        // Check runs alone (statuses failed or past the call cap): unread.
        assert!(read(Some(&runs), None).is_unread("checks"));
        // Neither: nothing filled.
        let mut node = merged_node();
        assert!(!fill_checks(&mut node, None, None));
        assert!(node.get("commits").is_none());
    }

    #[test]
    fn rest_checks_and_branch_rule_take_the_searchs_shape() {
        let runs = json!({"total_count": 2, "check_runs": [
            {"name": "build", "status": "completed", "conclusion": "failure"},
            {"name": "lint", "status": "in_progress", "conclusion": null}]});
        let status =
            json!({"state": "success", "statuses": [{"context": "deploy", "state": "success"}]});
        let mut node = merged_node();
        node["state"] = json!("OPEN");
        node["commits"] = rest_checks_node(Some(&runs), Some(&status)).unwrap();
        let mut r = PrRecord::new("acme/web", 7);
        r.apply_node(&node, NOW, NOW);
        assert_eq!(r.checks.len(), 3);
        assert!(r.checks["build"].failed());
        assert!(r.checks["lint"].running());
        assert_eq!(r.checks["deploy"].conclusion, "success");
        assert!(!r.is_unread("checks"));
        // Neither read: unknown, not "no checks".
        assert!(rest_checks_node(None, None).is_none());
        // A protected branch, and an unprotected one (404): both are answers.
        let prot = json!({"required_pull_request_reviews": {"required_approving_review_count": 2, "require_code_owner_reviews": true},
            "required_status_checks": {"contexts": ["build"]}, "required_conversation_resolution": {"enabled": true}});
        node["baseRef"] = rest_protection_node(&prot);
        r.apply_node(&node, NOW, NOW);
        assert_eq!(
            (
                r.approvals_required,
                r.codeowners_required,
                r.threads_required
            ),
            (2, true, true)
        );
        assert_eq!(r.required_checks, vec!["build"]);
        assert!(!r.is_unread("rules"));
        let none = rest_protection_node(&Value::Null);
        assert!(none["branchProtectionRule"].is_null());
    }

    #[test]
    fn a_refused_review_commit_takes_out_only_the_commit() {
        let mut node = merged_node();
        node["reviews"] = json!({"nodes": [{"state": "APPROVED", "submittedAt": "2026-01-05T09:30:00Z",
            "author": {"login": "alice", "__typename": "User"}, "commit": null}]});
        node["latestOpinionatedReviews"] = node["reviews"].clone();
        let mut data = json!({"search": {"nodes": [node]}});
        let errors = vec![
            json!({"type": "FORBIDDEN", "path": ["search", "nodes", 0, "reviews", "nodes", 0, "commit"], "message": "Resource not accessible by integration"}),
            json!({"type": "FORBIDDEN", "path": ["search", "nodes", 0, "baseRef", "branchProtectionRule"], "message": "Resource not accessible by integration"}),
        ];
        let refused = strip_refused(&mut data, &errors);
        assert_eq!(
            refused.iter().cloned().collect::<Vec<_>>(),
            vec!["baseRef", "reviews.commit"]
        );
        let n = &data["search"]["nodes"][0];
        assert!(n["reviews"]["nodes"][0].get("commit").is_none());
        assert_eq!(n["reviews"]["nodes"][0]["state"], "APPROVED");
        assert!(n.get("baseRef").is_none());
        assert!(page_whole(&data, &errors));
        // The next pages ask for the reviews without their commit.
        let q = search_query(&refused);
        assert!(q.contains("reviews(first: 40) { nodes { state submittedAt body author { login __typename } } }"), "{q}");
        assert!(q.contains("latestOpinionatedReviews(first: 20) { nodes { state submittedAt author { login __typename } } }"), "{q}");
        assert!(!q.contains("baseRef {"));
        assert!(q.contains("commits(last: 1)"));
    }

    #[test]
    fn what_a_graphql_error_says_is_a_permission_a_timeout_or_other() {
        assert_eq!(
            error_kind(&json!({"type": "FORBIDDEN", "message": "x"})),
            "permission"
        );
        assert_eq!(
            error_kind(&json!({"message": "Resource not accessible by integration"})),
            "permission"
        );
        assert_eq!(
            error_kind(&json!({"type": "RESOURCE_LIMITS", "message": "x"})),
            "timeout"
        );
        assert_eq!(
            error_kind(&json!({"message": "Something timed out"})),
            "timeout"
        );
        assert_eq!(
            error_kind(&json!({"type": "NOT_FOUND", "message": "gone"})),
            "other"
        );
    }
}
