//! What Navigator knows about each work item, and how it learns what a change
//! adds and uses.
//!
//! Two kinds of data live here.
//!
//! **Item facts** ([`ItemFacts`], [`PrFacts`], [`TeamHistory`]): the state of
//! each sprint item, built from records CoderHelm already keeps (pull request
//! records, histories, runs). Nothing is read from GitHub or Jira here.
//!
//! **Change facts** ([`ChangeFacts`]): what one item's plan or pull request
//! ADDS (an endpoint, a table, a column, an exported symbol, a flag), USES and
//! REMOVES, with the file and the quoted text that proves each. They come from
//! two readers:
//!
//! - [`facts_from_patches`]: plain patterns over a pull request's added lines
//!   (routes, events, environment variables, GraphQL fields through
//!   `contracts::extract`, and SQL migrations). No model.
//! - a model that reads a plan's `tasks.md` and `design.md` (or a diff's added
//!   lines) and answers in JSON ([`prompt`], [`parse_reply`]). Its answer is
//!   checked in code: a fact whose quote is not in the text it was given, or
//!   whose file is not named there, is dropped ([`Parsed::dropped`]). The
//!   model reads; it never gets to assert something the text does not say.
//!
//! Edges between items are never produced here: `course_infer` derives them
//! from these facts with fixed rules.
//!
//! **Cached by head.** Facts are stored per team, item and source, stamped
//! with the head they were read at (a pull request's head commit, or a hash
//! of the plan's text) and [`SCHEMA`]. [`refresh`] runs the reader only when
//! the stored head or schema differs, so an unchanged plan or pull request
//! costs nothing after the first read.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::LazyLock;

use regex::Regex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::contracts::{self, Kind, Side};
use crate::pr_history::History;
use crate::pr_record::PrRecord;

/// Bumped when the fact shape or the way facts are read changes: every
/// cached read of an older schema is read again.
pub const SCHEMA: u32 = 1;
/// Most facts of one list (adds, uses, removes) one item keeps.
pub const MAX_FACTS: usize = 40;
/// Most files one item lists.
pub const MAX_FILES: usize = 300;
/// Most characters of a document (plan text, or a diff's added lines) a model
/// is given.
pub const MAX_INPUT_CHARS: usize = 24_000;
/// A fact's key is at most this long.
const MAX_KEY: usize = 200;

// ── The board, the sprint, the person ──────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BoardKind {
    #[default]
    Scrum,
    Kanban,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SprintFacts {
    pub id: String,
    pub name: String,
    pub start: i64,
    pub end: i64,
}

/// The person looking. `jira_account` is set only when a signed code proved
/// the link (`foryou::Viewer::proven_jira`): a match or a pick is not proof.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Viewer {
    pub login: String,
    pub jira_account: Option<String>,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    #[default]
    ToPlan,
    Ready,
    Building,
    InReview,
    Merged,
    Deployed,
    /// Done in Jira with no code behind it.
    DoneInJira,
}

impl Stage {
    pub fn code(self) -> &'static str {
        match self {
            Stage::ToPlan => "to_plan",
            Stage::Ready => "ready",
            Stage::Building => "building",
            Stage::InReview => "in_review",
            Stage::Merged => "merged",
            Stage::Deployed => "deployed",
            Stage::DoneInJira => "done_in_jira",
        }
    }

    /// Nothing left to order or unstick.
    pub fn is_out(self) -> bool {
        matches!(self, Stage::Merged | Stage::Deployed | Stage::DoneInJira)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssigneeKind {
    Coderhelm,
    Person,
    #[default]
    Nobody,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Assignee {
    pub kind: AssigneeKind,
    pub name: String,
    /// The Jira account id, when the assignee is a person.
    pub account_id: String,
    /// Their GitHub login, when known.
    pub login: String,
}

// ── Items ──────────────────────────────────────────────────────────────────

/// A CoderHelm run on the ticket.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RunFacts {
    pub id: String,
    /// A `run_status` word.
    pub state: String,
    pub step: u32,
    pub steps_total: u32,
    pub started_at: i64,
    /// The newest event of the run (a tool call, a CI result, a step).
    pub last_event_at: i64,
    /// When it started waiting on a person (`needs_input`), 0 when it is not.
    pub waiting_since: i64,
    /// What it waits for ("Review pull request #12"), from `run_wait`.
    pub waiting_action: String,
    /// Why it failed, when it did.
    pub failure: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PlanFacts {
    pub exists: bool,
    pub approved: bool,
    pub done: u32,
    pub total: u32,
    /// Questions the plan still asks (the plan check's open items).
    pub open_questions: Vec<String>,
}

/// A pull request, read from its record.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PrFacts {
    pub repo: String,
    pub number: u64,
    pub url: String,
    pub title: String,
    pub author: String,
    /// `open`, `merged` or `closed`.
    pub state: String,
    pub draft: bool,
    /// Logins asked to review and not yet done.
    pub requested: Vec<String>,
    pub approved: bool,
    pub changes_requested: bool,
    /// Ready for review (every wait counts from here).
    pub ready_at: i64,
    pub approved_at: i64,
    /// When a person last reviewed it, whatever they said (a comment counts:
    /// the ball is then with the author). 0 when no one has.
    pub reviewed_at: i64,
    pub last_push_at: i64,
    /// `red`, `pending` or `green`.
    pub checks: String,
    pub red_since: i64,
    /// The checks failing now, flaky ones left out.
    pub failing: Vec<String>,
    pub in_queue: bool,
    /// Why it left the merge queue, when it did.
    pub left_queue: Option<String>,
    pub merged_at: i64,
    pub merge_sha: String,
    pub head_sha: String,
    pub files: Vec<String>,
    pub conflict: bool,
}

impl PrFacts {
    pub fn is_open(&self) -> bool {
        self.state == "open"
    }

    /// The pull request as the shared record holds it. Failing checks are
    /// read the way For you reads them (`foryou_signals::failing_names`,
    /// flaky ones left out).
    pub fn from_record(rec: &PrRecord) -> PrFacts {
        let flaky = crate::pr_record::flaky_checks(&rec.check_attempts);
        let failing: Vec<String> = crate::foryou_signals::failing_names(rec)
            .into_iter()
            .filter(|n| !flaky.contains(n))
            .collect();
        let human: Vec<&crate::pr_record::ReviewEvent> =
            rec.review_log.iter().filter(|e| e.human).collect();
        let approved_at = human
            .iter()
            .filter(|e| e.state == "APPROVED")
            .map(|e| e.at)
            .max()
            .unwrap_or(0);
        let reviewed_at = human.iter().map(|e| e.at).max().unwrap_or(0);
        let approved = match rec.review_decision.as_deref() {
            Some("APPROVED") => true,
            Some(_) => false,
            None => rec.reviews.values().any(|r| r.state == "APPROVED"),
        };
        let changes_requested = rec.review_decision.as_deref() == Some("CHANGES_REQUESTED")
            || rec.reviews.values().any(|r| r.state == "CHANGES_REQUESTED");
        let last_push_at = rec
            .events
            .iter()
            .filter(|e| e.kind == "pushed")
            .map(|e| e.at)
            .max()
            .unwrap_or(rec.created_at);
        let checks = rec.check_rollup();
        let red_since = if checks == "red" {
            rec.check_log
                .last()
                .filter(|c| c.rollup == "red")
                .map(|c| c.at)
                .unwrap_or(0)
        } else {
            0
        };
        PrFacts {
            repo: rec.repo.clone(),
            number: rec.number,
            url: rec.url.clone(),
            title: rec.title.clone(),
            author: rec.author.clone(),
            state: rec.status.clone(),
            draft: rec.draft,
            requested: rec.requested.clone(),
            approved,
            changes_requested,
            ready_at: rec.ready_at,
            approved_at,
            reviewed_at,
            last_push_at,
            checks: checks.to_string(),
            red_since,
            failing,
            in_queue: rec.in_queue,
            left_queue: rec.left_queue.clone(),
            merged_at: if rec.status == "merged" {
                rec.closed_at
            } else {
                0
            },
            merge_sha: rec.merge_sha.clone(),
            head_sha: rec.head_sha.clone(),
            files: rec.files.clone(),
            conflict: rec.conflict == Some(true),
        }
    }
}

/// One work item: a Jira issue of the sprint, joined with what CoderHelm
/// knows of it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ItemFacts {
    pub key: String,
    pub title: String,
    pub url: String,
    pub jira_status: String,
    /// Jira's status category: `new`, `indeterminate` or `done`.
    pub jira_category: String,
    pub issue_type: String,
    pub priority: String,
    pub labels: Vec<String>,
    pub components: Vec<String>,
    pub points: Option<f64>,
    pub description: String,
    /// The repositories it would change, best first (`foryou::TicketFacts`).
    pub repos: Vec<String>,
    pub repo_source: String,
    pub tests: Option<bool>,
    pub tests_why: String,
    pub stage: Stage,
    pub assignee: Assignee,
    /// When the ticket moved to In progress in Jira (0 unknown).
    pub in_progress_since: i64,
    pub run: Option<RunFacts>,
    pub plan: PlanFacts,
    pub prs: Vec<PrFacts>,
    /// Per environment: `deployed`, `not_yet` or `unknown`.
    pub deployed: BTreeMap<String, String>,
}

impl ItemFacts {
    /// The pull request that matters now: the newest open one, else the
    /// newest.
    pub fn pr(&self) -> Option<&PrFacts> {
        self.prs
            .iter()
            .filter(|p| p.is_open())
            .max_by_key(|p| p.ready_at.max(1))
            .or_else(|| self.prs.iter().max_by_key(|p| p.merged_at.max(p.ready_at)))
    }

    /// What the For you fit checklist reads of this ticket.
    pub fn ticket_facts(&self) -> crate::foryou::TicketFacts {
        crate::foryou::TicketFacts {
            key: self.key.clone(),
            title: self.title.clone(),
            description: self.description.clone(),
            issue_type: self.issue_type.clone(),
            labels: self.labels.clone(),
            components: self.components.clone(),
            priority: self.priority.clone(),
            points: self.points,
            repos: self.repos.clone(),
            repo_source: self.repo_source.clone(),
            tests: self.tests,
            tests_why: self.tests_why.clone(),
        }
    }

    /// Whether a person owns the ticket and it is not the viewer.
    pub fn is_someone_elses(&self, viewer: Option<&Viewer>) -> bool {
        match self.assignee.kind {
            AssigneeKind::Person => !viewer
                .and_then(|v| v.jira_account.as_deref())
                .is_some_and(|a| !a.is_empty() && a == self.assignee.account_id),
            _ => false,
        }
    }
}

/// An order rule already in the store, as the brain needs to see it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExistingRule {
    pub id: String,
    pub subject: String,
    pub kind: crate::course_model::RuleKind,
    pub object: Option<String>,
    pub condition: Option<crate::course_model::Condition>,
    /// A person added or accepted it (or Jira says so): it is enforced.
    pub binding: bool,
    /// The wait is over (the engine reads the object's state).
    pub met: bool,
}

// ── The board the brain reads ──────────────────────────────────────────────

/// Everything the brain reads for one team's board: the engine's facts
/// (`course_model::CourseFacts`) joined with what only the brain's inputs
/// hold (`Extras`), in the shape the rules read.
#[derive(Debug, Clone, Default)]
pub struct Board {
    pub team: String,
    pub board: BoardKind,
    pub sprint: Option<SprintFacts>,
    pub viewer: Option<Viewer>,
    pub items: Vec<ItemFacts>,
    pub rules: Vec<ExistingRule>,
    pub changes: BTreeMap<String, ChangeFacts>,
    pub history: TeamHistory,
    /// The team's median time in each stage and its sample count, by stage
    /// code (the engine's `cycle_times`).
    pub cycle: BTreeMap<String, (i64, u32)>,
    pub reviewers: Vec<ReviewerCandidate>,
    /// Suggestions people hid: (id, fingerprint).
    pub dismissed: Vec<(String, String)>,
    /// What the app map says each ticket touches (`course_map`), read once
    /// per answer; `None` when the map was not read.
    pub map: Option<std::sync::Arc<crate::course_map::MapReach>>,
}

/// The ticket's person, as Jira names them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Person {
    pub account_id: String,
    pub login: String,
}

/// What the For you fit checklist reads of a ticket, which the engine's
/// item facts do not carry.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct TicketInfo {
    pub description: String,
    pub issue_type: String,
    pub priority: String,
    pub labels: Vec<String>,
    pub components: Vec<String>,
    pub points: Option<f64>,
    pub repos: Vec<String>,
    pub repo_source: String,
    pub tests: Option<bool>,
    pub tests_why: String,
}

/// What a pull request's record holds that the engine's fact does not.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PrExtra {
    pub author: String,
    /// The checks failing now, flaky ones left out.
    pub failing: Vec<String>,
    pub in_queue: bool,
    pub left_queue: Option<String>,
    pub conflict: bool,
}

impl PrExtra {
    /// Read from the shared record. Failing checks are read the way For you
    /// reads them (`foryou_signals::failing_names`, flaky ones left out).
    pub fn from_record(rec: &PrRecord) -> PrExtra {
        let flaky = crate::pr_record::flaky_checks(&rec.check_attempts);
        PrExtra {
            author: rec.author.clone(),
            failing: crate::foryou_signals::failing_names(rec)
                .into_iter()
                .filter(|n| !flaky.contains(n))
                .collect(),
            in_queue: rec.in_queue,
            left_queue: rec.left_queue.clone(),
            conflict: rec.conflict == Some(true),
        }
    }
}

/// What a run waits for or failed on, in words.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RunNote {
    /// From `run_wait::WaitingOn::action`.
    pub waiting_action: String,
    pub failure: String,
}

/// The brain's inputs beyond the engine's `CourseFacts`.
#[derive(Debug, Clone, Default)]
pub struct Extras {
    pub viewer: Option<Viewer>,
    /// By item key.
    pub people: BTreeMap<String, Person>,
    /// By item key.
    pub tickets: BTreeMap<String, TicketInfo>,
    /// By `owner/name#number`.
    pub prs: BTreeMap<String, PrExtra>,
    /// By run id.
    pub runs: BTreeMap<String, RunNote>,
    /// By item key: what each item's plan or pull request adds and uses.
    pub changes: BTreeMap<String, ChangeFacts>,
    pub history: TeamHistory,
    pub reviewers: Vec<ReviewerCandidate>,
    /// The app map read for this board (`course_map::read`).
    pub map: Option<std::sync::Arc<crate::course_map::MapReach>>,
}

fn stage_of(s: crate::course_model::Stage) -> Stage {
    use crate::course_model::Stage as S;
    match s {
        S::ToPlan => Stage::ToPlan,
        S::Ready => Stage::Ready,
        S::Building => Stage::Building,
        S::InReview => Stage::InReview,
        S::Merged => Stage::Merged,
        S::Deployed => Stage::Deployed,
        S::DoneNoCode => Stage::DoneInJira,
    }
}

impl Board {
    /// The engine's facts joined with the extras.
    pub fn build(f: &crate::course_model::CourseFacts, x: &Extras) -> Board {
        use crate::course_model::AssigneeKind as K;
        let items = f
            .items
            .iter()
            .map(|i| {
                let person = x.people.get(&i.key).cloned().unwrap_or_default();
                let t = x.tickets.get(&i.key).cloned().unwrap_or_default();
                // The newest run is the one that matters.
                let run = i.runs.iter().max_by_key(|r| r.started_at).map(|r| {
                    let note = x.runs.get(&r.id).cloned().unwrap_or_default();
                    RunFacts {
                        id: r.id.clone(),
                        state: r.state.clone(),
                        step: r.step,
                        steps_total: r.steps_total,
                        started_at: r.started_at,
                        last_event_at: r.last_event_at,
                        waiting_since: r.asked_at,
                        waiting_action: note.waiting_action,
                        failure: note.failure,
                    }
                });
                let prs = i
                    .prs
                    .iter()
                    .map(|p| {
                        let e = x
                            .prs
                            .get(&format!("{}#{}", p.repo, p.number))
                            .cloned()
                            .unwrap_or_default();
                        PrFacts {
                            repo: p.repo.clone(),
                            number: p.number,
                            url: p.url.clone(),
                            title: String::new(),
                            author: e.author,
                            state: match p.state.as_str() {
                                "draft" => "open".into(),
                                s => s.to_string(),
                            },
                            draft: p.state == "draft",
                            requested: p.reviewers.clone(),
                            approved: p.review == "approved",
                            changes_requested: p.review == "changes_requested",
                            ready_at: if p.review_requested_at > 0 {
                                p.review_requested_at
                            } else {
                                p.opened_at
                            },
                            approved_at: p.approved_at,
                            reviewed_at: p.reviewed_at,
                            last_push_at: p.last_push_at,
                            checks: match p.checks.as_str() {
                                "failing" => "red",
                                "passing" => "green",
                                _ => "pending",
                            }
                            .into(),
                            red_since: p.checks_red_since,
                            failing: e.failing,
                            in_queue: e.in_queue,
                            left_queue: e.left_queue,
                            merged_at: p.merged_at,
                            merge_sha: p.merge_sha.clone().unwrap_or_default(),
                            head_sha: p.head_sha.clone(),
                            files: p.files.clone(),
                            conflict: e.conflict,
                        }
                    })
                    .collect();
                ItemFacts {
                    key: i.key.clone(),
                    title: i.title.clone(),
                    url: i.url.clone(),
                    jira_status: i.jira_status.clone(),
                    jira_category: i.jira_category.clone(),
                    issue_type: t.issue_type,
                    priority: t.priority,
                    labels: t.labels,
                    components: t.components,
                    points: t.points,
                    description: t.description,
                    repos: t.repos,
                    repo_source: t.repo_source,
                    tests: t.tests,
                    tests_why: t.tests_why,
                    stage: stage_of(i.stage),
                    assignee: Assignee {
                        kind: match i.assignee.kind {
                            K::Coderhelm => AssigneeKind::Coderhelm,
                            K::Person => AssigneeKind::Person,
                            K::Nobody => AssigneeKind::Nobody,
                        },
                        name: i.assignee.name.clone(),
                        account_id: person.account_id,
                        login: person.login,
                    },
                    in_progress_since: if i.jira_category == "indeterminate" {
                        i.status_since
                    } else {
                        0
                    },
                    run,
                    plan: match &i.plan {
                        Some(p) => PlanFacts {
                            exists: true,
                            approved: false,
                            done: 0,
                            total: 0,
                            open_questions: (0..p.open_questions)
                                .map(|n| format!("open question {}", n + 1))
                                .collect(),
                        },
                        None => PlanFacts::default(),
                    },
                    prs,
                    deployed: i
                        .deploys
                        .iter()
                        .map(|d| {
                            (
                                d.env.clone(),
                                match d.state.as_str() {
                                    "deployed" => "deployed",
                                    "not_deployed" => "not_yet",
                                    _ => "unknown",
                                }
                                .to_string(),
                            )
                        })
                        .collect(),
                }
            })
            .collect();
        // A repository's known deploy environments: seen in history, or
        // known on some item.
        let mut history = x.history.clone();
        for i in &f.items {
            for d in i.deploys.iter().filter(|d| d.state != "unknown") {
                history
                    .deploys
                    .entry(d.repo.clone())
                    .or_default()
                    .insert(d.env.clone());
            }
        }
        Board {
            team: f.team_id.clone(),
            board: if f.board_kind == "kanban" {
                BoardKind::Kanban
            } else {
                BoardKind::Scrum
            },
            sprint: match (f.sprint_start, f.sprint_end) {
                (s, Some(end)) if f.board_kind != "kanban" => Some(SprintFacts {
                    id: f.board_id.clone(),
                    name: String::new(),
                    start: s.unwrap_or(0),
                    end,
                }),
                _ => None,
            },
            viewer: x.viewer.clone(),
            items,
            rules: f
                .rules
                .iter()
                .map(|r| ExistingRule {
                    id: r.id.clone(),
                    subject: r.subject.clone(),
                    kind: r.kind,
                    object: r.object.clone(),
                    condition: r.condition,
                    binding: r.binding,
                    met: r.met,
                })
                .collect(),
            changes: x.changes.clone(),
            history,
            cycle: f
                .cycle_times
                .iter()
                .map(|c| (c.stage.clone(), (c.median_secs, c.samples)))
                .collect(),
            reviewers: x.reviewers.clone(),
            dismissed: f.dismissed.clone(),
            map: x.map.clone(),
        }
    }
}

// ── What the team's history says ───────────────────────────────────────────

/// Samples from the team's own past, for thresholds and forecasts. An empty
/// list means "not enough known": the default is used and says so.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TeamHistory {
    /// Seconds from ready for review to the first human review.
    pub review_wait_secs: Vec<i64>,
    /// Seconds from the last approval to the merge.
    pub approved_to_merge_secs: Vec<i64>,
    /// Seconds between a run's events while it was working.
    pub run_gap_secs: Vec<i64>,
    /// Seconds a run waited for a person's answer.
    pub answer_secs: Vec<i64>,
    /// `owner/name:path` of files CoderHelm changed and a person merged with
    /// no round of changes requested.
    pub clean_files: BTreeSet<String>,
    /// Repository to the environments a deploy was seen in (`deploy_stats`).
    pub deploys: BTreeMap<String, BTreeSet<String>>,
    /// Merged pull requests the samples come from.
    pub merged: usize,
}

impl TeamHistory {
    /// The samples a team's closed pull requests give.
    pub fn from_histories(hist: &[History]) -> TeamHistory {
        let mut h = TeamHistory::default();
        for x in hist.iter().filter(|x| x.merged) {
            h.merged += 1;
            if x.first_human_review_at > x.ready_at && x.ready_at > 0 {
                h.review_wait_secs
                    .push(x.first_human_review_at - x.ready_at);
            }
            if x.merged_at > x.final_approval_at && x.final_approval_at > 0 {
                h.approved_to_merge_secs
                    .push(x.merged_at - x.final_approval_at);
            }
            if x.coderhelm_role == "author" && x.changes_rounds == 0 {
                for f in &x.files {
                    h.clean_files.insert(format!("{}:{f}", x.repo));
                }
            }
        }
        h
    }
}

/// Someone who can be asked to review.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ReviewerCandidate {
    pub login: String,
    /// Reviews asked of them and not done.
    pub waiting: u32,
    /// The files they reviewed, newest review per file.
    pub reviewed: Vec<ReviewedFile>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ReviewedFile {
    pub repo: String,
    pub path: String,
    pub pr: u64,
    pub at: i64,
}

/// The review candidates the team's records give: each person's newest
/// review of each file (from closed histories), and how many reviews they
/// have waiting (open pull requests that ask for them).
pub fn reviewers_from(hist: &[History], open: &[PrRecord]) -> Vec<ReviewerCandidate> {
    let mut by: BTreeMap<String, BTreeMap<(String, String), ReviewedFile>> = BTreeMap::new();
    for h in hist {
        for ev in h.review_log.iter().filter(|e| e.human) {
            if ev.who.is_empty() || ev.who.eq_ignore_ascii_case(&h.author) {
                continue;
            }
            let who = by.entry(ev.who.to_ascii_lowercase()).or_default();
            for f in &h.files {
                let e = who
                    .entry((h.repo.clone(), f.clone()))
                    .or_insert_with(|| ReviewedFile {
                        repo: h.repo.clone(),
                        path: f.clone(),
                        pr: h.number,
                        at: 0,
                    });
                if ev.at >= e.at {
                    e.at = ev.at;
                    e.pr = h.number;
                }
            }
        }
    }
    let mut waiting: BTreeMap<String, u32> = BTreeMap::new();
    for r in open.iter().filter(|r| r.is_open() && !r.draft) {
        for who in &r.requested {
            *waiting.entry(who.to_ascii_lowercase()).or_default() += 1;
        }
    }
    let mut logins: BTreeSet<String> = by.keys().cloned().collect();
    logins.extend(waiting.keys().cloned());
    logins
        .into_iter()
        .map(|l| ReviewerCandidate {
            waiting: waiting.get(&l).copied().unwrap_or(0),
            reviewed: by
                .remove(&l)
                .map(|m| m.into_values().collect())
                .unwrap_or_default(),
            login: l,
        })
        .collect()
}

// ── Change facts ───────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FactKind {
    Endpoint,
    Graphql,
    Event,
    Package,
    Symbol,
    Env,
    Table,
    Column,
    Migration,
    Flag,
    Config,
    Component,
}

impl FactKind {
    pub fn word(self) -> &'static str {
        match self {
            FactKind::Endpoint => "endpoint",
            FactKind::Graphql => "GraphQL field",
            FactKind::Event => "event",
            FactKind::Package => "package",
            FactKind::Symbol => "exported symbol",
            FactKind::Env => "environment variable",
            FactKind::Table => "table",
            FactKind::Column => "column",
            FactKind::Migration => "migration",
            FactKind::Flag => "feature flag",
            FactKind::Config => "setting",
            FactKind::Component => "component",
        }
    }

    pub fn parse(s: &str) -> Option<FactKind> {
        Some(match s.trim().to_ascii_lowercase().as_str() {
            "endpoint" | "route" | "api" => FactKind::Endpoint,
            "graphql" => FactKind::Graphql,
            "event" => FactKind::Event,
            "package" => FactKind::Package,
            "symbol" | "export" | "function" | "type" => FactKind::Symbol,
            "env" | "environment_variable" => FactKind::Env,
            "table" => FactKind::Table,
            "column" => FactKind::Column,
            "migration" => FactKind::Migration,
            "flag" | "feature_flag" => FactKind::Flag,
            "config" | "setting" => FactKind::Config,
            "component" => FactKind::Component,
            _ => return None,
        })
    }

    /// Schema things: a deploy order matters, not just a merge order.
    pub fn is_schema(self) -> bool {
        matches!(
            self,
            FactKind::Table | FactKind::Column | FactKind::Migration
        )
    }
}

/// One thing a change adds, uses or removes, with where it was read.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Fact {
    pub kind: FactKind,
    /// Normalized: `GET /orders/{}`, `orders.delivery_window`, `orders`,
    /// `@acme/shared#Money`, `new-checkout` (lower case).
    pub key: String,
    pub repo: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
    /// The text that says it, copied from what was read.
    pub quote: String,
}

impl Fact {
    /// One line naming the fact for a person.
    pub fn describe(&self) -> String {
        let at = if self.path.is_empty() {
            String::new()
        } else if self.repo.is_empty() {
            format!(" in {}", self.path)
        } else {
            format!(" in {} ({})", self.path, self.repo)
        };
        format!("{} {}{at}", self.kind.word(), self.key)
    }

    pub fn evidence(&self, lead: &str) -> crate::course_model::Evidence {
        crate::course_model::Evidence {
            text: format!("{lead} {}", self.describe()),
            repo: (!self.repo.is_empty()).then(|| self.repo.clone()),
            path: (!self.path.is_empty()).then(|| self.path.clone()),
            line: self.line,
        }
    }
}

/// Whether `used` is the thing `added` makes: the same kind and key (an
/// endpoint by its method and its path as `contracts::paths_match` reads
/// them, an unknown method matching any).
pub fn matches(added: &Fact, used: &Fact) -> bool {
    if added.kind != used.kind {
        return false;
    }
    if added.kind == FactKind::Endpoint {
        let (am, ap) = split_endpoint(&added.key);
        let (um, up) = split_endpoint(&used.key);
        let method = am == um || am == "*" || um == "*";
        return method && contracts::paths_match(ap, up);
    }
    added.key.eq_ignore_ascii_case(&used.key)
}

fn split_endpoint(key: &str) -> (&str, &str) {
    key.split_once(' ').unwrap_or(("*", key))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    #[default]
    Plan,
    Diff,
}

impl Source {
    pub fn code(self) -> &'static str {
        match self {
            Source::Plan => "plan",
            Source::Diff => "diff",
        }
    }
}

/// A file with its repository.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct FileRef {
    pub repo: String,
    pub path: String,
}

/// What one item's plan or pull request changes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ChangeFacts {
    pub item: String,
    pub source: Source,
    /// The head these were read at: a pull request's head commit, or
    /// [`plan_head`].
    pub head: String,
    pub schema: u32,
    pub adds: Vec<Fact>,
    pub uses: Vec<Fact>,
    pub removes: Vec<Fact>,
    /// The files the change touches.
    pub files: Vec<FileRef>,
    /// Files one import hop from those (the code graph), for "not provably
    /// independent". Filled by the worker pass from the graph; empty when the
    /// graph is off or not built, which `graph_read` says.
    pub neighbors: Vec<FileRef>,
    pub graph_read: bool,
    pub read_at: i64,
}

impl ChangeFacts {
    pub fn is_empty(&self) -> bool {
        self.adds.is_empty()
            && self.uses.is_empty()
            && self.removes.is_empty()
            && self.files.is_empty()
    }

    /// The facts of a pull request win over the plan's for the same item:
    /// what was written is truer than what was planned. Files and facts
    /// are the union, a fact the diff has replacing the plan's.
    pub fn merge(plan: &ChangeFacts, diff: &ChangeFacts) -> ChangeFacts {
        let mut out = diff.clone();
        let keep = |own: &mut Vec<Fact>, other: &[Fact]| {
            for f in other {
                if !own.iter().any(|o| o.kind == f.kind && o.key == f.key) {
                    own.push(f.clone());
                }
            }
            own.truncate(MAX_FACTS);
        };
        keep(&mut out.adds, &plan.adds);
        keep(&mut out.uses, &plan.uses);
        keep(&mut out.removes, &plan.removes);
        for f in &plan.files {
            if !out.files.contains(f) {
                out.files.push(f.clone());
            }
        }
        out.files.truncate(MAX_FILES);
        out
    }
}

/// The head of a plan: a hash of the text the facts are read from.
pub fn plan_head(tasks: &str, design: &str) -> String {
    let mut h = Sha256::new();
    h.update(tasks.as_bytes());
    h.update([0]);
    h.update(design.as_bytes());
    hex::encode(&h.finalize()[..8])
}

fn norm_ws(s: &str) -> String {
    s.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase()
}

fn re(p: &str) -> Regex {
    Regex::new(p).expect("valid pattern")
}

/// Normalizes a model's or a pattern's key for its kind. `None`: not a key
/// this kind can have, so the fact is dropped.
pub fn norm_key(kind: FactKind, raw: &str) -> Option<String> {
    let raw = raw.trim();
    if raw.is_empty() || raw.len() > MAX_KEY || raw.contains('\n') {
        return None;
    }
    match kind {
        FactKind::Endpoint => {
            let (method, path) = match raw.split_once(' ') {
                Some((m, p)) if m.chars().all(|c| c.is_ascii_alphabetic()) => {
                    (m.to_ascii_uppercase(), p.trim())
                }
                _ => ("*".to_string(), raw),
            };
            let path = contracts::norm_path(path)?;
            Some(format!("{method} {path}"))
        }
        FactKind::Column => {
            let (t, c) = raw.rsplit_once('.')?;
            let t = t.rsplit('.').next()?;
            let ok =
                |s: &str| !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
            (ok(t) && ok(c))
                .then(|| format!("{}.{}", t.to_ascii_lowercase(), c.to_ascii_lowercase()))
        }
        FactKind::Table => {
            let t = raw.rsplit('.').next()?;
            t.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_')
                .then(|| t.to_ascii_lowercase())
        }
        FactKind::Flag | FactKind::Env | FactKind::Config => Some(raw.to_ascii_lowercase()),
        _ => Some(raw.to_string()),
    }
}

// ── Reading a pull request's patches, with patterns ────────────────────────

static CREATE_TABLE: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r#"(?i)\bcreate\s+(?:unlogged\s+)?table\s+(?:if\s+not\s+exists\s+)?["`]?(?:\w+["`]?\.["`]?)?(\w+)"#,
    )
});
static ALTER_TABLE: LazyLock<Regex> = LazyLock::new(|| {
    re(r#"(?i)\balter\s+table\s+(?:only\s+)?(?:if\s+exists\s+)?["`]?(?:\w+["`]?\.["`]?)?(\w+)"#)
});
static ADD_COLUMN: LazyLock<Regex> = LazyLock::new(|| {
    re(r#"(?i)\badd\s+(?:column\s+)?(?:if\s+not\s+exists\s+)?["`]?(\w+)["`]?\s+\w"#)
});
static DROP_COLUMN: LazyLock<Regex> =
    LazyLock::new(|| re(r#"(?i)\bdrop\s+column\s+(?:if\s+exists\s+)?["`]?(\w+)"#));
static DROP_TABLE: LazyLock<Regex> = LazyLock::new(|| {
    re(r#"(?i)\bdrop\s+table\s+(?:if\s+exists\s+)?["`]?(?:\w+["`]?\.["`]?)?(\w+)"#)
});
static SQL_READ: LazyLock<Regex> =
    LazyLock::new(|| re(r#"\b(?:FROM|JOIN|INTO|UPDATE|from|join|into|update)\s+["`]?(\w+)["`]?"#));
static SQL_VERB: LazyLock<Regex> = LazyLock::new(|| re(r"(?i)\b(?:select|insert|update|delete)\b"));

/// Words after FROM or UPDATE that are not tables.
const NOT_TABLES: &[&str] = &[
    "select", "set", "values", "dual", "lateral", "only", "the", "a", "an", "this", "that",
    "where", "table", "if", "each", "all", "it", "each",
];

/// Whether a path is a database migration.
pub fn is_migration_path(path: &str) -> bool {
    let p = path.to_ascii_lowercase();
    p.contains("migration")
        || p.contains("/migrate/")
        || p.contains("alembic")
        || p.starts_with("db/migrate/")
        || (p.ends_with(".sql") && (p.contains("/db/") || p.starts_with("db/")))
}

fn quote_of(line: &str) -> String {
    let t = line.trim();
    t.chars().take(160).collect()
}

/// The facts a pull request's patches state, by patterns alone: the routes,
/// events, GraphQL fields and variables the added lines expose and use
/// (`contracts::extract`), SQL migrations (tables and columns created or
/// dropped), and the tables other files' queries read. `patches` is each
/// changed file's path and its unified patch.
pub fn facts_from_patches(repo: &str, patches: &[(String, String)]) -> ChangeFacts {
    let mut out = ChangeFacts {
        source: Source::Diff,
        schema: SCHEMA,
        ..Default::default()
    };
    for (path, patch) in patches {
        if out.files.len() < MAX_FILES {
            out.files.push(FileRef {
                repo: repo.to_string(),
                path: path.clone(),
            });
        }
        let (removed_lines, added_lines) = contracts::patch_lines(patch);
        let added = added_lines.join("\n");
        let mk = |kind: FactKind, key: &str, quote: &str| Fact {
            kind,
            key: key.to_string(),
            repo: repo.to_string(),
            path: path.clone(),
            line: None,
            quote: quote_of(quote),
        };
        let quote_for = |needle: &str| -> String {
            added_lines
                .iter()
                .find(|l| l.contains(needle))
                .map(|l| l.as_str())
                .unwrap_or(needle)
                .to_string()
        };
        for e in contracts::extract(path, &added, &|_| false) {
            let kind = match e.kind {
                Kind::Endpoint => FactKind::Endpoint,
                Kind::Graphql => FactKind::Graphql,
                Kind::Event => FactKind::Event,
                Kind::Package => FactKind::Package,
                Kind::Symbol => FactKind::Symbol,
                Kind::Env => FactKind::Env,
            };
            let key = if kind == FactKind::Endpoint {
                let m = if e.detail.is_empty() {
                    "*"
                } else {
                    e.detail.as_str()
                };
                norm_key(kind, &format!("{m} {}", e.key))
            } else {
                norm_key(kind, &e.key)
            };
            let Some(key) = key else { continue };
            let last = key
                .rsplit(['/', ' ', '.'])
                .next()
                .unwrap_or(&key)
                .to_string();
            let f = mk(kind, &key, &quote_for(&last));
            match e.side {
                Side::Exposes => out.adds.push(f),
                Side::Uses => out.uses.push(f),
            }
        }
        if is_migration_path(path) {
            let mut table: Option<String> = None;
            for l in &added_lines {
                if let Some(c) = CREATE_TABLE.captures(l) {
                    let t = c[1].to_ascii_lowercase();
                    out.adds.push(mk(FactKind::Table, &t, l));
                    table = Some(t);
                }
                if let Some(c) = ALTER_TABLE.captures(l) {
                    table = Some(c[1].to_ascii_lowercase());
                }
                if let (Some(t), Some(c)) = (&table, ADD_COLUMN.captures(l)) {
                    let col = c[1].to_ascii_lowercase();
                    let word = col.as_str();
                    if !matches!(
                        word,
                        "constraint" | "primary" | "foreign" | "unique" | "index" | "check"
                    ) {
                        out.adds
                            .push(mk(FactKind::Column, &format!("{t}.{col}"), l));
                    }
                }
                if let (Some(t), Some(c)) = (&table, DROP_COLUMN.captures(l)) {
                    out.removes.push(mk(
                        FactKind::Column,
                        &format!("{t}.{}", c[1].to_ascii_lowercase()),
                        l,
                    ));
                }
                if let Some(c) = DROP_TABLE.captures(l) {
                    out.removes
                        .push(mk(FactKind::Table, &c[1].to_ascii_lowercase(), l));
                }
            }
            let name = path.rsplit('/').next().unwrap_or(path);
            out.adds.push(mk(FactKind::Migration, name, name));
        } else {
            for l in added_lines.iter().filter(|l| SQL_VERB.is_match(l)) {
                for c in SQL_READ.captures_iter(l) {
                    let t = c[1].to_ascii_lowercase();
                    if NOT_TABLES.contains(&t.as_str()) || t.len() < 3 {
                        continue;
                    }
                    out.uses.push(mk(FactKind::Table, &t, l));
                }
            }
        }
        // What a patch deletes of the contracts it used to expose.
        let removed_text = removed_lines
            .iter()
            .map(|(_, t)| t.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        for e in contracts::extract(path, &removed_text, &|_| false) {
            if e.side != Side::Exposes {
                continue;
            }
            let (kind, key) = match e.kind {
                Kind::Endpoint => {
                    let m = if e.detail.is_empty() {
                        "*"
                    } else {
                        e.detail.as_str()
                    };
                    (
                        FactKind::Endpoint,
                        norm_key(FactKind::Endpoint, &format!("{m} {}", e.key)),
                    )
                }
                Kind::Graphql => (FactKind::Graphql, norm_key(FactKind::Graphql, &e.key)),
                Kind::Event => (FactKind::Event, norm_key(FactKind::Event, &e.key)),
                _ => continue,
            };
            let Some(key) = key else { continue };
            // Rewritten, not removed: the added side still exposes it.
            if out.adds.iter().any(|a| a.kind == kind && a.key == key) {
                continue;
            }
            out.removes.push(mk(kind, &key, &e.key));
        }
    }
    finish(&mut out);
    out
}

/// Sorts, drops repeats and caps each list.
fn finish(c: &mut ChangeFacts) {
    for list in [&mut c.adds, &mut c.uses, &mut c.removes] {
        list.sort();
        list.dedup_by(|a, b| a.kind == b.kind && a.key == b.key && a.path == b.path);
        list.truncate(MAX_FACTS);
    }
    c.files.sort();
    c.files.dedup();
    c.files.truncate(MAX_FILES);
    c.neighbors.sort();
    c.neighbors.dedup();
}

// ── Reading a plan (or a diff) with a model ────────────────────────────────

/// What a model is given to read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Input {
    pub item: String,
    pub source: Source,
    /// The repository the item mainly changes (`owner/name`), used for facts
    /// that name no other.
    pub repo: String,
    pub head: String,
    /// Files the text names (a plan's file list; a diff's changed files).
    pub files: Vec<String>,
    /// The text: a plan's `tasks.md` and `design.md`, or a diff's added
    /// lines under their file names.
    pub text: String,
}

impl Input {
    /// A plan as the model reads it.
    pub fn for_plan(item: &str, repo: &str, tasks: &str, design: &str) -> Input {
        let view = crate::plan_view::parse(tasks, design);
        let mut text = format!(
            "## tasks.md\n{}\n\n## design.md\n{}\n",
            tasks.trim(),
            design.trim()
        );
        text.truncate(floor_boundary(&text, MAX_INPUT_CHARS));
        Input {
            item: item.to_string(),
            source: Source::Plan,
            repo: repo.to_string(),
            head: plan_head(tasks, design),
            files: view.files,
            text,
        }
    }

    /// A pull request's added lines, file by file, as the model reads them.
    pub fn for_diff(item: &str, repo: &str, head: &str, patches: &[(String, String)]) -> Input {
        let mut text = String::new();
        let mut files = Vec::new();
        for (path, patch) in patches {
            files.push(path.clone());
            let (_, added) = contracts::patch_lines(patch);
            if added.is_empty() || text.len() >= MAX_INPUT_CHARS {
                continue;
            }
            text.push_str(&format!("### {path}\n"));
            for l in added {
                text.push_str(&l);
                text.push('\n');
            }
        }
        text.truncate(floor_boundary(&text, MAX_INPUT_CHARS));
        Input {
            item: item.to_string(),
            source: Source::Diff,
            repo: repo.to_string(),
            head: head.to_string(),
            files,
            text,
        }
    }
}

fn floor_boundary(s: &str, max: usize) -> usize {
    let mut n = max.min(s.len());
    while n > 0 && !s.is_char_boundary(n) {
        n -= 1;
    }
    n
}

/// The system prompt: what to read and how to answer.
pub const SYSTEM: &str = "You read one software change (a plan or the added lines of a pull request) and list, as JSON, what it ADDS, USES and REMOVES. You do not judge it. You list only what the text says; a thing the text does not say is left out.\n\
Kinds: endpoint (an HTTP route; key is METHOD /path), graphql (key Type.field), event (a topic or queue message), package, symbol (an exported function, type or constant; key package#Name or the path of its file plus the name), env (an environment variable), table, column (key table.column), migration (a database migration file), flag (a feature flag), config (a setting), component (a UI component).\n\
ADDS: the change creates it. USES: the change calls, reads, queries or renders something that already exists or that another change is making. REMOVES: the change deletes or renames it.\n\
Every fact has: kind, key, path (a file named in the text, or empty), quote (a SHORT piece copied word for word from the text that says it). A fact without a verbatim quote is not allowed.\n\
Also list files: every file path the text says the change touches, each as {\"path\": \"...\", \"repo\": \"owner/name or empty\"}.\n\
Answer with one JSON object and nothing else: {\"adds\":[...],\"uses\":[...],\"removes\":[...],\"files\":[...]}. When the text states nothing, answer {\"adds\":[],\"uses\":[],\"removes\":[],\"files\":[]}.";

/// The shape the answer must have: the API holds the model to it
/// (structured outputs), and [`parse_reply`] checks the content.
pub fn output_schema() -> serde_json::Value {
    let fact = serde_json::json!({
        "type": "object",
        "properties": {
            "kind": {"type": "string", "enum": [
                "endpoint", "graphql", "event", "package", "symbol", "env", "table",
                "column", "migration", "flag", "config", "component"
            ]},
            "key": {"type": "string"},
            "path": {"type": "string"},
            "repo": {"type": "string"},
            "quote": {"type": "string"}
        },
        "required": ["kind", "key", "path", "repo", "quote"],
        "additionalProperties": false
    });
    let list = serde_json::json!({"type": "array", "items": fact});
    serde_json::json!({
        "type": "object",
        "properties": {
            "adds": list,
            "uses": list,
            "removes": list,
            "files": {"type": "array", "items": {
                "type": "object",
                "properties": {"path": {"type": "string"}, "repo": {"type": "string"}},
                "required": ["path", "repo"],
                "additionalProperties": false
            }}
        },
        "required": ["adds", "uses", "removes", "files"],
        "additionalProperties": false
    })
}

/// The user message for one input.
pub fn prompt(input: &Input) -> String {
    format!(
        "Item: {}\nSource: {}\nRepository: {}\nFiles named: {}\n\n<text>\n{}\n</text>",
        input.item,
        input.source.code(),
        if input.repo.is_empty() {
            "unknown"
        } else {
            &input.repo
        },
        if input.files.is_empty() {
            "none".to_string()
        } else {
            input.files.join(", ")
        },
        input.text
    )
}

/// A reply read and checked.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Parsed {
    pub facts: ChangeFacts,
    /// Facts the check refused: not a kind, no key, a quote that is not in
    /// the text, a file the text never names.
    pub dropped: usize,
}

/// Reads a model's JSON reply and keeps only what the text backs. `None`
/// when the reply holds no JSON object at all.
pub fn parse_reply(reply: &str, input: &Input, now: i64) -> Option<Parsed> {
    let start = reply.find('{')?;
    let end = reply.rfind('}')?;
    if end < start {
        return None;
    }
    let v: serde_json::Value = serde_json::from_str(&reply[start..=end]).ok()?;
    let hay = norm_ws(&input.text);
    let named =
        |p: &str| input.files.iter().any(|f| f == p) || hay.contains(&p.to_ascii_lowercase());
    let mut out = ChangeFacts {
        item: input.item.clone(),
        source: input.source,
        head: input.head.clone(),
        schema: SCHEMA,
        read_at: now,
        ..Default::default()
    };
    let mut dropped = 0;
    let read = |list: &str, into: &mut Vec<Fact>, dropped: &mut usize| {
        for f in v[list].as_array().into_iter().flatten().take(MAX_FACTS * 2) {
            let kind = f["kind"].as_str().and_then(FactKind::parse);
            let key = kind.and_then(|k| norm_key(k, f["key"].as_str().unwrap_or("")));
            let quote = f["quote"].as_str().unwrap_or("").trim();
            let path = f["path"].as_str().unwrap_or("").trim();
            let backed = !quote.is_empty() && hay.contains(&norm_ws(quote));
            let path_ok = path.is_empty() || named(path);
            match (kind, key) {
                (Some(kind), Some(key)) if backed && path_ok => into.push(Fact {
                    kind,
                    key,
                    repo: f["repo"]
                        .as_str()
                        .filter(|r| r.contains('/'))
                        .unwrap_or(&input.repo)
                        .to_string(),
                    path: path.to_string(),
                    line: None,
                    quote: quote.chars().take(160).collect(),
                }),
                _ => *dropped += 1,
            }
        }
    };
    read("adds", &mut out.adds, &mut dropped);
    read("uses", &mut out.uses, &mut dropped);
    read("removes", &mut out.removes, &mut dropped);
    for f in v["files"].as_array().into_iter().flatten() {
        let path = f["path"].as_str().unwrap_or("").trim();
        if path.is_empty() || !named(path) {
            dropped += 1;
            continue;
        }
        out.files.push(FileRef {
            repo: f["repo"]
                .as_str()
                .filter(|r| r.contains('/'))
                .unwrap_or(&input.repo)
                .to_string(),
            path: path.to_string(),
        });
    }
    for p in &input.files {
        out.files.push(FileRef {
            repo: input.repo.clone(),
            path: p.clone(),
        });
    }
    finish(&mut out);
    Some(Parsed {
        facts: out,
        dropped,
    })
}

// ── The cache ──────────────────────────────────────────────────────────────

/// Whether the stored facts are still the right ones for `head`.
pub fn is_fresh(cached: Option<&ChangeFacts>, head: &str) -> bool {
    cached.is_some_and(|c| c.schema == SCHEMA && c.head == head && !head.is_empty())
}

/// What [`refresh`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refreshed {
    pub facts: ChangeFacts,
    /// The reader ran (false: the cache was current).
    pub ran: bool,
}

/// The facts for `head`: the cached ones when they are for this head and
/// schema, otherwise what `read` makes. A reader that fails leaves the cached
/// facts as they were (`Err`).
pub async fn refresh<F, Fut>(
    cached: Option<ChangeFacts>,
    head: &str,
    read: F,
) -> Result<Refreshed, String>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<ChangeFacts, String>>,
{
    if let Some(c) = cached.filter(|c| is_fresh(Some(c), head)) {
        return Ok(Refreshed {
            facts: c,
            ran: false,
        });
    }
    let facts = read().await?;
    Ok(Refreshed { facts, ran: true })
}

/// Settings-table partition of a team's Navigator rows.
pub fn pk(team: &str) -> String {
    format!("COURSE#{team}")
}

/// Sort key of one item's facts from one source.
pub fn sk(item: &str, source: Source) -> String {
    format!("FACTS#{}#{}", item.to_ascii_uppercase(), source.code())
}

/// Days a row is kept after it was last written.
pub const KEEP_DAYS: i64 = 45;

/// Where the plan's files are in the bucket, repository-scoped first and the
/// older ticket-only prefix after (the same places the run page reads).
pub fn openspec_prefixes(team: &str, ticket: &str, repo: &str) -> Vec<String> {
    let t = ticket.to_lowercase();
    let mut out = Vec::new();
    if let Some((owner, name)) = repo.split_once('/') {
        out.push(format!("teams/{team}/runs/{t}/openspec/{owner}__{name}"));
    }
    out.push(format!("teams/{team}/runs/{t}/openspec"));
    out
}

/// Whether a stored row carries the asking team's id. A row with no team, or
/// another team's, is never read.
pub fn row_belongs_to(
    team: &str,
    row: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
) -> bool {
    !team.is_empty()
        && row
            .get("team_id")
            .and_then(|v| v.as_s().ok())
            .map(String::as_str)
            == Some(team)
}

/// Stores each item's facts in the settings table. Every read checks the row
/// is the asking team's.
pub struct DynamoFacts<'a> {
    pub client: &'a aws_sdk_dynamodb::Client,
    pub table: &'a str,
}

impl DynamoFacts<'_> {
    pub async fn get(&self, team: &str, item: &str, source: Source) -> Option<ChangeFacts> {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        if team.is_empty() {
            return None;
        }
        let r = self
            .client
            .get_item()
            .table_name(self.table)
            .key("pk", A::S(pk(team)))
            .key("sk", A::S(sk(item, source)))
            .send()
            .await
            .ok()?;
        let it = r.item()?;
        // A row that is not this team's is never read.
        if !row_belongs_to(team, it) {
            return None;
        }
        let body = it.get("body")?.as_s().ok()?;
        serde_json::from_str(body).ok()
    }

    /// Every row of the team's stored facts, as the table returns them (the
    /// caller reads them through `course_wire::team_rows`, which drops any row
    /// that is not the team's). Bounded: a team's sprint has at most a few
    /// hundred items.
    pub async fn all_rows(
        &self,
        team: &str,
    ) -> Result<
        Vec<std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>>,
        String,
    > {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        if team.is_empty() {
            return Ok(Vec::new());
        }
        let mut rows = Vec::new();
        let mut start = None;
        for _ in 0..10 {
            let out = self
                .client
                .query()
                .table_name(self.table)
                .key_condition_expression("pk = :p AND begins_with(sk, :s)")
                .expression_attribute_values(":p", A::S(pk(team)))
                .expression_attribute_values(":s", A::S("FACTS#".into()))
                .set_exclusive_start_key(start.take())
                .send()
                .await
                .map_err(|e| e.to_string())?;
            rows.extend(out.items().iter().cloned());
            match out.last_evaluated_key() {
                Some(k) if !k.is_empty() => start = Some(k.clone()),
                _ => break,
            }
        }
        Ok(rows)
    }

    pub async fn put(&self, team: &str, facts: &ChangeFacts, now: i64) -> Result<(), String> {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        if team.is_empty() || facts.item.is_empty() {
            return Err("a team and an item are needed".into());
        }
        let body = serde_json::to_string(facts).map_err(|e| e.to_string())?;
        self.client
            .put_item()
            .table_name(self.table)
            .item("pk", A::S(pk(team)))
            .item("sk", A::S(sk(&facts.item, facts.source)))
            .item("team_id", A::S(team.to_string()))
            .item("head", A::S(facts.head.clone()))
            .item("schema", A::N(facts.schema.to_string()))
            .item("body", A::S(body))
            .item("updated_at", A::N(now.to_string()))
            .item("ttl", A::N((now + KEEP_DAYS * 86_400).to_string()))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

// ── Tests ──────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn patch(lines: &[&str]) -> String {
        let mut s = String::from("@@ -0,0 +1,9 @@\n");
        for l in lines {
            s.push('+');
            s.push_str(l);
            s.push('\n');
        }
        s
    }

    #[test]
    fn a_migration_patch_adds_its_table_and_columns() {
        let p = patch(&[
            "ALTER TABLE orders",
            "  ADD COLUMN delivery_window text,",
            "  ADD COLUMN notes text;",
            "CREATE TABLE IF NOT EXISTS carriers (id uuid);",
        ]);
        let f = facts_from_patches(
            "acme/api",
            &[("db/migrations/0042_delivery_window.sql".into(), p)],
        );
        let keys: Vec<(FactKind, &str)> = f.adds.iter().map(|a| (a.kind, a.key.as_str())).collect();
        assert!(keys.contains(&(FactKind::Column, "orders.delivery_window")));
        assert!(keys.contains(&(FactKind::Column, "orders.notes")));
        assert!(keys.contains(&(FactKind::Table, "carriers")));
        assert!(keys.contains(&(FactKind::Migration, "0042_delivery_window.sql")));
        let col = f
            .adds
            .iter()
            .find(|a| a.key == "orders.delivery_window")
            .unwrap();
        assert!(col.quote.contains("delivery_window"), "{col:?}");
        assert_eq!(col.path, "db/migrations/0042_delivery_window.sql");
    }

    #[test]
    fn a_dropped_column_is_a_removal() {
        let p = patch(&["ALTER TABLE orders DROP COLUMN legacy_code;"]);
        let f = facts_from_patches("acme/api", &[("db/migrations/0050_drop.sql".into(), p)]);
        assert!(f
            .removes
            .iter()
            .any(|r| r.kind == FactKind::Column && r.key == "orders.legacy_code"));
    }

    #[test]
    fn a_route_in_added_code_is_an_added_endpoint() {
        let p = patch(&[
            "import express from 'express';",
            "router.get('/orders/:id/eta', handler);",
        ]);
        let f = facts_from_patches("acme/api", &[("api/orders/eta.ts".into(), p)]);
        assert!(
            f.adds
                .iter()
                .any(|a| a.kind == FactKind::Endpoint && a.key == "GET /orders/{}/eta"),
            "{:?}",
            f.adds
        );
    }

    #[test]
    fn a_query_in_code_uses_its_table() {
        let p = patch(&["const rows = await db.query('SELECT id FROM orders WHERE open')"]);
        let f = facts_from_patches("acme/api", &[("api/orders/list.ts".into(), p)]);
        assert!(f
            .uses
            .iter()
            .any(|u| u.kind == FactKind::Table && u.key == "orders"));
    }

    #[test]
    fn endpoints_match_by_path_and_method() {
        let mk = |k: &str| Fact {
            kind: FactKind::Endpoint,
            key: k.into(),
            repo: "r".into(),
            path: "p".into(),
            line: None,
            quote: "q".into(),
        };
        assert!(matches(
            &mk("GET /orders/{}/eta"),
            &mk("GET /orders/{}/eta")
        ));
        assert!(matches(
            &mk("GET /orders/{}/eta"),
            &mk("* /api/orders/{}/eta")
        ));
        assert!(!matches(
            &mk("POST /orders/{}/eta"),
            &mk("GET /orders/{}/eta")
        ));
        assert!(!matches(
            &mk("GET /orders/{}/eta"),
            &mk("GET /carriers/{}/eta")
        ));
    }

    fn input() -> Input {
        Input::for_plan(
            "ACME-239",
            "acme/api",
            "## acme/api\n- [ ] Add `GET /orders/:id/eta` in api/orders/eta.ts\n- [ ] Migration 0042 adds orders.delivery_window in db/migrations/0042.sql\n",
            "",
        )
    }

    #[test]
    fn a_reply_keeps_only_what_the_text_says() {
        let reply = r#"Sure: {"adds":[
            {"kind":"endpoint","key":"GET /orders/:id/eta","path":"api/orders/eta.ts","quote":"Add `GET /orders/:id/eta` in api/orders/eta.ts"},
            {"kind":"column","key":"orders.delivery_window","path":"db/migrations/0042.sql","quote":"adds orders.delivery_window"},
            {"kind":"table","key":"invented","path":"","quote":"creates a table nobody wrote"},
            {"kind":"flag","key":"x","path":"not/in/the/plan.ts","quote":"Add `GET"}
          ],"uses":[],"removes":[],"files":[{"path":"api/orders/eta.ts","repo":""},{"path":"secret/file.ts","repo":""}]}"#;
        let p = parse_reply(reply, &input(), 100).unwrap();
        let keys: Vec<&str> = p.facts.adds.iter().map(|a| a.key.as_str()).collect();
        assert_eq!(keys, vec!["GET /orders/{}/eta", "orders.delivery_window"]);
        // The made-up table, the flag on a file the plan never names, and the
        // made-up file.
        assert_eq!(p.dropped, 3);
        assert!(p.facts.files.iter().all(|f| f.path != "secret/file.ts"));
        assert!(p.facts.files.iter().any(|f| f.path == "api/orders/eta.ts"));
        assert_eq!(p.facts.head, input().head);
    }

    #[test]
    fn a_reply_with_no_json_is_nothing() {
        assert!(parse_reply("I could not read it", &input(), 1).is_none());
    }

    #[test]
    fn the_diff_wins_over_the_plan_for_the_same_item() {
        let mk = |k: &str, q: &str| Fact {
            kind: FactKind::Symbol,
            key: k.into(),
            repo: "r".into(),
            path: "p".into(),
            line: None,
            quote: q.into(),
        };
        let plan = ChangeFacts {
            adds: vec![mk("a", "plan"), mk("b", "plan")],
            ..Default::default()
        };
        let diff = ChangeFacts {
            adds: vec![mk("a", "diff")],
            ..Default::default()
        };
        let m = ChangeFacts::merge(&plan, &diff);
        assert_eq!(m.adds.len(), 2);
        assert_eq!(m.adds.iter().find(|f| f.key == "a").unwrap().quote, "diff");
    }

    #[tokio::test]
    async fn the_reader_runs_once_per_head() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let runs = AtomicUsize::new(0);
        let read = |head: &str| {
            runs.fetch_add(1, Ordering::SeqCst);
            let c = ChangeFacts {
                item: "ACME-1".into(),
                head: head.into(),
                schema: SCHEMA,
                ..Default::default()
            };
            async move { Ok::<_, String>(c) }
        };
        let first = refresh(None, "h1", || read("h1")).await.unwrap();
        assert!(first.ran);
        let again = refresh(Some(first.facts.clone()), "h1", || read("h1"))
            .await
            .unwrap();
        assert!(!again.ran);
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        let moved = refresh(Some(first.facts), "h2", || read("h2"))
            .await
            .unwrap();
        assert!(moved.ran);
        assert_eq!(runs.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn an_older_schema_is_read_again() {
        let c = ChangeFacts {
            head: "h".into(),
            schema: SCHEMA - 1,
            ..Default::default()
        };
        assert!(!is_fresh(Some(&c), "h"));
    }

    #[test]
    fn the_plan_head_follows_its_text() {
        assert_eq!(plan_head("a", "b"), plan_head("a", "b"));
        assert_ne!(plan_head("a", "b"), plan_head("a", "c"));
    }

    #[test]
    fn keys_are_normalized_by_kind() {
        assert_eq!(
            norm_key(FactKind::Column, "public.Orders.Delivery_Window").as_deref(),
            Some("orders.delivery_window")
        );
        assert!(norm_key(FactKind::Column, "justone").is_none());
        assert_eq!(
            norm_key(FactKind::Endpoint, "get /Orders/:id").as_deref(),
            Some("GET /orders/{}")
        );
        assert!(norm_key(FactKind::Endpoint, "orders").is_none());
    }

    #[test]
    fn reviewers_come_from_who_reviewed_and_who_is_waiting() {
        let mut h = History {
            repo: "acme/api".into(),
            number: 7,
            author: "sam".into(),
            merged: true,
            files: vec!["api/orders/list.ts".into()],
            ..Default::default()
        };
        h.review_log = vec![
            crate::pr_record::ReviewEvent {
                who: "Dana".into(),
                state: "APPROVED".into(),
                at: 500,
                human: true,
                ..Default::default()
            },
            crate::pr_record::ReviewEvent {
                who: "sam".into(),
                state: "COMMENTED".into(),
                at: 600,
                human: true,
                ..Default::default()
            },
        ];
        let r = reviewers_from(&[h], &[]);
        assert_eq!(r.len(), 1, "the author never reviews their own: {r:?}");
        assert_eq!(r[0].login, "dana");
        assert_eq!(r[0].reviewed[0].pr, 7);
    }
}
