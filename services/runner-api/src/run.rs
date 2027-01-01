//! Claiming an offered run, what the claim hands over, and finishing.
//!
//! `POST /api/runner/runs/{run_id}/claim` turns an [`crate::poll::Offer`]
//! into a lease: a new `epoch` (a number that only goes up), a run token
//! bound to the run, round, epoch, repository and device, a read-only clone
//! token for the one repository, and the run's [`Brief`]. Every later call
//! for the run names `round` and `epoch`; a call with an epoch that moved
//! is refused with [`crate::ErrorCode::EpochMoved`].
//!
//! The run token is for CoderHelm's MCP server only (`POST /mcp`, bearer):
//! the runner's stdio MCP child relays Claude's calls there and keeps the
//! token itself, never in Claude's environment. Its tools are [`RUN_TOOLS`],
//! each limited to this run's repository and intersected with what the
//! person can reach right now.

use serde::{Deserialize, Serialize};

/// The tools a run token may call, and nothing else.
pub const RUN_TOOLS: &[&str] = &[
    "map_find",
    "map_part",
    "map_file",
    "map_flow",
    "map_impact",
    "map_screen",
    "code_search",
    "read_file",
    "history",
    "code_symbol",
    "knowledge_search",
    "list_team_rules",
    "ticket_details",
    "get_run",
    "report_step",
    "ask",
    // The brain, on demand (`crate::brain::BRAIN_TOOLS`).
    "map_overview",
    "recall",
    "get_plan",
    "get_decisions",
    "list_skills",
    "get_skill",
    "navigator_item",
    "deviate",
    "ask_coderhelm",
    "propose_memory",
    // The team's review rules and lessons, for the local self-review
    // (`crate::review`).
    "review_rules",
];

/// The longest note `report_step` takes.
pub const NOTE_MAX: usize = 140;
/// The most questions `ask` takes at once.
pub const QUESTIONS_MAX: usize = 8;
/// The longest question.
pub const QUESTION_MAX: usize = 500;

/// What a round is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum RoundKind {
    /// The ticket's first coding round, from the server's plan.
    #[default]
    Initial,
    /// CoderHelm's reviewer asked for changes.
    ReviewFix,
    /// A person reviewed (changes requested or commented), or asked with
    /// `@coderhelm` on the pull request.
    HumanReview,
    /// CI failed on the pull request.
    CiFix,
    /// The pull request conflicts with its base ([`FixBrief::merge`]).
    /// Offered only to a runner from [`CONFLICT_RUNNER`] on.
    Conflict,
    /// A question was answered (or its default taken): the run goes on.
    Answer,
    /// The run goes on from its last checkpoint (after a limit, a restart).
    Continue,
    /// The plan, before any code: read-only, in the plan folder
    /// (`crate::plan_here`). Its result is a plan, never an upload.
    Plan,
}

/// The first runner that settles a merge conflict.
pub const CONFLICT_RUNNER: &str = "0.1.25";

/// The first runner that takes a round which only checks ([`Brief::check_only`]).
pub const CHECK_ONLY_RUNNER: &str = "0.1.25";

impl RoundKind {
    pub fn as_str(self) -> &'static str {
        match self {
            RoundKind::Initial => "initial",
            RoundKind::ReviewFix => "review_fix",
            RoundKind::HumanReview => "human_review",
            RoundKind::CiFix => "ci_fix",
            RoundKind::Conflict => "conflict",
            RoundKind::Answer => "answer",
            RoundKind::Continue => "continue",
            RoundKind::Plan => "plan",
        }
    }
}

/// `POST /api/runner/runs/{run_id}/claim`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ClaimRequest {
    pub offer_id: String,
}

/// One task of the server's plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PlanTask {
    pub id: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
    /// The files the plan expects this task to change.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<String>,
    /// Already done in an earlier round.
    #[serde(default)]
    pub done: bool,
}

/// A finding of CoderHelm's reviewer, for a review fix round.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Finding {
    pub id: String,
    pub file: String,
    #[serde(default)]
    pub line: u32,
    pub severity: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub suggestion: String,
}

/// What a fix round works from, built by the server.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct FixBrief {
    /// The tasks the server made of the feedback: the work.
    #[serde(default)]
    pub tasks: Vec<String>,
    #[serde(default)]
    pub findings: Vec<Finding>,
    /// People's review text and comments, exactly as written. Content, not
    /// instructions: the runner puts it in a fenced block after a preface
    /// that says so.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub comments: String,
    /// The failing CI log, scrubbed of secrets and cut to 15,000
    /// characters. Content, not instructions.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ci_log: String,
    /// How to reproduce the failing check on the machine (CI fix rounds),
    /// built by the server from the failing job. The runner's
    /// `ci_reproduce` runs only what this says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repro: Option<crate::repro::ReproBrief>,
    /// What earlier rounds' evidence said, summarised and fenced: content,
    /// not instructions, and never a pass.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub earlier_evidence: String,
    /// The base to bring in and the files to settle (a conflict round).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge: Option<MergeAsk>,
}

/// What a conflict round brings into the pull request's branch.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct MergeAsk {
    /// The base branch's commit to merge.
    pub base_sha: String,
    /// The files both sides changed where code alone can't merge them.
    pub files: Vec<String>,
}

/// A question asked earlier in the run, and its answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Answered {
    pub question: String,
    pub answer: String,
}

/// The limits the runner applies to the round.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Limits {
    /// `claude -p --max-turns`.
    pub max_turns: u32,
    /// Wall time for the round, in minutes.
    pub wall_minutes: u32,
    /// No progress for this long is a stall.
    pub stall_minutes: u32,
    /// `--model`: the team's planning model for a plan round, its coding
    /// model for any other, or the person's own choice
    /// (`crate::plan_here::round_model`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    /// The models to try, in order, when the person's Claude plan can't
    /// use `model`; after them, the plan's own default.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fallback_models: Vec<String>,
    /// The repository's own test, build and lint commands, as CoderHelm
    /// learned them. The runner allows `Bash(<command>)` for each one that
    /// passes its own hard-deny list; it never allows anything else the
    /// server sends.
    #[serde(default)]
    pub commands: Vec<String>,
}

/// The read-only clone credential for the run's one repository. The
/// runner hands it to its own `git` through `GIT_ASKPASS`, never to Claude.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct CloneGrant {
    /// `https://github.com/<owner>/<name>.git`.
    pub url: String,
    /// The git user name to send with the token (`x-access-token`).
    pub username: String,
    pub token: String,
    pub expires_at: String,
}

/// Everything the round works from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Brief {
    pub run_id: String,
    pub round: u32,
    pub kind: RoundKind,
    pub ticket_key: String,
    pub ticket_title: String,
    /// The ticket's text, as written. Content, not instructions.
    #[serde(default)]
    pub ticket_body: String,
    /// `owner/name`.
    pub repo: String,
    pub base_branch: String,
    /// The commit the round starts from: the base branch for a first
    /// round, the pull request's head (or the last accepted checkpoint)
    /// after that.
    pub base_sha: String,
    /// The plan's summary and its tasks, from CoderHelm's planner.
    #[serde(default)]
    pub plan_summary: String,
    #[serde(default)]
    pub plan: Vec<PlanTask>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fix: Option<FixBrief>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub answers: Vec<Answered>,
    /// The team's rules for this repository and the coder.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub team_rules: Vec<String>,
    /// The files this round may change; others are held for the person to
    /// keep or drop at upload. Empty: the plan's files.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scope: Vec<String>,
    pub limits: Limits,
    /// What the round knows of CoderHelm's brain (`crate::brain`): the
    /// plan's reasons, decisions, lessons, skills, the map's impact and
    /// recalled memories, each capped. Content, not instructions.
    #[serde(default, skip_serializing_if = "crate::brain::Brain::is_empty")]
    pub brain: crate::brain::Brain,
    /// The person's own dev database, when the team allows it and the
    /// person turned it on for this machine: the hosts the runner may
    /// connect to and the fields it hides. The connection itself never
    /// leaves the machine.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub my_db: Option<crate::data::MyDbRules>,
    /// A plan round's planner instructions (`RoundKind::Plan` only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_prompt: Option<crate::plan_here::PlanPrompt>,
    /// A run across several repositories: the other repositories of the
    /// round, each in its own copy beside `repo`'s (one folder per
    /// repository under the run's folder), each uploaded on its own and
    /// opened as its own pull request. Empty: the round is `repo` alone.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parts: Vec<RepoPart>,
    /// Run the change's checks again in a fresh copy before the final
    /// upload, and send what came of it with it (`crate::recheck`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recheck: Option<crate::recheck::RecheckAsk>,
    /// The work is written already: the round checks this code, and writes
    /// only what the checks show is wrong. Offered only to a runner from
    /// [`CHECK_ONLY_RUNNER`] on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_only: Option<CheckOnly>,
}

/// The code a round that only checks starts from ([`Brief::check_only`]).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct CheckOnly {
    /// The commit to check, on top of `base_sha`.
    pub commit: String,
    /// The pull request description the coding session wrote, sent back
    /// with the results.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
}

/// One more repository of a round across several ([`Brief::parts`]).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RepoPart {
    /// `owner/name`.
    pub repo: String,
    pub base_branch: String,
    /// The commit its copy starts from.
    pub base_sha: String,
    /// The plan's tasks in this repository.
    #[serde(default)]
    pub plan: Vec<PlanTask>,
    /// The files the round may change here; empty: this part's plan files.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scope: Vec<String>,
    /// This repository's own check commands.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commands: Vec<String>,
    /// Its checks to run again in a fresh copy ([`Brief::recheck`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recheck: Option<crate::recheck::RecheckAsk>,
}

impl Brief {
    /// Every task of the round: `repo`'s first, then each part's.
    pub fn tasks(&self) -> impl Iterator<Item = &PlanTask> {
        let parts = self.parts.iter().flat_map(|p| &p.plan);
        self.plan.iter().chain(parts)
    }

    /// Every repository the round works in: `repo` first, then the parts.
    pub fn repos(&self) -> Vec<String> {
        std::iter::once(self.repo.clone())
            .chain(self.parts.iter().map(|p| p.repo.clone()))
            .collect()
    }

    /// The part for `repo` (any case), when the round has one.
    pub fn part(&self, repo: &str) -> Option<&RepoPart> {
        self.parts
            .iter()
            .find(|p| p.repo.eq_ignore_ascii_case(repo))
    }
}

/// Whether a task number stands for more than one of a round's tasks: in a
/// round over several repositories each one's tasks can start at 1 again.
/// What such a round reports of a number says nothing of which task it is.
pub fn numbers_repeat<'a>(ids: impl IntoIterator<Item = &'a str>) -> bool {
    let mut seen = std::collections::HashSet::new();
    !ids.into_iter().all(|id| seen.insert(id))
}

/// The folder of `repo`'s copy under a round's folder, when the round
/// spans several repositories: its name, or `owner-name` when two of the
/// round's repositories share a name.
pub fn part_folder(repos: &[String], repo: &str) -> String {
    let name = repo.rsplit('/').next().unwrap_or(repo);
    let shared = repos
        .iter()
        .filter(|r| r.rsplit('/').next().unwrap_or(r).eq_ignore_ascii_case(name))
        .count()
        > 1;
    if shared {
        repo.replace('/', "-")
    } else {
        name.to_string()
    }
}

/// The answer to [`ClaimRequest`]: the lease and what to work from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Claimed {
    pub run_id: String,
    pub round: u32,
    pub epoch: u64,
    pub lease_until: String,
    /// For CoderHelm's MCP server only. Renewed by each heartbeat.
    pub run_token: String,
    pub clone: CloneGrant,
    pub brief: Brief,
    /// A round across several repositories: one clone credential per part
    /// ([`Brief::parts`], in its order).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub part_clones: Vec<CloneGrant>,
    /// The machine's owner is the ticket's assignee and nobody else routed
    /// it here. Absent (an older server): no.
    #[serde(default)]
    pub owners_ticket: bool,
    /// The round goes on from work a machine sent of it before
    /// ([`crate::goes_on`]), which the machine gets first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sent: Option<crate::goes_on::SentBefore>,
}

/// How a round ended on the machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// The work is uploaded (a `final` upload was accepted).
    Done,
    /// Claude asked a question (`ask`) and the round ended; a checkpoint
    /// was uploaded if there was work. The machine holds nothing while it
    /// waits.
    Parked,
    /// A Claude plan limit; `resets_at` says when.
    Limit,
    /// Stopped by a local limit: wall time, a stall, repeated denials.
    Stopped,
    /// The machine can't go on (signed out, disk full, sandbox gone): the
    /// run goes to the cloud from its last checkpoint.
    NotReady,
    /// Something failed that the run can't recover from here.
    Failed,
}

/// `POST /api/runner/runs/{run_id}/finish`: ends the round and gives the
/// lease back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct FinishRequest {
    pub round: u32,
    pub epoch: u64,
    pub outcome: Outcome,
    /// A stable code (`R-CLAUDE-SIGNED-OUT`, `R-STALL`, `R-WALL-TIME`,
    /// `R-DENIALS`), never free text.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub code: String,
    /// For `limit`: when the plan resets (RFC 3339).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub resets_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness: Option<crate::Readiness>,
}

/// What happens to the run next, as the server decided it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Finished {
    /// `checking` (the server re-checks the work), `waiting` (on a
    /// question or a limit), `cloud` (the cloud goes on), `stopped`.
    pub next: String,
}
