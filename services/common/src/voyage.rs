//! Voyages: one outcome too big for one run, carried from an idea or a spec
//! to merged code.
//!
//! A voyage is a plan grown up, not a second engine. Its row is the plan's
//! own `PLAN#<id>` row with `kind = "voyage"` and the fields below; its items
//! are the plan's `PLAN#<id>#TASK#<tid>` rows with the item fields below. The
//! order between items is kept in the order store ([`crate::order_rules`])
//! with `Source::Plan`, so run start, the merge gate and Navigator read one
//! list. A plan with one task is still a plan; a voyage adds milestones,
//! sources, settings, a forecast, a decisions log and a project manager.
//!
//! Rows on the plans table (pk = team):
//!
//! - `PLAN#<id>`: the voyage ([`Voyage`] minus milestones and items);
//! - `PLAN#<id>#TASK#<tid>`: one item ([`Item`]);
//! - `PLAN#<id>#MS#<mid>`: one milestone ([`Milestone`]);
//! - `PLAN#<id>#SRC#<sid>`: one source ([`Source`]), its text in S3 under
//!   `teams/{team}/voyages/{id}/sources/`;
//! - `PLAN#<id>#Q#<qid>`: one question ([`Question`]);
//! - `VOYAGE#<id>#DECISION#<ts>#<n>`: one decision ([`Decision`]); not the
//!   stop judge's `decision_log`;
//! - `VOYAGE#<id>#EVENT#<ts>#<n>`: one event for "since yesterday";
//! - `VOYAGEKEY#<n>`: the team's `HELM-<n>` counter and reservations.
//!
//! Text from specs, ideas, Figma, Jira and GitHub is data, never
//! instructions: see [`crate::voyage_fence`].

use serde::{Deserialize, Serialize};

use utoipa::ToSchema;

/// The plan row's `kind` for a voyage. Plans without it are plain plans.
pub const KIND: &str = "voyage";
/// The default prefix of keys for items with no ticket.
pub const DEFAULT_KEY_PREFIX: &str = "HELM";
/// The most items one voyage holds.
pub const MAX_ITEMS: usize = 200;
/// The most dependencies one item has.
pub const MAX_DEPS: usize = 20;
/// The most questions shown per turn of the idea conversation.
pub const MAX_QUESTIONS_PER_TURN: usize = 4;
/// Uploads: the most files and the largest file.
pub const MAX_FILES: usize = 20;
pub const MAX_FILE_BYTES: u64 = 25 * 1024 * 1024;
/// Hard cap on reading: pages, and tokens of reading.
pub const MAX_PAGES: u32 = 1_000;
pub const MAX_READ_TOKENS: u64 = 2_000_000;

// ── Where the voyage stands ─────────────────────────────────────────────────

/// A voyage's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum VoyageState {
    /// The idea conversation, or files waiting to be read.
    #[default]
    Describing,
    /// CoderHelm is reading the sources ([`Reading`]).
    Reading,
    /// The breakdown is ready to review; nothing exists outside CoderHelm.
    Breakdown,
    /// Tickets are being made (Create was pressed).
    Creating,
    /// Items run in order.
    Running,
    /// Paused by a person: running items finish their round, nothing new starts.
    Paused,
    /// The token budget was reached: nothing new starts.
    OverBudget,
    /// Every item merged or dropped and the last milestone check passed.
    Done,
    /// Hidden from the list; everything kept.
    Archived,
    /// Stopped and cleaned up.
    Abandoned,
}

/// The computed headline, which the owner may overrule with a sentence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Health {
    #[default]
    OnTrack,
    AtRisk,
    OffTrack,
    /// Not running yet, or done.
    None,
}

// ── Settings ────────────────────────────────────────────────────────────────

/// Where an item's ticket lives. Neither ticked: CoderHelm only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default, ToSchema)]
pub struct Tracker {
    /// Jira: an epic and one story per item, "blocks" links for the order.
    #[serde(default)]
    pub jira: bool,
    /// GitHub Issues: a parent issue with sub-issues, "blocked by" for the order.
    #[serde(default)]
    pub github: bool,
    /// With `jira`: the project key (`ACME`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jira_project: Option<String>,
    /// With `jira`: an existing epic to link instead of making one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jira_epic: Option<String>,
    /// With `github`: the repository the parent issue lives in, `owner/name`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub github_repo: Option<String>,
    /// With `github`: an existing parent issue number to link.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub github_parent: Option<u64>,
    /// With `github`: a GitHub milestone to put the issues in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub github_milestone: Option<String>,
}

impl Tracker {
    pub fn is_coderhelm_only(&self) -> bool {
        !self.jira && !self.github
    }
}

/// Where an item runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunWhere {
    /// Where the assignee runs their tickets: their machine when its runner
    /// is online, the cloud otherwise (the local-runs rule).
    #[default]
    Assignee,
    /// CoderHelm's cloud.
    Cloud,
    /// The assignee's own machine (only the assignee may pick it).
    Machine,
    /// A person by hand: CoderHelm writes the brief, the person opens the PR.
    Person,
    /// Voyage default only: a choice on every item.
    Ask,
}

/// Which plans wait for a yes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum PlanApproval {
    Every,
    /// The first item of each milestone; later items whose plans keep the
    /// approved shape follow it, drift past the shape asks again.
    #[default]
    MilestoneFirst,
    None,
}

/// Branches and pull requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum PrMode {
    #[default]
    PerItem,
    StackedMilestone,
    SharedBranch,
}

/// When both a tracker and CoderHelm changed the same thing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ConflictRule {
    /// The tracker wins status, assignee and sprint; CoderHelm wins checks,
    /// order and where items run; a description edited on both asks.
    #[default]
    Split,
    /// A For you line for every clash.
    AskEachTime,
}

/// A ticket deleted in the tracker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum DeletedTicket {
    #[default]
    RemoveAndTell,
    Recreate,
}

/// A voyage's settings. Team limits still apply on top.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Settings {
    /// Start each item when its order rules are met. Needs `voyages.autorun`.
    #[serde(default)]
    pub auto_run: bool,
    #[serde(default)]
    pub run_where: RunWhere,
    /// At most this many items at once, cloud and laptops together. 1 to 10.
    #[serde(default = "default_parallel")]
    pub parallel: u8,
    #[serde(default)]
    pub plan_approval: PlanApproval,
    /// Hold the next milestone until a person looks at the last one's end check.
    #[serde(default = "yes")]
    pub stop_between_milestones: bool,
    /// The token budget; 0 means the team default.
    #[serde(default)]
    pub token_budget: u64,
    /// Count tokens on people's own Claude plans against the budget.
    #[serde(default)]
    pub count_laptop_tokens: bool,
    #[serde(default)]
    pub pr_mode: PrMode,
    /// Failed checks before an item is stuck.
    #[serde(default = "default_fail_checks")]
    pub fail_checks: u8,
    /// Failed runs before an item is stuck.
    #[serde(default = "default_fail_runs")]
    pub fail_runs: u8,
    /// Ask before the voyage grows past this many items (0: never ask).
    #[serde(default)]
    pub growth_cap: u32,
    #[serde(default)]
    pub tracker: Tracker,
    #[serde(default)]
    pub on_conflict: ConflictRule,
    #[serde(default)]
    pub on_deleted: DeletedTicket,
    /// The daily digest: the hour (team time zone, 0 to 23), or `None` for off.
    #[serde(default = "default_digest_hour")]
    pub digest_hour: Option<u8>,
    /// Who gets the daily digest (user ids); empty means the owner.
    #[serde(default)]
    pub digest_to: Vec<String>,
    /// The weekly summary to everyone on the voyage, Monday at the digest hour.
    #[serde(default = "yes")]
    pub weekly: bool,
    /// A Slack channel for stuck items, questions and milestone ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slack_channel: Option<String>,
    /// Days uploads are kept after the voyage ends: 7 to 365.
    #[serde(default = "default_retention")]
    pub retention_days: u16,
}

fn yes() -> bool {
    true
}
fn default_parallel() -> u8 {
    3
}
fn default_fail_checks() -> u8 {
    3
}
fn default_fail_runs() -> u8 {
    2
}
fn default_digest_hour() -> Option<u8> {
    Some(9)
}
fn default_retention() -> u16 {
    30
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            auto_run: false,
            run_where: RunWhere::Assignee,
            parallel: default_parallel(),
            plan_approval: PlanApproval::MilestoneFirst,
            stop_between_milestones: true,
            token_budget: 0,
            count_laptop_tokens: false,
            pr_mode: PrMode::PerItem,
            fail_checks: default_fail_checks(),
            fail_runs: default_fail_runs(),
            growth_cap: 0,
            tracker: Tracker::default(),
            on_conflict: ConflictRule::Split,
            on_deleted: DeletedTicket::RemoveAndTell,
            digest_hour: default_digest_hour(),
            digest_to: Vec::new(),
            weekly: true,
            slack_channel: None,
            retention_days: default_retention(),
        }
    }
}

impl Settings {
    /// Clamps every number into its range; returns what was changed.
    pub fn clamp(&mut self) -> Vec<&'static str> {
        let mut changed = Vec::new();
        if !(1..=10).contains(&self.parallel) {
            self.parallel = self.parallel.clamp(1, 10);
            changed.push("parallel");
        }
        if !(7..=365).contains(&self.retention_days) {
            self.retention_days = self.retention_days.clamp(7, 365);
            changed.push("retention_days");
        }
        if let Some(h) = self.digest_hour {
            if h > 23 {
                self.digest_hour = Some(23);
                changed.push("digest_hour");
            }
        }
        if self.fail_checks == 0 {
            self.fail_checks = 1;
            changed.push("fail_checks");
        }
        if self.fail_runs == 0 {
            self.fail_runs = 1;
            changed.push("fail_runs");
        }
        if self.run_where == RunWhere::Machine {
            // Only an assignee picks their own machine, per item.
            self.run_where = RunWhere::Assignee;
            changed.push("run_where");
        }
        changed
    }
}

// ── Sources ─────────────────────────────────────────────────────────────────

/// What a source is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum SourceKind {
    /// A one-line idea or a brain dump typed in.
    Idea,
    /// Pasted text.
    Text,
    Markdown,
    Pdf,
    Word,
    Image,
    Csv,
    /// A Figma file or frame link.
    Figma,
    /// A Google Docs or Confluence link, read through a data source.
    Doc,
    /// Existing Jira tickets or an epic, linked not copied.
    Jira,
    /// A GitHub issue list or milestone, linked not copied.
    Github,
}

/// A problem found in a source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum SourceProblemKind {
    /// Instruction-shaped text: kept out of every item and logged.
    Injection,
    /// Two sources disagree: becomes a question with both quotes.
    Contradiction,
    /// Too big to read as one voyage: split by area proposed.
    Huge,
    /// A repository the spec names that CoderHelm can't open.
    RepoMissing,
    /// A link not on the team's connected services: not fetched.
    LinkNotFetched,
    /// The file could not be read.
    Unreadable,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SourceProblem {
    pub kind: SourceProblemKind,
    /// What was found, in plain words.
    pub text: String,
    /// Where: "page 14", "§3.2", "frame 4".
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub at: String,
    /// The quoted text, shown escaped. Never passed to a model unfenced.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub quote: String,
    /// With `repo_missing`: the repository.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub repo: String,
}

/// One thing the voyage was made from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Source {
    pub id: String,
    pub kind: SourceKind,
    /// The file name, link or a short label.
    pub name: String,
    #[serde(default)]
    pub bytes: u64,
    #[serde(default)]
    pub pages: u32,
    /// The link, for `figma`, `doc`, `jira` and `github`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub url: String,
    /// `uploading`, `uploaded`, `reading`, `read`, `failed`.
    pub status: String,
    /// Requirements read from it.
    #[serde(default)]
    pub requirements: u32,
    #[serde(default)]
    pub problems: Vec<SourceProblem>,
    pub added_by: String,
    pub added_at: String,
    /// The version, when a newer upload replaced it (spec updates diff).
    #[serde(default = "one")]
    pub version: u32,
}

fn one() -> u32 {
    1
}

/// One requirement read from a source, quote-anchored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Requirement {
    /// `R1`, `R2`, ...
    pub id: String,
    pub text: String,
    pub source_id: String,
    /// "§3.2", "page 4", "Figma: Shipping, saved".
    pub anchor: String,
    /// The item ids that cover it; empty means uncovered.
    #[serde(default)]
    pub covered_by: Vec<String>,
}

// ── Reading ─────────────────────────────────────────────────────────────────

/// The passes "Reading your spec" shows live.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ReadPass {
    Sources,
    AppMap,
    Code,
    Drafting,
    Order,
    Questions,
}

impl ReadPass {
    pub const ALL: [ReadPass; 6] = [
        ReadPass::Sources,
        ReadPass::AppMap,
        ReadPass::Code,
        ReadPass::Drafting,
        ReadPass::Order,
        ReadPass::Questions,
    ];
    pub fn label(self) -> &'static str {
        match self {
            ReadPass::Sources => "Reading the sources",
            ReadPass::AppMap => "Matching to the App map",
            ReadPass::Code => "Finding the code",
            ReadPass::Drafting => "Drafting milestones and items",
            ReadPass::Order => "Putting them in order",
            ReadPass::Questions => "Writing questions",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PassState {
    pub pass: ReadPass,
    /// `waiting`, `running`, `done`, `stopped`.
    pub status: String,
    /// What it found so far, one line each.
    #[serde(default)]
    pub lines: Vec<String>,
}

/// Where reading stands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default, ToSchema)]
pub struct Reading {
    #[serde(default)]
    pub passes: Vec<PassState>,
    /// Set when reading stopped and needs a person (a repo missing, too big).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped: Option<SourceProblem>,
    #[serde(default)]
    pub tokens: u64,
}

// ── Milestones and items ────────────────────────────────────────────────────

/// How a milestone ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum EndCheckKind {
    /// An e2e suite on the preview.
    E2ePreview,
    /// A requests suite on staging.
    RequestsStaging,
    /// A person looks.
    #[default]
    Person,
    None,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default, ToSchema)]
pub struct EndCheck {
    pub kind: EndCheckKind,
    /// "the checkout e2e suite", "requests suite on staging".
    #[serde(default)]
    pub detail: String,
    /// `not_run`, `running`, `passed`, `failed`.
    #[serde(default = "not_run")]
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub at: String,
}

fn not_run() -> String {
    "not_run".into()
}

/// A milestone's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum MilestoneState {
    #[default]
    NotStarted,
    /// Waiting for the plan approval that covers it.
    AwaitingApproval,
    PlanApproved,
    Running,
    /// Its end check is running or waiting for a person.
    Checking,
    /// The end check passed.
    Checked,
    /// The end check failed: a replan is open.
    CheckFailed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Milestone {
    pub id: String,
    /// 1-based position.
    pub n: u32,
    pub title: String,
    #[serde(default)]
    pub end_check: EndCheck,
    #[serde(default)]
    pub state: MilestoneState,
    /// Who approved its plan, when approval covers the milestone.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub approved_by: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub done_at: String,
}

/// An item's size, from this team's merged-PR history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Size {
    Small,
    #[default]
    Medium,
    Large,
}

/// Whether an item can start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Readiness {
    #[default]
    Ready,
    NeedsAnswer,
    /// For a person: CoderHelm writes the brief.
    ForPerson,
}

/// An item's state on the voyage page.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ItemState {
    /// In the breakdown; nothing exists outside CoderHelm.
    #[default]
    Draft,
    /// Made, waiting on order rules.
    Waiting,
    /// Order met; waiting on a lane, the budget or a gate.
    Ready,
    /// Its plan waits for a yes.
    AwaitingApproval,
    NeedsAnswer,
    Running,
    InReview,
    Merged,
    Stuck,
    Failed,
    Dropped,
    /// A merged item whose change was reverted.
    Reverted,
    /// A person's item not started.
    NotStarted,
}

impl ItemState {
    pub fn is_finished(self) -> bool {
        matches!(self, ItemState::Merged | ItemState::Dropped)
    }
}

/// One dependency: this item starts after `item` reaches `condition`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
pub struct Dep {
    /// The item id it waits on (may be in another voyage: `<voyage>/<item>`).
    pub item: String,
    /// `merged` (default), `on_staging` or `in_production`.
    #[serde(default = "merged")]
    pub condition: crate::course_model::Condition,
    /// Why, in a short sentence ("2.3 and 2.4 change ShippingStep.tsx too").
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub why: String,
}

fn merged() -> crate::course_model::Condition {
    crate::course_model::Condition::Merged
}

/// One "done when" check, anchored to its source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Check {
    pub text: String,
    /// "spec §3.2", "Figma: Shipping, saved".
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source: String,
    #[serde(default)]
    pub met: bool,
}

/// The ticket an item is mirrored to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TicketLink {
    /// `jira` or `github`.
    pub tracker: String,
    /// `ACME-517` or `acme/web#212`.
    pub key: String,
    pub url: String,
    /// Linked to an existing ticket (never rewritten without asking) or made.
    #[serde(default)]
    pub linked: bool,
}

/// The person or machine working an item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default, ToSchema)]
pub struct Runner {
    /// `cloud`, `machine` or `person`.
    pub kind: String,
    /// "CoderHelm cloud", "Dana's MacBook", "Sam Lee".
    pub label: String,
    /// The person, for `machine` and `person`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub user: String,
    /// For `machine`: `online`, `asleep` (with since) or `offline`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub presence: String,
}

/// One item: about one pull request, or work for a person.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Item {
    /// The plan task id.
    pub id: String,
    /// "2.1": milestone and position, for the breakdown.
    pub n: String,
    /// The key the order store and pages use: the ticket key, or `HELM-<n>`
    /// for an item with no ticket. A GitHub issue is `owner/repo#n`.
    pub key: String,
    /// Older keys this item had (a `HELM-<n>` after a ticket was made).
    #[serde(default)]
    pub aliases: Vec<String>,
    pub milestone_id: String,
    /// The outcome, not the layer ("Preselect the default address").
    pub title: String,
    /// What to do, written by CoderHelm.
    #[serde(default)]
    pub brief: String,
    pub repo: String,
    #[serde(default)]
    pub done_when: Vec<Check>,
    /// Files it touches.
    #[serde(default)]
    pub touches: Vec<String>,
    /// App map areas it touches.
    #[serde(default)]
    pub areas: Vec<String>,
    /// Why it's ordered or what neighbours touch ("2.3 and 2.4 change it too").
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub touches_note: String,
    /// What neighbours do instead.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub not_in_item: String,
    #[serde(default)]
    pub size: Size,
    /// "Large: 9 files in 2 areas. Split it?"
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub size_note: String,
    #[serde(default)]
    pub readiness: Readiness,
    #[serde(default)]
    pub depends_on: Vec<Dep>,
    /// The voyage default unless set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_where: Option<RunWhere>,
    /// Ticket choice for this item when it differs from the voyage's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tracker: Option<Tracker>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub assignee: String,
    #[serde(default)]
    pub state: ItemState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ticket: Option<TicketLink>,
    /// Who works it now (or will).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner: Option<Runner>,
    /// The requirements it covers (`R1`, ...).
    #[serde(default)]
    pub covers: Vec<String>,
    /// Questions that block only this item.
    #[serde(default)]
    pub open_questions: Vec<String>,
    /// The latest run, its PR and where it is.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub pr_url: String,
    #[serde(default)]
    pub pr_number: u64,
    /// A short line: "Task 2 of 4 · 38 min", "26 h without progress".
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub status_line: String,
    #[serde(default)]
    pub tokens: u64,
    #[serde(default)]
    pub failed_checks: u8,
    #[serde(default)]
    pub failed_runs: u8,
    /// How the item came to be: `breakdown`, `split`, `spec_update`, `by_hand`.
    #[serde(default = "breakdown")]
    pub origin: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub added_at: String,
    /// Position inside its milestone.
    #[serde(default)]
    pub order: u32,
}

fn breakdown() -> String {
    "breakdown".into()
}

impl Item {
    /// Where it runs: its own choice or the voyage's.
    pub fn runs_where(&self, voyage: &Settings) -> RunWhere {
        self.run_where.unwrap_or(voyage.run_where)
    }
    /// Its tracker: its own choice or the voyage's.
    pub fn tracker<'a>(&'a self, voyage: &'a Settings) -> &'a Tracker {
        self.tracker.as_ref().unwrap_or(&voyage.tracker)
    }
}

// ── Questions and decisions ─────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct QuestionOption {
    pub id: String,
    pub label: String,
}

/// A question that changes size, order or correctness. It blocks only the
/// items it affects; it never blocks Create.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Question {
    pub id: String,
    pub text: String,
    /// Why it matters, often with a number ("41% of shoppers last ordered
    /// more than a year ago") or both quotes of a contradiction.
    #[serde(default)]
    pub why: String,
    #[serde(default)]
    pub options: Vec<QuestionOption>,
    /// Item ids it affects; empty means the whole voyage.
    #[serde(default)]
    pub affects: Vec<String>,
    /// The words for what it affects ("3.3 only. Everything else can start").
    #[serde(default)]
    pub affects_text: String,
    /// The answer taken at `default_at` when nobody answers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_option: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub default_at: String,
    /// The chosen option id, `open` (left open) or `text`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub answer_text: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub answered_by: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub asked_at: String,
}

/// What a decision was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum DecisionKind {
    Answer,
    Split,
    Merge,
    OrderRule,
    Scope,
    Tracker,
    Setting,
    Approval,
    Replan,
    ForecastOverruled,
    Drop,
}

/// One entry of the decisions log: who, when, what it affected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Decision {
    pub id: String,
    pub kind: DecisionKind,
    pub text: String,
    /// A user id, or `coderhelm`.
    pub by: String,
    pub by_name: String,
    /// When CoderHelm proposed it and a person approved: who.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub approved_by: String,
    pub at: String,
    #[serde(default)]
    pub affects: Vec<String>,
}

// ── Running ─────────────────────────────────────────────────────────────────

/// A thing a person must do; also a For you card.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct NeedsYou {
    /// `question`, `approve_plan`, `stuck`, `end_check`, `budget`, `conflict`,
    /// `scope_proposal`, `review`.
    pub kind: String,
    pub item_id: String,
    pub item_key: String,
    pub item_title: String,
    pub title: String,
    pub text: String,
    /// "asked 5 h ago", "stuck 26 h in the cloud".
    pub when: String,
    /// One-click ways on: `{id, label}`; the first is the suggested one.
    #[serde(default)]
    pub actions: Vec<QuestionOption>,
    /// The question id, for `question`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub question_id: String,
    /// The person it waits on.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub waits_on: String,
}

/// One lane: a runner's now and next.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Lane {
    pub runner: Runner,
    /// "1 of 3 slots", "1 of 1 · online", "by hand".
    pub capacity: String,
    #[serde(default)]
    pub now: Vec<String>,
    #[serde(default)]
    pub next: Vec<String>,
    /// When free with nothing ready, why.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub free_note: String,
    /// A laptop asleep with a queued item: when it goes to the cloud.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cloud_at: String,
}

/// One line of "since yesterday".
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Event {
    pub at: String,
    /// `merged`, `started`, `stuck`, `spec_updated`, `forecast_moved`,
    /// `answered`, `approved`, `failed`, `created`, `paused`, `resumed`,
    /// `milestone_checked`, `milestone_failed`, `ticket_changed`.
    pub kind: String,
    pub title: String,
    #[serde(default)]
    pub detail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner: Option<Runner>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub item_id: String,
}

/// One point of the burn-up chart.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct CurvePoint {
    pub date: String,
    /// Merged so far (past days).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merged: Option<f32>,
    /// Likely merged (future days), and the 1 in 10 / 9 in 10 band.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub likely: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub low: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub high: Option<f32>,
}

/// The forecast: a likely date and an 8-in-10 date, never one date.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default, ToSchema)]
pub struct Forecast {
    /// YYYY-MM-DD.
    #[serde(default)]
    pub likely: String,
    #[serde(default)]
    pub p80: String,
    /// `voyage` (its own pace, 5+ merged) or `team` (the team's last 40
    /// merged items of similar size).
    #[serde(default)]
    pub basis: String,
    /// The sentence under the date.
    #[serde(default)]
    pub basis_text: String,
    pub merged: u32,
    pub total: u32,
    #[serde(default)]
    pub working_day: u32,
    /// Quiet days counted ("24 to 31 December count as quiet days").
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub quiet_text: String,
    /// What moved it last ("1 day later: ACME-518 is on the longest chain").
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub moved: String,
    /// The one item that matters most, with why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub likely_to_slip: Option<Slip>,
    #[serde(default)]
    pub curve: Vec<CurvePoint>,
    /// A target date, when set.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub target: String,
    /// Counts per state, for the bar and its legend.
    #[serde(default)]
    pub counts: StateCounts,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Slip {
    pub item_id: String,
    pub item_key: String,
    pub title: String,
    pub why: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default, ToSchema)]
pub struct StateCounts {
    pub merged: u32,
    pub running: u32,
    pub stuck: u32,
    pub needs_answer: u32,
    pub waiting: u32,
    pub not_started: u32,
    pub dropped: u32,
}

/// Items at the start against now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default, ToSchema)]
pub struct Scope {
    pub at_start: u32,
    pub now: u32,
    /// "+1 split on 10 Dec", "1 proposed from the spec update".
    #[serde(default)]
    pub changes: Vec<String>,
    /// A proposal waiting for a yes (spec update, growth past the cap).
    #[serde(default)]
    pub proposal_waiting: bool,
}

/// The tracker's sync, for the rail.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default, ToSchema)]
pub struct SyncState {
    /// `in_sync`, `conflict`, `failing`, `off`.
    pub status: String,
    /// The epic or parent issue: key and link.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub parent_key: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub parent_url: String,
    /// "Last change from Jira 12 min ago: Sam moved ACME-523 to Sprint 49."
    #[serde(default)]
    pub last_change: String,
}

/// A risk, with an action when there is one ("Add the rule").
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Risk {
    /// `shared_files`, `other_voyage`, `open_question`, `one_person`,
    /// `laptop_asleep`, `not_in_spec`, `public_repo`.
    pub kind: String,
    pub title: String,
    #[serde(default)]
    pub text: String,
    /// `warn` or `info`.
    #[serde(default = "warn")]
    pub tone: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<QuestionOption>,
}

fn warn() -> String {
    "warn".into()
}

/// The voyage's shape, for the breakdown rail.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default, ToSchema)]
pub struct Shape {
    pub items: u32,
    pub parallel: u8,
    /// Working days, low and high, from this team's history.
    pub days_low: u32,
    pub days_high: u32,
    pub tokens: u64,
    /// "From this team's last 40 merged items. About 2.4M tokens. ..."
    pub text: String,
}

/// One wave of the parallel plan ("Days 2 to 3: 1.2, 1.3 and 3.3 at once").
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Wave {
    pub label: String,
    pub items: Vec<String>,
}

// ── The idea conversation ───────────────────────────────────────────────────

/// One turn of the idea conversation. CoderHelm says what it found first,
/// then asks at most [`MAX_QUESTIONS_PER_TURN`] questions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Turn {
    /// `person` or `coderhelm`.
    pub by: String,
    pub text: String,
    /// CoderHelm's turn: what it read in the code and App map first.
    #[serde(default)]
    pub found: Vec<String>,
    /// CoderHelm's turn: the questions asked (ids into the voyage's questions).
    #[serde(default)]
    pub question_ids: Vec<String>,
    pub at: String,
}

/// "The voyage so far": fills as the person answers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default, ToSchema)]
pub struct SoFar {
    #[serde(default)]
    pub goal: String,
    #[serde(default)]
    pub repos: Vec<String>,
    #[serde(default)]
    pub milestones: Vec<String>,
    #[serde(default)]
    pub out_of_scope: Vec<String>,
    #[serde(default)]
    pub still_open: Vec<String>,
    /// Enough to draft: "Enough to draft about 10 items."
    #[serde(default)]
    pub can_draft: bool,
    #[serde(default)]
    pub draft_text: String,
    /// Set when the idea is one run's worth: offer "Just run it".
    #[serde(default)]
    pub one_run: bool,
}

// ── The voyage ──────────────────────────────────────────────────────────────

/// A voyage, as the API sends it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct Voyage {
    /// The plan id.
    pub id: String,
    pub title: String,
    /// The goal, one or two sentences.
    #[serde(default)]
    pub goal: String,
    pub state: VoyageState,
    #[serde(default)]
    pub health: Health,
    /// The owner's sentence when they overruled the computed health.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub health_note: String,
    pub owner: String,
    pub owner_name: String,
    #[serde(default)]
    pub repos: Vec<String>,
    /// Out of scope, as short lines.
    #[serde(default)]
    pub out_of_scope: Vec<String>,
    /// Priority among the team's voyages: 1 is first.
    #[serde(default)]
    pub priority: u32,
    pub settings: Settings,
    #[serde(default)]
    pub milestones: Vec<Milestone>,
    #[serde(default)]
    pub items: Vec<Item>,
    #[serde(default)]
    pub sources: Vec<Source>,
    #[serde(default)]
    pub requirements: Vec<Requirement>,
    #[serde(default)]
    pub questions: Vec<Question>,
    #[serde(default)]
    pub reading: Reading,
    /// The idea conversation, oldest first.
    #[serde(default)]
    pub turns: Vec<Turn>,
    #[serde(default)]
    pub so_far: SoFar,
    #[serde(default)]
    pub forecast: Forecast,
    #[serde(default)]
    pub needs_you: Vec<NeedsYou>,
    #[serde(default)]
    pub lanes: Vec<Lane>,
    #[serde(default)]
    pub since_yesterday: Vec<Event>,
    #[serde(default)]
    pub recent_decisions: Vec<Decision>,
    #[serde(default)]
    pub decision_count: u32,
    #[serde(default)]
    pub scope: Scope,
    #[serde(default)]
    pub sync: SyncState,
    #[serde(default)]
    pub risks: Vec<Risk>,
    #[serde(default)]
    pub shape: Shape,
    #[serde(default)]
    pub waves: Vec<Wave>,
    /// Tokens used so far (laptop tokens shown apart).
    #[serde(default)]
    pub tokens: u64,
    #[serde(default)]
    pub laptop_tokens: u64,
    /// Cross-voyage waits: "Waits on Saved addresses: ACME-522".
    #[serde(default)]
    pub waits_on: Vec<String>,
    /// What the caller may do: `edit`, `autorun`, `budget_above_default`, `abandon`.
    #[serde(default)]
    pub can: Vec<String>,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub started_at: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub done_at: String,
}

// ── Keys ────────────────────────────────────────────────────────────────────

/// A reserved key for an item with no ticket: `HELM-12`.
pub fn helm_key(prefix: &str, n: u64) -> String {
    format!("{}-{n}", prefix.trim().to_ascii_uppercase())
}

/// A repo-qualified GitHub issue key: `acme/web#12`, lower case repo. Two
/// repositories' issue 12 never collide.
pub fn github_key(repo: &str, number: u64) -> Option<String> {
    let repo = repo.trim().trim_matches('/').to_ascii_lowercase();
    let (owner, name) = repo.split_once('/')?;
    let ok = |s: &str| {
        !s.is_empty()
            && s.len() <= 100
            && s
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    };
    (ok(owner) && ok(name) && !name.contains('/') && number > 0)
        .then(|| format!("{owner}/{name}#{number}"))
}

/// `(repo, number)` of a repo-qualified GitHub key.
pub fn parse_github_key(key: &str) -> Option<(String, u64)> {
    let (repo, n) = key.trim().rsplit_once('#')?;
    let n: u64 = n.parse().ok()?;
    let k = github_key(repo, n)?;
    let (repo, _) = k.rsplit_once('#')?;
    Some((repo.to_string(), n))
}

/// Whether a key prefix may be used for `HELM-<n>` keys: 2 to 10 capital
/// letters, not one of the team's Jira project keys.
pub fn prefix_ok(prefix: &str, jira_projects: &[String]) -> bool {
    let p = prefix.trim();
    (2..=10).contains(&p.len())
        && p.chars().all(|c| c.is_ascii_uppercase())
        && !jira_projects.iter().any(|j| j.eq_ignore_ascii_case(p))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn github_keys_carry_the_repo() {
        assert_eq!(github_key("Acme/Web", 12).as_deref(), Some("acme/web#12"));
        assert_ne!(github_key("acme/web", 12), github_key("acme/api", 12));
        assert_eq!(github_key("acme", 12), None);
        assert_eq!(github_key("acme/web", 0), None);
        assert_eq!(github_key("acme/we b", 3), None);
        assert_eq!(
            parse_github_key("acme/web#12"),
            Some(("acme/web".into(), 12))
        );
        assert_eq!(parse_github_key("ACME-12"), None);
    }

    #[test]
    fn helm_keys_and_prefixes() {
        assert_eq!(helm_key("helm", 7), "HELM-7");
        assert!(prefix_ok("HELM", &["ACME".into()]));
        assert!(!prefix_ok("ACME", &["acme".into()]));
        assert!(!prefix_ok("H", &[]));
        assert!(!prefix_ok("HELM1", &[]));
    }

    #[test]
    fn settings_default_and_clamp() {
        let s: Settings = serde_json::from_str("{}").unwrap();
        assert_eq!(s, Settings::default());
        assert_eq!(s.parallel, 3);
        assert_eq!(s.plan_approval, PlanApproval::MilestoneFirst);
        let mut s = Settings {
            parallel: 40,
            retention_days: 2,
            run_where: RunWhere::Machine,
            ..Settings::default()
        };
        let changed = s.clamp();
        assert_eq!(s.parallel, 10);
        assert_eq!(s.retention_days, 7);
        assert_eq!(s.run_where, RunWhere::Assignee);
        assert_eq!(changed.len(), 3);
    }
}
