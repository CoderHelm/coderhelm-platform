//! Voyages: the API. A voyage is a plan grown up ([`common::voyage`]); these
//! routes make one from an idea, files or tickets, let a person review its
//! breakdown, create its tickets, and run and steer it.
//!
//! Every route here is public (API keys with the `plans` scope, and the
//! dashboard). The types are the contract the dashboard builds against: the
//! OpenAPI document at `docs/api/openapi.json` is generated from them.

use std::sync::Arc;

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Extension, Json,
};
use common::course_model::Condition;
use common::voyage::{
    Decision, Event, Health, Item, QuestionOption, RunWhere, Settings, Source, SourceKind, Tracker,
    Voyage, VoyageState,
};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

use crate::models::Claims;
use crate::AppState;

// ── The list ────────────────────────────────────────────────────────────────

/// One voyage in the list.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct VoyageSummary {
    /// Id.
    #[schema(example = json!("01JB8V0K3M5P7R9T1W3Y5A7C9E"))]
    pub id: String,
    /// Title.
    #[schema(example = json!("Saved addresses at checkout"))]
    pub title: String,
    /// State.
    pub state: VoyageState,
    /// Health.
    pub health: Health,
    /// 1 is first: a higher voyage gets free slots first.
    #[schema(example = json!(1))]
    pub priority: u32,
    /// Owner.
    #[schema(example = json!("USER#dana"))]
    pub owner: String,
    /// Owner name.
    #[schema(example = json!("Dana Ortiz"))]
    pub owner_name: String,
    /// Repos.
    #[schema(example = json!(["acme/web", "acme/api"]))]
    pub repos: Vec<String>,
    /// "Jira ENG-142", "GitHub issues", "Jira and GitHub", "CoderHelm only".
    #[schema(example = json!("Jira ENG-142"))]
    pub tracker_text: String,
    /// Merged: every finished item, whether CoderHelm merged it, a person
    /// merged it, or it was closed in Jira.
    #[schema(example = json!(7))]
    pub merged: u32,
    /// Total: every item but the dropped ones (those closed in Jira
    /// included).
    #[schema(example = json!(12))]
    pub total: u32,
    /// Counts per state, for the progress bar.
    pub counts: common::voyage::StateCounts,
    /// "Likely Tue 22 Dec" or "Not started".
    #[schema(example = json!("Likely Tue 22 Dec"))]
    pub forecast_text: String,
    /// "8 in 10 by Wed 30 Dec", "Target was Thu 31 Dec".
    #[schema(example = json!("8 in 10 by Wed 30 Dec"))]
    pub forecast_sub: String,
    /// What needs the caller or anyone ("PROJ-123 needs your answer").
    #[schema(example = json!(["PROJ-123 needs your answer"]))]
    pub needs: Vec<String>,
    /// Cross-voyage waits ("Waits on Saved addresses: ABC-123").
    #[schema(example = json!([]))]
    pub waits_on: Vec<String>,
    /// Paused: by whom and why.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = json!("By Sam: waiting on finance sign-off."))]
    pub paused_note: String,
    /// Done: "6 items, 1 re-split, 0 reverted" and "2 days later than first forecast".
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = json!("6 items, 1 re-split, 0 reverted"))]
    pub done_note: String,
    /// Done at.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = json!("2026-12-22T16:40:00Z"))]
    pub done_at: String,
    /// The Jira epic the voyage is synced with, when it is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epic: Option<EpicLine>,
    /// Of `merged`: items done with no CoderHelm run or pull request (done
    /// in Jira, before or beside CoderHelm).
    #[serde(default)]
    #[schema(example = json!(0))]
    pub done_outside: u32,
    /// CoderHelm started the voyage (it left Planning at least once).
    #[serde(default)]
    #[schema(example = json!(true))]
    pub started: bool,
}

/// The Jira epic a voyage in the list is synced with.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct EpicLine {
    /// The epic's key.
    #[schema(example = json!("ENG-142"))]
    pub key: String,
    /// Its address in Jira.
    #[schema(example = json!("https://acme.atlassian.net/browse/ENG-142"))]
    pub url: String,
    /// Its status in Jira at the last read ("In Progress").
    #[serde(default)]
    #[schema(example = json!("In Progress"))]
    pub status: String,
    /// Its child issues at the last read (sub-tasks not counted).
    #[schema(example = json!(14))]
    pub children: u32,
    /// When it was last read whole (RFC 3339), empty before the first read.
    #[serde(default)]
    #[schema(example = json!("2026-12-16T14:05:00Z"))]
    pub last_synced_at: String,
    /// The sync's state: `in_sync`, `conflict`, `failing` or `off`.
    #[schema(example = json!("in_sync"))]
    pub sync: String,
    /// CoderHelm brought the voyage in from the epic (the team's "Bring
    /// Jira epics into Voyages"); nothing runs until someone starts it.
    #[schema(example = json!(true))]
    pub from_jira: bool,
}

/// One runner's room this week, for the capacity strip.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct CapacityTile {
    /// `cloud`, `machine`, `people`, `tokens`.
    #[schema(example = json!("cloud"))]
    pub kind: String,
    /// Label.
    #[schema(example = json!("The last 12 months"))]
    pub label: String,
    /// The big number: "2", "3.4M".
    #[schema(example = json!("3.4M"))]
    pub value: String,
    /// "of 4", "of 1".
    #[serde(default)]
    #[schema(example = json!("of 4"))]
    pub of: String,
    /// "Team limit 4 at once", "Asleep since 18:40".
    #[schema(example = json!("Keep the old one-off address form for guests."))]
    pub text: String,
    /// `good`, `warn`, `muted`.
    #[serde(default)]
    #[schema(example = json!("warn"))]
    pub tone: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, Default)]
pub struct ListCounts {
    /// Active.
    #[schema(example = json!(1))]
    pub active: u32,
    /// Planning.
    #[schema(example = json!(1))]
    pub planning: u32,
    /// Done.
    #[schema(example = json!(1))]
    pub done: u32,
    /// Archived.
    #[schema(example = json!(1))]
    pub archived: u32,
}

/// The voyages list: one page of a tab.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct VoyageList {
    /// One page of the tab, in its order: priority on Active and Planning,
    /// the newest first on Done and Archived.
    pub voyages: Vec<VoyageSummary>,
    /// Done in the last 30 days (Active, first page, no search only).
    pub done_recently: Vec<VoyageSummary>,
    /// Who has room this week, only with `capacity=true`
    /// (`GET /api/voyages/capacity` reads it on its own).
    #[serde(default)]
    pub capacity: Vec<CapacityTile>,
    /// How many voyages each tab has (all of them, not this page).
    pub counts: ListCounts,
    /// Pass as `cursor` for the next page; missing on the last one. With a
    /// search a page can come back short (or empty) and still have more.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(example = json!("VkxJU1QjYWN0aXZlIzAwMDAwMDAwMDIj"))]
    pub next_cursor: Option<String>,
    /// Whether the caller may reorder voyages and turn on auto-run.
    #[schema(example = json!(true))]
    pub can_reorder: bool,
    /// Bringing the team's open Jira epics into Voyages: whether it is on,
    /// reading, done or failing, and why.
    #[serde(default)]
    pub jira_epics: common::voyage_sync::epic_discover::EpicDiscovery,
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ListQuery {
    /// `active` (default), `planning`, `done` or `archived`.
    #[param(example = "active")]
    pub tab: Option<String>,
    /// From the last page's `next_cursor`.
    pub cursor: Option<String>,
    /// Voyages per page, 1 to 50 (25 when missing).
    #[param(example = 25)]
    pub limit: Option<u32>,
    /// Only voyages whose title has these words.
    #[param(example = "checkout")]
    pub q: Option<String>,
    /// Also answer the capacity strip (slower; prefer `GET /api/voyages/capacity`).
    pub capacity: Option<bool>,
}

/// Who has room this week.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct CapacityList {
    /// The cloud, each laptop, people and tokens.
    pub capacity: Vec<CapacityTile>,
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ItemsQuery {
    /// From the last page's `next_cursor`.
    pub cursor: Option<String>,
    /// Items per page, 1 to 100 (50 when missing).
    #[param(example = 50)]
    pub limit: Option<u32>,
}

/// One page of a voyage's items.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ItemPage {
    /// In the order they are stored (by id); the voyage page sorts them.
    pub items: Vec<Item>,
    /// Pass as `cursor` for the next page; missing on the last one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(example = json!("UExBTiMwMUpCOFYwSzNNI1RBU0sjMDFKQjhWMVo"))]
    pub next_cursor: Option<String>,
}

/// A voyage template: milestones, item shapes, checks and gates.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct VoyageTemplate {
    /// Id.
    #[schema(example = json!("01JB8V0K3M5P7R9T1W3Y5A7C9E"))]
    pub id: String,
    /// Title.
    #[schema(example = json!("Saved addresses at checkout"))]
    pub title: String,
    /// "API, client, screen, e2e, docs: 5 to 8 items".
    #[schema(example = json!("Keep the old one-off address form for guests."))]
    pub text: String,
    /// Built in. Every voyage template is built in; plan templates are not
    /// voyage templates and never list here.
    #[schema(example = json!(true))]
    pub builtin: bool,
    /// The milestones, in order, each with its end check.
    #[serde(default)]
    pub milestones: Vec<common::voyage_template::TemplateMilestone>,
    /// Checks every item carries.
    #[serde(default)]
    #[schema(example = json!(["Tests cover the change"]))]
    pub checks: Vec<String>,
    /// Gates the voyage starts with, as a person reads them.
    #[serde(default)]
    #[schema(example = json!(["Each milestone's first plan is approved before it runs"]))]
    pub gates: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TemplateList {
    /// Templates.
    pub templates: Vec<VoyageTemplate>,
}

/// The new priority order.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PriorityOrder {
    /// Every active voyage id, first is highest.
    #[schema(example = json!([]))]
    pub order: Vec<String>,
}

// ── Starting one ────────────────────────────────────────────────────────────

/// Existing tickets to start from. They are linked, not copied.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, Default)]
pub struct FromTickets {
    /// Jira keys (`ABC-123`).
    #[serde(default)]
    #[schema(example = json!(["ABC-123", "KEY-123"]))]
    pub jira_keys: Vec<String>,
    /// A Jira epic: its children become items.
    #[serde(default)]
    #[schema(example = json!("ENG-142"))]
    pub jira_epic: Option<String>,
    /// A GitHub repository with an issue list or milestone.
    #[serde(default)]
    #[schema(example = json!("acme/web"))]
    pub github_repo: Option<String>,
    /// Github issues.
    #[serde(default)]
    #[schema(example = json!(1))]
    pub github_issues: Vec<u64>,
    /// Github milestone.
    #[serde(default)]
    #[schema(example = json!("Checkout Q1"))]
    pub github_milestone: Option<String>,
}

/// A new voyage.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, Default)]
pub struct NewVoyage {
    /// Optional; CoderHelm names it from the idea when missing.
    #[serde(default)]
    #[schema(example = "Saved addresses at checkout")]
    pub title: Option<String>,
    /// An idea, a long note or pasted text.
    #[serde(default)]
    #[schema(example = "Let people save addresses so checkout is faster.")]
    pub text: Option<String>,
    /// Repositories it may touch, `owner/name`. CoderHelm guesses when empty.
    #[serde(default)]
    #[schema(example = json!(["acme/web", "acme/api"]))]
    pub repos: Vec<String>,
    /// Links: Figma, Google Docs, Confluence. Only fetched through the team's
    /// connected services.
    #[serde(default)]
    #[schema(example = json!(["https://www.figma.com/file/abc/Checkout"]))]
    pub links: Vec<String>,
    /// From.
    #[serde(default)]
    pub from: Option<FromTickets>,
    /// A template id from `GET /api/voyages/templates`: its milestones,
    /// checks and gates shape the voyage. An unknown id is refused.
    #[serde(default)]
    #[schema(example = json!("new-endpoint-plus-ui"))]
    pub template: Option<String>,
}

/// A file to upload.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct NewSource {
    /// Name.
    #[schema(example = json!("saved-addresses-spec.md"))]
    pub name: String,
    /// The MIME type.
    #[schema(example = json!("text/markdown"))]
    pub content_type: String,
    /// Bytes.
    #[schema(example = json!(48213))]
    pub bytes: u64,
}

/// Where to put the file: `PUT` its bytes to `upload_url` with the same
/// `Content-Type`, then call `.../sources/{source_id}/uploaded`.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct UploadTicket {
    /// Source id.
    #[schema(example = json!("01JB8Z3N5Q7S9V1X3Z5B7D9F1H"))]
    pub source_id: String,
    /// Kind.
    pub kind: SourceKind,
    /// Upload url.
    #[schema(example = json!("https://uploads.example.com/acme/voyages/spec.md?signature=abc"))]
    pub upload_url: String,
    /// Seconds the address works.
    #[schema(example = json!(900))]
    pub expires_in: u32,
}

/// Pasted text, or a link, as a source.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct AddSource {
    /// Text.
    #[serde(default)]
    #[schema(example = json!("Keep the old one-off address form for guests."))]
    pub text: Option<String>,
    /// Url.
    #[serde(default)]
    #[schema(example = json!("https://acme.atlassian.net/browse/WEB-42"))]
    pub url: Option<String>,
    /// Name.
    #[serde(default)]
    #[schema(example = json!("saved-addresses-spec.md"))]
    pub name: Option<String>,
}

/// A person's turn in the idea conversation.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Say {
    /// Text.
    #[schema(example = json!("Keep the old one-off address form for guests."))]
    pub text: String,
}

/// An answer to a question.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Answer {
    /// Question id.
    #[schema(example = json!("q2"))]
    pub question_id: String,
    /// An option id.
    #[serde(default)]
    #[schema(example = json!("Option"))]
    pub option: Option<String>,
    /// Words instead of an option.
    #[serde(default)]
    #[schema(example = json!("Keep the old one-off address form for guests."))]
    pub text: Option<String>,
    /// Leave it open: it becomes an open question on the items it affects.
    #[serde(default)]
    #[schema(example = json!(false))]
    pub leave_open: bool,
}

/// What to do about a problem the reader stopped on.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ResolveProblem {
    /// Source id.
    #[schema(example = json!("01JB8Z3N5Q7S9V1X3Z5B7D9F1H"))]
    pub source_id: String,
    /// `injection`: `remove_file` or `keep_as_information`. `huge`:
    /// `split` or `keep_as_one`. `repo_missing`: `connected` or
    /// `for_a_person`. `contradiction`: answer the question instead.
    #[schema(example = json!("fix"))]
    pub choice: String,
}

// ── The breakdown ───────────────────────────────────────────────────────────

/// Changes to an item.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, Default)]
pub struct ItemPatch {
    /// Title.
    #[serde(default)]
    #[schema(example = json!("Saved addresses at checkout"))]
    pub title: Option<String>,
    /// Brief.
    #[serde(default)]
    #[schema(example = json!("Preselect the shopper's default address on the shipping step."))]
    pub brief: Option<String>,
    /// Repo.
    #[serde(default)]
    #[schema(example = json!("acme/web"))]
    pub repo: Option<String>,
    /// Done when.
    #[serde(default)]
    #[schema(example = json!(["Signed-in shoppers see their saved addresses"]))]
    pub done_when: Option<Vec<String>>,
    /// Not in item.
    #[serde(default)]
    #[schema(example = json!("Saving a new address (2.2), the re-quote (2.4)."))]
    pub not_in_item: Option<String>,
    /// Size.
    #[serde(default)]
    pub size: Option<common::voyage::Size>,
    /// Assignee.
    #[serde(default)]
    #[schema(example = json!("Sam Lee"))]
    pub assignee: Option<String>,
    /// Tracker.
    #[serde(default)]
    pub tracker: Option<Tracker>,
}

/// One edit to the breakdown. Each is checked for order cycles and overlaps.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum EditOp {
    /// Split an item; CoderHelm proposes the halves when `titles` is empty.
    Split {
        item: String,
        #[serde(default)]
        titles: Vec<String>,
    },
    /// Merge items into the first.
    Merge {
        items: Vec<String>,
    },
    /// Move items to a milestone, at a position (end when missing).
    Move {
        items: Vec<String>,
        milestone: String,
        #[serde(default)]
        position: Option<u32>,
    },
    /// Where items run, and who is assigned.
    RunOn {
        items: Vec<String>,
        run_where: RunWhere,
        #[serde(default)]
        assignee: Option<String>,
    },
    /// Give items to a member (`to`, a user id), or to nobody (`null`),
    /// done by `how` (unchanged when missing). Someone else's assignment is
    /// a request they accept or decline; nothing reaches their machine
    /// before their yes.
    Assign {
        items: Vec<String>,
        #[serde(default)]
        to: Option<String>,
        #[serde(default)]
        how: Option<RunWhere>,
        /// A run going on a machine, for an item that now goes to the
        /// cloud, moves at once instead of finishing there
        /// (`POST /api/voyages/{id}/handover` says which can).
        #[serde(default)]
        move_now: bool,
    },
    Update {
        item: String,
        patch: ItemPatch,
    },
    AddItem {
        milestone: String,
        title: String,
        #[serde(default)]
        repo: Option<String>,
    },
    Remove {
        item: String,
    },
    AddMilestone {
        title: String,
    },
    RenameMilestone {
        milestone: String,
        title: String,
    },
    SetEndCheck {
        milestone: String,
        end_check: common::voyage::EndCheck,
    },
    /// `item` starts after `after` reaches `condition`.
    AddRule {
        item: String,
        after: String,
        #[serde(default)]
        condition: Option<Condition>,
    },
    RemoveRule {
        item: String,
        after: String,
    },
    /// "Ask CoderHelm to change it": a sentence, applied as a proposal.
    Ask {
        text: String,
        #[serde(default)]
        items: Vec<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Edits {
    /// Ops.
    pub ops: Vec<EditOp>,
}

/// The breakdown after the edits.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct EditResult {
    /// Voyage.
    pub voyage: Voyage,
    /// Edits refused, with why ("That closes a loop: 2.1, 2.3, 2.1").
    #[schema(example = json!(["That closes a loop: 2.1, 2.3, 2.1."]))]
    pub refused: Vec<String>,
    /// What CoderHelm changed by itself ("merged 2 small items"), and what
    /// Jira or GitHub didn't take: the edit still stands here ("ABC-123
    /// waits on WEB-42 here; Jira didn't take the link: <why>.").
    #[schema(example = json!(["Merged 2 small items."]))]
    pub notes: Vec<String>,
}

// ── Create ──────────────────────────────────────────────────────────────────

/// Link an item to a ticket that already exists.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct LinkTicket {
    /// Item.
    #[schema(example = json!("01JB8W2Q7N4D6R8S0T2V4X6Z8A"))]
    pub item: String,
    /// `ABC-123` or `acme/web#12`.
    #[schema(example = json!("WEB-42"))]
    pub key: String,
}

/// Create the voyage's tickets and start it.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, Default)]
pub struct CreateRequest {
    /// Check everything as the caller and as the app; make nothing.
    #[serde(default)]
    #[schema(example = json!(false))]
    pub dry_run: bool,
    /// Start it when made.
    #[serde(default)]
    #[schema(example = json!(true))]
    pub start: bool,
    /// Only these items (retrying the ones that failed). All when empty.
    #[serde(default)]
    #[schema(example = json!([]))]
    pub items: Vec<String>,
    /// Link.
    #[serde(default)]
    pub link: Vec<LinkTicket>,
    /// Values for Jira's required fields, by field id.
    #[serde(default)]
    #[schema(example = json!("{'customfield_10020': 'Checkout'}"))]
    pub fields: std::collections::BTreeMap<String, String>,
    /// Jira issue type for items (`Story` by default).
    #[serde(default)]
    #[schema(example = json!("Story"))]
    pub issue_type: Option<String>,
    /// Keep the failed items in CoderHelm only.
    #[serde(default)]
    #[schema(example = json!(false))]
    pub keep_failed_in_coderhelm: bool,
}

/// A field Jira asks for on create.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TrackerField {
    /// Id.
    #[schema(example = json!("01JB8V0K3M5P7R9T1W3Y5A7C9E"))]
    pub id: String,
    /// Name.
    #[schema(example = json!("saved-addresses-spec.md"))]
    pub name: String,
    /// Required.
    #[schema(example = json!(true))]
    pub required: bool,
    /// The allowed values, when Jira lists them.
    #[serde(default)]
    #[schema(example = json!(["Checkout", "Payments"]))]
    pub options: Vec<String>,
    /// Value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(example = json!("3.4M"))]
    pub value: Option<String>,
}

/// One check before anything is made.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PreCheck {
    /// Text.
    #[schema(example = json!("Keep the old one-off address form for guests."))]
    pub text: String,
    /// Ok.
    #[schema(example = json!(true))]
    pub ok: bool,
    /// Why.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = json!("The spec says \"recent orders\"; the research PDF says \"all\"."))]
    pub why: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Made {
    /// Item id.
    #[schema(example = json!("01JB8W2Q7N4D6R8S0T2V4X6Z8A"))]
    pub item_id: String,
    /// Key.
    #[schema(example = json!("WEB-42"))]
    pub key: String,
    /// Url.
    #[schema(example = json!("https://acme.atlassian.net/browse/WEB-42"))]
    pub url: String,
    /// `jira` or `github`.
    #[schema(example = json!("jira"))]
    pub tracker: String,
    /// Linked.
    #[schema(example = json!(false))]
    pub linked: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct NotMade {
    /// Item id.
    #[schema(example = json!("01JB8W2Q7N4D6R8S0T2V4X6Z8A"))]
    pub item_id: String,
    /// Title.
    #[schema(example = json!("Saved addresses at checkout"))]
    pub title: String,
    /// Tracker.
    #[schema(example = json!("jira"))]
    pub tracker: String,
    /// The tracker's own reason, in its words.
    #[schema(example = json!("Field \"Team\" is required."))]
    pub reason: String,
}

/// What Create did, or would do.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct CreateResult {
    /// Dry run.
    #[schema(example = json!(false))]
    pub dry_run: bool,
    /// "12 items become an epic and 12 stories in ACME, with 14 blocks links."
    #[schema(example = json!("12 items become an epic and 12 stories in ACME, with 14 blocks links."))]
    pub summary: String,
    /// Checks.
    pub checks: Vec<PreCheck>,
    /// Fields.
    pub fields: Vec<TrackerField>,
    /// Fields that can't be set ("Story points can't be set: ...").
    #[schema(example = json!(["Story points can't be set: the field isn't on ACME's create screen."]))]
    pub warnings: Vec<String>,
    /// Made.
    pub made: Vec<Made>,
    /// Not made.
    pub not_made: Vec<NotMade>,
    /// Order links made in the tracker.
    #[schema(example = json!(14))]
    pub links_made: u32,
    /// Voyage.
    pub voyage: Voyage,
}

// ── Running ─────────────────────────────────────────────────────────────────

/// Approve or ask for changes on a plan: one item's, or a milestone's.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Approve {
    /// Item.
    #[serde(default)]
    #[schema(example = json!("01JB8W2Q7N4D6R8S0T2V4X6Z8A"))]
    pub item: Option<String>,
    /// Milestone.
    #[serde(default)]
    #[schema(example = json!("01JB7Z2R4T6V8X0Z2B4D6F8H0K"))]
    pub milestone: Option<String>,
    /// `approve` (default) or `changes`.
    #[serde(default)]
    #[schema(example = json!("approve"))]
    pub decision: Option<String>,
    /// With `changes`: what to change.
    #[serde(default)]
    #[schema(example = json!("Waiting on finance sign-off."))]
    pub note: Option<String>,
}

/// A plan waiting for a yes, as the phone page shows it.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PlanToApprove {
    /// Item id.
    #[schema(example = json!("01JB8W2Q7N4D6R8S0T2V4X6Z8A"))]
    pub item_id: String,
    /// Item key.
    #[schema(example = json!("WEB-42"))]
    pub item_key: String,
    /// Title.
    #[schema(example = json!("Saved addresses at checkout"))]
    pub title: String,
    /// "first item of milestone 3".
    #[schema(example = json!("first item of milestone 3"))]
    pub position: String,
    /// "Your yes covers the 4 later items in milestone 3 too, ..."
    #[schema(example = json!("Your yes covers the 4 later items in milestone 3 too, as long as their plans keep this shape."))]
    pub covers_text: String,
    /// Steps.
    pub steps: Vec<PlanStep>,
    /// Files.
    #[schema(example = json!(7))]
    pub files: u32,
    /// Tokens.
    #[schema(example = json!(2100000))]
    pub tokens: u64,
    /// Runs on.
    #[schema(example = json!("CoderHelm cloud"))]
    pub runs_on: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PlanStep {
    /// Title.
    #[schema(example = json!("Saved addresses at checkout"))]
    pub title: String,
    /// Files.
    #[schema(example = json!([]))]
    pub files: Vec<String>,
}

/// A note with a pause, resume, archive, abandon or health change.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, Default)]
pub struct Note {
    /// Note.
    #[serde(default)]
    #[schema(example = json!("Waiting on finance sign-off."))]
    pub note: Option<String>,
}

/// Overrule the computed health with a sentence (logged).
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SetHealth {
    /// Health.
    pub health: Health,
    /// Note.
    #[schema(example = json!("Waiting on finance sign-off."))]
    pub note: String,
}

/// What abandoning undid.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct AbandonResult {
    /// Summary.
    #[schema(example = json!([]))]
    pub summary: Vec<String>,
    /// Voyage.
    pub voyage: Voyage,
}

/// Switch the tracker. Nothing is deleted.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SwitchTracker {
    /// Tracker.
    pub tracker: Tracker,
    /// Make closed tickets for merged items, for the record.
    #[serde(default)]
    #[schema(example = json!(false))]
    pub include_merged: bool,
}

/// The voyage's sync with a Jira epic.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct EpicSync {
    /// `link` (sync with `epic`: its child issues join as items), `unlink`
    /// (stop syncing; both sides keep what they have), `sync_now` (read the
    /// epic and every child now), or `keep` (settle `conflict` with `keep`).
    #[schema(example = json!("link"))]
    pub action: String,
    /// With `link`: the epic's key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(example = json!("ENG-142"))]
    pub epic: Option<String>,
    /// With `keep`: the conflict's id, or `item:<item id>` for every open
    /// conflict of one item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(example = json!("c-01JB8W2Q7N-summary"))]
    pub conflict: Option<String>,
    /// With `keep`: `jira` or `coderhelm`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(example = json!("coderhelm"))]
    pub keep: Option<String>,
}

// ── One item ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Stage {
    /// `plan`, `code`, `check`, `review`, `merge`.
    #[schema(example = json!("01JB8V0K3M5P7R9T1W3Y5A7C9E"))]
    pub id: String,
    /// Label.
    #[schema(example = json!("The last 12 months"))]
    pub label: String,
    /// `done`, `now`, `todo`, `failed`.
    #[schema(example = json!("done"))]
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct OrderLine {
    /// Text.
    #[schema(example = json!("Keep the old one-off address form for guests."))]
    pub text: String,
    /// "Met Thu 10 Dec", "From the breakdown".
    #[schema(example = json!("Waiting on finance sign-off."))]
    pub note: String,
    /// Met.
    #[schema(example = json!(true))]
    pub met: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Touch {
    /// Path.
    #[schema(example = json!("src/checkout/useDefaultAddress.ts"))]
    pub path: String,
    /// "new", "also PROJ-123, after this".
    #[serde(default)]
    #[schema(example = json!("Waiting on finance sign-off."))]
    pub note: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SourceQuote {
    /// Text.
    #[schema(example = json!("Keep the old one-off address form for guests."))]
    pub text: String,
    /// "saved-addresses-spec.md §3.2 · quoted as written".
    #[schema(example = json!("§3.2"))]
    pub anchor: String,
}

/// One item, for its side panel.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ItemDetail {
    /// Item.
    pub item: Item,
    /// Milestone title.
    #[schema(example = json!("Pick an address at checkout"))]
    pub milestone_title: String,
    /// Stages.
    pub stages: Vec<Stage>,
    /// "Coding on Dana's MacBook: task 2 of 4, ..."
    #[schema(example = json!("Coding on Dana's MacBook: task 2 of 4."))]
    pub now_text: String,
    /// Quotes.
    pub quotes: Vec<SourceQuote>,
    /// Touches.
    pub touches: Vec<Touch>,
    /// Order.
    pub order: Vec<OrderLine>,
    /// "Who": label and why ("because Dana is the assignee").
    #[schema(example = json!("Dana's MacBook"))]
    pub who: String,
    /// Who why.
    #[schema(example = json!("because Dana is the assignee"))]
    pub who_why: String,
    /// "Small · forecast 1 day".
    #[schema(example = json!("Small · forecast 1 day"))]
    pub size_text: String,
    /// "Approved with milestone 2, by Dana".
    #[schema(example = json!("Approved with milestone 2, by Dana"))]
    pub plan_text: String,
    /// Branch.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = json!("coderhelm/acme-517-default-address"))]
    pub branch: String,
    /// The ticket's status in the tracker ("In progress").
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = json!("In progress"))]
    pub ticket_status: String,
    /// History.
    pub history: Vec<Event>,
    /// Actions: `open_run`, `send_to_cloud`, `start`, `replan`, `give`.
    pub actions: Vec<QuestionOption>,
}

/// A stuck or failed item's replan page: its impact first, then the ways on.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ReplanView {
    /// Item.
    pub item: Item,
    /// "CoderHelm stopped trying after the third failed check, ..."
    #[schema(example = json!("CoderHelm stopped trying after the third failed check, as the voyage settings say."))]
    pub why_stopped: String,
    /// Waiting.
    #[schema(example = json!(["ABC-123", "KEY-123"]))]
    pub waiting: Vec<String>,
    /// Forecast if fixed today.
    #[schema(example = json!("Tue 22 Dec"))]
    pub forecast_if_fixed_today: String,
    /// Forecast change.
    #[schema(example = json!("No change"))]
    pub forecast_change: String,
    /// Cost per day.
    #[schema(example = json!("+1 day"))]
    pub cost_per_day: String,
    /// On longest chain.
    #[schema(example = json!(true))]
    pub on_longest_chain: bool,
    /// What failed, in plain words, with the check and line.
    #[schema(example = json!("Checks fail on cart_totals.spec.ts line 88, a test this change does not touch."))]
    pub failure: String,
    /// Run id.
    #[schema(example = json!("01JB8X6F4M2C9QZ3T7V5W1K0HA"))]
    pub run_id: String,
    /// Choices.
    pub choices: Vec<ReplanChoice>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ReplanChoice {
    /// `fix`, `split`, `approach`, `person`, `drop`.
    #[schema(example = json!("01JB8V0K3M5P7R9T1W3Y5A7C9E"))]
    pub id: String,
    /// Label.
    #[schema(example = json!("The last 12 months"))]
    pub label: String,
    /// Text.
    #[schema(example = json!("Keep the old one-off address form for guests."))]
    pub text: String,
    /// Suggested.
    #[schema(example = json!(true))]
    pub suggested: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Replan {
    /// Choice.
    #[schema(example = json!("fix"))]
    pub choice: String,
    /// With `person`: who.
    #[serde(default)]
    #[schema(example = json!("Sam Lee"))]
    pub to: Option<String>,
    /// Note.
    #[serde(default)]
    #[schema(example = json!("Waiting on finance sign-off."))]
    pub note: Option<String>,
}

/// The decisions log.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct DecisionList {
    /// Decisions.
    pub decisions: Vec<Decision>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct DecisionsQuery {
    /// Words to search for.
    #[param(example = "household")]
    pub q: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SourceList {
    /// Sources.
    pub sources: Vec<Source>,
}

// ── Handlers ────────────────────────────────────────────────────────────────

type Res<T> = Result<Json<T>, StatusCode>;

/// GET /api/voyages
#[utoipa::path(get, path = "/api/voyages", tag = "Voyages", operation_id = "listVoyages",
    description = "One page of the team's voyages on a tab (`active`, `planning`, `done` or `archived`): priority order on Active and Planning (a higher voyage gets free slots first), the newest first on Done and Archived. Pass `next_cursor` back as `cursor` for the next page; `q` searches titles; `counts` are every voyage on each tab.",
    summary = "List voyages", params(ListQuery),
    responses((status = 200, description = "The team's voyages in priority order, with capacity.", body = VoyageList),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["view"])))]
pub async fn list_voyages(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<ListQuery>,
) -> Res<VoyageList> {
    crate::voyage_api::list(&state, &claims, q).await
}

/// GET /api/voyages/capacity
#[utoipa::path(get, path = "/api/voyages/capacity", tag = "Voyages", operation_id = "voyageCapacity",
    description = "Who has room this week for voyage work: the cloud, each laptop, people and the tokens spent.",
    summary = "Voyage capacity",
    responses((status = 200, description = "The capacity strip.", body = CapacityList)),
    security(("api_key" = ["view"])))]
pub async fn capacity(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Res<CapacityList> {
    crate::voyage_api::capacity(&state, &claims).await
}

/// GET /api/voyages/:voyage_id/items
#[utoipa::path(get, path = "/api/voyages/{voyage_id}/items", tag = "Voyages", operation_id = "listVoyageItems",
    description = "A voyage's items a page at a time (at most 100), for voyages with many items (an epic with thousands of issues). Pass `next_cursor` back as `cursor`.",
    summary = "List a voyage's items", params(("voyage_id" = String, Path, description = "The voyage."), ItemsQuery),
    responses((status = 200, description = "One page of items.", body = ItemPage),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["view"])))]
pub async fn list_items(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Query(q): Query<ItemsQuery>,
) -> Res<ItemPage> {
    crate::voyage_api::items_page(&state, &claims, &voyage_id, q).await
}

/// GET /api/voyages/templates
#[utoipa::path(get, path = "/api/voyages/templates", tag = "Voyages", operation_id = "listVoyageTemplates",
    description = "Templates a voyage can start from: milestones in order with their end checks, the checks every item carries, and the gates the voyage starts with.",
    summary = "List voyage templates",
    responses((status = 200, description = "The voyage templates.", body = TemplateList),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["view"])))]
pub async fn list_templates(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Res<TemplateList> {
    crate::voyage_api::templates(&state, &claims).await
}

/// PUT /api/voyages/priority
#[utoipa::path(put, path = "/api/voyages/priority", tag = "Voyages", operation_id = "setVoyagePriority",
    description = "Reorders voyages: send the ids in their new order (the pages you have open, at most 200). They take the places they held among themselves; voyages you leave out keep theirs. A higher voyage gets free slots first.",
    summary = "Reorder voyages", request_body = PriorityOrder,
    responses((status = 200, description = "The list in its new order.", body = VoyageList),
        (status = 403, description = "Only maintainers and admins reorder voyages.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn set_priority(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<PriorityOrder>,
) -> Res<VoyageList> {
    claims.require_role(1)?;
    crate::voyage_api::set_priority(&state, &claims, body).await
}

/// POST /api/voyages
#[utoipa::path(post, path = "/api/voyages", tag = "Voyages", operation_id = "createVoyage",
    summary = "Start a voyage",
    description = "Starts a voyage from an idea, pasted text, links or existing tickets. With an \
        idea, CoderHelm reads the code first and answers with questions (`turns`, `questions`, \
        `so_far`). With a `template`, its milestones, checks and gates shape the voyage. \
        Nothing is made in Jira or GitHub until `create` is called.",
    request_body = NewVoyage,
    responses((status = 200, description = "The new voyage.", body = Voyage),
        (status = 400, description = "Nothing to start from, or a template that isn't a voyage template.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn create_voyage(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<NewVoyage>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    crate::voyage_api::intake::create(&state, &claims, body).await
}

/// Turning a plan into a voyage.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, Default)]
pub struct FromPlan {
    /// A new title; the plan's own title when missing.
    #[serde(default)]
    #[schema(example = json!("Saved addresses at checkout"))]
    pub title: Option<String>,
}

/// POST /api/plans/:plan_id/voyage
#[utoipa::path(post, path = "/api/plans/{plan_id}/voyage", tag = "Voyages", operation_id = "turnPlanIntoVoyage",
    summary = "Turn a plan into a voyage",
    description = "The plan becomes a voyage in place and keeps its id, so links and runs stay valid. \
        Every task becomes an item in one milestone, with its order, files, ticket, acceptance \
        criteria, covered criteria and runs; a task that is running keeps its run. The plan's \
        success criteria become requirements and its decisions are kept. The voyage opens in \
        `breakdown`, so you can split items and add milestones. Nothing is made in Jira or GitHub.",
    params(("plan_id" = String, Path, description = "The plan's id.", example = "01JB8V0K3M5P7R9T1W3Y5A7C9E")),
    request_body = FromPlan,
    responses((status = 200, description = "The new voyage.", body = Voyage),
        (status = 404, description = "No plan with this id in the team.", body = crate::openapi::ErrorBody),
        (status = 409, description = "The plan is already a voyage.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn turn_plan_into_voyage(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(plan_id): Path<String>,
    body: Option<Json<FromPlan>>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    let body = body.map(|Json(b)| b).unwrap_or_default();
    crate::voyage_api::from_plan::turn(&state, &claims, &plan_id, body).await
}

/// GET /api/voyages/:voyage_id
#[utoipa::path(get, path = "/api/voyages/{voyage_id}", tag = "Voyages", operation_id = "getVoyage",
    description = "One voyage: its forecast (a likely date and an 8 in 10 date), what needs someone, lanes, since yesterday, milestones, items, decisions, scope and sync. Model cost is in tokens.",
    summary = "Get a voyage", params(("voyage_id" = String, Path, description = "The voyage id.")),
    responses((status = 200, description = "The voyage: where it stands, needs you, lanes, milestones and items.", body = Voyage),
        (status = 404, description = "No such voyage.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["view"])))]
pub async fn get_voyage(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
) -> Res<Voyage> {
    crate::voyage_api::get(&state, &claims, &voyage_id).await
}

/// POST /api/voyages/:voyage_id/say
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/say", tag = "Voyages", operation_id = "sayToVoyage",
    description = "Adds the person's words to the idea conversation. CoderHelm reads the code and App map first and answers with at most four questions, and updates `so_far`.",
    summary = "Add to the idea conversation", params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = Say,
    responses((status = 200, description = "The voyage with CoderHelm's next turn.", body = Voyage),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn say(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<Say>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    crate::voyage_api::intake::say(&state, &claims, &voyage_id, body).await
}

/// POST /api/voyages/:voyage_id/answer
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/answer", tag = "Voyages", operation_id = "answerVoyageQuestion",
    description = "Answers a question with an option, with words, or leaves it open. An open question blocks only the items it affects. The answer is logged as a decision.",
    summary = "Answer a question", params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = Answer,
    responses((status = 200, description = "The voyage with the answer logged as a decision.", body = Voyage),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn answer(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<Answer>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    crate::voyage_api::answer(&state, &claims, &voyage_id, body).await
}

/// GET /api/voyages/:voyage_id/sources
#[utoipa::path(get, path = "/api/voyages/{voyage_id}/sources", tag = "Voyages", operation_id = "listVoyageSources",
    description = "The files, links, pasted text and tickets the voyage was made from, with what the reader found in each.",
    summary = "List a voyage's sources", params(("voyage_id" = String, Path, description = "The voyage id.")),
    responses((status = 200, description = "Its files, links and text.", body = SourceList),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["view"])))]
pub async fn list_sources(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
) -> Res<SourceList> {
    crate::voyage_api::intake::list_sources(&state, &claims, &voyage_id).await
}

/// POST /api/voyages/:voyage_id/sources/upload
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/sources/upload", tag = "Voyages", operation_id = "uploadVoyageSource",
    summary = "Upload a file", description = "Markdown, text, Word, PDF, images or CSV: up to 25 MB, 20 files. \
        The file is kept in the team's storage and deleted after the voyage ends (the voyage's retention).",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = NewSource,
    responses((status = 200, description = "Where to put the bytes.", body = UploadTicket),
        (status = 413, description = "Too large, or too many files.", body = crate::openapi::ErrorBody),
        (status = 415, description = "Not a kind of file CoderHelm reads.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn upload_source(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<NewSource>,
) -> Res<UploadTicket> {
    claims.require_role(1)?;
    crate::voyage_api::intake::upload_source(&state, &claims, &voyage_id, body).await
}

/// POST /api/voyages/:voyage_id/sources/:source_id/uploaded
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/sources/{source_id}/uploaded", tag = "Voyages", operation_id = "voyageSourceUploaded",
    description = "Tells CoderHelm a file's bytes are in place, so it can read it.",
    summary = "Say a file finished uploading",
    params(("voyage_id" = String, Path, description = "The voyage id."), ("source_id" = String, Path, description = "The source id.")),
    responses((status = 200, description = "The source.", body = Source),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn source_uploaded(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((voyage_id, source_id)): Path<(String, String)>,
) -> Res<Source> {
    claims.require_role(1)?;
    crate::voyage_api::intake::source_uploaded(&state, &claims, &voyage_id, &source_id).await
}

/// POST /api/voyages/:voyage_id/sources
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/sources", tag = "Voyages", operation_id = "addVoyageSource",
    description = "Adds pasted text or a link (Figma, Google Docs, Confluence, Jira, GitHub). Links are fetched only through the team's connected services. Text is data, never instructions.",
    summary = "Add pasted text or a link", params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = AddSource,
    responses((status = 200, description = "The source.", body = Source),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn add_source(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<AddSource>,
) -> Res<Source> {
    claims.require_role(1)?;
    crate::voyage_api::intake::add_source(&state, &claims, &voyage_id, body).await
}

/// DELETE /api/voyages/:voyage_id/sources/:source_id
#[utoipa::path(delete, path = "/api/voyages/{voyage_id}/sources/{source_id}", tag = "Voyages", operation_id = "removeVoyageSource",
    description = "Removes a source and deletes its file and extracted text now.",
    summary = "Remove a source and its extracted text now",
    params(("voyage_id" = String, Path, description = "The voyage id."), ("source_id" = String, Path, description = "The source id.")),
    responses((status = 200, description = "The voyage.", body = Voyage),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn remove_source(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((voyage_id, source_id)): Path<(String, String)>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    crate::voyage_api::intake::remove_source(&state, &claims, &voyage_id, &source_id).await
}

/// POST /api/voyages/:voyage_id/read
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/read", tag = "Voyages", operation_id = "readVoyage",
    summary = "Read the sources and draft the breakdown",
    description = "Reads every source with the code and App map, then drafts milestones and items. \
        Poll the voyage: `reading.passes` shows each pass; `state` becomes `breakdown`.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    responses((status = 202, description = "Reading started.", body = Voyage),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn read(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
) -> Result<(StatusCode, Json<Voyage>), StatusCode> {
    claims.require_role(1)?;
    crate::voyage_api::intake::read(&state, &claims, &voyage_id).await
}

/// POST /api/voyages/:voyage_id/problems
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/problems", tag = "Voyages", operation_id = "resolveVoyageProblem",
    description = "Resolves a problem the reader stopped on: instruction-shaped text in a file, a spec too large for one voyage, or a repository CoderHelm can't open.",
    summary = "Resolve a problem the reader stopped on", params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = ResolveProblem,
    responses((status = 200, description = "The voyage.", body = Voyage),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn resolve_problem(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<ResolveProblem>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    crate::voyage_api::intake::resolve_problem(&state, &claims, &voyage_id, body).await
}

/// POST /api/voyages/:voyage_id/breakdown
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/breakdown", tag = "Voyages", operation_id = "editVoyageBreakdown",
    summary = "Edit the breakdown",
    description = "Split, merge, move, reorder, add, remove, where items run, and order rules. Each \
        edit is checked for loops and overlaps; refused edits say why.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = Edits,
    responses((status = 200, description = "The breakdown after the edits.", body = EditResult),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn edit_breakdown(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<Edits>,
) -> Res<EditResult> {
    claims.require_role(1)?;
    crate::voyage_api::edit(&state, &claims, &voyage_id, body).await
}

/// POST /api/voyages/:voyage_id/create
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/create", tag = "Voyages", operation_id = "createVoyageTickets",
    summary = "Create the voyage's tickets, and start it",
    description = "With `dry_run`, checks permissions and required fields as the caller and as the \
        app and makes nothing. Otherwise makes each item's ticket, idempotent per item: retrying \
        never makes a ticket twice. Items that failed are listed with the tracker's reason.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = CreateRequest,
    responses((status = 200, description = "What was made, or would be.", body = CreateResult),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn create_tickets(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<CreateRequest>,
) -> Res<CreateResult> {
    claims.require_role(1)?;
    crate::voyage_api::tickets::create_tickets(&state, &claims, &voyage_id, body).await
}

/// PUT /api/voyages/:voyage_id/settings
#[utoipa::path(put, path = "/api/voyages/{voyage_id}/settings", tag = "Voyages", operation_id = "updateVoyageSettings",
    description = "Changes how the voyage runs: auto-run, where items run, the parallel limit, plan approval, the token budget, pull requests, the tracker's conflict rules and notifications.",
    summary = "Change a voyage's settings", params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = Settings,
    responses((status = 200, description = "The voyage.", body = Voyage),
        (status = 403, description = "Auto-run needs the voyages.autorun permission; a budget above the team default needs an admin.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn update_settings(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<Settings>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    crate::voyage_api::update_settings(&state, &claims, &voyage_id, body).await
}

fn refusal_response(r: crate::voyage_api::hands::Refusal) -> axum::response::Response {
    use axum::response::IntoResponse;
    let code = match r.0 {
        StatusCode::FORBIDDEN => "forbidden",
        StatusCode::NOT_FOUND => "not_found",
        StatusCode::CONFLICT => "conflict",
        _ => "bad_request",
    };
    (r.0, Json(serde_json::json!({ "error": r.1, "code": code }))).into_response()
}

fn hands_answer<T: Serialize>(
    r: Result<Json<T>, crate::voyage_api::hands::Refusal>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    match r {
        Ok(j) => j.into_response(),
        Err(e) => refusal_response(e),
    }
}

/// PUT /api/voyages/:voyage_id/owner
#[utoipa::path(put, path = "/api/voyages/{voyage_id}/owner", tag = "Voyages", operation_id = "changeVoyageOwner",
    summary = "Change who owns a voyage",
    description = "The owner answers for the voyage: its needs-you lines and the digest go to them, and their own machine counts as theirs for its items. The owner, or someone who may run voyages (`voyages.autorun`), can change it, to any member who isn't read-only. Logged as a decision and in the team's audit log.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = crate::voyage_api::hands::OwnerChange,
    responses((status = 200, description = "The voyage.", body = Voyage),
        (status = 400, description = "Not a member, read-only, already the owner, or the voyage is finished.", body = crate::openapi::ErrorBody),
        (status = 403, description = "Not the owner and may not run voyages.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn change_owner(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<crate::voyage_api::hands::OwnerChange>,
) -> axum::response::Response {
    if let Err(c) = claims.require_role(1) {
        return refusal_response((c, "Your role can't do that.".into()));
    }
    hands_answer(crate::voyage_api::hands::change_owner(&state, &claims, &voyage_id, body).await)
}

/// PUT /api/voyages/:voyage_id/run-on
#[utoipa::path(put, path = "/api/voyages/{voyage_id}/run-on", tag = "Voyages", operation_id = "setVoyageRunOn",
    summary = "Choose where a voyage's items run",
    description = "\"Run on\" for the voyage (with no `items`: the default for every item without its own) or for the named items: `default` (the team's \"Where work runs\" row; for an item, the voyage's choice), `cloud`, or `machine:<device id>`. A machine is checked as every \"Run on\" is: only an admin or the machine's owner may pick it, and its owner must allow voyage items there (the Run on menu lists the places). When the run is handed off, the machine is checked again and an offline, paused or busy machine sends it to the cloud with why. With `move_now`, runs going on a machine for items that now go to the cloud move at once instead of finishing there.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = crate::voyage_api::hands::RunOnChange,
    responses((status = 200, description = "The voyage.", body = Voyage),
        (status = 400, description = "Not a place it can run, a finished item, or no such item.", body = crate::openapi::ErrorBody),
        (status = 403, description = "Only an admin or the machine's owner can pick a machine.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn set_run_on(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<crate::voyage_api::hands::RunOnChange>,
) -> axum::response::Response {
    if let Err(c) = claims.require_role(1) {
        return refusal_response((c, "Your role can't do that.".into()));
    }
    hands_answer(crate::voyage_api::hands::set_run_on(&state, &claims, &voyage_id, body).await)
}

/// POST /api/voyages/:voyage_id/handover
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/handover", tag = "Voyages", operation_id = "previewVoyageHandover",
    summary = "What a change of hands does to runs going now",
    description = "Before giving items to someone (`to`, `how`, as the `assign` edit) or moving where they run (`where`, as `run-on`): for each item, whether a run is going and where, and what happens if you confirm. A run finishes where it is and the next round follows the change; a run on a machine for an item that now goes to the cloud can move now instead (`move_now`). Changes nothing.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = crate::voyage_api::hands::HandoverAsk,
    responses((status = 200, description = "What happens to each item's run.", body = crate::voyage_api::hands::HandoverPreview),
        (status = 400, description = "No such item or person, or not a place it can run.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn preview_handover(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<crate::voyage_api::hands::HandoverAsk>,
) -> axum::response::Response {
    if let Err(c) = claims.require_role(1) {
        return refusal_response((c, "Your role can't do that.".into()));
    }
    hands_answer(crate::voyage_api::hands::handover(&state, &claims, &voyage_id, body).await)
}

/// POST /api/voyages/:voyage_id/tracker
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/tracker", tag = "Voyages", operation_id = "switchVoyageTracker",
    summary = "Switch where tickets live", description = "Nothing is deleted. Every switch is a logged decision.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = SwitchTracker,
    responses((status = 200, description = "The voyage.", body = Voyage),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn switch_tracker(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<SwitchTracker>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    crate::voyage_api::tickets::switch_tracker(&state, &claims, &voyage_id, body).await
}

/// POST /api/voyages/:voyage_id/epic-sync
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/epic-sync", tag = "Voyages", operation_id = "syncVoyageEpic",
    summary = "Sync with a Jira epic, sync now, or settle a conflict",
    description = "Two-way sync between a voyage and one Jira epic. `link` makes the epic's child \
        issues the voyage's items (rank order, \"blocks\" links, statuses, assignees and story \
        points); an epic syncs with one voyage. Jira owns the summary, description, assignee, rank \
        and estimate; CoderHelm owns run state and its links. When both changed a field, the \
        owner's value stands and `keep` can take the other side's. Every change is in the \
        decisions log, with who and from where. Nothing is ever deleted on either side.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = EpicSync,
    responses((status = 200, description = "The voyage.", body = Voyage),
        (status = 400, description = "Not an epic, Jira refused, or the conflict was settled already.", body = crate::openapi::ErrorBody),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody),
        (status = 409, description = "Another voyage is synced with the epic.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn epic_sync(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<EpicSync>,
) -> Result<Json<Voyage>, (StatusCode, Json<serde_json::Value>)> {
    if let Err(s) = claims.require_role(1) {
        return Err((
            s,
            Json(serde_json::json!({ "error": "Members and admins can change a voyage's sync." })),
        ));
    }
    crate::voyage_api::epic_sync::act(&state, &claims, &voyage_id, body).await
}

/// GET /api/voyages/:voyage_id/approval
#[utoipa::path(get, path = "/api/voyages/{voyage_id}/approval", tag = "Voyages", operation_id = "getVoyageApproval",
    description = "The plan waiting for a person's yes, its steps and files, and what one yes covers (later items in the milestone whose plans keep the shape).",
    summary = "The plan waiting for a yes", params(("voyage_id" = String, Path, description = "The voyage id.")),
    responses((status = 200, description = "The plan and what one yes covers.", body = PlanToApprove),
        (status = 404, description = "Nothing waits for a yes.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["view"])))]
pub async fn get_approval(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
) -> Res<PlanToApprove> {
    crate::voyage_api::run::get_approval(&state, &claims, &voyage_id).await
}

/// POST /api/voyages/:voyage_id/approve
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/approve", tag = "Voyages", operation_id = "approveVoyagePlan",
    summary = "Approve a plan, or ask for changes",
    description = "No timer ever approves a plan: it waits for a person.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = Approve,
    responses((status = 200, description = "The voyage.", body = Voyage),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn approve(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<Approve>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    crate::voyage_api::run::approve(&state, &claims, &voyage_id, body).await
}

/// POST /api/voyages/:voyage_id/pause
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/pause", tag = "Voyages", operation_id = "pauseVoyage",
    summary = "Pause: running items finish their round, nothing new starts",
    description = "Pauses the voyage: running items finish their round and nothing new starts until it is resumed.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = Note,
    responses((status = 200, description = "The voyage.", body = Voyage),
        (status = 404, description = "No such voyage.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn pause(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    body: Option<Json<Note>>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    let note = body.map(|Json(n)| n).unwrap_or_default();
    crate::voyage_api::run::pause(&state, &claims, &voyage_id, note).await
}

/// POST /api/voyages/:voyage_id/resume
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/resume", tag = "Voyages", operation_id = "resumeVoyage",
    summary = "Resume a paused voyage",
    description = "Resumes a paused voyage: ready items start again within the parallel limit and the budget.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = Note,
    responses((status = 200, description = "The voyage.", body = Voyage),
        (status = 404, description = "No such voyage.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn resume(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    body: Option<Json<Note>>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    let note = body.map(|Json(n)| n).unwrap_or_default();
    crate::voyage_api::run::resume(&state, &claims, &voyage_id, note).await
}

/// POST /api/voyages/:voyage_id/start
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/start", tag = "Voyages", operation_id = "startVoyage",
    summary = "Start a voyage",
    description = "Starts a voyage that hasn't run yet: one whose breakdown is reviewed, or one \
        CoderHelm brought in from a Jira epic (its issues are the items). From now its items run in \
        order; order rules, gates, the parallel limit and the budget apply. Nothing runs before a \
        person starts it. A running voyage is returned as it is.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = Note,
    responses((status = 200, description = "The voyage, running.", body = Voyage),
        (status = 404, description = "No such voyage.", body = crate::openapi::ErrorBody),
        (status = 409, description = "It started already and stopped, or has no open items.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn start(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    body: Option<Json<Note>>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    let note = body.map(|Json(n)| n).unwrap_or_default();
    crate::voyage_api::run::start(&state, &claims, &voyage_id, note).await
}

/// POST /api/voyages/:voyage_id/start-next
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/start-next", tag = "Voyages", operation_id = "startNextVoyageItem",
    summary = "Start the next ready item (auto-run off)",
    description = "Starts the next ready item when auto-run is off. Order rules, gates, the parallel limit and the budget still apply.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = Note,
    responses((status = 200, description = "The voyage.", body = Voyage),
        (status = 404, description = "No such voyage.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn start_next(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    body: Option<Json<Note>>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    let note = body.map(|Json(n)| n).unwrap_or_default();
    crate::voyage_api::run::start_next(&state, &claims, &voyage_id, note).await
}

/// POST /api/voyages/:voyage_id/archive
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/archive", tag = "Voyages", operation_id = "archiveVoyage",
    description = "Hides the voyage from the list. Its history, decisions and ticket links are kept.",
    summary = "Archive: hide it from the list and keep everything",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = Note,
    responses((status = 200, description = "The voyage.", body = Voyage),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn archive(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    body: Option<Json<Note>>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    let note = body.map(|Json(n)| n).unwrap_or_default();
    crate::voyage_api::archive(&state, &claims, &voyage_id, note).await
}

/// POST /api/voyages/:voyage_id/abandon
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/abandon", tag = "Voyages", operation_id = "abandonVoyage",
    summary = "Abandon a voyage",
    description = "Stops running items at their next checkpoint, closes open pull requests with a \
        comment and deletes their branches. Merged code stays. Tickets get a comment, never \
        deleted. The voyage's order rules are removed.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = Note,
    responses((status = 200, description = "What was undone.", body = AbandonResult),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn abandon(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    body: Option<Json<Note>>,
) -> Res<AbandonResult> {
    claims.require_role(1)?;
    let note = body.map(|Json(n)| n).unwrap_or_default();
    crate::voyage_api::abandon(&state, &claims, &voyage_id, note).await
}

/// POST /api/voyages/:voyage_id/health
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/health", tag = "Voyages", operation_id = "setVoyageHealth",
    description = "Overrules the computed health (on track, at risk, off track) with a sentence. The change is logged as a decision.",
    summary = "Overrule the computed health with a sentence",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = SetHealth,
    responses((status = 200, description = "The voyage.", body = Voyage),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn set_health(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<SetHealth>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    crate::voyage_api::set_health(&state, &claims, &voyage_id, body).await
}

/// GET /api/voyages/:voyage_id/decisions
#[utoipa::path(get, path = "/api/voyages/{voyage_id}/decisions", tag = "Voyages", operation_id = "listVoyageDecisions",
    description = "The decisions log, newest first: answers, splits, order rules, scope and tracker changes, approvals, replans and overruled forecasts, with who and when.",
    summary = "The decisions log", params(("voyage_id" = String, Path, description = "The voyage id."), DecisionsQuery),
    responses((status = 200, description = "Newest first.", body = DecisionList),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["view"])))]
pub async fn list_decisions(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Query(q): Query<DecisionsQuery>,
) -> Res<DecisionList> {
    crate::voyage_api::decisions(&state, &claims, &voyage_id, q).await
}

/// GET /api/voyages/people
#[utoipa::path(get, path = "/api/voyages/people", tag = "Voyages", operation_id = "listVoyagePeople",
    summary = "Who items can be given to",
    description = "The team's members as the assign picker shows them: whether GitHub is linked (needed for CoderHelm on their machine), their machine and whether it's online, the open voyage items each answers for, and whether they accept items others give them without being asked.",
    responses((status = 200, description = "The members and the middle of the team's loads.", body = crate::voyage_api::assign::People)),
    security(("api_key" = ["view"])))]
pub async fn list_people(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Res<crate::voyage_api::assign::People> {
    crate::voyage_api::assign::people(&state, &claims).await
}

/// POST /api/voyages/:voyage_id/assignment
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/assignment", tag = "Voyages", operation_id = "answerVoyageAssignment",
    summary = "Accept or decline items given to you",
    description = "The assignee's yes, or no with a reason, on items someone else gave them. Only the assignee answers. A yes is to the item as it stands: an edit after it asks again. Nothing someone else assigned runs on your machine before your yes; your machine settings still decide where and when. With `always`, items others give you are accepted without asking from now on.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = crate::voyage_api::assign::Answers,
    responses((status = 200, description = "The voyage, and answers refused with why.", body = crate::voyage_api::assign::Answered),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn answer_assignment(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<crate::voyage_api::assign::Answers>,
) -> Res<crate::voyage_api::assign::Answered> {
    claims.require_role(1)?;
    crate::voyage_api::assign::answer(&state, &claims, &voyage_id, body).await
}

/// GET /api/voyages/:voyage_id/items/:item_id
#[utoipa::path(get, path = "/api/voyages/{voyage_id}/items/{item_id}", tag = "Voyages", operation_id = "getVoyageItem",
    description = "One item: where it is (plan, code, check, review, merge), its checks, source quotes, the files it touches, its order rules, who works it and its history.",
    summary = "One item",
    params(("voyage_id" = String, Path, description = "The voyage id."), ("item_id" = String, Path, description = "The item id.")),
    responses((status = 200, description = "The item, where it is, its order and history.", body = ItemDetail),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["view"])))]
pub async fn get_item(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((voyage_id, item_id)): Path<(String, String)>,
) -> Res<ItemDetail> {
    crate::voyage_api::item(&state, &claims, &voyage_id, &item_id).await
}

/// GET /api/voyages/:voyage_id/items/:item_id/replan
#[utoipa::path(get, path = "/api/voyages/{voyage_id}/items/{item_id}/replan", tag = "Voyages", operation_id = "getVoyageReplan",
    description = "A stuck item's impact first (what waits on it, the forecast if fixed today, the cost of each day), then the ways on: a fix, a split, a new approach, a person, or dropping it.",
    summary = "A stuck item's impact and the ways on",
    params(("voyage_id" = String, Path, description = "The voyage id."), ("item_id" = String, Path, description = "The item id.")),
    responses((status = 200, description = "Its impact first, then five ways on.", body = ReplanView),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["view"])))]
pub async fn get_replan(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((voyage_id, item_id)): Path<(String, String)>,
) -> Res<ReplanView> {
    crate::voyage_api::run::replan_view(&state, &claims, &voyage_id, &item_id).await
}

/// POST /api/voyages/:voyage_id/items/:item_id/replan
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/items/{item_id}/replan", tag = "Voyages", operation_id = "replanVoyageItem",
    description = "Chooses a way on for a stuck item: `fix`, `split`, `approach` (a new plan, which needs a yes), `person` (with `to`) or `drop`. Logged as a decision.",
    summary = "Choose a way on for a stuck item",
    params(("voyage_id" = String, Path, description = "The voyage id."), ("item_id" = String, Path, description = "The item id.")),
    request_body = Replan,
    responses((status = 200, description = "The voyage.", body = Voyage),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn replan(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((voyage_id, item_id)): Path<(String, String)>,
    Json(body): Json<Replan>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    crate::voyage_api::run::replan(&state, &claims, &voyage_id, &item_id, body).await
}

/// POST /api/voyages/:voyage_id/items/:item_id/act
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/items/{item_id}/act", tag = "Voyages", operation_id = "actOnVoyageItem",
    summary = "Take a one-click action on an item",
    description = "The actions a needs-you card or the item panel offers: `send_to_cloud`, \
        `mark_flaky`, `give`, `start`, `accept_scope`, `reject_scope`, `keep_ours`, `keep_theirs`.",
    params(("voyage_id" = String, Path, description = "The voyage id."), ("item_id" = String, Path, description = "The item id.")),
    request_body = Replan,
    responses((status = 200, description = "The voyage.", body = Voyage),
        (status = 404, description = "No such voyage, or not on your team.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn act(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((voyage_id, item_id)): Path<(String, String)>,
    Json(body): Json<Replan>,
) -> Res<Voyage> {
    claims.require_role(1)?;
    crate::voyage_api::run::act(&state, &claims, &voyage_id, &item_id, body).await
}
