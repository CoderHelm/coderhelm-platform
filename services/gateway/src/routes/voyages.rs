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
    Decision, Event, Health, Item, QuestionOption, RunWhere, Settings, Source, SourceKind,
    Tracker, Voyage, VoyageState,
};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

use crate::models::Claims;
use crate::AppState;

// ── The list ────────────────────────────────────────────────────────────────

/// One voyage in the list.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct VoyageSummary {
    pub id: String,
    pub title: String,
    pub state: VoyageState,
    pub health: Health,
    /// 1 is first: a higher voyage gets free slots first.
    pub priority: u32,
    pub owner: String,
    pub owner_name: String,
    pub repos: Vec<String>,
    /// "Jira ACME-511", "GitHub issues", "Jira and GitHub", "CoderHelm only".
    pub tracker_text: String,
    pub merged: u32,
    pub total: u32,
    /// Counts per state, for the progress bar.
    pub counts: common::voyage::StateCounts,
    /// "Likely Tue 22 Dec" or "Not started".
    pub forecast_text: String,
    /// "8 in 10 by Wed 30 Dec", "Target was Thu 31 Dec".
    pub forecast_sub: String,
    /// What needs the caller or anyone ("ACME-521 needs your answer").
    pub needs: Vec<String>,
    /// Cross-voyage waits ("Waits on Saved addresses: ACME-522").
    pub waits_on: Vec<String>,
    /// Paused: by whom and why.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub paused_note: String,
    /// Done: "6 items, 1 re-split, 0 reverted" and "2 days later than first forecast".
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub done_note: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub done_at: String,
}

/// One runner's room this week, for the capacity strip.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct CapacityTile {
    /// `cloud`, `machine`, `people`, `tokens`.
    pub kind: String,
    pub label: String,
    /// The big number: "2", "3.4M".
    pub value: String,
    /// "of 4", "of 1".
    #[serde(default)]
    pub of: String,
    /// "Team limit 4 at once", "Asleep since 18:40".
    pub text: String,
    /// `good`, `warn`, `muted`.
    #[serde(default)]
    pub tone: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, Default)]
pub struct ListCounts {
    pub active: u32,
    pub planning: u32,
    pub done: u32,
    pub archived: u32,
}

/// The voyages list.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct VoyageList {
    /// In priority order.
    pub voyages: Vec<VoyageSummary>,
    /// Done in the last 30 days.
    pub done_recently: Vec<VoyageSummary>,
    pub capacity: Vec<CapacityTile>,
    pub counts: ListCounts,
    /// Whether the caller may reorder voyages and turn on auto-run.
    pub can_reorder: bool,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
pub struct ListQuery {
    /// `active` (default), `planning`, `done` or `archived`.
    pub tab: Option<String>,
}

/// A voyage template: milestones, item shapes, checks and gates.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct VoyageTemplate {
    pub id: String,
    pub title: String,
    /// "API, client, screen, e2e, docs: 5 to 8 items".
    pub text: String,
    /// Built in, or made from a finished voyage.
    pub builtin: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TemplateList {
    pub templates: Vec<VoyageTemplate>,
}

/// The new priority order.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PriorityOrder {
    /// Every active voyage id, first is highest.
    pub order: Vec<String>,
}

// ── Starting one ────────────────────────────────────────────────────────────

/// Existing tickets to start from. They are linked, not copied.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, Default)]
pub struct FromTickets {
    /// Jira keys (`ACME-12`).
    #[serde(default)]
    pub jira_keys: Vec<String>,
    /// A Jira epic: its children become items.
    #[serde(default)]
    pub jira_epic: Option<String>,
    /// A GitHub repository with an issue list or milestone.
    #[serde(default)]
    pub github_repo: Option<String>,
    #[serde(default)]
    pub github_issues: Vec<u64>,
    #[serde(default)]
    pub github_milestone: Option<String>,
}

/// A new voyage.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, Default)]
pub struct NewVoyage {
    /// Optional; CoderHelm names it from the idea when missing.
    #[serde(default)]
    #[schema(example = "Saved addresses at checkout")]
    pub title: Option<String>,
    /// An idea, a brain dump or pasted text.
    #[serde(default)]
    #[schema(example = "Let people save addresses so checkout is faster.")]
    pub text: Option<String>,
    /// Repositories it may touch, `owner/name`. CoderHelm guesses when empty.
    #[serde(default)]
    pub repos: Vec<String>,
    /// Links: Figma, Google Docs, Confluence. Only fetched through the team's
    /// connected services.
    #[serde(default)]
    pub links: Vec<String>,
    #[serde(default)]
    pub from: Option<FromTickets>,
    /// A template id.
    #[serde(default)]
    pub template: Option<String>,
}

/// A file to upload.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct NewSource {
    pub name: String,
    /// The MIME type.
    pub content_type: String,
    pub bytes: u64,
}

/// Where to put the file: `PUT` its bytes to `upload_url` with the same
/// `Content-Type`, then call `.../sources/{source_id}/uploaded`.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct UploadTicket {
    pub source_id: String,
    pub kind: SourceKind,
    pub upload_url: String,
    /// Seconds the address works.
    pub expires_in: u32,
}

/// Pasted text, or a link, as a source.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct AddSource {
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
}

/// A person's turn in the idea conversation.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Say {
    pub text: String,
}

/// An answer to a question.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Answer {
    pub question_id: String,
    /// An option id.
    #[serde(default)]
    pub option: Option<String>,
    /// Words instead of an option.
    #[serde(default)]
    pub text: Option<String>,
    /// Leave it open: it becomes an open question on the items it affects.
    #[serde(default)]
    pub leave_open: bool,
}

/// What to do about a problem the reader stopped on.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ResolveProblem {
    pub source_id: String,
    /// `injection`: `remove_file` or `keep_as_information`. `huge`:
    /// `split` or `keep_as_one`. `repo_missing`: `connected` or
    /// `for_a_person`. `contradiction`: answer the question instead.
    pub choice: String,
}

// ── The breakdown ───────────────────────────────────────────────────────────

/// Changes to an item.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, Default)]
pub struct ItemPatch {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub brief: Option<String>,
    #[serde(default)]
    pub repo: Option<String>,
    #[serde(default)]
    pub done_when: Option<Vec<String>>,
    #[serde(default)]
    pub not_in_item: Option<String>,
    #[serde(default)]
    pub size: Option<common::voyage::Size>,
    #[serde(default)]
    pub assignee: Option<String>,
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
    Merge { items: Vec<String> },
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
    Update { item: String, patch: ItemPatch },
    AddItem {
        milestone: String,
        title: String,
        #[serde(default)]
        repo: Option<String>,
    },
    Remove { item: String },
    AddMilestone { title: String },
    RenameMilestone { milestone: String, title: String },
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
    RemoveRule { item: String, after: String },
    /// "Ask CoderHelm to change it": a sentence, applied as a proposal.
    Ask {
        text: String,
        #[serde(default)]
        items: Vec<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Edits {
    pub ops: Vec<EditOp>,
}

/// The breakdown after the edits.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct EditResult {
    pub voyage: Voyage,
    /// Edits refused, with why ("That closes a loop: 2.1, 2.3, 2.1").
    pub refused: Vec<String>,
    /// What CoderHelm changed by itself ("merged 2 small items").
    pub notes: Vec<String>,
}

// ── Create ──────────────────────────────────────────────────────────────────

/// Link an item to a ticket that already exists.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct LinkTicket {
    pub item: String,
    /// `ACME-12` or `acme/web#12`.
    pub key: String,
}

/// Create the voyage's tickets and start it.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, Default)]
pub struct CreateRequest {
    /// Check everything as the caller and as the app; make nothing.
    #[serde(default)]
    pub dry_run: bool,
    /// Start it when made.
    #[serde(default)]
    pub start: bool,
    /// Only these items (retrying the ones that failed). All when empty.
    #[serde(default)]
    pub items: Vec<String>,
    #[serde(default)]
    pub link: Vec<LinkTicket>,
    /// Values for Jira's required fields, by field id.
    #[serde(default)]
    pub fields: std::collections::BTreeMap<String, String>,
    /// Jira issue type for items (`Story` by default).
    #[serde(default)]
    pub issue_type: Option<String>,
    /// Keep the failed items in CoderHelm only.
    #[serde(default)]
    pub keep_failed_in_coderhelm: bool,
}

/// A field Jira asks for on create.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TrackerField {
    pub id: String,
    pub name: String,
    pub required: bool,
    /// The allowed values, when Jira lists them.
    #[serde(default)]
    pub options: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
}

/// One check before anything is made.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PreCheck {
    pub text: String,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub why: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Made {
    pub item_id: String,
    pub key: String,
    pub url: String,
    /// `jira` or `github`.
    pub tracker: String,
    pub linked: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct NotMade {
    pub item_id: String,
    pub title: String,
    pub tracker: String,
    /// The tracker's own reason, in its words.
    pub reason: String,
}

/// What Create did, or would do.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct CreateResult {
    pub dry_run: bool,
    /// "12 items become an epic and 12 stories in ACME, with 14 blocks links."
    pub summary: String,
    pub checks: Vec<PreCheck>,
    pub fields: Vec<TrackerField>,
    /// Fields that can't be set ("Story points can't be set: ...").
    pub warnings: Vec<String>,
    pub made: Vec<Made>,
    pub not_made: Vec<NotMade>,
    /// Order links made in the tracker.
    pub links_made: u32,
    pub voyage: Voyage,
}

// ── Running ─────────────────────────────────────────────────────────────────

/// Approve or ask for changes on a plan: one item's, or a milestone's.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Approve {
    #[serde(default)]
    pub item: Option<String>,
    #[serde(default)]
    pub milestone: Option<String>,
    /// `approve` (default) or `changes`.
    #[serde(default)]
    pub decision: Option<String>,
    /// With `changes`: what to change.
    #[serde(default)]
    pub note: Option<String>,
}

/// A plan waiting for a yes, as the phone page shows it.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PlanToApprove {
    pub item_id: String,
    pub item_key: String,
    pub title: String,
    /// "first item of milestone 3".
    pub position: String,
    /// "Your yes covers the 4 later items in milestone 3 too, ..."
    pub covers_text: String,
    pub steps: Vec<PlanStep>,
    pub files: u32,
    pub tokens: u64,
    pub runs_on: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PlanStep {
    pub title: String,
    pub files: Vec<String>,
}

/// A note with a pause, resume, archive, abandon or health change.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, Default)]
pub struct Note {
    #[serde(default)]
    pub note: Option<String>,
}

/// Overrule the computed health with a sentence (logged).
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SetHealth {
    pub health: Health,
    pub note: String,
}

/// What abandoning undid.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct AbandonResult {
    pub summary: Vec<String>,
    pub voyage: Voyage,
}

/// Switch the tracker. Nothing is deleted.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SwitchTracker {
    pub tracker: Tracker,
    /// Make closed tickets for merged items, for the record.
    #[serde(default)]
    pub include_merged: bool,
}

// ── One item ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Stage {
    /// `plan`, `code`, `check`, `review`, `merge`.
    pub id: String,
    pub label: String,
    /// `done`, `now`, `todo`, `failed`.
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct OrderLine {
    pub text: String,
    /// "Met Thu 10 Dec", "From the breakdown".
    pub note: String,
    pub met: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Touch {
    pub path: String,
    /// "new", "also ACME-518, after this".
    #[serde(default)]
    pub note: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SourceQuote {
    pub text: String,
    /// "saved-addresses-spec.md §3.2 · quoted as written".
    pub anchor: String,
}

/// One item, for its side panel.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ItemDetail {
    pub item: Item,
    pub milestone_title: String,
    pub stages: Vec<Stage>,
    /// "Coding on Dana's MacBook: task 2 of 4, ..."
    pub now_text: String,
    pub quotes: Vec<SourceQuote>,
    pub touches: Vec<Touch>,
    pub order: Vec<OrderLine>,
    /// "Who": label and why ("because Dana is the assignee").
    pub who: String,
    pub who_why: String,
    /// "Small · forecast 1 day".
    pub size_text: String,
    /// "Approved with milestone 2, by Dana".
    pub plan_text: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub branch: String,
    /// The ticket's status in the tracker ("In progress").
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ticket_status: String,
    pub history: Vec<Event>,
    /// Actions: `open_run`, `send_to_cloud`, `start`, `replan`, `give`.
    pub actions: Vec<QuestionOption>,
}

/// A stuck or failed item's replan page: its impact first, then the ways on.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ReplanView {
    pub item: Item,
    /// "CoderHelm stopped trying after the third failed check, ..."
    pub why_stopped: String,
    pub waiting: Vec<String>,
    pub forecast_if_fixed_today: String,
    pub forecast_change: String,
    pub cost_per_day: String,
    pub on_longest_chain: bool,
    /// What failed, in plain words, with the check and line.
    pub failure: String,
    pub run_id: String,
    pub choices: Vec<ReplanChoice>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ReplanChoice {
    /// `fix`, `split`, `approach`, `person`, `drop`.
    pub id: String,
    pub label: String,
    pub text: String,
    pub suggested: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Replan {
    pub choice: String,
    /// With `person`: who.
    #[serde(default)]
    pub to: Option<String>,
    #[serde(default)]
    pub note: Option<String>,
}

/// The decisions log.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct DecisionList {
    pub decisions: Vec<Decision>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
pub struct DecisionsQuery {
    /// Words to search for.
    pub q: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SourceList {
    pub sources: Vec<Source>,
}

// ── Handlers ────────────────────────────────────────────────────────────────

type Res<T> = Result<Json<T>, StatusCode>;

/// GET /api/voyages
#[utoipa::path(get, path = "/api/voyages", tag = "Voyages", operation_id = "listVoyages",
    summary = "List voyages", params(ListQuery),
    responses((status = 200, description = "The team's voyages in priority order, with capacity.", body = VoyageList)),
    security(("api_key" = ["plans"])))]
pub async fn list_voyages(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<ListQuery>,
) -> Res<VoyageList> {
    crate::voyage_api::list(&state, &claims, q).await
}

/// GET /api/voyages/templates
#[utoipa::path(get, path = "/api/voyages/templates", tag = "Voyages", operation_id = "listVoyageTemplates",
    summary = "List voyage templates",
    responses((status = 200, description = "Built-in templates and the team's own.", body = TemplateList)),
    security(("api_key" = ["plans"])))]
pub async fn list_templates(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Res<TemplateList> {
    crate::voyage_api::templates(&state, &claims).await
}

/// PUT /api/voyages/priority
#[utoipa::path(put, path = "/api/voyages/priority", tag = "Voyages", operation_id = "setVoyagePriority",
    summary = "Reorder voyages", request_body = PriorityOrder,
    responses((status = 200, description = "The list in its new order.", body = VoyageList),
        (status = 403, description = "Only maintainers and admins reorder voyages.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn set_priority(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<PriorityOrder>,
) -> Res<VoyageList> {
    crate::voyage_api::set_priority(&state, &claims, body).await
}

/// POST /api/voyages
#[utoipa::path(post, path = "/api/voyages", tag = "Voyages", operation_id = "createVoyage",
    summary = "Start a voyage",
    description = "Starts a voyage from an idea, pasted text, links or existing tickets. With an \
        idea, CoderHelm reads the code first and answers with questions (`turns`, `questions`, \
        `so_far`). Nothing is made in Jira or GitHub until `create` is called.",
    request_body = NewVoyage,
    responses((status = 200, description = "The new voyage.", body = Voyage),
        (status = 400, description = "Nothing to start from.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn create_voyage(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<NewVoyage>,
) -> Res<Voyage> {
    crate::voyage_api::create(&state, &claims, body).await
}

/// GET /api/voyages/:voyage_id
#[utoipa::path(get, path = "/api/voyages/{voyage_id}", tag = "Voyages", operation_id = "getVoyage",
    summary = "Get a voyage", params(("voyage_id" = String, Path, description = "The voyage id.")),
    responses((status = 200, description = "The voyage: where it stands, needs you, lanes, milestones and items.", body = Voyage),
        (status = 404, description = "No such voyage.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn get_voyage(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
) -> Res<Voyage> {
    crate::voyage_api::get(&state, &claims, &voyage_id).await
}

/// POST /api/voyages/:voyage_id/say
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/say", tag = "Voyages", operation_id = "sayToVoyage",
    summary = "Add to the idea conversation", params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = Say,
    responses((status = 200, description = "The voyage with CoderHelm's next turn.", body = Voyage)),
    security(("api_key" = ["plans"])))]
pub async fn say(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<Say>,
) -> Res<Voyage> {
    crate::voyage_api::say(&state, &claims, &voyage_id, body).await
}

/// POST /api/voyages/:voyage_id/answer
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/answer", tag = "Voyages", operation_id = "answerVoyageQuestion",
    summary = "Answer a question", params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = Answer,
    responses((status = 200, description = "The voyage with the answer logged as a decision.", body = Voyage)),
    security(("api_key" = ["plans"])))]
pub async fn answer(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<Answer>,
) -> Res<Voyage> {
    crate::voyage_api::answer(&state, &claims, &voyage_id, body).await
}

/// GET /api/voyages/:voyage_id/sources
#[utoipa::path(get, path = "/api/voyages/{voyage_id}/sources", tag = "Voyages", operation_id = "listVoyageSources",
    summary = "List a voyage's sources", params(("voyage_id" = String, Path, description = "The voyage id.")),
    responses((status = 200, description = "Its files, links and text.", body = SourceList)),
    security(("api_key" = ["plans"])))]
pub async fn list_sources(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
) -> Res<SourceList> {
    crate::voyage_api::list_sources(&state, &claims, &voyage_id).await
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
    crate::voyage_api::upload_source(&state, &claims, &voyage_id, body).await
}

/// POST /api/voyages/:voyage_id/sources/:source_id/uploaded
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/sources/{source_id}/uploaded", tag = "Voyages", operation_id = "voyageSourceUploaded",
    summary = "Say a file finished uploading",
    params(("voyage_id" = String, Path, description = "The voyage id."), ("source_id" = String, Path, description = "The source id.")),
    responses((status = 200, description = "The source.", body = Source)),
    security(("api_key" = ["plans"])))]
pub async fn source_uploaded(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((voyage_id, source_id)): Path<(String, String)>,
) -> Res<Source> {
    crate::voyage_api::source_uploaded(&state, &claims, &voyage_id, &source_id).await
}

/// POST /api/voyages/:voyage_id/sources
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/sources", tag = "Voyages", operation_id = "addVoyageSource",
    summary = "Add pasted text or a link", params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = AddSource,
    responses((status = 200, description = "The source.", body = Source)),
    security(("api_key" = ["plans"])))]
pub async fn add_source(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<AddSource>,
) -> Res<Source> {
    crate::voyage_api::add_source(&state, &claims, &voyage_id, body).await
}

/// DELETE /api/voyages/:voyage_id/sources/:source_id
#[utoipa::path(delete, path = "/api/voyages/{voyage_id}/sources/{source_id}", tag = "Voyages", operation_id = "removeVoyageSource",
    summary = "Remove a source and its extracted text now",
    params(("voyage_id" = String, Path, description = "The voyage id."), ("source_id" = String, Path, description = "The source id.")),
    responses((status = 200, description = "The voyage.", body = Voyage)),
    security(("api_key" = ["plans"])))]
pub async fn remove_source(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((voyage_id, source_id)): Path<(String, String)>,
) -> Res<Voyage> {
    crate::voyage_api::remove_source(&state, &claims, &voyage_id, &source_id).await
}

/// POST /api/voyages/:voyage_id/read
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/read", tag = "Voyages", operation_id = "readVoyage",
    summary = "Read the sources and draft the breakdown",
    description = "Reads every source with the code and App map, then drafts milestones and items. \
        Poll the voyage: `reading.passes` shows each pass; `state` becomes `breakdown`.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    responses((status = 202, description = "Reading started.", body = Voyage)),
    security(("api_key" = ["plans"])))]
pub async fn read(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
) -> Result<(StatusCode, Json<Voyage>), StatusCode> {
    crate::voyage_api::read(&state, &claims, &voyage_id).await
}

/// POST /api/voyages/:voyage_id/problems
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/problems", tag = "Voyages", operation_id = "resolveVoyageProblem",
    summary = "Resolve a problem the reader stopped on", params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = ResolveProblem,
    responses((status = 200, description = "The voyage.", body = Voyage)),
    security(("api_key" = ["plans"])))]
pub async fn resolve_problem(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<ResolveProblem>,
) -> Res<Voyage> {
    crate::voyage_api::resolve_problem(&state, &claims, &voyage_id, body).await
}

/// POST /api/voyages/:voyage_id/breakdown
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/breakdown", tag = "Voyages", operation_id = "editVoyageBreakdown",
    summary = "Edit the breakdown",
    description = "Split, merge, move, reorder, add, remove, where items run, and order rules. Each \
        edit is checked for loops and overlaps; refused edits say why.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = Edits,
    responses((status = 200, description = "The breakdown after the edits.", body = EditResult)),
    security(("api_key" = ["plans"])))]
pub async fn edit_breakdown(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<Edits>,
) -> Res<EditResult> {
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
    responses((status = 200, description = "What was made, or would be.", body = CreateResult)),
    security(("api_key" = ["plans"])))]
pub async fn create_tickets(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<CreateRequest>,
) -> Res<CreateResult> {
    crate::voyage_api::create_tickets(&state, &claims, &voyage_id, body).await
}

/// PUT /api/voyages/:voyage_id/settings
#[utoipa::path(put, path = "/api/voyages/{voyage_id}/settings", tag = "Voyages", operation_id = "updateVoyageSettings",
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
    crate::voyage_api::update_settings(&state, &claims, &voyage_id, body).await
}

/// POST /api/voyages/:voyage_id/tracker
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/tracker", tag = "Voyages", operation_id = "switchVoyageTracker",
    summary = "Switch where tickets live", description = "Nothing is deleted. Every switch is a logged decision.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = SwitchTracker,
    responses((status = 200, description = "The voyage.", body = Voyage)),
    security(("api_key" = ["plans"])))]
pub async fn switch_tracker(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<SwitchTracker>,
) -> Res<Voyage> {
    crate::voyage_api::switch_tracker(&state, &claims, &voyage_id, body).await
}

/// GET /api/voyages/:voyage_id/approval
#[utoipa::path(get, path = "/api/voyages/{voyage_id}/approval", tag = "Voyages", operation_id = "getVoyageApproval",
    summary = "The plan waiting for a yes", params(("voyage_id" = String, Path, description = "The voyage id.")),
    responses((status = 200, description = "The plan and what one yes covers.", body = PlanToApprove),
        (status = 404, description = "Nothing waits for a yes.", body = crate::openapi::ErrorBody)),
    security(("api_key" = ["plans"])))]
pub async fn get_approval(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
) -> Res<PlanToApprove> {
    crate::voyage_api::get_approval(&state, &claims, &voyage_id).await
}

/// POST /api/voyages/:voyage_id/approve
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/approve", tag = "Voyages", operation_id = "approveVoyagePlan",
    summary = "Approve a plan, or ask for changes",
    description = "No timer ever approves a plan: it waits for a person.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = Approve,
    responses((status = 200, description = "The voyage.", body = Voyage)),
    security(("api_key" = ["plans"])))]
pub async fn approve(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<Approve>,
) -> Res<Voyage> {
    crate::voyage_api::approve(&state, &claims, &voyage_id, body).await
}

macro_rules! note_route {
    ($fn:ident, $path:literal, $op:literal, $summary:literal, $api:ident) => {
        #[utoipa::path(post, path = $path, tag = "Voyages", operation_id = $op, summary = $summary,
            params(("voyage_id" = String, Path, description = "The voyage id.")),
            request_body = Note,
            responses((status = 200, description = "The voyage.", body = Voyage)),
            security(("api_key" = ["plans"])))]
        pub async fn $fn(
            State(state): State<Arc<AppState>>,
            Extension(claims): Extension<Claims>,
            Path(voyage_id): Path<String>,
            body: Option<Json<Note>>,
        ) -> Res<Voyage> {
            let note = body.map(|Json(n)| n).unwrap_or_default();
            crate::voyage_api::$api(&state, &claims, &voyage_id, note).await
        }
    };
}

note_route!(
    pause,
    "/api/voyages/{voyage_id}/pause",
    "pauseVoyage",
    "Pause: running items finish their round, nothing new starts",
    pause
);
note_route!(
    resume,
    "/api/voyages/{voyage_id}/resume",
    "resumeVoyage",
    "Resume a paused voyage",
    resume
);
note_route!(
    start_next,
    "/api/voyages/{voyage_id}/start-next",
    "startNextVoyageItem",
    "Start the next ready item (auto-run off)",
    start_next
);
note_route!(
    archive,
    "/api/voyages/{voyage_id}/archive",
    "archiveVoyage",
    "Archive: hide it from the list and keep everything",
    archive
);

/// POST /api/voyages/:voyage_id/abandon
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/abandon", tag = "Voyages", operation_id = "abandonVoyage",
    summary = "Abandon a voyage",
    description = "Stops running items at their next checkpoint, closes open pull requests with a \
        comment and deletes their branches. Merged code stays. Tickets get a comment, never \
        deleted. The voyage's order rules are removed.",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = Note,
    responses((status = 200, description = "What was undone.", body = AbandonResult)),
    security(("api_key" = ["plans"])))]
pub async fn abandon(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    body: Option<Json<Note>>,
) -> Res<AbandonResult> {
    let note = body.map(|Json(n)| n).unwrap_or_default();
    crate::voyage_api::abandon(&state, &claims, &voyage_id, note).await
}

/// POST /api/voyages/:voyage_id/health
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/health", tag = "Voyages", operation_id = "setVoyageHealth",
    summary = "Overrule the computed health with a sentence",
    params(("voyage_id" = String, Path, description = "The voyage id.")),
    request_body = SetHealth,
    responses((status = 200, description = "The voyage.", body = Voyage)),
    security(("api_key" = ["plans"])))]
pub async fn set_health(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Json(body): Json<SetHealth>,
) -> Res<Voyage> {
    crate::voyage_api::set_health(&state, &claims, &voyage_id, body).await
}

/// GET /api/voyages/:voyage_id/decisions
#[utoipa::path(get, path = "/api/voyages/{voyage_id}/decisions", tag = "Voyages", operation_id = "listVoyageDecisions",
    summary = "The decisions log", params(("voyage_id" = String, Path, description = "The voyage id."), DecisionsQuery),
    responses((status = 200, description = "Newest first.", body = DecisionList)),
    security(("api_key" = ["plans"])))]
pub async fn list_decisions(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(voyage_id): Path<String>,
    Query(q): Query<DecisionsQuery>,
) -> Res<DecisionList> {
    crate::voyage_api::decisions(&state, &claims, &voyage_id, q).await
}

/// GET /api/voyages/:voyage_id/items/:item_id
#[utoipa::path(get, path = "/api/voyages/{voyage_id}/items/{item_id}", tag = "Voyages", operation_id = "getVoyageItem",
    summary = "One item",
    params(("voyage_id" = String, Path, description = "The voyage id."), ("item_id" = String, Path, description = "The item id.")),
    responses((status = 200, description = "The item, where it is, its order and history.", body = ItemDetail)),
    security(("api_key" = ["plans"])))]
pub async fn get_item(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((voyage_id, item_id)): Path<(String, String)>,
) -> Res<ItemDetail> {
    crate::voyage_api::item(&state, &claims, &voyage_id, &item_id).await
}

/// GET /api/voyages/:voyage_id/items/:item_id/replan
#[utoipa::path(get, path = "/api/voyages/{voyage_id}/items/{item_id}/replan", tag = "Voyages", operation_id = "getVoyageReplan",
    summary = "A stuck item's impact and the ways on",
    params(("voyage_id" = String, Path, description = "The voyage id."), ("item_id" = String, Path, description = "The item id.")),
    responses((status = 200, description = "Its impact first, then five ways on.", body = ReplanView)),
    security(("api_key" = ["plans"])))]
pub async fn get_replan(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((voyage_id, item_id)): Path<(String, String)>,
) -> Res<ReplanView> {
    crate::voyage_api::replan_view(&state, &claims, &voyage_id, &item_id).await
}

/// POST /api/voyages/:voyage_id/items/:item_id/replan
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/items/{item_id}/replan", tag = "Voyages", operation_id = "replanVoyageItem",
    summary = "Choose a way on for a stuck item",
    params(("voyage_id" = String, Path, description = "The voyage id."), ("item_id" = String, Path, description = "The item id.")),
    request_body = Replan,
    responses((status = 200, description = "The voyage.", body = Voyage)),
    security(("api_key" = ["plans"])))]
pub async fn replan(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((voyage_id, item_id)): Path<(String, String)>,
    Json(body): Json<Replan>,
) -> Res<Voyage> {
    crate::voyage_api::replan(&state, &claims, &voyage_id, &item_id, body).await
}

/// POST /api/voyages/:voyage_id/items/:item_id/needs
#[utoipa::path(post, path = "/api/voyages/{voyage_id}/items/{item_id}/act", tag = "Voyages", operation_id = "actOnVoyageItem",
    summary = "Take a one-click action on an item",
    description = "The actions a needs-you card or the item panel offers: `send_to_cloud`, \
        `mark_flaky`, `give`, `start`, `accept_scope`, `reject_scope`, `keep_ours`, `keep_theirs`.",
    params(("voyage_id" = String, Path, description = "The voyage id."), ("item_id" = String, Path, description = "The item id.")),
    request_body = Replan,
    responses((status = 200, description = "The voyage.", body = Voyage)),
    security(("api_key" = ["plans"])))]
pub async fn act(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((voyage_id, item_id)): Path<(String, String)>,
    Json(body): Json<Replan>,
) -> Res<Voyage> {
    crate::voyage_api::act(&state, &claims, &voyage_id, &item_id, body).await
}
