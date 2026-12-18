//! Where voyages are kept: the plans table, beside the plans they grew from.
//!
//! Rows (pk = team), each with a JSON `doc` and a revision `rev`:
//!
//! - `PLAN#<id>`: the voyage itself ([`Voyage`] without its milestones,
//!   items, sources and questions), `kind = "voyage"`, plus `title`,
//!   `description` (the goal), `repo`, `voyage_state`, `priority`, `owner`,
//!   `created_at` for readers that don't open the doc;
//! - `PLAN#<id>#TASK#<tid>`: one item. It is also a plan task, so the older
//!   plan code keeps working on it: `task_id`, `title`, `description`,
//!   `repo`, `status` (`waiting` while it waits on order), `depends_on` (the
//!   first dependency), `depends_on_all` (every dependency, `<tid>` or
//!   `<tid>@on_staging` / `<tid>@in_production`), `item_key`, and the
//!   ticket's `jira_ticket_key` or `issue_url` once it has one. Rows are
//!   written with an update, never a put, so what other code wrote on a task
//!   row (run ids, derived state, ticket links) stays;
//! - `PLAN#<id>#MS#<mid>`, `PLAN#<id>#SRC#<sid>`, `PLAN#<id>#Q#<qid>`: a
//!   milestone, a source, a question;
//! - `VOYAGE#<id>#DECISION#<at>#<n>` and `VOYAGE#<id>#EVENT#<at>#<n>`: the
//!   decisions log and "since yesterday", in time order;
//! - `VOYAGEKEY`: the team's counter for `HELM-<n>` keys (an atomic add).
//!
//! The team's own voyage settings (the key prefix, the default token budget)
//! are on the settings table, `VOYAGE_SETTINGS`.
//!
//! A write of the voyage row or an item row checks the revision it read
//! ([`patch`], [`patch_item`]): two people changing the same row at once
//! can't lose either change.
//!
//! The order between items lives only in the order store
//! ([`crate::order_rules`]); [`sync_rules`] writes a voyage's dependencies
//! there and [`rekey`] moves them to an item's new key.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use aws_sdk_dynamodb::types::AttributeValue;
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::course_model::Condition;
use crate::order_rules::{self, Rule, RuleError, RuleStore, Source as RuleSource};
use crate::voyage::{
    self, Decision, Event, Item, ItemState, Milestone, Question, Source, Voyage, VoyageState,
};

/// Settings-table sort key of the team's voyage settings.
pub const VOYAGE_SETTINGS_SK: &str = "VOYAGE_SETTINGS";
/// Plans-table sort key of the team's `HELM-<n>` counter.
pub const KEY_COUNTER_SK: &str = "VOYAGEKEY";
/// The token budget of a voyage when the team set none.
pub const DEFAULT_TOKEN_BUDGET: u64 = 5_000_000;
/// The most decisions one read returns.
pub const MAX_DECISIONS: usize = 500;

// ── Keys ────────────────────────────────────────────────────────────────────

pub fn plan_sk(voyage_id: &str) -> String {
    format!("PLAN#{voyage_id}")
}
pub fn item_sk(voyage_id: &str, item_id: &str) -> String {
    format!("PLAN#{voyage_id}#TASK#{item_id}")
}
pub fn milestone_sk(voyage_id: &str, milestone_id: &str) -> String {
    format!("PLAN#{voyage_id}#MS#{milestone_id}")
}
pub fn source_sk(voyage_id: &str, source_id: &str) -> String {
    format!("PLAN#{voyage_id}#SRC#{source_id}")
}
pub fn question_sk(voyage_id: &str, question_id: &str) -> String {
    format!("PLAN#{voyage_id}#Q#{question_id}")
}
/// One requirement's row: kept apart from the voyage row, so a long spec
/// never makes the voyage row too big.
pub fn requirement_sk(voyage_id: &str, requirement_id: &str) -> String {
    format!("PLAN#{voyage_id}#REQ#{requirement_id}")
}
pub fn decision_prefix(voyage_id: &str) -> String {
    format!("VOYAGE#{voyage_id}#DECISION#")
}
pub fn event_prefix(voyage_id: &str) -> String {
    format!("VOYAGE#{voyage_id}#EVENT#")
}

/// A new id for a voyage, an item, a milestone, a decision.
pub fn new_id() -> String {
    ulid::Ulid::new().to_string()
}

fn now_rfc3339() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

// ── Rows ────────────────────────────────────────────────────────────────────

/// A plain attribute written beside a row's doc, for code that reads plan
/// rows without knowing voyages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Attr {
    S(String),
    N(i64),
    L(Vec<String>),
}

/// One stored row: its sort key, its JSON doc, its revision and the plain
/// attributes written beside it (on reads only `sk`, `doc` and `rev` are
/// filled).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Row {
    pub sk: String,
    pub doc: String,
    pub rev: u64,
    pub attrs: Vec<(String, Attr)>,
}

/// The team's voyage settings.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TeamSettings {
    /// The prefix an admin chose for `HELM-<n>` keys.
    pub key_prefix: Option<String>,
    /// The team's Jira project keys (a prefix may not be one of them).
    pub jira_projects: Vec<String>,
    /// The team's default token budget per voyage.
    pub token_budget: Option<u64>,
}

impl TeamSettings {
    /// The default budget: the team's, else [`DEFAULT_TOKEN_BUDGET`].
    pub fn default_budget(&self) -> u64 {
        self.token_budget
            .filter(|b| *b > 0)
            .unwrap_or(DEFAULT_TOKEN_BUDGET)
    }

    /// The prefix for `HELM-<n>` keys: the team's when it is allowed, else
    /// the default, else a fallback that is not one of the team's Jira keys.
    pub fn prefix(&self) -> String {
        let chosen = self
            .key_prefix
            .as_deref()
            .map(|p| p.trim().to_ascii_uppercase());
        chosen
            .into_iter()
            .chain(
                [voyage::DEFAULT_KEY_PREFIX, "CHELM", "VOYAGE"]
                    .iter()
                    .map(|s| s.to_string()),
            )
            .find(|p| voyage::prefix_ok(p, &self.jira_projects))
            .unwrap_or_else(|| "CHELM".to_string())
    }
}

/// Why a store call failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreError {
    /// No such voyage, item or row.
    NotFound,
    /// Someone wrote the row first, more times than a retry covers.
    Conflict,
    /// A refused change, with why in plain words.
    Refused(String),
    /// The database said no.
    Store(String),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::NotFound => write!(f, "not found"),
            StoreError::Conflict => write!(f, "changed by someone else at the same moment"),
            StoreError::Refused(why) => write!(f, "{why}"),
            StoreError::Store(e) => write!(f, "store: {e}"),
        }
    }
}

impl From<String> for StoreError {
    fn from(e: String) -> Self {
        StoreError::Store(e)
    }
}

/// Where voyage rows are read and written. [`DynamoVoyages`] is the plans
/// table; [`MemoryVoyages`] keeps them in memory for tests.
#[async_trait::async_trait]
pub trait VoyageStore: Send + Sync {
    /// One row.
    async fn get(&self, team: &str, sk: &str) -> Result<Option<Row>, String>;
    /// Every row whose sort key starts with `prefix`, in key order (or
    /// reversed).
    async fn query_prefix(
        &self,
        team: &str,
        prefix: &str,
        newest_first: bool,
    ) -> Result<Vec<Row>, String>;
    /// Every row with `from <= sk <= to`, in key order (or reversed).
    async fn query_range(
        &self,
        team: &str,
        from: &str,
        to: &str,
        newest_first: bool,
    ) -> Result<Vec<Row>, String>;
    /// Every voyage row (`PLAN#<id>` with `kind = voyage`) of the team.
    async fn voyage_rows(&self, team: &str) -> Result<Vec<Row>, String>;
    /// Writes a row's doc, rev and attributes, keeping other attributes on
    /// it. `expected`: `None` writes always; `Some(0)` only when the row
    /// doesn't exist; `Some(n)` only when its rev is still `n`. `false`: the
    /// check failed.
    async fn put(&self, team: &str, row: &Row, expected: Option<u64>) -> Result<bool, String>;
    /// Removes a row (nothing when it isn't there).
    async fn delete(&self, team: &str, sk: &str) -> Result<(), String>;
    /// Adds one to the counter at `sk` and returns the new value.
    async fn next_counter(&self, team: &str, sk: &str) -> Result<u64, String>;
    /// The team's voyage settings.
    async fn team_settings(&self, team: &str) -> Result<TeamSettings, String>;
    /// Several writes at once, all or none. `false`: a `Put`'s check failed
    /// (or another write got there first); nothing was written.
    async fn transact(&self, team: &str, ops: &[Op]) -> Result<bool, String>;
    /// One page of the rows whose sort key starts with `prefix`, after the
    /// row `after`: at most `limit` rows are read. `title_has`: of those,
    /// only rows whose `title_lc` contains it come back. `next`: where the
    /// next page starts, `None` at the end.
    async fn page(
        &self,
        team: &str,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
        title_has: Option<&str>,
    ) -> Result<Page, String>;
    /// The rows with these sort keys that exist (any order).
    async fn get_many(&self, team: &str, sks: &[String]) -> Result<Vec<Row>, String>;
}

/// One write of a [`VoyageStore::transact`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    /// As [`VoyageStore::put`].
    Put {
        row: Row,
        expected: Option<u64>,
    },
    Delete {
        sk: String,
    },
    /// Adds to (or takes from) numbers on a row, making it when missing.
    Add {
        sk: String,
        add: Vec<(String, i64)>,
    },
}

/// One page of rows.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Page {
    pub rows: Vec<Row>,
    /// The last row read; the next page starts after it.
    pub next: Option<String>,
}

// ── Docs ────────────────────────────────────────────────────────────────────

fn to_doc<T: Serialize>(v: &T) -> Result<String, StoreError> {
    serde_json::to_string(v).map_err(|e| StoreError::Store(e.to_string()))
}

fn from_doc<T: DeserializeOwned>(row: &Row) -> Option<T> {
    if row.doc.is_empty() {
        return None;
    }
    serde_json::from_str(&row.doc).ok()
}

fn s(v: &str) -> Attr {
    Attr::S(v.to_string())
}

/// The voyage row: the voyage without its child rows and without what is
/// worked out on every read.
pub fn head_row(v: &Voyage, rev: u64) -> Result<Row, StoreError> {
    let mut head = v.clone();
    head.milestones.clear();
    head.items.clear();
    head.sources.clear();
    head.questions.clear();
    head.requirements.clear();
    head.can.clear();
    head.recent_decisions.clear();
    head.decision_count = 0;
    Ok(Row {
        sk: plan_sk(&v.id),
        doc: to_doc(&head)?,
        rev,
        attrs: vec![
            ("plan_id".into(), s(&v.id)),
            ("kind".into(), s(voyage::KIND)),
            ("title".into(), s(&v.title)),
            ("description".into(), s(&v.goal)),
            (
                "repo".into(),
                s(v.repos.first().map(String::as_str).unwrap_or("")),
            ),
            ("voyage_state".into(), s(state_code(v.state))),
            ("priority".into(), Attr::N(v.priority as i64)),
            ("owner".into(), s(&v.owner)),
            ("created_at".into(), s(&v.created_at)),
        ],
    })
}

fn state_code(st: VoyageState) -> &'static str {
    match st {
        VoyageState::Describing => "describing",
        VoyageState::Reading => "reading",
        VoyageState::Breakdown => "breakdown",
        VoyageState::Creating => "creating",
        VoyageState::Running => "running",
        VoyageState::Paused => "paused",
        VoyageState::OverBudget => "over_budget",
        VoyageState::Done => "done",
        VoyageState::Archived => "archived",
        VoyageState::Abandoned => "abandoned",
    }
}

/// The plan task `status` an item's state reads as.
pub fn task_status(st: ItemState) -> &'static str {
    match st {
        ItemState::Draft => "draft",
        ItemState::Waiting => crate::plan_dependents::WAITING,
        ItemState::Ready
        | ItemState::AwaitingApproval
        | ItemState::NeedsAnswer
        | ItemState::NotStarted => "queued",
        ItemState::Running | ItemState::InReview => "running",
        ItemState::Merged | ItemState::Reverted => "done",
        ItemState::Stuck | ItemState::Failed => "failed",
        ItemState::Dropped => "dropped",
    }
}

/// One dependency as the task row lists it: `<tid>`, or `<tid>@on_staging`.
pub fn dep_code(d: &voyage::Dep) -> String {
    match d.condition {
        Condition::Merged => d.item.clone(),
        Condition::OnStaging => format!("{}@on_staging", d.item),
        Condition::InProduction => format!("{}@in_production", d.item),
    }
}

/// An item's row, with the plan task fields older code reads.
pub fn item_row(voyage_id: &str, item: &Item, rev: u64) -> Result<Row, StoreError> {
    let mut attrs = vec![
        ("plan_id".into(), s(voyage_id)),
        ("task_id".into(), s(&item.id)),
        ("title".into(), s(&item.title)),
        ("description".into(), s(&item.brief)),
        ("repo".into(), s(&item.repo)),
        ("status".into(), s(task_status(item.state))),
        (
            "depends_on".into(),
            s(item
                .depends_on
                .first()
                .map(|d| d.item.as_str())
                .unwrap_or("")),
        ),
        (
            "depends_on_all".into(),
            Attr::L(item.depends_on.iter().map(dep_code).collect()),
        ),
        ("item_key".into(), s(&item.key)),
        (
            "acceptance_criteria".into(),
            s(&item
                .done_when
                .iter()
                .map(|c| format!("- {}", c.text))
                .collect::<Vec<_>>()
                .join("\n")),
        ),
        ("covers".into(), Attr::L(item.covers.clone())),
    ];
    // Always written, so an item reopened after merging (in Jira, or a
    // revert) stops reading as merged: the store only sets attributes.
    attrs.push((
        "state".into(),
        s(if item.state == ItemState::Merged {
            "merged"
        } else {
            ""
        }),
    ));
    if let Some(t) = &item.ticket {
        if t.tracker == "jira" {
            attrs.push(("jira_ticket_key".into(), s(&t.key)));
        } else if t.tracker == "github" && !t.url.is_empty() {
            attrs.push(("issue_url".into(), s(&t.url)));
        }
    }
    Ok(Row {
        sk: item_sk(voyage_id, &item.id),
        doc: to_doc(item)?,
        rev,
        attrs,
    })
}

fn child_row<T: Serialize>(sk: String, voyage_id: &str, v: &T) -> Result<Row, StoreError> {
    Ok(Row {
        sk,
        doc: to_doc(v)?,
        rev: 0,
        attrs: vec![("plan_id".into(), s(voyage_id))],
    })
}

// ── Reading ─────────────────────────────────────────────────────────────────

/// The voyage row alone (no milestones, items, sources or questions) and its
/// revision. `None`: no such voyage (a plain plan is not one).
pub async fn load_head(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
) -> Result<Option<(Voyage, u64)>, String> {
    let Some(row) = store.get(team, &plan_sk(voyage_id)).await? else {
        return Ok(None);
    };
    Ok(from_doc::<Voyage>(&row).map(|v| (v, row.rev)))
}

/// A whole voyage: its row with its milestones, items, sources and questions,
/// in their order. `None`: no such voyage.
pub async fn load(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
) -> Result<Option<Voyage>, String> {
    let Some((mut v, _)) = load_head(store, team, voyage_id).await? else {
        return Ok(None);
    };
    let prefix = format!("{}#", plan_sk(voyage_id));
    let mut reqs: Vec<voyage::Requirement> = Vec::new();
    for row in store.query_prefix(team, &prefix, false).await? {
        let rest = &row.sk[prefix.len()..];
        if rest.starts_with("TASK#") {
            if let Some(i) = from_doc::<Item>(&row) {
                v.items.push(i);
            }
        } else if rest.starts_with("MS#") {
            if let Some(m) = from_doc::<Milestone>(&row) {
                v.milestones.push(m);
            }
        } else if rest.starts_with("SRC#") {
            if let Some(src) = from_doc::<Source>(&row) {
                v.sources.push(src);
            }
        } else if rest.starts_with("Q#") {
            if let Some(q) = from_doc::<Question>(&row) {
                v.questions.push(q);
            }
        } else if rest.starts_with("REQ#") {
            if let Some(r) = from_doc::<voyage::Requirement>(&row) {
                reqs.push(r);
            }
        }
    }
    // Rows win; a voyage written before they existed keeps its own list.
    if !reqs.is_empty() {
        reqs.sort_by_key(|r| req_order(&r.id));
        v.requirements = reqs;
    }
    sort(&mut v);
    Ok(Some(v))
}

/// Milestones by position, items by milestone then position, sources and
/// questions oldest first.
pub fn sort(v: &mut Voyage) {
    v.milestones.sort_by_key(|m| m.n);
    let pos: HashMap<String, u32> = v.milestones.iter().map(|m| (m.id.clone(), m.n)).collect();
    v.items.sort_by(|a, b| {
        let ka = (
            pos.get(&a.milestone_id).copied().unwrap_or(u32::MAX),
            a.order,
        );
        let kb = (
            pos.get(&b.milestone_id).copied().unwrap_or(u32::MAX),
            b.order,
        );
        ka.cmp(&kb).then_with(|| a.id.cmp(&b.id))
    });
    v.sources
        .sort_by(|a, b| a.added_at.cmp(&b.added_at).then(a.id.cmp(&b.id)));
    v.questions
        .sort_by(|a, b| a.asked_at.cmp(&b.asked_at).then(a.id.cmp(&b.id)));
}

/// Every voyage of the team, rows only (no child rows).
pub async fn list(store: &dyn VoyageStore, team: &str) -> Result<Vec<Voyage>, String> {
    Ok(store
        .voyage_rows(team)
        .await?
        .iter()
        .filter_map(from_doc::<Voyage>)
        .collect())
}

/// One item and its revision.
pub async fn load_item(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    item_id: &str,
) -> Result<Option<(Item, u64)>, String> {
    Ok(store
        .get(team, &item_sk(voyage_id, item_id))
        .await?
        .and_then(|r| from_doc::<Item>(&r).map(|i| (i, r.rev))))
}

// ── Writing ─────────────────────────────────────────────────────────────────

/// Writes a new voyage with every child row. Refused when the id is taken.
pub async fn save_new(store: &dyn VoyageStore, team: &str, v: &Voyage) -> Result<(), StoreError> {
    let mut ops = vec![Op::Put {
        row: head_row(v, 1)?,
        expected: Some(0),
    }];
    ops.extend(index::head_ops(None, v)?);
    if !store.transact(team, &ops).await? {
        return Err(StoreError::Refused(
            "A voyage with this id already exists.".into(),
        ));
    }
    for m in &v.milestones {
        save_milestone(store, team, &v.id, m).await?;
    }
    for i in &v.items {
        save_item(store, team, &v.id, i).await?;
    }
    for src in &v.sources {
        save_source(store, team, &v.id, src).await?;
    }
    for q in &v.questions {
        save_question(store, team, &v.id, q).await?;
    }
    save_requirements(store, team, &v.id, &v.requirements).await?;
    Ok(())
}

/// The check for writing over what was read: nothing there yet, the same
/// revision, or (a row older code wrote, with no revision) no check.
fn expected_of(was: Option<&Row>) -> Option<u64> {
    match was {
        None => Some(0),
        Some(r) if r.rev == 0 => None,
        Some(r) => Some(r.rev),
    }
}

/// Writes the voyage row as it is (no check of what was read).
pub async fn save_head(store: &dyn VoyageStore, team: &str, v: &Voyage) -> Result<(), StoreError> {
    for _ in 0..5 {
        let was = store.get(team, &plan_sk(&v.id)).await?;
        let rev = was.as_ref().map(|r| r.rev).unwrap_or(0);
        let old = was.as_ref().and_then(from_doc::<Voyage>);
        let mut ops = vec![Op::Put {
            row: head_row(v, rev + 1)?,
            expected: expected_of(was.as_ref()),
        }];
        ops.extend(index::head_ops(old.as_ref(), v)?);
        if store.transact(team, &ops).await? {
            return Ok(());
        }
    }
    Err(StoreError::Conflict)
}

/// Reads the voyage row, changes it with `f` and writes it back only if
/// nobody wrote it in between (read again and retried otherwise). Child
/// rows are neither read nor written: `f` sees no milestones or items.
pub async fn patch<F, R>(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    mut f: F,
) -> Result<(Voyage, R), StoreError>
where
    F: FnMut(&mut Voyage) -> R + Send,
    R: Send,
{
    for _ in 0..5 {
        let Some((mut v, rev)) = load_head(store, team, voyage_id).await? else {
            return Err(StoreError::NotFound);
        };
        let old = v.clone();
        let out = f(&mut v);
        let mut ops = vec![Op::Put {
            row: head_row(&v, rev + 1)?,
            expected: Some(rev),
        }];
        ops.extend(index::head_ops(Some(&old), &v)?);
        if store.transact(team, &ops).await? {
            return Ok((v, out));
        }
    }
    Err(StoreError::Conflict)
}

/// Writes an item as it is (no check of what was read).
pub async fn save_item(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    item: &Item,
) -> Result<(), StoreError> {
    for _ in 0..5 {
        let was = store.get(team, &item_sk(voyage_id, &item.id)).await?;
        let rev = was.as_ref().map(|r| r.rev).unwrap_or(0);
        let old = was.as_ref().and_then(from_doc::<Item>);
        let mut ops = vec![Op::Put {
            row: item_row(voyage_id, item, rev + 1)?,
            expected: expected_of(was.as_ref()),
        }];
        ops.extend(index::item_ops(voyage_id, old.as_ref(), Some(item)));
        if store.transact(team, &ops).await? {
            return Ok(());
        }
    }
    Err(StoreError::Conflict)
}

/// Reads an item, changes it with `f` and writes it back only if nobody
/// wrote it in between (retried otherwise).
pub async fn patch_item<F, R>(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    item_id: &str,
    mut f: F,
) -> Result<(Item, R), StoreError>
where
    F: FnMut(&mut Item) -> R + Send,
    R: Send,
{
    for _ in 0..5 {
        let Some((mut item, rev)) = load_item(store, team, voyage_id, item_id).await? else {
            return Err(StoreError::NotFound);
        };
        let old = item.clone();
        let out = f(&mut item);
        let mut ops = vec![Op::Put {
            row: item_row(voyage_id, &item, rev + 1)?,
            expected: Some(rev),
        }];
        ops.extend(index::item_ops(voyage_id, Some(&old), Some(&item)));
        if store.transact(team, &ops).await? {
            return Ok((item, out));
        }
    }
    Err(StoreError::Conflict)
}

pub async fn remove_item(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    item_id: &str,
) -> Result<(), StoreError> {
    let sk = item_sk(voyage_id, item_id);
    let Some(was) = store.get(team, &sk).await? else {
        return Ok(());
    };
    let old = from_doc::<Item>(&was);
    let mut ops = vec![Op::Delete { sk }];
    ops.extend(index::item_ops(voyage_id, old.as_ref(), None));
    store.transact(team, &ops).await?;
    Ok(())
}

async fn put_child<T: Serialize>(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    sk: String,
    v: &T,
) -> Result<(), StoreError> {
    let mut row = child_row(sk, voyage_id, v)?;
    row.rev = store.get(team, &row.sk).await?.map(|r| r.rev).unwrap_or(0) + 1;
    store.put(team, &row, None).await?;
    Ok(())
}

async fn patch_child<T, F, R>(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    sk: String,
    mut f: F,
) -> Result<(T, R), StoreError>
where
    T: Serialize + DeserializeOwned + Send,
    F: FnMut(&mut T) -> R + Send,
    R: Send,
{
    for _ in 0..5 {
        let Some(row) = store.get(team, &sk).await? else {
            return Err(StoreError::NotFound);
        };
        let Some(mut v) = from_doc::<T>(&row) else {
            return Err(StoreError::NotFound);
        };
        let out = f(&mut v);
        let mut next = child_row(sk.clone(), voyage_id, &v)?;
        next.rev = row.rev + 1;
        if store.put(team, &next, Some(row.rev)).await? {
            return Ok((v, out));
        }
    }
    Err(StoreError::Conflict)
}

pub async fn save_milestone(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    m: &Milestone,
) -> Result<(), StoreError> {
    put_child(store, team, voyage_id, milestone_sk(voyage_id, &m.id), m).await
}

pub async fn patch_milestone<F, R>(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    milestone_id: &str,
    f: F,
) -> Result<(Milestone, R), StoreError>
where
    F: FnMut(&mut Milestone) -> R + Send,
    R: Send,
{
    patch_child(
        store,
        team,
        voyage_id,
        milestone_sk(voyage_id, milestone_id),
        f,
    )
    .await
}

pub async fn remove_milestone(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    milestone_id: &str,
) -> Result<(), StoreError> {
    Ok(store
        .delete(team, &milestone_sk(voyage_id, milestone_id))
        .await?)
}

pub async fn save_source(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    src: &Source,
) -> Result<(), StoreError> {
    put_child(store, team, voyage_id, source_sk(voyage_id, &src.id), src).await
}

pub async fn patch_source<F, R>(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    source_id: &str,
    f: F,
) -> Result<(Source, R), StoreError>
where
    F: FnMut(&mut Source) -> R + Send,
    R: Send,
{
    patch_child(store, team, voyage_id, source_sk(voyage_id, source_id), f).await
}

pub async fn remove_source(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    source_id: &str,
) -> Result<(), StoreError> {
    Ok(store.delete(team, &source_sk(voyage_id, source_id)).await?)
}

pub async fn save_question(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    q: &Question,
) -> Result<(), StoreError> {
    put_child(store, team, voyage_id, question_sk(voyage_id, &q.id), q).await
}

/// `R12` sorts after `R2`.
fn req_order(id: &str) -> (u64, String) {
    let n = id
        .trim_start_matches(|c: char| !c.is_ascii_digit())
        .parse()
        .unwrap_or(u64::MAX);
    (n, id.to_string())
}

/// Writes a voyage's requirements as their own rows, replacing the ones it
/// had: rows no longer in `reqs` are removed.
pub async fn save_requirements(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    reqs: &[voyage::Requirement],
) -> Result<(), StoreError> {
    let prefix = format!("{}#REQ#", plan_sk(voyage_id));
    let keep: std::collections::BTreeSet<String> = reqs
        .iter()
        .map(|r| requirement_sk(voyage_id, &r.id))
        .collect();
    for row in store.query_prefix(team, &prefix, false).await? {
        if !keep.contains(&row.sk) {
            store.delete(team, &row.sk).await?;
        }
    }
    for r in reqs {
        put_child(store, team, voyage_id, requirement_sk(voyage_id, &r.id), r).await?;
    }
    Ok(())
}

pub async fn patch_question<F, R>(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    question_id: &str,
    f: F,
) -> Result<(Question, R), StoreError>
where
    F: FnMut(&mut Question) -> R + Send,
    R: Send,
{
    patch_child(
        store,
        team,
        voyage_id,
        question_sk(voyage_id, question_id),
        f,
    )
    .await
}

pub async fn remove_question(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    question_id: &str,
) -> Result<(), StoreError> {
    Ok(store
        .delete(team, &question_sk(voyage_id, question_id))
        .await?)
}

// ── Decisions and events ────────────────────────────────────────────────────

/// Appends a decision. An empty `id` or `at` is filled in.
pub async fn add_decision(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    mut d: Decision,
) -> Result<Decision, StoreError> {
    if d.id.is_empty() {
        d.id = new_id();
    }
    if d.at.is_empty() {
        d.at = now_rfc3339();
    }
    let sk = format!("{}{}#{}", decision_prefix(voyage_id), d.at, d.id);
    let mut row = child_row(sk, voyage_id, &d)?;
    row.rev = 1;
    row.attrs
        .push(("text_lc".into(), s(&d.text.to_lowercase())));
    store.put(team, &row, None).await?;
    Ok(d)
}

/// Whether a decision has every word of `q` (any case) in its text, who
/// made it or who approved it.
pub fn decision_matches(d: &Decision, q: &str) -> bool {
    let hay = format!("{} {} {}", d.text, d.by_name, d.approved_by).to_lowercase();
    q.split_whitespace()
        .all(|w| hay.contains(&w.to_lowercase()))
}

/// The decisions log, newest first, only those matching `q` when given, at
/// most `limit`.
pub async fn decisions(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    q: Option<&str>,
    limit: usize,
) -> Result<Vec<Decision>, String> {
    let q = q.map(str::trim).filter(|q| !q.is_empty());
    Ok(store
        .query_prefix(team, &decision_prefix(voyage_id), true)
        .await?
        .iter()
        .filter_map(from_doc::<Decision>)
        .filter(|d| q.is_none_or(|q| decision_matches(d, q)))
        .take(limit.min(MAX_DECISIONS))
        .collect())
}

/// How many decisions the log holds.
pub async fn decision_count(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
) -> Result<u32, String> {
    Ok(store
        .query_prefix(team, &decision_prefix(voyage_id), false)
        .await?
        .len() as u32)
}

/// Appends an event. An empty `at` is filled in.
pub async fn add_event(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    mut e: Event,
) -> Result<Event, StoreError> {
    if e.at.is_empty() {
        e.at = now_rfc3339();
    }
    let sk = format!("{}{}#{}", event_prefix(voyage_id), e.at, new_id());
    let mut row = child_row(sk, voyage_id, &e)?;
    row.rev = 1;
    store.put(team, &row, None).await?;
    Ok(e)
}

/// Events at or after `since` (RFC 3339; empty: all), oldest first.
pub async fn events_since(
    store: &dyn VoyageStore,
    team: &str,
    voyage_id: &str,
    since: &str,
) -> Result<Vec<Event>, String> {
    let p = event_prefix(voyage_id);
    Ok(store
        .query_range(team, &format!("{p}{since}"), &format!("{p}\u{7f}"), false)
        .await?
        .iter()
        .filter_map(from_doc::<Event>)
        .collect())
}

// ── Keys ────────────────────────────────────────────────────────────────────

/// The next `HELM-<n>` key of the team (its own prefix when it set one that
/// is allowed). Never the same twice: the counter is one atomic add.
pub async fn next_helm_key(store: &dyn VoyageStore, team: &str) -> Result<String, String> {
    let prefix = store.team_settings(team).await?.prefix();
    let n = store.next_counter(team, KEY_COUNTER_SK).await?;
    Ok(voyage::helm_key(&prefix, n))
}

/// Gives every item with no key a `HELM-<n>` key. Returns the ids changed
/// (the caller writes them).
pub async fn ensure_keys(
    store: &dyn VoyageStore,
    team: &str,
    v: &mut Voyage,
) -> Result<Vec<String>, String> {
    let mut changed = Vec::new();
    for item in v.items.iter_mut().filter(|i| i.key.trim().is_empty()) {
        item.key = next_helm_key(store, team).await?;
        changed.push(item.id.clone());
    }
    Ok(changed)
}

/// Gives an item a new key (a ticket was made for it): the old key is kept
/// as an alias, and every order rule naming the old key is moved to the new
/// one in one write.
pub async fn rekey(
    store: &dyn VoyageStore,
    rules: &dyn RuleStore,
    team: &str,
    voyage_id: &str,
    item_id: &str,
    new_key: &str,
) -> Result<Item, StoreError> {
    let Some(new) = order_rules::valid_key(new_key) else {
        return Err(StoreError::Refused(format!(
            "\"{new_key}\" isn't a ticket key like ACME-12 or acme/web#12."
        )));
    };
    let Some((item, _)) = load_item(store, team, voyage_id, item_id).await? else {
        return Err(StoreError::NotFound);
    };
    let old = item.key.trim().to_string();
    if old == new {
        return Ok(item);
    }
    if let Some(old_key) = order_rules::valid_key(&old) {
        move_rules(rules, team, &old_key, &new).await?;
    }
    let (item, _) = patch_item(store, team, voyage_id, item_id, |i| {
        let old = i.key.trim().to_string();
        if !old.is_empty() && old != new && !i.aliases.contains(&old) {
            i.aliases.push(old);
        }
        i.aliases.retain(|a| *a != new);
        i.key = new.clone();
    })
    .await?;
    Ok(item)
}

/// The rule after its keys moved from `old` to `new`, and whether its id
/// changes (ids made from the keys are made again; named ids stay).
pub fn rekeyed(r: &Rule, old: &str, new: &str) -> Option<Rule> {
    let subj = r.subject_key.eq_ignore_ascii_case(old);
    let obj = r
        .object_key
        .as_deref()
        .is_some_and(|o| o.eq_ignore_ascii_case(old));
    if !subj && !obj {
        return None;
    }
    let cond_s = r.condition.map(|c| format!("{c:?}")).unwrap_or_default();
    let hashed = r.id
        == order_rules::rule_id(
            r.source,
            &r.subject_key,
            r.kind,
            r.object_key.as_deref().unwrap_or(""),
            &cond_s,
        );
    let mut next = r.clone();
    if subj {
        next.subject_key = new.to_string();
    }
    if obj {
        next.object_key = Some(new.to_string());
    }
    if hashed {
        next.id = order_rules::rule_id(
            next.source,
            &next.subject_key,
            next.kind,
            next.object_key.as_deref().unwrap_or(""),
            &cond_s,
        );
    }
    Some(next)
}

async fn move_rules(
    rules: &dyn RuleStore,
    team: &str,
    old: &str,
    new: &str,
) -> Result<(), StoreError> {
    for _ in 0..4 {
        let snap = rules.read(team).await?;
        let mut put = Vec::new();
        let mut remove = Vec::new();
        for r in &snap.rules {
            if let Some(next) = rekeyed(r, old, new) {
                if next.id != r.id {
                    remove.push(r.id.clone());
                }
                put.push(next);
            }
        }
        if put.is_empty() {
            return Ok(());
        }
        if put.len() + remove.len() > order_rules::WRITE_BATCH {
            return Err(StoreError::Refused(format!(
                "{old} is in too many order rules to move at once."
            )));
        }
        if rules.write(team, snap.version, &put, &remove).await? {
            return Ok(());
        }
    }
    Err(StoreError::Conflict)
}

/// Writes the voyage's dependencies to the order store: one `Source::Plan`
/// rule per edge whose two items have keys (`plan-<voyage>-<item>-<dep>`),
/// and removes the voyage's rules that no longer exist. `other_keys` gives
/// the key of an item in another voyage (`<voyage>/<item>`). Rules refused
/// for closing a loop are returned.
pub async fn sync_rules(
    rules: &dyn RuleStore,
    team: &str,
    v: &Voyage,
    other_keys: &(dyn Fn(&str) -> Option<String> + Sync),
) -> Result<Vec<(Rule, RuleError)>, RuleError> {
    let keep = order_rules::voyage_rules(
        &v.id,
        &v.title,
        &v.items,
        other_keys,
        chrono::Utc::now().timestamp(),
    );
    let prefix = format!("plan-{}-", v.id);
    let scope = move |r: &Rule| r.id.starts_with(&prefix);
    order_rules::sync_source(rules, team, RuleSource::Plan, &scope, keep, &[]).await
}

/// Removes every order rule the voyage wrote. Returns how many went.
pub async fn drop_rules(
    rules: &dyn RuleStore,
    team: &str,
    voyage_id: &str,
) -> Result<usize, RuleError> {
    let prefix = format!("plan-{voyage_id}-");
    let before = rules
        .read(team)
        .await
        .map_err(RuleError::Store)?
        .rules
        .iter()
        .filter(|r| r.source == RuleSource::Plan && r.id.starts_with(&prefix))
        .count();
    let scope = move |r: &Rule| r.id.starts_with(&prefix);
    order_rules::sync_source(rules, team, RuleSource::Plan, &scope, Vec::new(), &[]).await?;
    Ok(before)
}

// ── DynamoDB ────────────────────────────────────────────────────────────────

/// The plans table (voyage rows), the settings table (team voyage settings)
/// and the Jira config table (the team's Jira project).
pub struct DynamoVoyages {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub plans_table: String,
    pub settings_table: String,
    pub jira_config_table: String,
}

fn av(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn derr(e: impl std::error::Error + Send + Sync + 'static) -> String {
    aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string()
}

/// The parts of a [`VoyageStore::put`] as an update: the expression, the
/// names and values it uses, and its check.
type Parts = (
    String,
    HashMap<String, String>,
    HashMap<String, AttributeValue>,
    Option<String>,
);

fn put_parts(row: &Row, expected: Option<u64>) -> Parts {
    let mut names: HashMap<String, String> = HashMap::new();
    let mut values: HashMap<String, AttributeValue> = HashMap::new();
    let mut sets = vec!["#doc = :doc".to_string(), "#rev = :rev".to_string()];
    names.insert("#doc".into(), "doc".into());
    names.insert("#rev".into(), "rev".into());
    values.insert(":doc".into(), av(&row.doc));
    values.insert(":rev".into(), AttributeValue::N(row.rev.to_string()));
    for (n, (name, value)) in row.attrs.iter().enumerate() {
        sets.push(format!("#a{n} = :a{n}"));
        let v = match value {
            Attr::S(x) => av(x),
            Attr::N(x) => AttributeValue::N(x.to_string()),
            Attr::L(xs) => AttributeValue::L(xs.iter().map(|x| av(x)).collect()),
        };
        names.insert(format!("#a{n}"), name.clone());
        values.insert(format!(":a{n}"), v);
    }
    let cond = match expected {
        None => None,
        Some(0) => {
            names.insert("#sk".into(), "sk".into());
            Some("attribute_not_exists(#sk)".to_string())
        }
        Some(n) => {
            values.insert(":cur".into(), AttributeValue::N(n.to_string()));
            Some("#rev = :cur".to_string())
        }
    };
    (format!("SET {}", sets.join(", ")), names, values, cond)
}

fn add_parts(add: &[(String, i64)]) -> Parts {
    let mut names: HashMap<String, String> = HashMap::new();
    let mut values: HashMap<String, AttributeValue> = HashMap::new();
    let mut parts = Vec::new();
    for (n, (name, by)) in add.iter().enumerate() {
        parts.push(format!("#n{n} :n{n}"));
        names.insert(format!("#n{n}"), name.clone());
        values.insert(format!(":n{n}"), AttributeValue::N(by.to_string()));
    }
    (format!("ADD {}", parts.join(", ")), names, values, None)
}

fn row_of(item: &HashMap<String, AttributeValue>) -> Row {
    let g = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    Row {
        sk: g("sk"),
        doc: g("doc"),
        rev: item
            .get("rev")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0),
        attrs: numbers_of(item.iter().filter_map(|(k, v)| {
            v.as_n()
                .ok()
                .and_then(|n| n.parse::<i64>().ok())
                .map(|n| (k, n))
        })),
    }
}

/// The list's numbers on a row (`n_*`), for [`index`]; other attributes
/// stay off reads.
fn numbers_of<'a>(it: impl Iterator<Item = (&'a String, i64)>) -> Vec<(String, Attr)> {
    let mut out: Vec<(String, Attr)> = it
        .filter(|(k, _)| k.starts_with("n_"))
        .map(|(k, n)| (k.clone(), Attr::N(n)))
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

impl DynamoVoyages {
    async fn query_with(
        &self,
        team: &str,
        cond: &str,
        values: Vec<(&str, String)>,
        newest_first: bool,
        filter_kind: bool,
    ) -> Result<Vec<Row>, String> {
        let (items, more) = crate::paged::all_pages(
            |start| {
                let mut q = self
                    .dynamo
                    .query()
                    .table_name(&self.plans_table)
                    .key_condition_expression(cond)
                    .expression_attribute_values(":pk", av(team))
                    .scan_index_forward(!newest_first)
                    .set_exclusive_start_key(start);
                for (k, v) in &values {
                    q = q.expression_attribute_values(*k, av(v));
                }
                if filter_kind {
                    q = q
                        .filter_expression("#kind = :kind")
                        .expression_attribute_names("#kind", "kind")
                        .expression_attribute_values(":kind", av(voyage::KIND));
                }
                async move {
                    let out = q.send().await.map_err(derr)?;
                    Ok::<_, String>((out.items.unwrap_or_default(), out.last_evaluated_key))
                }
            },
            200,
        )
        .await?;
        if more {
            return Err(format!("{team}: too many voyage rows to read"));
        }
        let mut rows: Vec<Row> = items.iter().map(row_of).collect();
        // In key order across pages, as the trait promises.
        rows.sort_by(|a, b| a.sk.cmp(&b.sk));
        if newest_first {
            rows.reverse();
        }
        Ok(rows)
    }
}

#[async_trait::async_trait]
impl VoyageStore for DynamoVoyages {
    async fn get(&self, team: &str, sk: &str) -> Result<Option<Row>, String> {
        Ok(self
            .dynamo
            .get_item()
            .table_name(&self.plans_table)
            .key("pk", av(team))
            .key("sk", av(sk))
            .consistent_read(true)
            .send()
            .await
            .map_err(derr)?
            .item
            .map(|i| row_of(&i)))
    }

    async fn query_prefix(
        &self,
        team: &str,
        prefix: &str,
        newest_first: bool,
    ) -> Result<Vec<Row>, String> {
        self.query_with(
            team,
            "pk = :pk AND begins_with(sk, :p)",
            vec![(":p", prefix.to_string())],
            newest_first,
            false,
        )
        .await
    }

    async fn query_range(
        &self,
        team: &str,
        from: &str,
        to: &str,
        newest_first: bool,
    ) -> Result<Vec<Row>, String> {
        self.query_with(
            team,
            "pk = :pk AND sk BETWEEN :a AND :b",
            vec![(":a", from.to_string()), (":b", to.to_string())],
            newest_first,
            false,
        )
        .await
    }

    async fn voyage_rows(&self, team: &str) -> Result<Vec<Row>, String> {
        Ok(self
            .query_with(
                team,
                "pk = :pk AND begins_with(sk, :p)",
                vec![(":p", "PLAN#".to_string())],
                false,
                true,
            )
            .await?
            .into_iter()
            .filter(|r| {
                r.sk.strip_prefix("PLAN#")
                    .is_some_and(|id| !id.is_empty() && !id.contains('#'))
            })
            .collect())
    }

    async fn put(&self, team: &str, row: &Row, expected: Option<u64>) -> Result<bool, String> {
        let (expr, names, values, cond) = put_parts(row, expected);
        let req = self
            .dynamo
            .update_item()
            .table_name(&self.plans_table)
            .key("pk", av(team))
            .key("sk", av(&row.sk))
            .update_expression(expr)
            .set_expression_attribute_names(Some(names))
            .set_expression_attribute_values(Some(values))
            .set_condition_expression(cond);
        match req.send().await {
            Ok(_) => Ok(true),
            Err(e)
                if e.as_service_error()
                    .is_some_and(|x| x.is_conditional_check_failed_exception()) =>
            {
                Ok(false)
            }
            Err(e) => Err(derr(e)),
        }
    }

    async fn delete(&self, team: &str, sk: &str) -> Result<(), String> {
        self.dynamo
            .delete_item()
            .table_name(&self.plans_table)
            .key("pk", av(team))
            .key("sk", av(sk))
            .send()
            .await
            .map_err(derr)?;
        Ok(())
    }

    async fn next_counter(&self, team: &str, sk: &str) -> Result<u64, String> {
        let out = self
            .dynamo
            .update_item()
            .table_name(&self.plans_table)
            .key("pk", av(team))
            .key("sk", av(sk))
            .update_expression("ADD #n :one")
            .expression_attribute_names("#n", "n")
            .expression_attribute_values(":one", AttributeValue::N("1".into()))
            .return_values(aws_sdk_dynamodb::types::ReturnValue::UpdatedNew)
            .send()
            .await
            .map_err(derr)?;
        out.attributes
            .and_then(|a| a.get("n").cloned())
            .and_then(|v| v.as_n().ok().and_then(|n| n.parse().ok()))
            .ok_or_else(|| "the key counter gave no number".to_string())
    }

    async fn transact(&self, team: &str, ops: &[Op]) -> Result<bool, String> {
        self.transact_writes(team, ops).await
    }

    async fn page(
        &self,
        team: &str,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
        title_has: Option<&str>,
    ) -> Result<Page, String> {
        let mut q = self
            .dynamo
            .query()
            .table_name(&self.plans_table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", av(team))
            .expression_attribute_values(":p", av(prefix))
            .limit(limit.clamp(1, 1000) as i32);
        if let Some(a) = after {
            q = q
                .exclusive_start_key("pk", av(team))
                .exclusive_start_key("sk", av(a));
        }
        if let Some(t) = title_has.filter(|t| !t.is_empty()) {
            q = q
                .filter_expression("contains(#t, :t)")
                .expression_attribute_names("#t", "title_lc")
                .expression_attribute_values(":t", av(t));
        }
        let out = q.send().await.map_err(derr)?;
        let next = out
            .last_evaluated_key
            .as_ref()
            .and_then(|k| k.get("sk"))
            .and_then(|v| v.as_s().ok())
            .cloned();
        Ok(Page {
            rows: out.items.unwrap_or_default().iter().map(row_of).collect(),
            next,
        })
    }

    async fn get_many(&self, team: &str, sks: &[String]) -> Result<Vec<Row>, String> {
        use aws_sdk_dynamodb::types::KeysAndAttributes;
        let mut out = Vec::new();
        for chunk in sks.chunks(100) {
            let mut keys: Vec<HashMap<String, AttributeValue>> = chunk
                .iter()
                .map(|sk| HashMap::from([("pk".to_string(), av(team)), ("sk".to_string(), av(sk))]))
                .collect();
            for _ in 0..5 {
                if keys.is_empty() {
                    break;
                }
                let ka = KeysAndAttributes::builder()
                    .set_keys(Some(std::mem::take(&mut keys)))
                    .build()
                    .map_err(derr)?;
                let res = self
                    .dynamo
                    .batch_get_item()
                    .request_items(&self.plans_table, ka)
                    .send()
                    .await
                    .map_err(derr)?;
                if let Some(found) = res
                    .responses
                    .as_ref()
                    .and_then(|r| r.get(&self.plans_table))
                {
                    out.extend(found.iter().map(row_of));
                }
                keys = res
                    .unprocessed_keys
                    .and_then(|mut u| u.remove(&self.plans_table))
                    .map(|k| k.keys)
                    .unwrap_or_default();
            }
        }
        Ok(out)
    }

    async fn team_settings(&self, team: &str) -> Result<TeamSettings, String> {
        let row = self
            .dynamo
            .get_item()
            .table_name(&self.settings_table)
            .key("pk", av(team))
            .key("sk", av(VOYAGE_SETTINGS_SK))
            .send()
            .await
            .map_err(derr)?
            .item
            .unwrap_or_default();
        let jira = self
            .dynamo
            .get_item()
            .table_name(&self.jira_config_table)
            .key("pk", av(team))
            .key("sk", av("JIRA#config"))
            .send()
            .await
            .map_err(derr)?
            .item
            .unwrap_or_default();
        let mut jira_projects: Vec<String> = jira
            .get("default_project")
            .and_then(|v| v.as_s().ok())
            .filter(|s| !s.is_empty())
            .cloned()
            .into_iter()
            .collect();
        if let Some(l) = jira.get("projects").and_then(|v| v.as_l().ok()) {
            jira_projects.extend(l.iter().filter_map(|v| v.as_s().ok().cloned()));
        }
        Ok(TeamSettings {
            key_prefix: row
                .get("key_prefix")
                .and_then(|v| v.as_s().ok())
                .filter(|s| !s.is_empty())
                .cloned(),
            jira_projects,
            token_budget: row
                .get("token_budget")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse().ok()),
        })
    }
}

impl DynamoVoyages {
    fn update_of(
        &self,
        team: &str,
        sk: &str,
        parts: Parts,
    ) -> Result<aws_sdk_dynamodb::types::Update, String> {
        let (expr, names, values, cond) = parts;
        aws_sdk_dynamodb::types::Update::builder()
            .table_name(&self.plans_table)
            .key("pk", av(team))
            .key("sk", av(sk))
            .update_expression(expr)
            .set_expression_attribute_names(Some(names))
            .set_expression_attribute_values(Some(values))
            .set_condition_expression(cond)
            .build()
            .map_err(derr)
    }

    pub(crate) async fn transact_writes(&self, team: &str, ops: &[Op]) -> Result<bool, String> {
        use aws_sdk_dynamodb::types::{Delete, TransactWriteItem};
        let mut items = Vec::with_capacity(ops.len());
        for op in ops {
            let w = match op {
                Op::Put { row, expected } => TransactWriteItem::builder()
                    .update(self.update_of(team, &row.sk, put_parts(row, *expected))?)
                    .build(),
                Op::Add { sk, add } => TransactWriteItem::builder()
                    .update(self.update_of(team, sk, add_parts(add))?)
                    .build(),
                Op::Delete { sk } => TransactWriteItem::builder()
                    .delete(
                        Delete::builder()
                            .table_name(&self.plans_table)
                            .key("pk", av(team))
                            .key("sk", av(sk))
                            .build()
                            .map_err(derr)?,
                    )
                    .build(),
            };
            items.push(w);
        }
        match self
            .dynamo
            .transact_write_items()
            .set_transact_items(Some(items))
            .send()
            .await
        {
            Ok(_) => Ok(true),
            // A check failed, or another write to one of these rows was in
            // flight: the caller reads again and retries.
            Err(e)
                if e.as_service_error()
                    .is_some_and(|x| x.is_transaction_canceled_exception()) =>
            {
                Ok(false)
            }
            Err(e) => Err(derr(e)),
        }
    }
}

// ── In memory (tests) ───────────────────────────────────────────────────────

#[derive(Debug, Clone, Default)]
struct Kept {
    doc: String,
    rev: u64,
    attrs: BTreeMap<String, Attr>,
}

/// Voyage rows in memory, with the same checks as the table (tests).
#[derive(Default)]
pub struct MemoryVoyages {
    rows: Mutex<BTreeMap<(String, String), Kept>>,
    counters: Mutex<HashMap<(String, String), u64>>,
    /// Team voyage settings by team.
    pub settings: Mutex<HashMap<String, TeamSettings>>,
    /// Rows read so far (gets, queries, pages), for tests that a read stays
    /// bounded.
    pub rows_read: std::sync::atomic::AtomicUsize,
}

fn kept_row(sk: &str, k: &Kept) -> Row {
    Row {
        sk: sk.to_string(),
        doc: k.doc.clone(),
        rev: k.rev,
        attrs: numbers_of(k.attrs.iter().filter_map(|(n, v)| match v {
            Attr::N(x) => Some((n, *x)),
            _ => None,
        })),
    }
}

impl MemoryVoyages {
    /// A plain attribute written beside a row's doc.
    pub fn attr(&self, team: &str, sk: &str, name: &str) -> Option<Attr> {
        self.rows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(team.to_string(), sk.to_string()))
            .and_then(|k| k.attrs.get(name).cloned())
    }

    /// Every sort key the team has.
    pub fn keys(&self, team: &str) -> Vec<String> {
        self.rows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .filter(|(t, _)| t == team)
            .map(|(_, sk)| sk.clone())
            .collect()
    }

    /// Sets a team's voyage settings.
    pub fn set_settings(&self, team: &str, s: TeamSettings) {
        self.settings
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(team.to_string(), s);
    }

    /// Rows read so far.
    pub fn reads(&self) -> usize {
        self.rows_read.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn read(&self, n: usize) {
        self.rows_read
            .fetch_add(n, std::sync::atomic::Ordering::SeqCst);
    }

    fn rows_where(
        &self,
        team: &str,
        keep: impl Fn(&str, &Kept) -> bool,
        newest_first: bool,
    ) -> Vec<Row> {
        let rows = self.rows.lock().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<Row> = rows
            .iter()
            .filter(|((t, sk), k)| t == team && keep(sk, k))
            .map(|((_, sk), k)| kept_row(sk, k))
            .collect();
        self.read(out.len());
        if newest_first {
            out.reverse();
        }
        out
    }
}

#[async_trait::async_trait]
impl VoyageStore for MemoryVoyages {
    async fn get(&self, team: &str, sk: &str) -> Result<Option<Row>, String> {
        self.read(1);
        Ok(self
            .rows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(team.to_string(), sk.to_string()))
            .map(|k| kept_row(sk, k)))
    }

    async fn query_prefix(
        &self,
        team: &str,
        prefix: &str,
        newest_first: bool,
    ) -> Result<Vec<Row>, String> {
        Ok(self.rows_where(team, |sk, _| sk.starts_with(prefix), newest_first))
    }

    async fn query_range(
        &self,
        team: &str,
        from: &str,
        to: &str,
        newest_first: bool,
    ) -> Result<Vec<Row>, String> {
        Ok(self.rows_where(team, |sk, _| from <= sk && sk <= to, newest_first))
    }

    async fn voyage_rows(&self, team: &str) -> Result<Vec<Row>, String> {
        Ok(self.rows_where(
            team,
            |sk, k| {
                sk.strip_prefix("PLAN#")
                    .is_some_and(|id| !id.is_empty() && !id.contains('#'))
                    && k.attrs.get("kind") == Some(&Attr::S(voyage::KIND.into()))
            },
            false,
        ))
    }

    async fn put(&self, team: &str, row: &Row, expected: Option<u64>) -> Result<bool, String> {
        let mut rows = self.rows.lock().unwrap_or_else(|e| e.into_inner());
        let key = (team.to_string(), row.sk.clone());
        let cur = rows.get(&key);
        let ok = match expected {
            None => true,
            Some(0) => cur.is_none(),
            Some(n) => cur.is_some_and(|k| k.rev == n),
        };
        if !ok {
            return Ok(false);
        }
        let kept = rows.entry(key).or_default();
        kept.doc = row.doc.clone();
        kept.rev = row.rev;
        for (name, v) in &row.attrs {
            kept.attrs.insert(name.clone(), v.clone());
        }
        Ok(true)
    }

    async fn delete(&self, team: &str, sk: &str) -> Result<(), String> {
        self.rows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&(team.to_string(), sk.to_string()));
        Ok(())
    }

    async fn next_counter(&self, team: &str, sk: &str) -> Result<u64, String> {
        let mut c = self.counters.lock().unwrap_or_else(|e| e.into_inner());
        let n = c.entry((team.to_string(), sk.to_string())).or_default();
        *n += 1;
        Ok(*n)
    }

    async fn transact(&self, team: &str, ops: &[Op]) -> Result<bool, String> {
        let mut rows = self.rows.lock().unwrap_or_else(|e| e.into_inner());
        let key = |sk: &str| (team.to_string(), sk.to_string());
        for op in ops {
            if let Op::Put { row, expected } = op {
                let cur = rows.get(&key(&row.sk));
                let ok = match expected {
                    None => true,
                    Some(0) => cur.is_none(),
                    Some(n) => cur.is_some_and(|k| k.rev == *n),
                };
                if !ok {
                    return Ok(false);
                }
            }
        }
        for op in ops {
            match op {
                Op::Put { row, .. } => {
                    let kept = rows.entry(key(&row.sk)).or_default();
                    kept.doc = row.doc.clone();
                    kept.rev = row.rev;
                    for (name, v) in &row.attrs {
                        kept.attrs.insert(name.clone(), v.clone());
                    }
                }
                Op::Delete { sk } => {
                    rows.remove(&key(sk));
                }
                Op::Add { sk, add } => {
                    let kept = rows.entry(key(sk)).or_default();
                    for (name, by) in add {
                        let have = match kept.attrs.get(name) {
                            Some(Attr::N(n)) => *n,
                            _ => 0,
                        };
                        kept.attrs.insert(name.clone(), Attr::N(have + by));
                    }
                }
            }
        }
        Ok(true)
    }

    async fn page(
        &self,
        team: &str,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
        title_has: Option<&str>,
    ) -> Result<Page, String> {
        let rows = self.rows.lock().unwrap_or_else(|e| e.into_inner());
        let from = (team.to_string(), after.unwrap_or(prefix).to_string());
        let mut read: Vec<(String, Kept)> = Vec::new();
        let mut more = false;
        for ((t, sk), k) in rows.range(from..) {
            if t != team || !sk.starts_with(prefix) {
                break;
            }
            if after == Some(sk.as_str()) {
                continue;
            }
            if read.len() == limit.max(1) {
                more = true;
                break;
            }
            read.push((sk.clone(), k.clone()));
        }
        self.read(read.len());
        let next = if more {
            read.last().map(|(sk, _)| sk.clone())
        } else {
            None
        };
        let has = title_has.filter(|t| !t.is_empty());
        Ok(Page {
            rows: read
                .iter()
                .filter(|(_, k)| {
                    has.is_none_or(
                        |t| matches!(k.attrs.get("title_lc"), Some(Attr::S(x)) if x.contains(t)),
                    )
                })
                .map(|(sk, k)| kept_row(sk, k))
                .collect(),
            next,
        })
    }

    async fn get_many(&self, team: &str, sks: &[String]) -> Result<Vec<Row>, String> {
        let rows = self.rows.lock().unwrap_or_else(|e| e.into_inner());
        let out: Vec<Row> = sks
            .iter()
            .filter_map(|sk| {
                rows.get(&(team.to_string(), sk.clone()))
                    .map(|k| kept_row(sk, k))
            })
            .collect();
        self.read(out.len());
        Ok(out)
    }

    async fn team_settings(&self, team: &str) -> Result<TeamSettings, String> {
        Ok(self
            .settings
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(team)
            .cloned()
            .unwrap_or_default())
    }
}

/// The keys of other voyages' items, for [`sync_rules`]' `other_keys`:
/// `<voyage>/<item>` to the item's key.
pub fn keys_by_ref(voyages: &[Voyage]) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for v in voyages {
        for i in &v.items {
            if !i.key.is_empty() {
                out.insert(format!("{}/{}", v.id, i.id), i.key.clone());
            }
        }
    }
    out
}

pub mod index;

#[cfg(test)]
mod tests;
