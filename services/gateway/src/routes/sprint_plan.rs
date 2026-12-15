//! Planning the sprint from Claude (or any MCP client), saved in Navigator.
//!
//! A plan is a list of typed changes, never words: assign a ticket, estimate
//! it, set its priority, move it into or out of a sprint, give it to CoderHelm,
//! or start it after another one. `propose` checks them against what Jira says
//! now and answers a preview that saves nothing. `apply` saves a preview, all
//! or nothing, as a change set that lists each change's value before and
//! after; Navigator shows it ("Planned in Claude by Dana Ortiz, 10:42") with
//! Undo. `undo` puts back what each writer can.
//!
//! Where each change is saved:
//! - assignee, story points and priority: Jira, through the Jira app's issue
//!   edit (the `write:jira-work` scope it already has);
//! - order (start after) and gives: CoderHelm, through Navigator's and For
//!   you's own code (`course::add_rule_value`, `foryou_give::give`);
//! - sprint moves: kept in CoderHelm as planned until a person sends them to
//!   Jira from Navigator ("Send sprint changes to Jira").
//!
//! Ticket text never becomes a change: a change only names keys, a person
//! the board knows, a priority the site has or a sprint Jira listed.
//!
//! This file is the model and the engine, over two traits ([`Store`],
//! [`Writers`]) so it is tested without AWS or Jira. The routes, the table
//! and the live writers are in `sprint_plan_live.rs`.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

/// The most changes one preview takes.
pub const MAX_CHANGES: usize = 50;
/// How long a preview can be saved.
pub const PREVIEW_SECS: i64 = 30 * 60;
/// How many previews a team saves a minute.
pub const APPLIES_PER_MINUTE: u64 = 5;
/// The highest story point estimate taken.
const MAX_POINTS: f64 = 100.0;

// ── The changes ─────────────────────────────────────────────────────────────

/// One typed change.
#[derive(Debug, Clone, PartialEq)]
pub enum Change {
    /// Assign in Jira; `None` unassigns.
    Assign { key: String, to: Option<String> },
    /// Story points in Jira; `None` clears them.
    Estimate { key: String, points: Option<f64> },
    /// Priority in Jira, by the site's name for it.
    Priority { key: String, priority: String },
    /// Into a sprint (its id) or out to the backlog (`None`): planned in
    /// CoderHelm until a person sends it to Jira.
    Sprint { key: String, sprint: Option<String> },
    /// Give to CoderHelm, as Give to CoderHelm on For you.
    Give {
        key: String,
        run_where: Option<String>,
    },
    /// Start `key` only after `after` (merged, on staging or in production).
    Order {
        key: String,
        after: String,
        condition: Option<String>,
    },
}

impl Change {
    pub fn kind(&self) -> &'static str {
        match self {
            Change::Assign { .. } => "assign",
            Change::Estimate { .. } => "estimate",
            Change::Priority { .. } => "priority",
            Change::Sprint { .. } => "sprint",
            Change::Give { .. } => "give",
            Change::Order { .. } => "order",
        }
    }
    pub fn key(&self) -> &str {
        match self {
            Change::Assign { key, .. }
            | Change::Estimate { key, .. }
            | Change::Priority { key, .. }
            | Change::Sprint { key, .. }
            | Change::Give { key, .. }
            | Change::Order { key, .. } => key,
        }
    }
    /// The order changes are applied in: Jira's fields, then the order, then
    /// gives (after their tickets' fields), then the planned sprint moves.
    fn stage(&self) -> u8 {
        match self {
            Change::Assign { .. } | Change::Estimate { .. } | Change::Priority { .. } => 0,
            Change::Order { .. } => 1,
            Change::Give { .. } => 2,
            Change::Sprint { .. } => 3,
        }
    }
}

fn is_key(k: &str) -> bool {
    super::chat_work_tickets::valid_key(k)
}

/// Reads one change. Only the fields its kind has; anything else, free text
/// included, is refused.
pub fn parse_change(v: &Value) -> Result<Change, String> {
    let Some(o) = v.as_object() else {
        return Err("Each change is an object with a kind.".into());
    };
    let kind = o.get("kind").and_then(Value::as_str).unwrap_or("");
    let allowed: &[&str] = match kind {
        "assign" => &["kind", "key", "to"],
        "estimate" => &["kind", "key", "points"],
        "priority" => &["kind", "key", "priority"],
        "sprint" => &["kind", "key", "sprint"],
        "give" => &["kind", "key", "where"],
        "order" => &["kind", "key", "after", "condition"],
        "" => return Err("A change has no kind.".into()),
        other => {
            return Err(format!(
            "\"{}\" isn't a kind of change. Use assign, estimate, priority, sprint, give or order.",
            common::truncate_str(other, 40)
        ))
        }
    };
    if let Some(extra) = o.keys().find(|k| !allowed.contains(&k.as_str())) {
        return Err(format!(
            "A {kind} change takes {}, not {}.",
            allowed[1..].join(", "),
            common::truncate_str(extra, 40)
        ));
    }
    let key = o
        .get("key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|k| is_key(k))
        .ok_or_else(|| format!("A {kind} change needs key, a ticket key such as ACME-412."))?
        .to_string();
    let s = |k: &str| o.get(k).and_then(Value::as_str).map(str::trim);
    Ok(match kind {
        "assign" => match o.get("to") {
            None | Some(Value::Null) => Change::Assign { key, to: None },
            Some(Value::String(t)) if !t.trim().is_empty() => Change::Assign {
                key,
                to: Some(t.trim().to_string()),
            },
            _ => return Err(format!("Assign {key}: to is a person's Jira account id from sprint_get, or null to unassign.")),
        },
        "estimate" => match o.get("points") {
            None | Some(Value::Null) => Change::Estimate { key, points: None },
            Some(p) => match p.as_f64() {
                Some(n) if n.is_finite() && (0.0..=MAX_POINTS).contains(&n) => Change::Estimate {
                    key,
                    points: Some(n),
                },
                _ => return Err(format!("Estimate {key}: points is a number from 0 to 100.")),
            },
        },
        "priority" => Change::Priority {
            key: key.clone(),
            priority: s("priority")
                .filter(|p| !p.is_empty())
                .ok_or_else(|| format!("Priority {key}: say which, such as High."))?
                .to_string(),
        },
        "sprint" => {
            let to = s("sprint").unwrap_or("");
            if to.eq_ignore_ascii_case("backlog") {
                Change::Sprint { key, sprint: None }
            } else if !to.is_empty() && to.len() <= 9 && to.bytes().all(|b| b.is_ascii_digit()) {
                Change::Sprint {
                    key,
                    sprint: Some(to.to_string()),
                }
            } else {
                return Err(format!(
                    "Sprint {key}: sprint is a sprint id from sprint_get, or backlog."
                ));
            }
        }
        "give" => {
            let w = s("where").filter(|w| !w.is_empty());
            if w.is_some_and(|w| !matches!(w, "local" | "cloud")) {
                return Err(format!("Give {key}: where is local or cloud."));
            }
            Change::Give {
                key,
                run_where: w.map(str::to_string),
            }
        }
        "order" => {
            let after = s("after")
                .filter(|a| is_key(a))
                .ok_or_else(|| format!("Order {key}: after is the ticket it starts after."))?
                .to_string();
            if after == key {
                return Err(format!("Order {key}: a ticket can't start after itself."));
            }
            let c = s("condition").filter(|c| !c.is_empty());
            if c.is_some_and(|c| !matches!(c, "merged" | "on_staging" | "in_production")) {
                return Err(format!(
                    "Order {key}: condition is merged, on_staging or in_production."
                ));
            }
            Change::Order {
                key,
                after,
                condition: c.map(str::to_string),
            }
        }
        _ => unreachable!(),
    })
}

// ── What a preview is checked against ──────────────────────────────────────

/// A ticket's fields as Jira has them now.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct IssueNow {
    pub title: String,
    pub assignee: Option<String>,
    pub assignee_name: String,
    pub priority: Option<String>,
    pub points: Option<f64>,
    pub sprint: Option<String>,
    pub sprint_name: String,
}

/// Everything a preview is checked against, read before it is made.
#[derive(Debug, Clone, Default)]
pub struct Ctx {
    /// The caller's proven Jira account: needed for anything written to Jira.
    pub caller_account: Option<String>,
    /// The caller's name, for the words.
    pub caller_name: String,
    /// Jira accounts a ticket can be assigned to, with their names.
    pub people: BTreeMap<String, String>,
    pub issues: BTreeMap<String, IssueNow>,
    /// Sprint ids Jira listed, with their names.
    pub sprints: BTreeMap<String, String>,
    pub priorities: Vec<String>,
    pub points_field: bool,
    pub sprint_field: bool,
    /// The caller's role can give tickets to CoderHelm (For you's Give).
    pub may_give: bool,
    /// The caller's role can change the order of work (Navigator's rules).
    pub may_order: bool,
}

/// One change in a preview or a change set.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entry {
    pub kind: String,
    pub key: String,
    /// The change as it was sent (typed fields only).
    pub change: Value,
    /// "Assign ACME-420 to Priya Nair".
    pub words: String,
    /// `jira`, `coderhelm` or `planned` (kept until a person sends it).
    pub saves_in: String,
    /// The fields before and after (`{assignee: id}`, `{points: 5}`,
    /// `{priority: "High"}`, `{sprint: "24"}`; empty for order and give).
    pub before: Value,
    pub after: Value,
    /// `previewed`, `done`, `planned`, `sent`, `send_failed`, `failed`,
    /// `undone`, `kept` (could not be undone) or `reverted` (a failed save
    /// put it back).
    pub state: String,
    #[serde(default)]
    pub note: String,
    /// The order rule a change added, for Undo.
    #[serde(default)]
    pub rule_id: String,
}

impl Entry {
    fn change(&self) -> Option<Change> {
        parse_change(&self.change).ok()
    }
}

fn name_of(ctx: &Ctx, account: &Option<String>) -> String {
    match account {
        None => "nobody".into(),
        Some(a) => ctx
            .people
            .get(a)
            .filter(|n| !n.is_empty())
            .cloned()
            .unwrap_or_else(|| "a Jira account".into()),
    }
}

fn points_words(p: Option<f64>) -> String {
    match p {
        None => "no estimate".into(),
        Some(1.0) => "1 point".into(),
        Some(n) if n.fract() == 0.0 => format!("{} points", n as i64),
        Some(n) => format!("{n} points"),
    }
}

fn sprint_words(ctx: &Ctx, s: &Option<String>) -> String {
    match s {
        None => "the backlog".into(),
        Some(id) => ctx
            .sprints
            .get(id)
            .filter(|n| !n.is_empty())
            .cloned()
            .unwrap_or_else(|| format!("sprint {id}")),
    }
}

fn first_name(name: &str) -> &str {
    name.split_whitespace().next().unwrap_or(name)
}

/// Checks the changes and answers the preview's entries, or why not.
pub fn plan(changes: &[Value], ctx: &Ctx) -> Result<Vec<Entry>, String> {
    if changes.is_empty() {
        return Err("Send at least one change.".into());
    }
    if changes.len() > MAX_CHANGES {
        return Err(format!(
            "At most {MAX_CHANGES} changes go in one preview; this had {}. Split them.",
            changes.len()
        ));
    }
    let mut seen: BTreeSet<(String, String)> = BTreeSet::new();
    let mut out = Vec::with_capacity(changes.len());
    for raw in changes {
        let c = parse_change(raw)?;
        let key = c.key().to_string();
        if !seen.insert((c.kind().to_string(), key.clone())) {
            return Err(format!("{key} has two {} changes; send one.", c.kind()));
        }
        let Some(now) = ctx.issues.get(&key) else {
            return Err(format!(
                "{key} wasn't found in Jira (or CoderHelm's Jira app can't read it)."
            ));
        };
        let jira = matches!(
            c,
            Change::Assign { .. }
                | Change::Estimate { .. }
                | Change::Priority { .. }
                | Change::Sprint { .. }
        );
        if jira && ctx.caller_account.is_none() {
            return Err("Link your Jira account to CoderHelm first (Connect Jira on the For you page): changes to Jira are made for a person Jira knows.".into());
        }
        let entry = |words: String, saves_in: &str, before: Value, after: Value| Entry {
            kind: c.kind().into(),
            key: key.clone(),
            change: canonical(&c),
            words,
            saves_in: saves_in.into(),
            before,
            after,
            state: "previewed".into(),
            note: String::new(),
            rule_id: String::new(),
        };
        out.push(match &c {
            Change::Assign { to, .. } => {
                if let Some(a) = to {
                    if !ctx.people.contains_key(a) {
                        return Err(format!(
                            "Assign {key}: {} isn't someone CoderHelm knows on this board. Use an account id from sprint_get's people.",
                            common::truncate_str(a, 60)
                        ));
                    }
                }
                if *to == now.assignee {
                    return Err(format!("{key} is already assigned to {}.", name_of(ctx, to)));
                }
                entry(
                    match to {
                        Some(_) => format!("Assign {key} to {}", name_of(ctx, to)),
                        None => format!("Unassign {key}"),
                    },
                    "jira",
                    json!({"assignee": now.assignee}),
                    json!({"assignee": to}),
                )
            }
            Change::Estimate { points, .. } => {
                if !ctx.points_field {
                    return Err("This Jira site has no story points field, so estimates can't be written. Add the Story point estimate field to the project in Jira.".into());
                }
                if *points == now.points {
                    return Err(format!("{key} is already {}.", points_words(*points)));
                }
                entry(
                    format!("Estimate {key} at {}", points_words(*points)),
                    "jira",
                    json!({"points": now.points}),
                    json!({"points": points}),
                )
            }
            Change::Priority { priority, .. } => {
                let Some(name) = ctx
                    .priorities
                    .iter()
                    .find(|p| p.eq_ignore_ascii_case(priority))
                else {
                    return Err(format!(
                        "Priority {key}: this Jira site's priorities are {}.",
                        if ctx.priorities.is_empty() {
                            "unknown".to_string()
                        } else {
                            ctx.priorities.join(", ")
                        }
                    ));
                };
                if now.priority.as_deref() == Some(name.as_str()) {
                    return Err(format!("{key} is already {name}."));
                }
                entry(
                    format!("Set {key} to {name}"),
                    "jira",
                    json!({"priority": now.priority}),
                    json!({"priority": name}),
                )
            }
            Change::Sprint { sprint, .. } => {
                if !ctx.sprint_field {
                    return Err("Jira didn't say which sprint each ticket is in, so sprint moves can't be planned. In Jira, check that the CoderHelm app can read the Sprint field.".into());
                }
                if let Some(id) = sprint {
                    if !ctx.sprints.contains_key(id) {
                        return Err(format!(
                            "Sprint {key}: sprint {id} isn't one Jira listed for this board. Use a sprint id from sprint_get."
                        ));
                    }
                }
                if *sprint == now.sprint {
                    return Err(format!("{key} is already in {}.", sprint_words(ctx, sprint)));
                }
                entry(
                    match sprint {
                        Some(_) => format!("Move {key} into {}", sprint_words(ctx, sprint)),
                        None => format!("Move {key} out of {} to the backlog", sprint_words(ctx, &now.sprint)),
                    },
                    "planned",
                    json!({"sprint": now.sprint}),
                    json!({"sprint": sprint}),
                )
            }
            Change::Give { run_where, .. } => {
                if !ctx.may_give {
                    return Err("Your role can't give tickets to CoderHelm.".into());
                }
                if ctx.caller_account.is_none() {
                    return Err("Link your Jira account to CoderHelm first (Connect Jira on the For you page).".into());
                }
                if now.assignee != ctx.caller_account {
                    return Err(format!(
                        "Only your own tickets can be given to CoderHelm, and {key} is assigned to {}. Its assignee gives it.",
                        if now.assignee_name.is_empty() { "nobody".to_string() } else { now.assignee_name.clone() }
                    ));
                }
                let on = match run_where.as_deref() {
                    Some("local") => format!(" on {}'s machine", first_name(&ctx.caller_name)),
                    Some("cloud") => " in CoderHelm's cloud".to_string(),
                    _ => String::new(),
                };
                entry(
                    format!("Give {key} to CoderHelm{on}"),
                    "coderhelm",
                    Value::Null,
                    json!({"where": run_where}),
                )
            }
            Change::Order { after, condition, .. } => {
                if !ctx.may_order {
                    return Err("Your role can't change the order of work.".into());
                }
                if !ctx.issues.contains_key(after) {
                    return Err(format!("Order {key}: {after} wasn't found in Jira."));
                }
                let until = match condition.as_deref() {
                    Some("on_staging") => "is on staging",
                    Some("in_production") => "is in production",
                    _ => "merges",
                };
                entry(
                    format!("Start {key} after {after} {until}"),
                    "coderhelm",
                    Value::Null,
                    json!({"after": after, "condition": condition}),
                )
            }
        });
    }
    Ok(out)
}

/// A change written back as JSON, typed fields only.
fn canonical(c: &Change) -> Value {
    match c {
        Change::Assign { key, to } => json!({"kind": "assign", "key": key, "to": to}),
        Change::Estimate { key, points } => {
            json!({"kind": "estimate", "key": key, "points": points})
        }
        Change::Priority { key, priority } => {
            json!({"kind": "priority", "key": key, "priority": priority})
        }
        Change::Sprint { key, sprint } => json!({"kind": "sprint", "key": key,
            "sprint": sprint.clone().unwrap_or_else(|| "backlog".into())}),
        Change::Give { key, run_where } => {
            let mut v = json!({"kind": "give", "key": key});
            if let Some(w) = run_where {
                v["where"] = json!(w);
            }
            v
        }
        Change::Order {
            key,
            after,
            condition,
        } => {
            let mut v = json!({"kind": "order", "key": key, "after": after});
            if let Some(c) = condition {
                v["condition"] = json!(c);
            }
            v
        }
    }
}

// ── Previews and change sets ────────────────────────────────────────────────

/// A preview: checked changes, saved nowhere until it is applied.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Preview {
    pub id: String,
    /// The CoderHelm user who asked for it: only they apply it.
    pub by: String,
    pub by_name: String,
    pub created_at: i64,
    pub expires_at: i64,
    pub entries: Vec<Entry>,
    /// Set once it was applied: the change set it became.
    #[serde(default)]
    pub applied_set: String,
}

/// A saved change set: Navigator's banner and the record of who changed what.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChangeSet {
    pub id: String,
    pub preview_id: String,
    pub by: String,
    pub by_name: String,
    /// `claude` (an MCP client) or `navigator`.
    pub source: String,
    /// The MCP client's name, such as Claude Code.
    #[serde(default)]
    pub client: String,
    pub at: i64,
    /// `applied`, `failed` (nothing was kept) or `undone`.
    pub state: String,
    pub entries: Vec<Entry>,
    #[serde(default)]
    pub note: String,
    #[serde(default)]
    pub undone_at: i64,
    #[serde(default)]
    pub undone_by: String,
    #[serde(default)]
    pub sent_at: i64,
    #[serde(default)]
    pub sent_by: String,
    #[serde(default)]
    pub dismissed: bool,
}

/// What failed, in words.
#[derive(Debug, Clone, PartialEq)]
pub enum PlanError {
    NotFound(String),
    Forbidden(String),
    Gone(String),
    Conflict(String),
    Store(String),
}

/// Where previews and change sets are kept (one team).
#[async_trait::async_trait]
pub trait Store: Send + Sync {
    async fn put_preview(&self, p: &Preview) -> Result<(), String>;
    async fn preview(&self, id: &str) -> Option<Preview>;
    /// Marks the preview applied as `set_id`, once: false when another call
    /// claimed it first.
    async fn claim_preview(&self, id: &str, set_id: &str) -> Result<bool, String>;
    /// Writes the set and makes it the newest one.
    async fn put_set(&self, s: &ChangeSet) -> Result<(), String>;
    async fn set(&self, id: &str) -> Option<ChangeSet>;
    async fn latest(&self) -> Option<ChangeSet>;
}

/// A Jira write that didn't happen.
#[derive(Debug, Clone, PartialEq)]
pub enum WriteError {
    /// Someone changed the field in Jira since: left alone.
    Changed(String),
    Refused(String),
}

impl WriteError {
    pub fn words(&self) -> &str {
        match self {
            WriteError::Changed(w) | WriteError::Refused(w) => w,
        }
    }
}

/// The writers a change set goes to, as the person.
#[async_trait::async_trait]
pub trait Writers: Send + Sync {
    /// One Jira issue edit: `set` the fields, if they are still `expect`.
    async fn jira_edit(&self, key: &str, set: &Value, expect: &Value) -> Result<(), WriteError>;
    /// Adds "start `key` after `after`": the rule's id.
    async fn add_order(
        &self,
        key: &str,
        after: &str,
        condition: Option<&str>,
    ) -> Result<String, String>;
    async fn remove_order(&self, rule_id: &str) -> Result<(), String>;
    /// Gives `key` to CoderHelm (a plan first, waiting for a person's yes).
    async fn give(&self, key: &str, run_where: Option<&str>) -> Result<String, String>;
    async fn give_back(&self, key: &str) -> Result<(), String>;
    /// Whether CoderHelm's run on `key` is already at work.
    async fn run_started(&self, key: &str) -> bool;
}

/// Makes a preview of checked entries.
pub fn new_preview(entries: Vec<Entry>, by: &str, by_name: &str, now: i64) -> Preview {
    Preview {
        id: ulid::Ulid::new().to_string().to_lowercase(),
        by: by.into(),
        by_name: by_name.into(),
        created_at: now,
        expires_at: now + PREVIEW_SECS,
        entries,
        applied_set: String::new(),
    }
}

/// Who applies, from where.
#[derive(Debug, Clone, Default)]
pub struct Applier {
    pub user: String,
    pub name: String,
    pub source: String,
    pub client: String,
}

/// Saves a preview, all or nothing. Applying the same preview again answers
/// the change set it already became.
pub async fn apply(
    store: &dyn Store,
    w: &dyn Writers,
    preview_id: &str,
    who: &Applier,
    now: i64,
) -> Result<ChangeSet, PlanError> {
    let Some(p) = store.preview(preview_id).await else {
        return Err(PlanError::NotFound(
            "That preview isn't there. Previews last 30 minutes: ask for a new one with sprint_propose.".into(),
        ));
    };
    if p.by != who.user {
        return Err(PlanError::Forbidden(
            "Only the person who asked for this preview can save it.".into(),
        ));
    }
    if !p.applied_set.is_empty() {
        return already(store, &p.applied_set).await;
    }
    if now > p.expires_at {
        return Err(PlanError::Gone(
            "This preview is older than 30 minutes, so Jira may have changed. Ask for a new one with sprint_propose.".into(),
        ));
    }
    let set_id = ulid::Ulid::new().to_string().to_lowercase();
    match store.claim_preview(&p.id, &set_id).await {
        Ok(true) => {}
        Ok(false) => {
            let applied = store
                .preview(&p.id)
                .await
                .map(|p| p.applied_set)
                .unwrap_or_default();
            return already(store, &applied).await;
        }
        Err(e) => return Err(PlanError::Store(e)),
    }
    let mut set = ChangeSet {
        id: set_id,
        preview_id: p.id.clone(),
        by: who.user.clone(),
        by_name: if who.name.is_empty() {
            p.by_name.clone()
        } else {
            who.name.clone()
        },
        source: who.source.clone(),
        client: who.client.clone(),
        at: now,
        state: "applied".into(),
        entries: p.entries.clone(),
        note: String::new(),
        undone_at: 0,
        undone_by: String::new(),
        sent_at: 0,
        sent_by: String::new(),
        dismissed: false,
    };
    // In the order the writers need, each change once.
    let mut order: Vec<usize> = (0..set.entries.len()).collect();
    order.sort_by_key(|&i| set.entries[i].change().map(|c| c.stage()).unwrap_or(9));
    let mut done: Vec<usize> = Vec::new();
    let mut failed: Option<String> = None;
    for i in order {
        let e = &mut set.entries[i];
        let Some(c) = e.change() else {
            failed = Some(format!("{} couldn't be read back.", e.key));
            break;
        };
        let r: Result<(), String> = match &c {
            Change::Assign { .. } | Change::Estimate { .. } | Change::Priority { .. } => w
                .jira_edit(&e.key, &e.after, &e.before)
                .await
                .map_err(|x| x.words().to_string()),
            Change::Sprint { .. } => {
                e.state = "planned".into();
                e.note = "Waits for a person to send it to Jira from Navigator.".into();
                continue;
            }
            Change::Order {
                key,
                after,
                condition,
            } => match w.add_order(key, after, condition.as_deref()).await {
                Ok(id) => {
                    e.rule_id = id;
                    Ok(())
                }
                Err(x) => Err(x),
            },
            Change::Give { key, run_where } => match w.give(key, run_where.as_deref()).await {
                Ok(msg) => {
                    e.note = msg;
                    Ok(())
                }
                Err(x) => Err(x),
            },
        };
        match r {
            Ok(()) => {
                e.state = "done".into();
                done.push(i);
            }
            Err(why) => {
                e.state = "failed".into();
                e.note = why.clone();
                failed = Some(format!("{}: {why}", e.words));
                break;
            }
        }
    }
    if let Some(why) = failed {
        // All or nothing: what was saved is put back, newest first.
        for &i in done.iter().rev() {
            let (state, note) = undo_entry(w, &set.entries[i]).await;
            let e = &mut set.entries[i];
            e.state = if state == "undone" {
                "reverted".into()
            } else {
                state
            };
            e.note = note;
        }
        for e in set.entries.iter_mut() {
            if e.state == "previewed" || e.state == "planned" {
                e.state = "not_applied".into();
                e.note = String::new();
            }
        }
        set.state = "failed".into();
        let kept: Vec<&str> = set
            .entries
            .iter()
            .filter(|e| e.state == "kept")
            .map(|e| e.key.as_str())
            .collect();
        set.note = if kept.is_empty() {
            format!("Nothing was saved. {why}")
        } else {
            format!(
                "Not saved. {why} What was already written couldn't all be put back: {}.",
                kept.join(", ")
            )
        };
        set.dismissed = true;
    }
    store.put_set(&set).await.map_err(PlanError::Store)?;
    Ok(set)
}

async fn already(store: &dyn Store, set_id: &str) -> Result<ChangeSet, PlanError> {
    match store.set(set_id).await {
        Some(s) => Ok(s),
        None => Err(PlanError::Conflict(
            "This preview is being saved right now. Read it again in a moment with sprint_get."
                .into(),
        )),
    }
}

/// Puts one change back: (`undone` or `kept`, the words).
async fn undo_entry(w: &dyn Writers, e: &Entry) -> (String, String) {
    let Some(c) = e.change() else {
        return ("kept".into(), "It couldn't be read back.".into());
    };
    match (&c, e.state.as_str()) {
        (Change::Sprint { .. }, "planned" | "send_failed") => {
            ("undone".into(), "It was never sent to Jira.".into())
        }
        (Change::Sprint { .. }, "sent")
        | (Change::Assign { .. } | Change::Estimate { .. } | Change::Priority { .. }, "done") => {
            match w.jira_edit(&e.key, &e.before, &e.after).await {
                Ok(()) => ("undone".into(), "Put back in Jira.".into()),
                Err(WriteError::Changed(_)) => (
                    "kept".into(),
                    format!(
                        "Someone changed {} in Jira since, so it was left as they set it.",
                        e.key
                    ),
                ),
                Err(WriteError::Refused(why)) => {
                    ("kept".into(), format!("Jira didn't take it back: {why}."))
                }
            }
        }
        (Change::Order { .. }, "done") => match w.remove_order(&e.rule_id).await {
            Ok(()) => ("undone".into(), "The order rule was removed.".into()),
            Err(why) => ("kept".into(), why),
        },
        (Change::Give { key, .. }, "done") => {
            if w.run_started(key).await {
                return (
                    "kept".into(),
                    format!("CoderHelm has already started {key}. Give it back from the ticket in Navigator to stop it."),
                );
            }
            match w.give_back(key).await {
                Ok(()) => ("undone".into(), format!("CoderHelm no longer has {key}.")),
                Err(why) => ("kept".into(), why),
            }
        }
        (_, s) => (s.to_string(), e.note.clone()),
    }
}

/// Puts back what each writer can, newest change first. Undoing again
/// changes nothing more.
pub async fn undo(
    store: &dyn Store,
    w: &dyn Writers,
    set_id: &str,
    who: &Applier,
    now: i64,
) -> Result<ChangeSet, PlanError> {
    let Some(mut set) = store.set(set_id).await else {
        return Err(PlanError::NotFound("That change set isn't there.".into()));
    };
    if set.state != "applied" {
        return Ok(set);
    }
    for i in (0..set.entries.len()).rev() {
        if !matches!(
            set.entries[i].state.as_str(),
            "done" | "planned" | "sent" | "send_failed"
        ) {
            continue;
        }
        let (state, note) = undo_entry(w, &set.entries[i]).await;
        let e = &mut set.entries[i];
        e.state = state;
        e.note = note;
    }
    set.state = "undone".into();
    set.undone_at = now;
    set.undone_by = who.name.clone();
    store.put_set(&set).await.map_err(PlanError::Store)?;
    Ok(set)
}

/// Sends the set's planned sprint moves to Jira, each through the issue
/// edit. A move Jira refuses stays planned, with Jira's reason and the way
/// to do it by hand.
pub async fn send(
    store: &dyn Store,
    w: &dyn Writers,
    set_id: &str,
    who: &Applier,
    site: &str,
    now: i64,
) -> Result<ChangeSet, PlanError> {
    let Some(mut set) = store.set(set_id).await else {
        return Err(PlanError::NotFound("That change set isn't there.".into()));
    };
    if set.state != "applied" {
        return Err(PlanError::Conflict(
            "This change set was undone, so there is nothing to send.".into(),
        ));
    }
    let mut any = false;
    for e in set.entries.iter_mut() {
        if e.kind != "sprint" || !matches!(e.state.as_str(), "planned" | "send_failed") {
            continue;
        }
        any = true;
        match w.jira_edit(&e.key, &e.after, &e.before).await {
            Ok(()) => {
                e.state = "sent".into();
                e.note = "Sent to Jira.".into();
            }
            Err(x) => {
                e.state = "send_failed".into();
                let by_hand = if site.is_empty() {
                    "Move it on the board in Jira.".to_string()
                } else {
                    format!("Move it on the board in Jira: {site}/browse/{}", e.key)
                };
                e.note = match x {
                    WriteError::Changed(_) => format!(
                        "{} moved in Jira since this was planned, so it was left where it is.",
                        e.key
                    ),
                    WriteError::Refused(why) => {
                        format!("Jira didn't take the sprint change ({why}). {by_hand}")
                    }
                };
            }
        }
    }
    if !any {
        return Err(PlanError::Conflict(
            "There are no sprint changes waiting to be sent.".into(),
        ));
    }
    set.sent_at = now;
    set.sent_by = who.name.clone();
    store.put_set(&set).await.map_err(PlanError::Store)?;
    Ok(set)
}

// ── How a change set reads ─────────────────────────────────────────────────

fn keys_words(keys: &[&str]) -> String {
    match keys {
        [] => String::new(),
        [a] => a.to_string(),
        [a, b] => format!("{a} and {b}"),
        [rest @ .., last] => format!("{}, and {last}", rest.join(", ")),
    }
}

fn count(n: usize, one: &str, many: &str) -> String {
    if n == 1 {
        format!("1 {one}")
    } else {
        format!("{n} {many}")
    }
}

/// One sentence for what a set did: "Assigned 2 tickets in Jira, ordered 1
/// and gave ACME-412 and ACME-415 to CoderHelm."
pub fn summary(entries: &[Entry], live: &[&str]) -> String {
    let of = |kind: &str| -> Vec<&Entry> {
        entries
            .iter()
            .filter(|e| e.kind == kind && live.contains(&e.state.as_str()))
            .collect()
    };
    let mut parts: Vec<String> = Vec::new();
    let assigned = of("assign");
    if !assigned.is_empty() {
        parts.push(format!(
            "assigned {} in Jira",
            count(assigned.len(), "ticket", "tickets")
        ));
    }
    let est = of("estimate");
    if !est.is_empty() {
        parts.push(format!(
            "estimated {}",
            count(est.len(), "ticket", "tickets")
        ));
    }
    let pri = of("priority");
    if !pri.is_empty() {
        parts.push(format!(
            "set the priority of {}",
            count(pri.len(), "ticket", "tickets")
        ));
    }
    let ord = of("order");
    if !ord.is_empty() {
        parts.push(format!("ordered {}", count(ord.len(), "ticket", "tickets")));
    }
    let gave = of("give");
    if !gave.is_empty() {
        let keys: Vec<&str> = gave.iter().map(|e| e.key.as_str()).collect();
        parts.push(format!("gave {} to CoderHelm", keys_words(&keys)));
    }
    let sent: Vec<&str> = entries
        .iter()
        .filter(|e| e.kind == "sprint" && e.state == "sent")
        .map(|e| e.key.as_str())
        .collect();
    if !sent.is_empty() {
        parts.push(format!("moved {} in Jira's sprints", keys_words(&sent)));
    }
    if parts.is_empty() {
        return String::new();
    }
    let mut s = match parts.len() {
        1 => parts[0].clone(),
        _ => {
            let last = parts.pop().unwrap_or_default();
            format!("{}, and {last}", parts.join(", "))
        }
    };
    if let Some(f) = s.get_mut(0..1) {
        f.make_ascii_uppercase();
    }
    s.push('.');
    s
}

/// The sprint moves still waiting for a person, in one sentence.
pub fn pending(entries: &[Entry], sprints: &BTreeMap<String, String>) -> String {
    let waiting: Vec<&Entry> = entries
        .iter()
        .filter(|e| e.kind == "sprint" && matches!(e.state.as_str(), "planned" | "send_failed"))
        .collect();
    if waiting.is_empty() {
        return String::new();
    }
    // Grouped by where they go, in the order first named.
    let mut groups: Vec<(Option<String>, Vec<&str>)> = Vec::new();
    for e in &waiting {
        let to = e.after["sprint"].as_str().map(str::to_string);
        match groups.iter_mut().find(|(t, _)| *t == to) {
            Some((_, keys)) => keys.push(&e.key),
            None => groups.push((to, vec![e.key.as_str()])),
        }
    }
    let lines: Vec<String> = groups
        .iter()
        .map(|(to, keys)| match to {
            Some(id) => format!(
                "Moving {} into {}",
                keys_words(keys),
                sprints
                    .get(id)
                    .cloned()
                    .unwrap_or_else(|| format!("sprint {id}"))
            ),
            None => format!("Moving {} out to the backlog", keys_words(keys)),
        })
        .collect();
    format!(
        "{} waits for a person to send it to Jira.",
        lines.join("; ")
    )
}

/// The sprints the set's moves name, from its own words.
pub fn sprint_names(entries: &[Entry]) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for e in entries.iter().filter(|e| e.kind == "sprint") {
        if let (Some(id), Some(name)) = (
            e.after["sprint"].as_str(),
            e.words.strip_prefix(&format!("Move {} into ", e.key)),
        ) {
            out.insert(id.to_string(), name.to_string());
        }
    }
    out
}

/// Where each change saves, for people.
pub fn saves_in_words(s: &str) -> &'static str {
    match s {
        "jira" => "Jira",
        "planned" => "Planned: a person sends it to Jira from Navigator",
        _ => "CoderHelm",
    }
}

/// A preview as the tool and the page read it.
pub fn preview_view(p: &Preview) -> Value {
    let n = p.entries.len();
    let mut groups: Vec<Value> = Vec::new();
    for kind in ["assign", "estimate", "priority", "sprint", "order", "give"] {
        let of: Vec<&Entry> = p.entries.iter().filter(|e| e.kind == kind).collect();
        if of.is_empty() {
            continue;
        }
        let label = match kind {
            "assign" => "Assign",
            "estimate" => "Estimate",
            "priority" => "Priority",
            "sprint" => "Sprint",
            "order" => "Order",
            _ => "Give",
        };
        groups.push(json!({
            "kind": kind,
            "label": label,
            "lines": of.iter().map(|e| e.words.clone()).collect::<Vec<_>>(),
            "saves_in": saves_in_words(&of[0].saves_in),
        }));
    }
    json!({
        "preview_id": p.id,
        "saved": false,
        "expires_at": common::pr_view::rfc3339(p.expires_at),
        "count": n,
        "changes": p.entries.iter().enumerate().map(|(i, e)| json!({
            "n": i + 1, "kind": e.kind, "key": e.key, "words": e.words,
            "saves_in": saves_in_words(&e.saves_in), "before": e.before, "after": e.after,
        })).collect::<Vec<_>>(),
        "groups": groups,
        "message": format!(
            "Nothing is saved yet. {} go together. Show the person every line, and only when they say yes, call sprint_apply with preview_id {}.",
            if n == 1 { "This 1 change goes alone".to_string() } else { format!("These {n} changes") },
            p.id
        ),
    })
}

/// A change set as the tool and Navigator read it.
pub fn set_view(s: &ChangeSet, page: &str) -> Value {
    let names = sprint_names(&s.entries);
    let live = ["done", "planned", "sent", "send_failed"];
    let mut by_kind = Map::new();
    for e in &s.entries {
        let n = by_kind.get(&e.kind).and_then(Value::as_u64).unwrap_or(0) + 1;
        by_kind.insert(e.kind.clone(), json!(n));
    }
    let not_undone: Vec<Value> = s
        .entries
        .iter()
        .filter(|e| e.state == "kept")
        .map(|e| json!({"key": e.key, "words": e.words, "why": e.note}))
        .collect();
    let send_failed: Vec<Value> = s
        .entries
        .iter()
        .filter(|e| e.state == "send_failed")
        .map(|e| json!({"key": e.key, "words": e.words, "why": e.note}))
        .collect();
    let message = match s.state.as_str() {
        "failed" => s.note.clone(),
        "undone" if not_undone.is_empty() => "Undone. Everything was put back.".to_string(),
        "undone" => format!(
            "Undone, except {} that couldn't be put back (see not_undone).",
            count(not_undone.len(), "change", "changes")
        ),
        _ => {
            let mut m = format!(
                "Saved. Navigator shows \"Planned in {} by {}\", with Undo.",
                where_words(s),
                s.by_name
            );
            let p = pending(&s.entries, &names);
            if !p.is_empty() {
                m.push(' ');
                m.push_str(&p);
            }
            m
        }
    };
    json!({
        "change_set_id": s.id,
        "state": s.state,
        "by": s.by_name,
        "source": s.source,
        "planned_in": where_words(s),
        "at": common::pr_view::rfc3339(s.at),
        "count": s.entries.len(),
        "by_kind": by_kind,
        "summary": summary(&s.entries, &live),
        "pending": if s.state == "applied" { pending(&s.entries, &names) } else { String::new() },
        "sprint_moves_waiting": s.state == "applied" && s.entries.iter().any(|e| e.kind == "sprint" && matches!(e.state.as_str(), "planned" | "send_failed")),
        "changes": s.entries.iter().map(|e| json!({
            "kind": e.kind, "key": e.key, "words": e.words,
            "saves_in": saves_in_words(&e.saves_in),
            "before": e.before, "after": e.after,
            "state": e.state, "note": e.note,
        })).collect::<Vec<_>>(),
        "not_undone": not_undone,
        "send_failed": send_failed,
        "undone_at": common::pr_view::rfc3339(s.undone_at),
        "undone_by": s.undone_by,
        "sent_at": common::pr_view::rfc3339(s.sent_at),
        "sent_by": s.sent_by,
        "dismissed": s.dismissed,
        "message": message,
        "page": page,
    })
}

/// "Claude" for any Claude client, the client's own name for another app,
/// "Navigator" for the page.
pub fn where_words(s: &ChangeSet) -> String {
    if s.source != "claude" {
        return "Navigator".into();
    }
    if s.client.is_empty() || s.client.to_ascii_lowercase().contains("claude") {
        "Claude".into()
    } else {
        s.client.clone()
    }
}

#[cfg(test)]
#[path = "sprint_plan_tests.rs"]
mod tests;
