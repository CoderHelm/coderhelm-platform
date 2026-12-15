//! The one store of "what goes before what" for a team's work.
//!
//! Three things already said that one piece of work waits on another:
//!
//! - a plan's task that waits on another task (`depends_on`, released when
//!   that task's pull request merges: [`crate::plan_dependents`]);
//! - a run waiting on the change a ticket builds on (`awaiting_change`:
//!   [`crate::change_wait`]);
//! - a Jira "blocks" link between two tickets.
//!
//! Navigator adds the people's own rules (start after, deploy after, run in
//! parallel, run after the sprint is out). All of them are **rules** here,
//! told apart by their [`Source`]. There is one definition of a rule, one
//! cycle check, one way to ask whether a rule holds, and one gate that run
//! start and the merge gate consult. Nothing else decides order.
//!
//! Plan tasks and change waits keep working exactly as before: their own
//! rows are still read and still release their work the same way. They are
//! also written here (new rows) and read from here (old rows are projected,
//! see [`plan_rules`] and [`from_dependency`]), so a cycle across a plan task
//! and a person's rule is refused, and the Navigator page shows one list.
//!
//! Storage: the settings table, `pk` = team, `sk` = `ORDER#<id>`, one JSON
//! document per rule. A guard row (`ORDERVER`) carries a version that every
//! write bumps in the same transaction, so two writes that are each fine
//! alone but together close a loop can't both land.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;

use aws_sdk_dynamodb::types::{AttributeValue, Delete, Put, TransactWriteItem, Update};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub use crate::course_model::{Condition, Evidence, RuleKind};

/// Settings-table sort key prefix of a rule row.
pub const SK_PREFIX: &str = "ORDER#";
/// Settings-table sort key of the team's guard row (the rules' version).
pub const VERSION_SK: &str = "ORDERVER";
/// The most rules one team keeps. A team past it is told, never silently cut.
pub const MAX_RULES: usize = 2_000;

/// Where a rule came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    /// A person added it in Navigator, Chat or the MCP server.
    Person,
    /// CoderHelm read the code and proposed it; binding once a person accepts.
    CoderhelmSuggested,
    /// A Jira "blocks" link between two tickets.
    JiraLink,
    /// A plan task that waits on another task.
    Plan,
    /// A run that waits on the change a ticket builds on.
    ChangeWait,
}

impl Source {
    pub fn as_str(self) -> &'static str {
        match self {
            Source::Person => "person",
            Source::CoderhelmSuggested => "coderhelm_suggested",
            Source::JiraLink => "jira_link",
            Source::Plan => "plan",
            Source::ChangeWait => "change_wait",
        }
    }
}

/// One rule: `subject` waits on, runs beside, or goes after `object`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rule {
    pub id: String,
    pub subject_key: String,
    pub kind: RuleKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<Condition>,
    pub source: Source,
    /// Enforced, not only shown. A person's, a plan's, a wait's and a Jira
    /// link's rule is binding when it is written; a suggestion is not until a
    /// person accepts it.
    pub binding: bool,
    #[serde(default)]
    pub evidence: Vec<Evidence>,
    #[serde(default)]
    pub created_by: String,
    pub created_at: i64,
    /// Who accepted a suggestion.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub accepted_by: String,
    /// A deploy rule on a repository with no deploy signal: a person chose to
    /// count "merged" as enough. Never set by CoderHelm.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fallback_merged: bool,
    /// Whether the rule was written to Jira as a "blocks" link:
    /// `written`, `not_written: <why>`, or empty when it was never tried.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub jira_sync: String,
}

impl Rule {
    /// The words the page and the tools use for the rule.
    pub fn text(&self) -> String {
        let obj = self.object_key.as_deref().unwrap_or("");
        match self.kind {
            RuleKind::StartAfter => format!(
                "{} starts after {obj} {}",
                self.subject_key,
                condition_words(self.condition.unwrap_or(Condition::Merged))
            ),
            RuleKind::DeployAfter => format!(
                "{} is held until {obj} is {}",
                self.subject_key,
                match self.condition.unwrap_or(Condition::InProduction) {
                    Condition::OnStaging => "on staging",
                    _ => "in production",
                }
            ),
            RuleKind::ParallelWith => format!("{} runs beside {obj}", self.subject_key),
            RuleKind::AfterSprintOut => {
                format!(
                    "{} goes after the rest of the sprint is out",
                    self.subject_key
                )
            }
        }
    }
}

fn condition_words(c: Condition) -> &'static str {
    match c {
        Condition::Merged => "merges",
        Condition::OnStaging => "is on staging",
        Condition::InProduction => "is in production",
    }
}

/// What a person (or a tool) asks for. Validated into a [`Rule`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Draft {
    pub subject_key: String,
    pub kind: Option<RuleKind>,
    #[serde(default)]
    pub object_key: Option<String>,
    #[serde(default)]
    pub condition: Option<Condition>,
    #[serde(default)]
    pub evidence: Vec<Evidence>,
    #[serde(default)]
    pub fallback_merged: bool,
}

/// Why a rule was refused. `message` is what the person is told.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuleError {
    BadKey(String),
    SameTicket(String),
    Missing(&'static str),
    Unexpected(&'static str),
    BadCondition(&'static str),
    Cycle(Vec<String>),
    TooMany,
    Conflict,
    NotFound,
    Store(String),
}

impl RuleError {
    pub fn message(&self) -> String {
        match self {
            RuleError::BadKey(k) => format!("\"{k}\" isn't a ticket key like ACME-12."),
            RuleError::SameTicket(k) => format!("{k} can't be ordered against itself."),
            RuleError::Missing(what) => format!("This rule needs {what}."),
            RuleError::Unexpected(what) => format!("This kind of rule takes no {what}."),
            RuleError::BadCondition(why) => (*why).to_string(),
            RuleError::Cycle(path) => format!(
                "That order can never be met: {}. Remove one of these first.",
                path.join(", which waits on ")
            ),
            RuleError::TooMany => format!(
                "This team already has {MAX_RULES} order rules. Remove some before adding more."
            ),
            RuleError::Conflict => {
                "Someone changed the order at the same moment. Try again.".to_string()
            }
            RuleError::NotFound => "There is no such rule.".to_string(),
            RuleError::Store(e) => format!("The order couldn't be saved: {e}"),
        }
    }

    /// The caller's mistake (400), not ours.
    pub fn is_refusal(&self) -> bool {
        !matches!(self, RuleError::Store(_) | RuleError::Conflict)
    }
}

// ── Keys ────────────────────────────────────────────────────────────────────

/// A ticket key in its one spelling, or `None`: a Jira key (`ACME-12`,
/// upper case), a CoderHelm key for an item with no ticket (`HELM-7`), or a
/// GitHub issue with its repository (`acme/web#12`, lower case), so two
/// repositories' issue 12 never meet. `GH-<n>` is how older runs record a
/// GitHub issue and is still read.
pub fn valid_key(raw: &str) -> Option<String> {
    if raw.contains('#') {
        let (repo, n) = crate::voyage::parse_github_key(raw)?;
        return crate::voyage::github_key(&repo, n);
    }
    let key = raw.trim().to_ascii_uppercase();
    let (project, number) = key.rsplit_once('-')?;
    let mut chars = project.chars();
    let project_ok = chars.next().is_some_and(|c| c.is_ascii_uppercase())
        && project.len() <= 20
        && chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_');
    let number_ok =
        !number.is_empty() && number.len() <= 9 && number.chars().all(|c| c.is_ascii_digit());
    (project_ok && number_ok).then_some(key)
}

/// The id of a rule: the same rule asked twice is the same row.
pub fn rule_id(source: Source, subject: &str, kind: RuleKind, object: &str, cond: &str) -> String {
    let mut h = Sha256::new();
    for part in [source.as_str(), subject, &format!("{kind:?}"), object, cond] {
        h.update(part.as_bytes());
        h.update([0]);
    }
    hex::encode(&h.finalize()[..8])
}

/// Validates a draft into a rule (not yet checked for cycles).
pub fn draft_to_rule(
    draft: &Draft,
    source: Source,
    binding: bool,
    created_by: &str,
    now: i64,
) -> Result<Rule, RuleError> {
    let subject = valid_key(&draft.subject_key)
        .ok_or_else(|| RuleError::BadKey(draft.subject_key.clone()))?;
    let kind = draft.kind.ok_or(RuleError::Missing("a kind"))?;
    let object = match (&draft.object_key, kind) {
        (Some(o), RuleKind::AfterSprintOut) if !o.trim().is_empty() => {
            return Err(RuleError::Unexpected("other ticket"))
        }
        (_, RuleKind::AfterSprintOut) => None,
        (Some(o), _) if !o.trim().is_empty() => {
            let o = valid_key(o).ok_or_else(|| RuleError::BadKey(o.clone()))?;
            if o == subject {
                return Err(RuleError::SameTicket(subject));
            }
            Some(o)
        }
        _ => return Err(RuleError::Missing("the ticket it is about")),
    };
    let condition = match kind {
        RuleKind::StartAfter => Some(draft.condition.unwrap_or(Condition::Merged)),
        RuleKind::DeployAfter => match draft.condition.unwrap_or(Condition::InProduction) {
            Condition::Merged => {
                return Err(RuleError::BadCondition(
                    "A deploy rule waits for a deploy: choose staging or production. To wait for a merge, use \"start after\".",
                ))
            }
            c => Some(c),
        },
        RuleKind::ParallelWith | RuleKind::AfterSprintOut => {
            if draft.condition.is_some() {
                return Err(RuleError::Unexpected("condition"));
            }
            None
        }
    };
    let cond_s = condition.map(|c| format!("{c:?}")).unwrap_or_default();
    Ok(Rule {
        id: rule_id(
            source,
            &subject,
            kind,
            object.as_deref().unwrap_or(""),
            &cond_s,
        ),
        subject_key: subject,
        kind,
        object_key: object,
        condition,
        source,
        binding,
        evidence: draft.evidence.clone(),
        created_by: created_by.to_string(),
        created_at: now,
        accepted_by: String::new(),
        fallback_merged: draft.fallback_merged && kind == RuleKind::DeployAfter,
        jira_sync: String::new(),
    })
}

// ── Cycles ──────────────────────────────────────────────────────────────────

/// What a ticket's work is waiting to reach.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Step {
    Start,
    Merge,
    Deploy,
}

type Node = (String, Step);

/// The edges "this cannot happen before that": inside a ticket a start comes
/// before its merge and its merge before its deploy; a start-after rule puts
/// the subject's start after the object's merge (or deploy); a deploy-after
/// rule holds the subject's merge until the object is deployed; after the
/// sprint is out, the subject's start waits on every other ticket's merge.
/// Parallel rules order nothing. Only binding rules are edges.
fn edges(rules: &[Rule], sprint: &[String]) -> BTreeMap<Node, BTreeSet<Node>> {
    let mut g: BTreeMap<Node, BTreeSet<Node>> = BTreeMap::new();
    let mut add = |from: Node, to: Node| {
        g.entry(from).or_default().insert(to);
    };
    let mut keys: BTreeSet<&str> = BTreeSet::new();
    for r in rules.iter().filter(|r| r.binding) {
        keys.insert(&r.subject_key);
        if let Some(o) = &r.object_key {
            keys.insert(o);
        }
    }
    for k in &keys {
        add((k.to_string(), Step::Merge), (k.to_string(), Step::Start));
        add((k.to_string(), Step::Deploy), (k.to_string(), Step::Merge));
    }
    for r in rules.iter().filter(|r| r.binding) {
        let s = r.subject_key.clone();
        match (r.kind, r.object_key.as_ref()) {
            (RuleKind::StartAfter, Some(o)) => {
                let step = match r.condition.unwrap_or(Condition::Merged) {
                    Condition::Merged => Step::Merge,
                    _ => Step::Deploy,
                };
                add((s.clone(), Step::Start), (o.clone(), step));
                add((s.clone(), Step::Merge), (s, Step::Start));
            }
            (RuleKind::DeployAfter, Some(o)) => {
                add((s.clone(), Step::Merge), (o.clone(), Step::Deploy));
            }
            (RuleKind::AfterSprintOut, _) => {
                for o in sprint.iter().filter(|o| **o != s) {
                    add((s.clone(), Step::Start), (o.clone(), Step::Merge));
                    add((o.clone(), Step::Merge), (o.clone(), Step::Start));
                }
            }
            _ => {}
        }
    }
    g
}

/// The loop a set of rules closes, as the tickets in it with what each waits
/// on, or `None`. The words: "ACME-3 starts after ACME-2 merges" and so on.
pub fn find_cycle(rules: &[Rule], sprint: &[String]) -> Option<Vec<String>> {
    let g = edges(rules, sprint);
    let mut done: BTreeSet<&Node> = BTreeSet::new();
    for start in g.keys() {
        let mut path: Vec<&Node> = Vec::new();
        if let Some(cyc) = walk(&g, start, &mut path, &mut done) {
            return Some(describe_cycle(&cyc, rules));
        }
    }
    None
}

/// Depth-first walk from `n`; the loop it finds, closed (first node last).
fn walk<'a>(
    g: &'a BTreeMap<Node, BTreeSet<Node>>,
    n: &'a Node,
    path: &mut Vec<&'a Node>,
    done: &mut BTreeSet<&'a Node>,
) -> Option<Vec<&'a Node>> {
    if done.contains(n) {
        return None;
    }
    if let Some(at) = path.iter().position(|p| *p == n) {
        let mut cyc: Vec<&Node> = path[at..].to_vec();
        cyc.push(n);
        return Some(cyc);
    }
    path.push(n);
    if let Some(next) = g.get(n) {
        for m in next {
            if let Some(c) = walk(g, m, path, done) {
                return Some(c);
            }
        }
    }
    path.pop();
    done.insert(n);
    None
}

/// The cycle as one sentence per ticket hop, ticket keys only (a start and
/// its own merge are one ticket).
fn describe_cycle(cycle: &[&Node], rules: &[Rule]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for w in cycle.windows(2) {
        let (a, b) = (w[0], w[1]);
        if a.0 == b.0 {
            continue;
        }
        let why = rules
            .iter()
            .filter(|r| r.binding)
            .find(|r| {
                r.subject_key == a.0
                    && (r.object_key.as_deref() == Some(b.0.as_str())
                        || r.kind == RuleKind::AfterSprintOut)
            })
            .map(|r| r.text())
            .unwrap_or_else(|| format!("{} waits on {}", a.0, b.0));
        out.push(why);
    }
    if out.is_empty() {
        out.push("these rules wait on each other".into());
    }
    out
}

// ── The store ───────────────────────────────────────────────────────────────

/// The team's rules and the version they were read at.
#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    pub rules: Vec<Rule>,
    pub version: u64,
}

#[async_trait::async_trait]
pub trait RuleStore: Send + Sync {
    /// Every rule of the team, read consistently.
    async fn read(&self, team: &str) -> Result<Snapshot, String>;
    /// Writes `put` rules and removes `remove` ids in one step, only if the
    /// version is still `expected`. `false`: someone wrote first.
    async fn write(
        &self,
        team: &str,
        expected: u64,
        put: &[Rule],
        remove: &[String],
    ) -> Result<bool, String>;
}

/// Adds a rule: validated, refused when it closes a loop, the same rule asked
/// twice is one rule. `sprint` is the keys of the sprint's items (for the
/// after-the-sprint rule's loops); empty when not known.
pub async fn add(
    store: &dyn RuleStore,
    team: &str,
    mut rule: Rule,
    sprint: &[String],
) -> Result<Rule, RuleError> {
    for _ in 0..4 {
        let snap = store.read(team).await.map_err(RuleError::Store)?;
        if let Some(same) = snap.rules.iter().find(|r| r.id == rule.id) {
            // Asked again: already there. A suggestion a person now adds
            // themselves becomes binding.
            if rule.binding && !same.binding {
                let mut upgraded = same.clone();
                upgraded.binding = true;
                upgraded.accepted_by = rule.created_by.clone();
                return write_checked(store, team, &snap, upgraded, sprint).await;
            }
            return Ok(same.clone());
        }
        if snap.rules.len() >= MAX_RULES {
            return Err(RuleError::TooMany);
        }
        match write_checked(store, team, &snap, rule.clone(), sprint).await {
            Err(RuleError::Conflict) => {
                // Read again: someone else wrote first.
                rule.created_at = rule.created_at.max(1);
                continue;
            }
            other => return other,
        }
    }
    Err(RuleError::Conflict)
}

async fn write_checked(
    store: &dyn RuleStore,
    team: &str,
    snap: &Snapshot,
    rule: Rule,
    sprint: &[String],
) -> Result<Rule, RuleError> {
    let mut all: Vec<Rule> = snap
        .rules
        .iter()
        .filter(|r| r.id != rule.id)
        .cloned()
        .collect();
    all.push(rule.clone());
    if rule.binding {
        if let Some(path) = find_cycle(&all, sprint) {
            return Err(RuleError::Cycle(path));
        }
    }
    match store
        .write(team, snap.version, std::slice::from_ref(&rule), &[])
        .await
    {
        Ok(true) => Ok(rule),
        Ok(false) => Err(RuleError::Conflict),
        Err(e) => Err(RuleError::Store(e)),
    }
}

/// Removes a rule. Returns the rule removed.
pub async fn remove(store: &dyn RuleStore, team: &str, id: &str) -> Result<Rule, RuleError> {
    for _ in 0..4 {
        let snap = store.read(team).await.map_err(RuleError::Store)?;
        let Some(found) = snap.rules.iter().find(|r| r.id == id).cloned() else {
            return Err(RuleError::NotFound);
        };
        match store
            .write(team, snap.version, &[], &[id.to_string()])
            .await
        {
            Ok(true) => return Ok(found),
            Ok(false) => continue,
            Err(e) => return Err(RuleError::Store(e)),
        }
    }
    Err(RuleError::Conflict)
}

/// What [`change_start`] did, so it can be taken back ([`undo_start`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StartChange {
    pub added: Option<Rule>,
    pub removed: Vec<Rule>,
}

/// Whether this rule can hold a ticket's first run back
/// ([`blockers`] at [`Gate::Start`]).
pub fn holds_start(r: &Rule) -> bool {
    r.binding
        && matches!(r.kind, RuleKind::StartAfter | RuleKind::AfterSprintOut)
        && !matches!(r.source, Source::Plan | Source::ChangeWait)
}

/// Changes when `subject` may start, in one write: the rules in `drop` go and
/// `after` is added. A refusal (a loop, a full store) changes nothing. Only
/// rules that hold the ticket's start are dropped; an id that is another
/// ticket's, or is gone already, is left alone. A rule that already says what
/// `after` says stays and nothing is added beside it.
pub async fn change_start(
    store: &dyn RuleStore,
    team: &str,
    subject: &str,
    after: Option<&Rule>,
    drop: &[String],
    sprint: &[String],
) -> Result<StartChange, RuleError> {
    for _ in 0..4 {
        let snap = store.read(team).await.map_err(RuleError::Store)?;
        let says_it = |r: &Rule| {
            after.is_some_and(|a| {
                holds_start(r)
                    && r.subject_key == a.subject_key
                    && r.kind == a.kind
                    && r.object_key == a.object_key
                    && r.condition == a.condition
            })
        };
        let removed: Vec<Rule> = snap
            .rules
            .iter()
            .filter(|r| {
                r.subject_key == subject && holds_start(r) && drop.contains(&r.id) && !says_it(r)
            })
            .cloned()
            .collect();
        let added = after.filter(|_| !snap.rules.iter().any(says_it)).cloned();
        if removed.is_empty() && added.is_none() {
            return Ok(StartChange::default());
        }
        let mut all: Vec<Rule> = snap
            .rules
            .iter()
            .filter(|r| !removed.iter().any(|g| g.id == r.id))
            .cloned()
            .collect();
        if let Some(a) = &added {
            all.retain(|r| r.id != a.id);
            if all.len() >= MAX_RULES {
                return Err(RuleError::TooMany);
            }
            all.push(a.clone());
            if let Some(path) = find_cycle(&all, sprint) {
                return Err(RuleError::Cycle(path));
            }
        }
        let put: Vec<Rule> = added.iter().cloned().collect();
        let ids: Vec<String> = removed.iter().map(|r| r.id.clone()).collect();
        match store.write(team, snap.version, &put, &ids).await {
            Ok(true) => return Ok(StartChange { added, removed }),
            Ok(false) => continue,
            Err(e) => return Err(RuleError::Store(e)),
        }
    }
    Err(RuleError::Conflict)
}

/// Takes a [`change_start`] back: what it added goes, what it removed returns
/// (except a rule someone's change since then would close a loop with).
pub async fn undo_start(
    store: &dyn RuleStore,
    team: &str,
    change: &StartChange,
    sprint: &[String],
) -> Result<(), RuleError> {
    if *change == StartChange::default() {
        return Ok(());
    }
    for _ in 0..4 {
        let snap = store.read(team).await.map_err(RuleError::Store)?;
        let gone: Vec<String> = change.added.iter().map(|r| r.id.clone()).collect();
        let mut all: Vec<Rule> = snap
            .rules
            .iter()
            .filter(|r| !gone.contains(&r.id))
            .cloned()
            .collect();
        let mut put: Vec<Rule> = Vec::new();
        for r in &change.removed {
            let mut trial = all.clone();
            trial.retain(|x| x.id != r.id);
            trial.push(r.clone());
            if find_cycle(&trial, sprint).is_none() {
                all = trial;
                put.push(r.clone());
            }
        }
        match store.write(team, snap.version, &put, &gone).await {
            Ok(true) => return Ok(()),
            Ok(false) => continue,
            Err(e) => return Err(RuleError::Store(e)),
        }
    }
    Err(RuleError::Conflict)
}

/// Replaces the rules of one source that a read of that source is the truth
/// for (plan tasks of one plan, Jira links): `keep` are the rules it says
/// exist now, and every stored rule of `source` for which `scope` is true and
/// that is not in `keep` is removed. Rules that would close a loop with the
/// binding rules already there are left out and returned.
pub async fn sync_source(
    store: &dyn RuleStore,
    team: &str,
    source: Source,
    scope: &(dyn Fn(&Rule) -> bool + Sync),
    keep: Vec<Rule>,
    sprint: &[String],
) -> Result<Vec<(Rule, RuleError)>, RuleError> {
    let mut refused: Vec<(Rule, RuleError)> = Vec::new();
    let mut conflicts = 0;
    // A change set larger than one write holds is applied in steps, each
    // read again after the last, so a first sync of a big sprint isn't lost.
    for _ in 0..MAX_SYNC_STEPS {
        let snap = store.read(team).await.map_err(RuleError::Store)?;
        let keep_ids: BTreeSet<&str> = keep.iter().map(|r| r.id.as_str()).collect();
        let stored: HashMap<&str, &Rule> = snap.rules.iter().map(|r| (r.id.as_str(), r)).collect();
        let mut remove: Vec<String> = snap
            .rules
            .iter()
            .filter(|r| r.source == source && scope(r) && !keep_ids.contains(r.id.as_str()))
            .map(|r| r.id.clone())
            .collect();
        let mut more = false;
        if remove.len() > WRITE_BATCH {
            remove.truncate(WRITE_BATCH);
            more = true;
        }
        let mut base: Vec<Rule> = snap
            .rules
            .iter()
            .filter(|r| !remove.contains(&r.id))
            .cloned()
            .collect();
        let mut put: Vec<Rule> = Vec::new();
        let mut step_refused: Vec<(Rule, RuleError)> = Vec::new();
        for r in &keep {
            if stored.get(r.id.as_str()).is_some_and(|s| *s == r) {
                continue;
            }
            // A rule already stored keeps its person-made fields (jira_sync,
            // accepted_by): only a changed rule is written again.
            let mut next = r.clone();
            if let Some(s) = stored.get(r.id.as_str()) {
                next.created_at = s.created_at;
                next.created_by = s.created_by.clone();
                next.jira_sync = s.jira_sync.clone();
                if *s == &next {
                    continue;
                }
            } else if base.len() + put.len() >= MAX_RULES {
                step_refused.push((next, RuleError::TooMany));
                continue;
            }
            if put.len() + remove.len() >= WRITE_BATCH {
                more = true;
                break;
            }
            let mut trial = base.clone();
            trial.retain(|x| x.id != next.id);
            trial.push(next.clone());
            if next.binding {
                if let Some(path) = find_cycle(&trial, sprint) {
                    step_refused.push((next, RuleError::Cycle(path)));
                    continue;
                }
            }
            base = trial;
            put.push(next);
        }
        for (rule, why) in step_refused {
            if !refused.iter().any(|(r, _)| r.id == rule.id) {
                refused.push((rule, why));
            }
        }
        if put.is_empty() && remove.is_empty() {
            return Ok(refused);
        }
        match store.write(team, snap.version, &put, &remove).await {
            Ok(true) if more => continue,
            Ok(true) => return Ok(refused),
            Ok(false) => {
                conflicts += 1;
                if conflicts >= 4 {
                    break;
                }
            }
            Err(e) => return Err(RuleError::Store(e)),
        }
    }
    Err(RuleError::Conflict)
}

/// The most rules one write changes (a transaction holds 100 items, and the
/// version guard is one of them).
pub const WRITE_BATCH: usize = 90;

/// Steps a sync may take: a team holds at most `MAX_RULES`, so this bounds it.
const MAX_SYNC_STEPS: usize = 64;

/// Marks a suggested rule as accepted by a person: it is binding from now on.
pub async fn accept(
    store: &dyn RuleStore,
    team: &str,
    mut proposed: Rule,
    by: &str,
    sprint: &[String],
) -> Result<Rule, RuleError> {
    proposed.binding = true;
    proposed.accepted_by = by.to_string();
    add(store, team, proposed, sprint).await
}

/// Records whether a rule was written to Jira as a link.
pub async fn set_jira_sync(
    store: &dyn RuleStore,
    team: &str,
    id: &str,
    value: &str,
) -> Result<(), RuleError> {
    for _ in 0..4 {
        let snap = store.read(team).await.map_err(RuleError::Store)?;
        let Some(mut r) = snap.rules.iter().find(|r| r.id == id).cloned() else {
            return Err(RuleError::NotFound);
        };
        if r.jira_sync == value {
            return Ok(());
        }
        r.jira_sync = value.to_string();
        match store.write(team, snap.version, &[r], &[]).await {
            Ok(true) => return Ok(()),
            Ok(false) => continue,
            Err(e) => return Err(RuleError::Store(e)),
        }
    }
    Err(RuleError::Conflict)
}

// ── Is a rule met? ──────────────────────────────────────────────────────────

/// Yes, no, or not known (and why). Unknown never counts as met.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", content = "reason", rename_all = "snake_case")]
pub enum Tri {
    Yes,
    No,
    Unknown(String),
}

impl Tri {
    pub fn is_yes(&self) -> bool {
        matches!(self, Tri::Yes)
    }
}

/// What is known about one ticket's work, for judging rules about it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemState {
    pub merged: Tri,
    pub on_staging: Tri,
    pub in_production: Tri,
    /// The ticket is finished for the sprint: deployed to production, or
    /// merged where deploys are not known, or done in Jira with no code.
    pub out: Tri,
}

impl ItemState {
    /// A ticket nothing is known about.
    pub fn unknown(why: &str) -> Self {
        let u = || Tri::Unknown(why.to_string());
        ItemState {
            merged: u(),
            on_staging: u(),
            in_production: u(),
            out: u(),
        }
    }
}

/// What the gate needs to judge rules.
pub struct Ctx<'a> {
    pub state_of: &'a dyn Fn(&str) -> ItemState,
    /// The keys of the sprint's items; `None` when the sprint isn't known.
    pub sprint: Option<&'a [String]>,
}

/// Whether one rule holds now.
pub fn evaluate(rule: &Rule, ctx: &Ctx) -> Tri {
    match rule.kind {
        RuleKind::ParallelWith => Tri::Yes,
        RuleKind::AfterSprintOut => {
            let Some(sprint) = ctx.sprint else {
                return Tri::Unknown("the sprint's tickets haven't been read yet".into());
            };
            let mut unknown: Option<String> = None;
            for k in sprint.iter().filter(|k| **k != rule.subject_key) {
                match (ctx.state_of)(k).out {
                    Tri::Yes => {}
                    Tri::No => return Tri::No,
                    Tri::Unknown(why) => unknown = unknown.or(Some(format!("{k}: {why}"))),
                }
            }
            unknown.map_or(Tri::Yes, Tri::Unknown)
        }
        RuleKind::StartAfter | RuleKind::DeployAfter => {
            let Some(o) = &rule.object_key else {
                return Tri::Unknown("the rule names no ticket".into());
            };
            let st = (ctx.state_of)(o);
            let cond = rule.condition.unwrap_or(match rule.kind {
                RuleKind::DeployAfter => Condition::InProduction,
                _ => Condition::Merged,
            });
            let wanted = match cond {
                Condition::Merged => st.merged.clone(),
                Condition::OnStaging => match (&st.on_staging, &st.in_production) {
                    (Tri::Yes, _) | (_, Tri::Yes) => Tri::Yes,
                    (Tri::Unknown(w), _) => Tri::Unknown(w.clone()),
                    _ => Tri::No,
                },
                Condition::InProduction => st.in_production.clone(),
            };
            match wanted {
                Tri::Unknown(_) if rule.fallback_merged && cond != Condition::Merged => st.merged,
                other => other,
            }
        }
    }
}

/// Which gate asks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gate {
    /// A run is about to start.
    Start,
    /// A pull request is about to be merged or put in the merge queue.
    Merge,
}

/// One binding rule that holds work back, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Blocker {
    pub rule_id: String,
    pub text: String,
    pub object_key: Option<String>,
    /// What it waits for, to follow "Waiting for" ([`waits_for`]).
    #[serde(default)]
    pub waits_for: String,
    pub met: Tri,
}

/// The binding rules of `subject` that hold the gate back now (not met, or
/// not known). Empty: the gate is open.
pub fn blockers(rules: &[Rule], subject: &str, gate: Gate, ctx: &Ctx) -> Vec<Blocker> {
    rules
        .iter()
        .filter(|r| r.binding && r.subject_key.eq_ignore_ascii_case(subject))
        // A plan's task and a run's wait for a change are held by their own
        // rows (the task stays "waiting", the run stays "awaiting_change")
        // until their release; the gate asks only about the rules that hold
        // work which is nothing yet.
        .filter(|r| !matches!(r.source, Source::Plan | Source::ChangeWait))
        .filter(|r| match gate {
            Gate::Start => holds_start(r),
            Gate::Merge => r.kind == RuleKind::DeployAfter,
        })
        .filter_map(|r| {
            let met = evaluate(r, ctx);
            (!met.is_yes()).then(|| Blocker {
                rule_id: r.id.clone(),
                text: blocker_text(r, &met),
                object_key: r.object_key.clone(),
                waits_for: waits_for(r),
                met,
            })
        })
        .collect()
}

/// What a start rule waits for, to follow "Waiting for": "ACME-9 to merge",
/// "ACME-9 to reach staging", "the rest of the sprint to be out".
pub fn waits_for(r: &Rule) -> String {
    match r.kind {
        RuleKind::AfterSprintOut => "the rest of the sprint to be out".to_string(),
        _ => format!(
            "{} to {}",
            r.object_key.as_deref().unwrap_or(""),
            match r.condition.unwrap_or(Condition::Merged) {
                Condition::Merged => "merge",
                Condition::OnStaging => "reach staging",
                Condition::InProduction => "reach production",
            }
        ),
    }
}

fn blocker_text(r: &Rule, met: &Tri) -> String {
    let base = match r.kind {
        RuleKind::StartAfter => format!("Waits on {}", waits_for(r)),
        RuleKind::DeployAfter => format!(
            "Held until {} is {}",
            r.object_key.as_deref().unwrap_or(""),
            match r.condition.unwrap_or(Condition::InProduction) {
                Condition::OnStaging => "on staging",
                _ => "in production",
            }
        ),
        RuleKind::AfterSprintOut => "Waits until the rest of the sprint is out".to_string(),
        RuleKind::ParallelWith => "Runs beside another ticket".to_string(),
    };
    match met {
        Tri::Unknown(why) => format!("{base} (not known: {why})"),
        _ => base,
    }
}

// ── The older orderings, read as rules ──────────────────────────────────────

/// The rules a plan's tasks say: a task waits on the task it depends on,
/// once both have opened their tickets. Read from the task rows alone, so
/// plans from before this store are covered. Ids are the plan's own
/// (`plan-<plan>-<task>`), so writing them again is the same row.
pub fn plan_rules(
    plan_id: &str,
    plan_title: &str,
    tasks: &[(String, String, String)],
    now: i64,
) -> Vec<Rule> {
    // (task_id, ticket key, depends_on task id)
    let ticket_of: HashMap<&str, &str> = tasks
        .iter()
        .filter(|(_, k, _)| !k.is_empty())
        .map(|(t, k, _)| (t.as_str(), k.as_str()))
        .collect();
    let mut out = Vec::new();
    for (task, key, dep) in tasks {
        let (Some(subject), Some(object)) = (
            valid_key(key),
            ticket_of.get(dep.as_str()).and_then(|k| valid_key(k)),
        ) else {
            continue;
        };
        if dep.is_empty() || subject == object {
            continue;
        }
        out.push(Rule {
            id: format!("plan-{plan_id}-{task}"),
            subject_key: subject.clone(),
            kind: RuleKind::StartAfter,
            object_key: Some(object.clone()),
            condition: Some(Condition::Merged),
            source: Source::Plan,
            binding: true,
            evidence: vec![Evidence {
                text: format!(
                    "The plan \"{}\" lists {subject}'s task as waiting on {object}'s task.",
                    plan_title.trim()
                ),
                ..Evidence::default()
            }],
            created_by: "plan".into(),
            created_at: now,
            accepted_by: String::new(),
            fallback_merged: false,
            jira_sync: String::new(),
        });
    }
    out
}

/// The rules a voyage's items say: one per dependency edge, `item` starts
/// after `dep` merges (or reaches staging or production), once both have a
/// key. Ids are `plan-<voyage>-<item>-<dep>`, so writing them again is the
/// same row, and the plan's own `plan-<plan>-<task>` rules never collide.
/// A dependency on another voyage's item (`<voyage>/<item>`) takes its key
/// from `other_keys`.
pub fn voyage_rules(
    voyage_id: &str,
    voyage_title: &str,
    items: &[crate::voyage::Item],
    other_keys: &(dyn Fn(&str) -> Option<String> + Sync),
    now: i64,
) -> Vec<Rule> {
    let key_of: HashMap<&str, &str> = items
        .iter()
        .filter(|i| !i.key.is_empty())
        .map(|i| (i.id.as_str(), i.key.as_str()))
        .collect();
    let mut out = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    for item in items {
        if item.state == crate::voyage::ItemState::Dropped {
            continue;
        }
        let Some(subject) = valid_key(&item.key) else {
            continue;
        };
        for dep in &item.depends_on {
            let object = key_of
                .get(dep.item.as_str())
                .map(|k| k.to_string())
                .or_else(|| {
                    dep.item
                        .contains('/')
                        .then(|| other_keys(&dep.item))
                        .flatten()
                })
                .and_then(|k| valid_key(&k));
            let Some(object) = object else {
                continue;
            };
            let id = format!("plan-{voyage_id}-{}-{}", item.id, dep.item);
            if object == subject || !seen.insert(id.clone()) {
                continue;
            }
            let why = if dep.why.trim().is_empty() {
                format!(
                    "The voyage \"{}\" lists {subject} as waiting on {object}.",
                    voyage_title.trim()
                )
            } else {
                format!(
                    "The voyage \"{}\" lists {subject} as waiting on {object}: {}",
                    voyage_title.trim(),
                    dep.why.trim()
                )
            };
            out.push(Rule {
                id,
                subject_key: subject.clone(),
                kind: RuleKind::StartAfter,
                object_key: Some(object),
                condition: Some(dep.condition),
                source: Source::Plan,
                binding: true,
                evidence: vec![Evidence {
                    text: why,
                    ..Evidence::default()
                }],
                created_by: "plan".into(),
                created_at: now,
                accepted_by: String::new(),
                fallback_merged: false,
                jira_sync: String::new(),
            });
        }
    }
    out
}

/// The rule a run's wait for another change says: the run's ticket starts
/// (goes on) after the change's ticket merges.
pub fn from_dependency(
    subject: &str,
    dep: &crate::change_wait::Dependency,
    now: i64,
) -> Option<Rule> {
    let subject = valid_key(subject)?;
    let object = valid_key(&dep.ticket)?;
    if subject == object {
        return None;
    }
    Some(Rule {
        id: format!("wait-{subject}-{object}"),
        subject_key: subject.clone(),
        kind: RuleKind::StartAfter,
        object_key: Some(object.clone()),
        condition: Some(Condition::Merged),
        source: Source::ChangeWait,
        binding: true,
        evidence: vec![Evidence {
            text: format!(
                "The plan for {subject} found that what it changes isn't there yet: {object} builds it."
            ),
            ..Evidence::default()
        }],
        created_by: "coderhelm".into(),
        created_at: now,
        accepted_by: String::new(),
        fallback_merged: false,
        jira_sync: String::new(),
    })
}

/// The Jira "blocks" link, read as a rule: `blocked` waits on `blocker`.
pub fn from_jira_link(blocker: &str, blocked: &str, now: i64) -> Option<Rule> {
    let object = valid_key(blocker)?;
    let subject = valid_key(blocked)?;
    if subject == object {
        return None;
    }
    Some(Rule {
        id: format!("jira-{subject}-{object}"),
        subject_key: subject.clone(),
        kind: RuleKind::StartAfter,
        object_key: Some(object.clone()),
        condition: Some(Condition::Merged),
        source: Source::JiraLink,
        binding: true,
        evidence: vec![Evidence {
            text: format!("Jira says {object} blocks {subject}."),
            ..Evidence::default()
        }],
        created_by: "jira".into(),
        created_at: now,
        accepted_by: String::new(),
        fallback_merged: false,
        jira_sync: "written".into(),
    })
}

/// The tasks of a plan that wait on `task_id` and start when its pull request
/// merges. This is the one definition of "a task waits on another" the merge
/// release uses ([`crate::plan_dependents::dependents_to_release`]).
///
/// A task (a voyage's item) can wait on several: it is released only when
/// every one of its waits holds, the merged task and every other task it
/// waits on merged. A wait for staging or production is never met by a
/// merge alone; the deploy that meets it releases the task.
pub fn released_by(tasks: &[crate::plan_dependents::Task], task_id: &str) -> Vec<String> {
    let merged =
        |id: &str| id == task_id || tasks.iter().any(|t| t.task_id == id && t.state == "merged");
    tasks
        .iter()
        .filter(|t| t.status == crate::plan_dependents::WAITING)
        .filter(|t| {
            let deps = t.waits();
            deps.iter().any(|(d, _)| d == task_id)
                && deps
                    .iter()
                    .all(|(d, c)| *c == Condition::Merged && merged(d))
        })
        .map(|t| t.task_id.clone())
        .collect()
}

// ── Storage ─────────────────────────────────────────────────────────────────

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// The settings table.
pub struct DynamoRules {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub settings_table: String,
}

fn err(e: impl std::error::Error + Send + Sync + 'static) -> String {
    aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string()
}

#[async_trait::async_trait]
impl RuleStore for DynamoRules {
    async fn read(&self, team: &str) -> Result<Snapshot, String> {
        // The version first: a rule written between the two reads leaves the
        // version behind the rules, which only makes a write retry.
        let ver = self
            .dynamo
            .get_item()
            .table_name(&self.settings_table)
            .key("pk", s(team))
            .key("sk", s(VERSION_SK))
            .consistent_read(true)
            .send()
            .await
            .map_err(err)?
            .item
            .and_then(|i| {
                i.get("v")
                    .and_then(|v| v.as_n().ok())
                    .and_then(|n| n.parse::<u64>().ok())
            })
            .unwrap_or(0);
        let (items, more) = crate::paged::all_pages(
            |start| {
                let q = self
                    .dynamo
                    .query()
                    .table_name(&self.settings_table)
                    .consistent_read(true)
                    .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
                    .expression_attribute_values(":pk", s(team))
                    .expression_attribute_values(":p", s(SK_PREFIX))
                    .set_exclusive_start_key(start);
                async move {
                    let out = q.send().await.map_err(err)?;
                    Ok::<_, String>((out.items.unwrap_or_default(), out.last_evaluated_key))
                }
            },
            20,
        )
        .await?;
        if more {
            return Err(format!("{team}: too many order rules to read"));
        }
        let rules = items
            .iter()
            .filter_map(|i| {
                i.get("doc")
                    .and_then(|d| d.as_s().ok())
                    .and_then(|d| serde_json::from_str::<Rule>(d).ok())
            })
            .collect();
        Ok(Snapshot {
            rules,
            version: ver,
        })
    }

    async fn write(
        &self,
        team: &str,
        expected: u64,
        put: &[Rule],
        remove: &[String],
    ) -> Result<bool, String> {
        if put.is_empty() && remove.is_empty() {
            return Ok(true);
        }
        let mut items: Vec<TransactWriteItem> = Vec::new();
        // The guard first: any other write since the read fails the whole step.
        let guard = Update::builder()
            .table_name(&self.settings_table)
            .key("pk", s(team))
            .key("sk", s(VERSION_SK))
            .update_expression("SET v = :next")
            .expression_attribute_values(":next", AttributeValue::N((expected + 1).to_string()));
        let guard = if expected == 0 {
            guard.condition_expression("attribute_not_exists(v)")
        } else {
            guard
                .condition_expression("v = :cur")
                .expression_attribute_values(":cur", AttributeValue::N(expected.to_string()))
        };
        items.push(
            TransactWriteItem::builder()
                .update(guard.build().map_err(|e| e.to_string())?)
                .build(),
        );
        for r in put {
            let doc = serde_json::to_string(r).map_err(|e| e.to_string())?;
            let p = Put::builder()
                .table_name(&self.settings_table)
                .item("pk", s(team))
                .item("sk", s(&format!("{SK_PREFIX}{}", r.id)))
                .item("doc", s(&doc))
                .item("subject", s(&r.subject_key))
                .item("record_type", s("order_rule"))
                .build()
                .map_err(|e| e.to_string())?;
            items.push(TransactWriteItem::builder().put(p).build());
        }
        for id in remove {
            let d = Delete::builder()
                .table_name(&self.settings_table)
                .key("pk", s(team))
                .key("sk", s(&format!("{SK_PREFIX}{id}")))
                .build()
                .map_err(|e| e.to_string())?;
            items.push(TransactWriteItem::builder().delete(d).build());
        }
        // A transaction holds 100 items; the guard is one of them.
        if items.len() > 100 {
            return Err("too many rule changes at once".into());
        }
        match self
            .dynamo
            .transact_write_items()
            .set_transact_items(Some(items))
            .send()
            .await
        {
            Ok(_) => Ok(true),
            Err(e)
                if e.as_service_error()
                    .is_some_and(|x| x.is_transaction_canceled_exception()) =>
            {
                Ok(false)
            }
            Err(e) => Err(err(e)),
        }
    }
}

type TeamRules = (u64, BTreeMap<String, Rule>);

/// Rules in memory (tests).
#[derive(Default)]
pub struct MemoryRules {
    inner: Mutex<HashMap<String, TeamRules>>,
}

impl MemoryRules {
    pub fn all(&self, team: &str) -> Vec<Rule> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(team)
            .map(|(_, m)| m.values().cloned().collect())
            .unwrap_or_default()
    }
}

#[async_trait::async_trait]
impl RuleStore for MemoryRules {
    async fn read(&self, team: &str) -> Result<Snapshot, String> {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(match g.get(team) {
            Some((v, m)) => Snapshot {
                rules: m.values().cloned().collect(),
                version: *v,
            },
            None => Snapshot::default(),
        })
    }

    async fn write(
        &self,
        team: &str,
        expected: u64,
        put: &[Rule],
        remove: &[String],
    ) -> Result<bool, String> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let e = g.entry(team.to_string()).or_default();
        if e.0 != expected {
            return Ok(false);
        }
        e.0 += 1;
        for id in remove {
            e.1.remove(id);
        }
        for r in put {
            e.1.insert(r.id.clone(), r.clone());
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: &str = "TEAM#acme";

    fn draft(subject: &str, kind: RuleKind, object: Option<&str>) -> Draft {
        Draft {
            subject_key: subject.into(),
            kind: Some(kind),
            object_key: object.map(str::to_string),
            ..Draft::default()
        }
    }

    fn person(d: &Draft) -> Rule {
        draft_to_rule(d, Source::Person, true, "ana", 1_000).unwrap()
    }

    #[tokio::test]
    async fn the_same_rule_twice_is_one_rule() {
        let store = MemoryRules::default();
        let r = person(&draft("acme-2", RuleKind::StartAfter, Some("ACME-1")));
        let a = add(&store, T, r.clone(), &[]).await.unwrap();
        let b = add(&store, T, r, &[]).await.unwrap();
        assert_eq!(a.id, b.id);
        assert_eq!(store.all(T).len(), 1);
        assert_eq!(a.subject_key, "ACME-2", "keys are upper case");
        assert_eq!(a.condition, Some(Condition::Merged));
    }

    #[tokio::test]
    async fn a_loop_is_refused_with_the_tickets_in_it() {
        let store = MemoryRules::default();
        add(
            &store,
            T,
            person(&draft("ACME-2", RuleKind::StartAfter, Some("ACME-1"))),
            &[],
        )
        .await
        .unwrap();
        add(
            &store,
            T,
            person(&draft("ACME-3", RuleKind::StartAfter, Some("ACME-2"))),
            &[],
        )
        .await
        .unwrap();
        let e = add(
            &store,
            T,
            person(&draft("ACME-1", RuleKind::StartAfter, Some("ACME-3"))),
            &[],
        )
        .await
        .unwrap_err();
        let RuleError::Cycle(path) = &e else {
            panic!("{e:?}")
        };
        assert!(path.iter().any(|p| p.contains("ACME-1")), "{path:?}");
        assert!(e.message().contains("can never be met"), "{}", e.message());
        assert_eq!(store.all(T).len(), 2, "the refused rule was not written");
    }

    #[tokio::test]
    async fn a_start_and_a_deploy_rule_that_wait_on_each_other_are_a_loop() {
        // B starts after A merges; A's merge waits for B to be deployed.
        let store = MemoryRules::default();
        add(
            &store,
            T,
            person(&draft("ACME-2", RuleKind::StartAfter, Some("ACME-1"))),
            &[],
        )
        .await
        .unwrap();
        let e = add(
            &store,
            T,
            person(&draft("ACME-1", RuleKind::DeployAfter, Some("ACME-2"))),
            &[],
        )
        .await
        .unwrap_err();
        assert!(matches!(e, RuleError::Cycle(_)), "{e:?}");
        // Without the first rule the deploy rule is fine.
        let store = MemoryRules::default();
        add(
            &store,
            T,
            person(&draft("ACME-1", RuleKind::DeployAfter, Some("ACME-2"))),
            &[],
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn after_the_sprint_loops_through_the_whole_sprint() {
        let store = MemoryRules::default();
        let sprint: Vec<String> = ["ACME-1", "ACME-2", "ACME-3"].map(String::from).to_vec();
        add(
            &store,
            T,
            person(&draft("ACME-3", RuleKind::AfterSprintOut, None)),
            &sprint,
        )
        .await
        .unwrap();
        // ACME-1 starting after ACME-3 would wait on a ticket that waits on it.
        let e = add(
            &store,
            T,
            person(&draft("ACME-1", RuleKind::StartAfter, Some("ACME-3"))),
            &sprint,
        )
        .await
        .unwrap_err();
        assert!(matches!(e, RuleError::Cycle(_)), "{e:?}");
        // Two tickets each going after the rest of the sprint is a loop too.
        let e = add(
            &store,
            T,
            person(&draft("ACME-2", RuleKind::AfterSprintOut, None)),
            &sprint,
        )
        .await
        .unwrap_err();
        assert!(matches!(e, RuleError::Cycle(_)), "{e:?}");
    }

    #[tokio::test]
    async fn a_suggestion_is_not_an_edge_until_it_is_accepted() {
        let store = MemoryRules::default();
        add(
            &store,
            T,
            person(&draft("ACME-2", RuleKind::StartAfter, Some("ACME-1"))),
            &[],
        )
        .await
        .unwrap();
        let suggested = draft_to_rule(
            &draft("ACME-1", RuleKind::StartAfter, Some("ACME-2")),
            Source::CoderhelmSuggested,
            false,
            "coderhelm",
            2_000,
        )
        .unwrap();
        // Stored, but it orders nothing.
        add(&store, T, suggested.clone(), &[]).await.unwrap();
        assert!(
            !store
                .all(T)
                .iter()
                .find(|r| r.id == suggested.id)
                .unwrap()
                .binding
        );
        // Accepting it would close a loop: refused, and it stays a suggestion.
        let e = accept(&store, T, suggested, "ana", &[]).await.unwrap_err();
        assert!(matches!(e, RuleError::Cycle(_)), "{e:?}");
    }

    #[test]
    fn drafts_are_validated() {
        let bad = |d: Draft| draft_to_rule(&d, Source::Person, true, "ana", 0).unwrap_err();
        assert!(matches!(
            bad(draft("nope", RuleKind::StartAfter, Some("ACME-1"))),
            RuleError::BadKey(_)
        ));
        assert!(matches!(
            bad(draft("ACME-1", RuleKind::StartAfter, Some("ACME-1"))),
            RuleError::SameTicket(_)
        ));
        assert!(matches!(
            bad(draft("ACME-1", RuleKind::StartAfter, None)),
            RuleError::Missing(_)
        ));
        assert!(matches!(
            bad(draft("ACME-1", RuleKind::AfterSprintOut, Some("ACME-2"))),
            RuleError::Unexpected(_)
        ));
        let mut d = draft("ACME-1", RuleKind::DeployAfter, Some("ACME-2"));
        d.condition = Some(Condition::Merged);
        assert!(matches!(bad(d), RuleError::BadCondition(_)));
        let ok = person(&draft("ACME-1", RuleKind::DeployAfter, Some("ACME-2")));
        assert_eq!(ok.condition, Some(Condition::InProduction));
        assert!(RuleError::Cycle(vec![]).is_refusal());
        assert!(!RuleError::Store("x".into()).is_refusal());
    }

    fn states(list: &[(&str, ItemState)]) -> impl Fn(&str) -> ItemState {
        let m: HashMap<String, ItemState> = list
            .iter()
            .map(|(k, s)| (k.to_string(), s.clone()))
            .collect();
        move |k| {
            m.get(k)
                .cloned()
                .unwrap_or_else(|| ItemState::unknown("not read"))
        }
    }

    fn merged_not_deployed() -> ItemState {
        ItemState {
            merged: Tri::Yes,
            on_staging: Tri::No,
            in_production: Tri::No,
            out: Tri::No,
        }
    }

    #[test]
    fn a_start_rule_holds_until_the_object_merges() {
        let r = person(&draft("ACME-2", RuleKind::StartAfter, Some("ACME-1")));
        let open = ItemState {
            merged: Tri::No,
            ..merged_not_deployed()
        };
        let st = states(&[("ACME-1", open)]);
        let ctx = Ctx {
            state_of: &st,
            sprint: None,
        };
        let held = blockers(std::slice::from_ref(&r), "ACME-2", Gate::Start, &ctx);
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].text, "Waits on ACME-1 to merge");
        // The merge gate is not asked about a start rule.
        assert!(blockers(std::slice::from_ref(&r), "ACME-2", Gate::Merge, &ctx).is_empty());
        let st = states(&[("ACME-1", merged_not_deployed())]);
        let ctx = Ctx {
            state_of: &st,
            sprint: None,
        };
        assert!(blockers(std::slice::from_ref(&r), "ACME-2", Gate::Start, &ctx).is_empty());
    }

    #[test]
    fn a_deploy_rule_with_no_deploy_signal_stays_unknown_unless_a_person_chose_merged() {
        let mut d = draft("ACME-2", RuleKind::DeployAfter, Some("ACME-1"));
        let r = person(&d);
        let unknown = ItemState {
            merged: Tri::Yes,
            on_staging: Tri::Unknown("no deploy signal for acme/web".into()),
            in_production: Tri::Unknown("no deploy signal for acme/web".into()),
            out: Tri::Yes,
        };
        let st = states(&[("ACME-1", unknown)]);
        let ctx = Ctx {
            state_of: &st,
            sprint: None,
        };
        let held = blockers(std::slice::from_ref(&r), "ACME-2", Gate::Merge, &ctx);
        assert_eq!(held.len(), 1);
        assert!(
            held[0].text.contains("not known: no deploy signal"),
            "{}",
            held[0].text
        );
        d.fallback_merged = true;
        let chosen = person(&d);
        assert!(blockers(std::slice::from_ref(&chosen), "ACME-2", Gate::Merge, &ctx).is_empty());
        // A known "no" is never turned into a yes by the fallback.
        let st = states(&[("ACME-1", merged_not_deployed())]);
        let ctx = Ctx {
            state_of: &st,
            sprint: None,
        };
        assert_eq!(
            blockers(std::slice::from_ref(&chosen), "ACME-2", Gate::Merge, &ctx).len(),
            1
        );
    }

    #[test]
    fn staging_is_met_by_production_too() {
        let mut d = draft("ACME-2", RuleKind::DeployAfter, Some("ACME-1"));
        d.condition = Some(Condition::OnStaging);
        let r = person(&d);
        let prod = ItemState {
            merged: Tri::Yes,
            on_staging: Tri::No,
            in_production: Tri::Yes,
            out: Tri::Yes,
        };
        let st = states(&[("ACME-1", prod)]);
        let ctx = Ctx {
            state_of: &st,
            sprint: None,
        };
        assert!(blockers(std::slice::from_ref(&r), "ACME-2", Gate::Merge, &ctx).is_empty());
    }

    #[test]
    fn after_the_sprint_waits_for_every_other_ticket_and_says_when_it_cannot_tell() {
        let r = person(&draft("ACME-9", RuleKind::AfterSprintOut, None));
        let out = ItemState {
            out: Tri::Yes,
            ..merged_not_deployed()
        };
        let sprint: Vec<String> = ["ACME-1", "ACME-2", "ACME-9"].map(String::from).to_vec();
        let st = states(&[("ACME-1", out.clone()), ("ACME-2", merged_not_deployed())]);
        let ctx = Ctx {
            state_of: &st,
            sprint: Some(&sprint),
        };
        assert_eq!(
            blockers(std::slice::from_ref(&r), "ACME-9", Gate::Start, &ctx).len(),
            1
        );
        let st = states(&[("ACME-1", out.clone()), ("ACME-2", out)]);
        let ctx = Ctx {
            state_of: &st,
            sprint: Some(&sprint),
        };
        assert!(blockers(std::slice::from_ref(&r), "ACME-9", Gate::Start, &ctx).is_empty());
        // The sprint was never read: held, and it says why.
        let ctx = Ctx {
            state_of: &st,
            sprint: None,
        };
        let held = blockers(std::slice::from_ref(&r), "ACME-9", Gate::Start, &ctx);
        assert!(matches!(held[0].met, Tri::Unknown(_)));
    }

    #[test]
    fn a_suggestion_never_holds_work() {
        let mut r = person(&draft("ACME-2", RuleKind::StartAfter, Some("ACME-1")));
        r.binding = false;
        r.source = Source::CoderhelmSuggested;
        let st = states(&[]);
        let ctx = Ctx {
            state_of: &st,
            sprint: None,
        };
        assert!(blockers(std::slice::from_ref(&r), "ACME-2", Gate::Start, &ctx).is_empty());
    }

    #[test]
    fn plan_tasks_read_as_rules_only_once_both_have_tickets() {
        let tasks = vec![
            ("t1".to_string(), "ACME-1".to_string(), String::new()),
            ("t2".to_string(), "ACME-2".to_string(), "t1".to_string()),
            ("t3".to_string(), String::new(), "t1".to_string()),
            ("t4".to_string(), "ACME-4".to_string(), "t3".to_string()),
        ];
        let rules = plan_rules("p1", "Delivery windows", &tasks, 5);
        assert_eq!(rules.len(), 1);
        assert_eq!(rules[0].id, "plan-p1-t2");
        assert_eq!(rules[0].subject_key, "ACME-2");
        assert_eq!(rules[0].object_key.as_deref(), Some("ACME-1"));
        assert_eq!(rules[0].source, Source::Plan);
        assert!(rules[0].binding);
    }

    #[test]
    fn a_wait_and_a_jira_link_read_as_rules() {
        let dep = crate::change_wait::Dependency {
            ticket: "ACME-1".into(),
            ..Default::default()
        };
        let r = from_dependency("acme-7", &dep, 9).unwrap();
        assert_eq!(r.source, Source::ChangeWait);
        assert_eq!(
            (r.subject_key.as_str(), r.object_key.as_deref()),
            ("ACME-7", Some("ACME-1"))
        );
        assert!(
            from_dependency("ACME-1", &dep, 9).is_none(),
            "a ticket never waits on itself"
        );
        let j = from_jira_link("ACME-1", "ACME-7", 9).unwrap();
        assert_eq!(j.source, Source::JiraLink);
        assert_eq!(j.jira_sync, "written");
    }

    #[test]
    fn the_merge_release_reads_waiting_tasks_through_the_rules_module() {
        use crate::plan_dependents::Task;
        let t = |id: &str, status: &str, dep: &str| Task {
            task_id: id.into(),
            status: status.into(),
            depends_on: dep.into(),
            ..Task::default()
        };
        let tasks = vec![
            t("a", "done", ""),
            t("b", "waiting", "a"),
            t("c", "waiting", "b"),
            t("d", "running", "a"),
        ];
        assert_eq!(released_by(&tasks, "a"), vec!["b".to_string()]);
    }

    /// A store that refuses a write of more than a transaction holds, as the
    /// real one does.
    struct Capped(MemoryRules);

    #[async_trait::async_trait]
    impl RuleStore for Capped {
        async fn read(&self, team: &str) -> Result<Snapshot, String> {
            self.0.read(team).await
        }
        async fn write(
            &self,
            team: &str,
            expected: u64,
            put: &[Rule],
            remove: &[String],
        ) -> Result<bool, String> {
            if put.len() + remove.len() + 1 > 100 {
                return Err("too many rule changes at once".into());
            }
            self.0.write(team, expected, put, remove).await
        }
    }

    #[tokio::test]
    async fn a_sync_of_more_than_one_write_holds_is_applied_in_steps() {
        let store = Capped(MemoryRules::default());
        // 250 Jira-style links: each ticket starts after the one before.
        let keep: Vec<Rule> = (1..=250)
            .map(|n| {
                person(&draft(
                    &format!("ACME-{}", n + 1),
                    RuleKind::StartAfter,
                    Some(&format!("ACME-{n}")),
                ))
            })
            .map(|mut r| {
                r.source = Source::JiraLink;
                r
            })
            .collect();
        let scope = |r: &Rule| r.source == Source::JiraLink;
        let refused = sync_source(&store, T, Source::JiraLink, &scope, keep.clone(), &[])
            .await
            .unwrap();
        assert!(refused.is_empty());
        assert_eq!(store.0.all(T).len(), 250, "none were lost");
        // The links go away in steps too, a person's own rule staying.
        let mine = person(&draft("ACME-900", RuleKind::StartAfter, Some("ACME-899")));
        add(&store, T, mine.clone(), &[]).await.unwrap();
        let refused = sync_source(&store, T, Source::JiraLink, &scope, Vec::new(), &[])
            .await
            .unwrap();
        assert!(refused.is_empty());
        let left = store.0.all(T);
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].id, mine.id);
    }

    #[tokio::test]
    async fn syncing_a_source_adds_changes_and_removes_only_its_own() {
        let store = MemoryRules::default();
        let mine = person(&draft("ACME-5", RuleKind::StartAfter, Some("ACME-4")));
        add(&store, T, mine.clone(), &[]).await.unwrap();
        let tasks = vec![
            ("t1".to_string(), "ACME-1".to_string(), String::new()),
            ("t2".to_string(), "ACME-2".to_string(), "t1".to_string()),
        ];
        let keep = plan_rules("p1", "Plan", &tasks, 1);
        let scope = |r: &Rule| r.id.starts_with("plan-p1-");
        let refused = sync_source(&store, T, Source::Plan, &scope, keep, &[])
            .await
            .unwrap();
        assert!(refused.is_empty());
        assert_eq!(store.all(T).len(), 2);
        // The plan drops the dependency: its rule goes, the person's stays.
        let refused = sync_source(&store, T, Source::Plan, &scope, Vec::new(), &[])
            .await
            .unwrap();
        assert!(refused.is_empty());
        let left = store.all(T);
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].id, mine.id);
    }

    #[tokio::test]
    async fn a_plan_rule_that_would_close_a_loop_with_a_persons_rule_is_left_out() {
        let store = MemoryRules::default();
        add(
            &store,
            T,
            person(&draft("ACME-1", RuleKind::StartAfter, Some("ACME-2"))),
            &[],
        )
        .await
        .unwrap();
        let tasks = vec![
            ("t1".to_string(), "ACME-1".to_string(), String::new()),
            ("t2".to_string(), "ACME-2".to_string(), "t1".to_string()),
        ];
        let keep = plan_rules("p1", "Plan", &tasks, 1);
        let scope = |r: &Rule| r.id.starts_with("plan-p1-");
        let refused = sync_source(&store, T, Source::Plan, &scope, keep, &[])
            .await
            .unwrap();
        assert_eq!(refused.len(), 1);
        assert!(matches!(refused[0].1, RuleError::Cycle(_)));
        assert_eq!(
            store.all(T).len(),
            1,
            "the person's rule stands; the plan's own waiting is unchanged"
        );
    }

    #[tokio::test]
    async fn teams_never_see_each_others_rules() {
        let store = MemoryRules::default();
        add(
            &store,
            "TEAM#a",
            person(&draft("ACME-2", RuleKind::StartAfter, Some("ACME-1"))),
            &[],
        )
        .await
        .unwrap();
        assert!(store.read("TEAM#b").await.unwrap().rules.is_empty());
        // The same keys in another team do not form a loop with the first.
        add(
            &store,
            "TEAM#b",
            person(&draft("ACME-1", RuleKind::StartAfter, Some("ACME-2"))),
            &[],
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_stale_write_is_refused_and_retried() {
        let store = MemoryRules::default();
        let snap = store.read(T).await.unwrap();
        let a = person(&draft("ACME-2", RuleKind::StartAfter, Some("ACME-1")));
        assert!(store.write(T, snap.version, &[a], &[]).await.unwrap());
        let b = person(&draft("ACME-3", RuleKind::StartAfter, Some("ACME-2")));
        assert!(
            !store.write(T, snap.version, &[b], &[]).await.unwrap(),
            "the version moved"
        );
    }

    #[tokio::test]
    async fn removing_a_rule_returns_it() {
        let store = MemoryRules::default();
        let r = add(
            &store,
            T,
            person(&draft("ACME-2", RuleKind::StartAfter, Some("ACME-1"))),
            &[],
        )
        .await
        .unwrap();
        let gone = remove(&store, T, &r.id).await.unwrap();
        assert_eq!(gone.id, r.id);
        assert_eq!(
            remove(&store, T, &r.id).await.unwrap_err(),
            RuleError::NotFound
        );
    }

    #[tokio::test]
    async fn when_a_ticket_starts_is_changed_in_one_write_and_can_be_taken_back() {
        let store = MemoryRules::default();
        let old = person(&draft("ACME-12", RuleKind::StartAfter, Some("ACME-7")));
        let other = person(&draft("ACME-20", RuleKind::StartAfter, Some("ACME-7")));
        add(&store, T, old.clone(), &[]).await.unwrap();
        add(&store, T, other.clone(), &[]).await.unwrap();
        let new = person(&draft("ACME-12", RuleKind::StartAfter, Some("ACME-9")));
        // Another ticket's rule is never dropped, even when it is asked.
        let drop = [old.id.clone(), other.id.clone(), "gone".to_string()];
        let change = change_start(&store, T, "ACME-12", Some(&new), &drop, &[])
            .await
            .unwrap();
        assert_eq!(change.added.as_ref().map(|r| &r.id), Some(&new.id));
        assert_eq!(change.removed, vec![old.clone()]);
        let ids =
            |s: &MemoryRules| -> BTreeSet<String> { s.all(T).into_iter().map(|r| r.id).collect() };
        assert_eq!(ids(&store), [new.id.clone(), other.id.clone()].into());
        // The same thing asked again adds nothing beside it, whoever wrote it.
        let again = change_start(&store, T, "ACME-12", Some(&new), &[], &[])
            .await
            .unwrap();
        assert_eq!(again, StartChange::default());
        undo_start(&store, T, &change, &[]).await.unwrap();
        assert_eq!(ids(&store), [old.id, other.id].into());
    }

    #[tokio::test]
    async fn a_start_change_that_closes_a_loop_changes_nothing() {
        let store = MemoryRules::default();
        let old = person(&draft("ACME-12", RuleKind::StartAfter, Some("ACME-7")));
        let back = person(&draft("ACME-9", RuleKind::StartAfter, Some("ACME-12")));
        add(&store, T, old.clone(), &[]).await.unwrap();
        add(&store, T, back, &[]).await.unwrap();
        let new = person(&draft("ACME-12", RuleKind::StartAfter, Some("ACME-9")));
        let before = store.all(T);
        let e = change_start(&store, T, "ACME-12", Some(&new), &[old.id], &[])
            .await
            .unwrap_err();
        assert!(matches!(e, RuleError::Cycle(_)), "{e:?}");
        assert_eq!(store.all(T), before, "the old rule still holds");
    }

    #[tokio::test]
    async fn a_plans_order_is_not_dropped_by_a_start_change() {
        let store = MemoryRules::default();
        let tasks = vec![
            ("t1".to_string(), "ACME-1".to_string(), String::new()),
            ("t2".to_string(), "ACME-2".to_string(), "t1".to_string()),
        ];
        let plan = plan_rules("p1", "Plan", &tasks, 1).remove(0);
        add(&store, T, plan.clone(), &[]).await.unwrap();
        let change = change_start(&store, T, "ACME-2", None, &[plan.id], &[])
            .await
            .unwrap();
        assert_eq!(change, StartChange::default());
        assert_eq!(store.all(T).len(), 1);
    }
}
