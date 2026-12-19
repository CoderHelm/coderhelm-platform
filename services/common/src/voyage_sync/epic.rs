//! Two-way sync between a voyage and a Jira epic (pure).
//!
//! The epic's children are the voyage's items: one item per child issue
//! (sub-tasks stay with their stories and are not items). What a full read
//! of the epic ([`EpicView`]) or one forwarded event (a partial view) means
//! for the voyage is decided here, as an [`Outcome`] the caller writes:
//! changed and new items, the decisions log lines, needs-you cards, the
//! conflicts shown on the voyage, writes to Jira, and the new snapshots.
//!
//! Who owns what (see `docs/content/voyages.md`):
//!
//! - Jira owns what people write and arrange there: the summary, the
//!   description, the assignee, the rank, the estimate, and which issues
//!   are in the epic. A change there is applied here; an edit that adds
//!   scope is proposed, never applied silently; a change to an item that is
//!   running waits for a person instead of changing the run.
//! - CoderHelm owns run state and its links: whether an item is running,
//!   in review or merged, and the "blocks" links it made for the order. A
//!   status moved by hand in Jira never stops or starts a run on its own.
//! - When both sides changed the same field since they last matched, the
//!   owner's value stands at once and the clash is shown with "Keep Jira's"
//!   and "Keep CoderHelm's". Under "Ask each time" nothing is applied until
//!   a person picks.
//!
//! The sync never deletes anything on either side: an issue that leaves
//! the epic drops its item (merged code stays), an item dropped here gets a
//! comment there, and the epic deleted in Jira only unlinks the voyage.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::voyage::{
    ConflictRule, Dep, Item, ItemState, NeedsYou, QuestionOption, Size, SyncConflict, SyncState,
    TicketLink, Voyage,
};

use super::plan;
use super::store::Snapshot;
use super::{loose, text_hash};

/// The most children one read takes in (ten pages of 100).
pub const MAX_CHILDREN: usize = 1000;

/// The snapshot key the epic itself is kept under.
pub const EPIC_SNAP: &str = super::PARENT;

/// One child issue of the epic, as the app reads it.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Child {
    pub key: String,
    pub summary: String,
    /// The description as plain text.
    pub description: String,
    pub status: String,
    /// `new`, `indeterminate` or `done`.
    pub category: String,
    /// "Done", "Won't Do", "Duplicate"... or empty.
    pub resolution: String,
    pub assignee: String,
    pub assignee_account: String,
    pub issue_type: String,
    /// Jira's hierarchy level: 1 epic, 0 standard, -1 sub-task.
    pub hierarchy: i32,
    /// The parent's key (the epic, for a child).
    pub parent: String,
    /// The rank (lexical order), when the site has the field.
    pub rank: String,
    /// Story points, when the site has the field and it is set.
    pub points: Option<f64>,
    /// Keys of issues that block this one ("is blocked by").
    pub blocked_by: Vec<String>,
}

impl Child {
    /// Not a story-level issue: an epic or a sub-task can't be an item.
    pub fn wrong_level(&self) -> bool {
        self.hierarchy != 0
    }
    /// Done with a resolution that says the work wasn't done.
    pub fn wont_do(&self) -> bool {
        self.category == "done" && says_wont_do(&format!("{} {}", self.resolution, self.status))
    }
    fn points_text(&self) -> Option<String> {
        self.points.map(|p| format!("{p}"))
    }
}

/// A resolution or status that says the work wasn't done.
fn says_wont_do(text: &str) -> bool {
    let r = loose(text);
    [
        "won t",
        "wont",
        "duplicate",
        "cannot reproduce",
        "declined",
        "cancel",
        "rejected",
        "obsolete",
    ]
    .iter()
    .any(|w| r.contains(w))
}

/// The epic itself.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct EpicInfo {
    pub key: String,
    pub summary: String,
    pub status: String,
    pub category: String,
    pub project: String,
    /// `next-gen` (team-managed) or `classic` (company-managed).
    pub style: String,
    pub archived: bool,
}

/// What became of an issue an item had that is no longer among the
/// children.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Gone {
    pub key: String,
    /// Jira answered that it doesn't exist.
    pub deleted: bool,
    /// Jira wouldn't show it to the app (issue security, permissions).
    pub hidden: bool,
    /// Its parent now (another epic, a story for a sub-task, or none).
    pub parent: String,
    pub issue_type: String,
    pub hierarchy: i32,
}

/// What a read of the epic saw.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct EpicView {
    pub epic: EpicInfo,
    pub children: Vec<Child>,
    /// Issues items had that aren't children now.
    pub gone: Vec<Gone>,
    /// More children than [`MAX_CHILDREN`]: the rest weren't read.
    pub truncated: bool,
    /// Only `children` were read (one forwarded event): nothing is inferred
    /// about the issues not in it, and the order isn't recomputed.
    pub partial: bool,
}

/// Who and where a change came from, for the decisions log.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Source {
    /// The person in Jira, when the event named them.
    pub by: String,
    /// The sync read the epic because of this (`webhook`, `sync_now`,
    /// `periodic`, `link`).
    pub trigger: String,
}

impl Source {
    fn who(&self) -> String {
        if self.by.trim().is_empty() {
            "Someone in Jira".into()
        } else {
            format!("{} in Jira", self.by.trim())
        }
    }
}

/// One write to Jira the sync asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Write {
    /// CoderHelm's summary or text for a ticket CoderHelm made.
    Edit {
        key: String,
        summary: Option<String>,
        description: Option<String>,
    },
    /// A comment saying what CoderHelm did.
    Comment { key: String, text: String },
    /// "`blocker` blocks `blocked`" put back.
    Link { blocker: String, blocked: String },
    /// Move the ticket for the item's run state.
    Move { key: String, state: ItemState },
}

/// What the caller writes.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Outcome {
    /// Items changed or new, whole.
    pub items: Vec<Item>,
    /// Decisions log lines: the text and the item ids.
    pub decisions: Vec<(String, Vec<String>)>,
    pub needs: Vec<NeedsYou>,
    pub writes: Vec<Write>,
    /// Snapshots to keep, by item id (the epic's under [`EPIC_SNAP`]).
    pub snaps: BTreeMap<String, Snapshot>,
    /// The voyage's sync state after this.
    pub sync: SyncState,
    /// The voyage takes the epic's new summary.
    pub title: Option<String>,
}

impl Outcome {
    fn item<'a>(&'a mut self, base: &Item) -> &'a mut Item {
        if let Some(i) = self.items.iter().position(|i| i.id == base.id) {
            return &mut self.items[i];
        }
        self.items.push(base.clone());
        self.items.last_mut().expect("just pushed")
    }
    fn log(&mut self, text: String, item: &str) {
        let affects = if item.is_empty() {
            vec![]
        } else {
            vec![item.to_string()]
        };
        self.decisions.push((text, affects));
    }
    fn conflict(&mut self, c: SyncConflict) {
        self.sync
            .conflicts
            .retain(|x| !(x.item_id == c.item_id && x.field == c.field));
        self.sync.conflicts.push(c);
    }
}

/// An item whose run is under way: CoderHelm owns its state.
pub fn running(i: &Item) -> bool {
    matches!(
        i.state,
        ItemState::Running | ItemState::InReview | ItemState::AwaitingApproval | ItemState::Stuck
    )
}

/// A size from story points: up to 2 small, up to 5 medium, else large.
pub fn size_from_points(p: f64) -> Size {
    if p <= 2.0 {
        Size::Small
    } else if p <= 5.0 {
        Size::Medium
    } else {
        Size::Large
    }
}

/// The status line an item closed in Jira carries.
pub const DONE_IN_JIRA: &str = "Closed in Jira";
/// The line items closed in Jira carried before; stored items keep it.
pub const DONE_IN_JIRA_BEFORE: &str = "Done in Jira: no pull request from CoderHelm";

/// A status line that says the item was closed in Jira (either wording).
pub fn is_done_in_jira_line(l: &str) -> bool {
    l == DONE_IN_JIRA || l == DONE_IN_JIRA_BEFORE
}
pub const WONT_IN_JIRA: &str = "Closed in Jira as not to be done";

/// Dropped because its issue left the epic in Jira (not by a person here).
fn left_the_epic(i: &Item) -> bool {
    if i.state != ItemState::Dropped {
        return false;
    }
    let k = the_item_key(i);
    let l = &i.status_line;
    l == &format!("{k} left the epic in Jira")
        || (l.starts_with(&format!("{k} "))
            && (l.contains(" out of the epic ")
                || l.contains(" moved to the epic ")
                || l.contains(" became ")))
}

fn closed_by_jira(i: &Item) -> bool {
    is_done_in_jira_line(&i.status_line) || i.status_line == WONT_IN_JIRA
}

fn state_words(s: ItemState) -> &'static str {
    match s {
        ItemState::Running => "running",
        ItemState::InReview => "in review",
        ItemState::AwaitingApproval => "waiting for its plan's yes",
        ItemState::Stuck => "stuck",
        ItemState::Merged => "merged",
        ItemState::Dropped => "dropped",
        ItemState::Waiting => "waiting",
        ItemState::Ready => "ready",
        _ => "not started",
    }
}

fn the_item_key(i: &Item) -> String {
    i.ticket
        .as_ref()
        .map(|t| t.key.clone())
        .unwrap_or_else(|| i.key.clone())
}

fn has_key(i: &Item, key: &str) -> bool {
    i.key.eq_ignore_ascii_case(key)
        || i.aliases.iter().any(|a| a.eq_ignore_ascii_case(key))
        || i.ticket
            .as_ref()
            .is_some_and(|t| t.key.eq_ignore_ascii_case(key))
}

fn need(
    kind: &str,
    i: Option<&Item>,
    title: String,
    text: String,
    actions: &[(&str, &str)],
) -> NeedsYou {
    NeedsYou {
        kind: kind.into(),
        item_id: i.map(|i| i.id.clone()).unwrap_or_default(),
        item_key: i.map(the_item_key).unwrap_or_default(),
        item_title: i.map(|i| i.title.clone()).unwrap_or_default(),
        title,
        text,
        when: "just now".into(),
        actions: actions
            .iter()
            .map(|(id, label)| QuestionOption {
                id: id.to_string(),
                label: label.to_string(),
            })
            .collect(),
        question_id: String::new(),
        waits_on: String::new(),
    }
}

/// The snapshot of a child as read now.
pub fn snap_of(c: &Child, item: &Item, epic: &str) -> Snapshot {
    Snapshot {
        key: c.key.clone(),
        tracker_title: text_hash(&c.summary),
        tracker_text: text_hash(&c.description),
        item_title: text_hash(&item.title),
        item_text: text_hash(&item_text_for(item)),
        text: c.description.clone(),
        status: c.status.clone(),
        assignee: c.assignee.clone(),
        sprint: String::new(),
        parent: epic.to_string(),
        category: c.category.clone(),
        resolution: c.resolution.clone(),
        issue_type: c.issue_type.clone(),
        rank: c.rank.clone(),
        points: c.points_text(),
        blocked_by: c.blocked_by.clone(),
        pushed_state: String::new(),
    }
}

/// The text CoderHelm compares an item's description with: its ticket
/// text for a ticket CoderHelm made, its brief for a linked one.
pub fn item_text_for(i: &Item) -> String {
    if i.ticket.as_ref().is_some_and(|t| t.linked) || i.origin == "jira" {
        i.brief.clone()
    } else {
        plan::ticket_text(i)
    }
}

/// The id of the item an issue becomes: from its key, so two reads that
/// both see a new issue make one item, not two.
pub fn item_id_for(key: &str) -> String {
    format!("j{}", super::text_hash(&key.to_ascii_uppercase()))
}

/// A new item from a child issue.
pub fn item_from(
    c: &Child,
    v: &Voyage,
    milestone: &str,
    order: u32,
    site: &str,
    now: &str,
) -> Item {
    let parts = plan::parts(&c.description);
    let mut i: Item = serde_json::from_value(serde_json::json!({
        "id": item_id_for(&c.key),
        "n": "",
        "key": c.key,
        "milestone_id": milestone,
        "title": c.summary.trim(),
        "repo": v.repos.first().cloned().unwrap_or_default(),
    }))
    .expect("an item from fixed fields");
    i.brief = if parts.brief.is_empty() {
        c.description.trim().to_string()
    } else {
        parts.brief
    };
    i.done_when = parts
        .checks
        .iter()
        .map(|t| crate::voyage::Check {
            text: t.clone(),
            source: c.key.clone(),
            met: false,
        })
        .collect();
    i.assignee = c.assignee.clone();
    i.size = c.points.map(size_from_points).unwrap_or_default();
    i.ticket = Some(TicketLink {
        tracker: super::JIRA.into(),
        key: c.key.clone(),
        url: format!("{}/browse/{}", site.trim_end_matches('/'), c.key),
        linked: true,
    });
    i.origin = "jira".into();
    i.added_at = now.to_string();
    i.order = order;
    i.state = ItemState::Waiting;
    i.tracker_in_progress = in_progress_of(c);
    if c.category == "done" {
        if c.wont_do() {
            i.state = ItemState::Dropped;
            i.status_line = WONT_IN_JIRA.into();
        } else {
            i.state = ItemState::Merged;
            i.status_line = DONE_IN_JIRA.into();
        }
    }
    i
}

/// Jira's status while someone works on the child there by hand (its
/// status category is in progress), else empty.
pub fn in_progress_of(c: &Child) -> String {
    if c.category == "indeterminate" {
        let s = c.status.trim();
        if s.is_empty() {
            "In Progress".into()
        } else {
            s.to_string()
        }
    } else {
        String::new()
    }
}

/// Puts the epic's children in rank order inside each milestone, leaving
/// other items where they are. Returns the items whose order changed.
pub fn rank_order(items: &[Item], children: &[Child]) -> Vec<Item> {
    let mut ranked: Vec<&Child> = children.iter().filter(|c| !c.rank.is_empty()).collect();
    if ranked.is_empty() {
        return vec![];
    }
    ranked.sort_by(|a, b| a.rank.cmp(&b.rank));
    let pos: BTreeMap<String, usize> = ranked
        .iter()
        .enumerate()
        .map(|(n, c)| (c.key.to_ascii_uppercase(), n))
        .collect();
    let rank_of = |i: &Item| pos.get(&the_item_key(i).to_ascii_uppercase()).copied();
    let mut out = Vec::new();
    let milestones: BTreeSet<&str> = items.iter().map(|i| i.milestone_id.as_str()).collect();
    for m in milestones {
        let mut here: Vec<&Item> = items.iter().filter(|i| i.milestone_id == m).collect();
        here.sort_by_key(|i| i.order);
        let slots: Vec<usize> = here
            .iter()
            .enumerate()
            .filter(|(_, i)| rank_of(i).is_some())
            .map(|(n, _)| n)
            .collect();
        let mut kids: Vec<&Item> = here
            .iter()
            .copied()
            .filter(|i| rank_of(i).is_some())
            .collect();
        kids.sort_by_key(|i| rank_of(i));
        let mut placed = here.clone();
        for (slot, kid) in slots.iter().zip(kids) {
            placed[*slot] = kid;
        }
        for (n, i) in placed.iter().enumerate() {
            let want = n as u32 + 1;
            if i.order != want {
                let mut c = (*i).clone();
                c.order = want;
                out.push(c);
            }
        }
    }
    out
}

/// The whole decision: what `view` means for `v`, given the snapshots of
/// the last sync (`snaps`, by item id; the epic under [`EPIC_SNAP`]).
/// `first` is the read right after linking: children join the voyage
/// directly instead of as proposals.
pub fn decide(
    v: &Voyage,
    view: &EpicView,
    snaps: &BTreeMap<String, Snapshot>,
    src: &Source,
    first: bool,
    site: &str,
    now: &str,
) -> Outcome {
    let mut o = Outcome {
        sync: v.sync.clone(),
        ..Outcome::default()
    };
    let epic = view.epic.key.clone();
    let ask = v.settings.on_conflict == ConflictRule::AskEachTime;
    let who = src.who();

    // The epic itself: renamed, closed or reopened.
    if !view.partial || !view.epic.summary.is_empty() {
        epic_changes(v, view, snaps.get(EPIC_SNAP), &who, first, &mut o);
    }

    // Children: new, changed.
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let started = !matches!(
        v.state,
        crate::voyage::VoyageState::Describing
            | crate::voyage::VoyageState::Reading
            | crate::voyage::VoyageState::Breakdown
    );
    let milestone = v
        .milestones
        .first()
        .map(|m| m.id.clone())
        .unwrap_or_default();
    let mut next_order = v
        .items
        .iter()
        .filter(|i| i.milestone_id == milestone)
        .map(|i| i.order)
        .max()
        .unwrap_or(0);
    let (mut joined, mut joined_done) = (0usize, 0usize);
    for c in &view.children {
        seen.insert(c.key.to_ascii_uppercase());
        let parent_ok = c.parent.is_empty() || c.parent.eq_ignore_ascii_case(&epic);
        let item = v.items.iter().find(|i| has_key(i, &c.key));
        if !parent_ok || c.wrong_level() {
            // An event about an issue that is no longer the epic's child.
            if let Some(i) = item {
                let g = Gone {
                    key: c.key.clone(),
                    parent: c.parent.clone(),
                    issue_type: c.issue_type.clone(),
                    hierarchy: c.hierarchy,
                    ..Gone::default()
                };
                left_epic(v, i, &g, &who, now, &mut o);
            }
            continue;
        }
        match item {
            None => {
                if c.category == "done" && c.wont_do() {
                    continue;
                }
                next_order += 1;
                let mut i = item_from(c, v, &milestone, next_order, site, now);
                let mut s = snap_of(c, &i, &epic);
                if first {
                    // One line for the whole first read, after the loop.
                    joined += 1;
                    if i.state == ItemState::Merged {
                        joined_done += 1;
                    }
                } else if !started {
                    o.log(
                        format!("{} joined the voyage from the epic {epic} ({who}).", c.key),
                        &i.id,
                    );
                } else if i.state == ItemState::Waiting {
                    // A child added while the voyage runs is proposed: an
                    // agent run costs tokens, so a person says yes first.
                    i.state = ItemState::Draft;
                    o.needs.push(need(
                        "scope_proposal",
                        Some(&i),
                        format!("{} was added to the epic {epic} in Jira", c.key),
                        format!(
                            "{who} added \"{}\" to the epic. It joins the voyage when you say yes.",
                            c.summary.trim()
                        ),
                        &[
                            ("accept_scope", "Add it to the voyage"),
                            ("reject_scope", "Leave it out"),
                        ],
                    ));
                    o.log(
                        format!(
                            "{who} added {} to the epic {epic}: proposed as a new item.",
                            c.key
                        ),
                        &i.id,
                    );
                }
                s.item_title = text_hash(&i.title);
                s.item_text = text_hash(&item_text_for(&i));
                o.snaps.insert(i.id.clone(), s);
                o.items.push(i);
            }
            Some(i) => {
                let last = snaps.get(&i.id);
                let c = match (view.partial, last) {
                    (true, Some(l)) => fill_from(c, l),
                    _ => c.clone(),
                };
                child_changes(v, i, &c, last, &who, ask, now, &mut o);
            }
        }
    }

    if joined > 0 {
        let issues = if joined == 1 {
            "1 issue".to_string()
        } else {
            format!("{joined} issues")
        };
        let done = match joined_done {
            0 => String::new(),
            1 => "; 1 was already done in Jira".into(),
            n => format!("; {n} were already done in Jira"),
        };
        o.log(
            format!("{issues} of the epic {epic} joined the voyage as items{done}."),
            "",
        );
    }

    // Children an item had that the read no longer shows.
    if !view.partial {
        for g in &view.gone {
            if let Some(i) = v.items.iter().find(|i| has_key(i, &g.key)) {
                if seen.contains(&g.key.to_ascii_uppercase()) {
                    continue;
                }
                left_epic(v, i, g, &who, now, &mut o);
            }
        }
    }

    // Links between children: "blocks" added in Jira become order rules
    // (a forwarded event doesn't carry links: only a whole read decides).
    if !view.partial {
        links(v, view, snaps, &who, now, &mut o);
    }

    // Rank: the order inside each milestone follows Jira when it changed.
    if !view.partial {
        let moved = first
            || view.children.iter().any(|c| {
                v.items
                    .iter()
                    .find(|i| has_key(i, &c.key))
                    .and_then(|i| snaps.get(&i.id))
                    .is_some_and(|s| !c.rank.is_empty() && s.rank != c.rank)
            });
        if moved {
            let mut now_items: Vec<Item> = v.items.clone();
            for i in &o.items {
                match now_items.iter_mut().find(|x| x.id == i.id) {
                    Some(x) => *x = i.clone(),
                    None => now_items.push(i.clone()),
                }
            }
            let reordered = rank_order(&now_items, &view.children);
            if !reordered.is_empty() && !first {
                o.log(
                    format!(
                        "The order changed in Jira ({who}): {} items follow the epic's rank.",
                        reordered.len()
                    ),
                    "",
                );
            }
            for r in reordered {
                o.item(&r).order = r.order;
            }
        }
    }

    // The sync state.
    o.sync.parent_key = epic.clone();
    o.sync.parent_url = format!("{}/browse/{epic}", site.trim_end_matches('/'));
    if !view.partial {
        o.sync.children = view.children.iter().filter(|c| !c.wrong_level()).count() as u32;
        o.sync.last_synced_at = now.to_string();
        o.sync.reason = if view.truncated {
            format!(
                "The epic has more than {MAX_CHILDREN} child issues: CoderHelm reads the first {MAX_CHILDREN} by rank."
            )
        } else {
            let hidden: Vec<&str> = view
                .gone
                .iter()
                .filter(|g| g.hidden)
                .map(|g| g.key.as_str())
                .collect();
            if hidden.is_empty() {
                String::new()
            } else {
                format!(
                    "{} can't be seen by the CoderHelm app any more (issue security or project permissions). Their items stay as they were.",
                    hidden.join(", ")
                )
            }
        };
    }
    if !view.epic.summary.is_empty() {
        o.sync.epic_title = view.epic.summary.clone();
        o.sync.epic_status = view.epic.status.clone();
        o.sync.epic_closed = view.epic.category == "done";
    }
    o.sync.mode = "two_way".into();
    o.sync.status = if o.sync.conflicts.iter().any(|c| c.kept.is_empty()) {
        "conflict".into()
    } else {
        "in_sync".into()
    };
    o
}

fn epic_changes(
    v: &Voyage,
    view: &EpicView,
    last: Option<&Snapshot>,
    who: &str,
    first: bool,
    o: &mut Outcome,
) {
    let e = &view.epic;
    let mut s = last.cloned().unwrap_or_default();
    s.key = e.key.clone();
    if let Some(l) = last.filter(|_| !first) {
        if !e.summary.is_empty()
            && l.tracker_title != text_hash(&e.summary)
            && loose(&e.summary) != loose(&v.title)
        {
            o.title = Some(e.summary.trim().to_string());
            o.log(
                format!(
                    "{who} renamed the epic {}: the voyage is now \"{}\".",
                    e.key,
                    e.summary.trim()
                ),
                "",
            );
        }
        let open = v.items.iter().filter(|i| !i.state.is_finished()).count();
        if e.category == "done" && l.category != "done" {
            o.log(
                format!("{who} closed the epic {} ({}).", e.key, e.status),
                "",
            );
            if open > 0 && matches!(v.state, crate::voyage::VoyageState::Running) {
                o.conflict(SyncConflict {
                    id: format!("c-epic-status-{}", e.key),
                    item_id: String::new(),
                    key: e.key.clone(),
                    field: "epic_status".into(),
                    jira: format!("Closed ({})", e.status),
                    coderhelm: format!("Running, {open} items open"),
                    kept: "coderhelm".into(),
                    by: who.trim_end_matches(" in Jira").to_string(),
                    at: String::new(),
                    coderhelm_text: String::new(),
                });
                o.needs.push(need(
                    "conflict",
                    None,
                    format!(
                        "The epic {} was closed in Jira with {open} items open",
                        e.key
                    ),
                    "The voyage keeps going until you say. Keep Jira's pauses it.".into(),
                    &[
                        ("keep_tracker", "Pause the voyage"),
                        ("keep_coderhelm", "Keep going"),
                    ],
                ));
            }
        } else if e.category != "done" && l.category == "done" {
            o.log(
                format!("{who} reopened the epic {} ({}).", e.key, e.status),
                "",
            );
            o.sync.conflicts.retain(|c| c.field != "epic_status");
        }
    }
    if !e.summary.is_empty() {
        s.tracker_title = text_hash(&e.summary);
        s.category = e.category.clone();
        s.status = e.status.clone();
    }
    o.snaps.insert(EPIC_SNAP.into(), s);
}

#[allow(clippy::too_many_arguments)]
fn child_changes(
    v: &Voyage,
    i: &Item,
    c: &Child,
    last: Option<&Snapshot>,
    who: &str,
    ask: bool,
    now: &str,
    o: &mut Outcome,
) {
    let key = c.key.clone();
    let by = who.trim_end_matches(" in Jira").to_string();
    let made = i.ticket.as_ref().is_some_and(|t| !t.linked) && i.origin != "jira";
    let mut it = i.clone();
    let mut changed = false;
    // Without a snapshot (an item linked before the epic sync existed) the
    // read becomes the baseline: nothing is a change.
    let Some(l) = last else {
        o.snaps.insert(i.id.clone(), snap_of(c, i, &c.parent));
        return;
    };
    // Back in the epic after it left: the same item rejoins, and this read
    // is its new baseline (the snapshot was blanked when it left).
    if left_the_epic(i) {
        let started = !matches!(
            v.state,
            crate::voyage::VoyageState::Describing
                | crate::voyage::VoyageState::Reading
                | crate::voyage::VoyageState::Breakdown
        );
        it.status_line = String::new();
        it.tracker_in_progress = in_progress_of(c);
        it.title = c.summary.trim().to_string();
        it.state = if c.category == "done" {
            if c.wont_do() {
                it.status_line = WONT_IN_JIRA.into();
                ItemState::Dropped
            } else {
                it.status_line = DONE_IN_JIRA.into();
                ItemState::Merged
            }
        } else if started {
            ItemState::Draft
        } else {
            ItemState::Waiting
        };
        if it.state == ItemState::Draft {
            o.needs.push(need(
                "scope_proposal",
                Some(&it),
                format!("{key} is back in the epic {} in Jira", c.parent),
                format!(
                    "{who} put \"{}\" back in the epic. It rejoins the voyage when you say yes.",
                    it.title
                ),
                &[
                    ("accept_scope", "Add it to the voyage"),
                    ("reject_scope", "Leave it out"),
                ],
            ));
        }
        o.log(
            format!(
                "{who} put {key} back in the epic {}: its item is back in the voyage.",
                c.parent
            ),
            &i.id,
        );
        o.snaps.insert(i.id.clone(), snap_of(c, &it, &c.parent));
        *o.item(i) = it;
        return;
    }
    let conflict = |field: &str, jira: String, ours: String, kept: &str| SyncConflict {
        id: format!("c-{}-{field}", i.id),
        item_id: i.id.clone(),
        key: key.clone(),
        field: field.into(),
        jira,
        coderhelm: ours,
        kept: kept.into(),
        by: by.clone(),
        at: now.to_string(),
        coderhelm_text: String::new(),
    };

    // Summary: Jira's.
    let theirs_t = l.tracker_title != text_hash(&c.summary);
    let ours_t = l.item_title != text_hash(&i.title);
    if theirs_t && loose(&c.summary) != loose(&i.title) {
        if ours_t {
            let kept = if ask { "" } else { "jira" };
            o.conflict(conflict(
                "summary",
                c.summary.trim().into(),
                i.title.clone(),
                kept,
            ));
            if !ask {
                it.title = c.summary.trim().to_string();
                changed = true;
            }
            o.log(
                format!(
                    "{key} was renamed in Jira ({who}) and in CoderHelm. {}",
                    if ask {
                        "It waits for a person."
                    } else {
                        "Jira's stands."
                    }
                ),
                &i.id,
            );
        } else {
            it.title = c.summary.trim().to_string();
            changed = true;
            o.log(
                format!("{who} renamed {key}: \"{}\".", c.summary.trim()),
                &i.id,
            );
        }
    } else if ours_t && !theirs_t && made {
        o.writes.push(Write::Edit {
            key: key.clone(),
            summary: Some(i.title.clone()),
            description: None,
        });
        o.log(
            format!("CoderHelm renamed {key} in Jira to \"{}\".", i.title),
            &i.id,
        );
    }

    // Description: Jira's, never into a running item without a yes, and
    // added scope is proposed.
    let theirs_d = l.tracker_text != text_hash(&c.description);
    let ours_text = item_text_for(i);
    let ours_d = l.item_text != text_hash(&ours_text);
    if theirs_d && text_hash(&c.description) != text_hash(&ours_text) {
        if running(i) {
            let mut x = conflict(
                "description",
                super::cut(c.description.trim(), 400),
                super::cut(i.brief.trim(), 400),
                "",
            );
            x.coderhelm_text = i.brief.clone();
            o.conflict(x);
            o.needs.push(need(
                "conflict",
                Some(i),
                format!("{key} was edited in Jira while it runs"),
                format!("{who} changed its description. The run goes on with the text it started with until you pick."),
                &[("keep_tracker", "Use Jira's from the next round"), ("keep_coderhelm", "Keep the item's text")],
            ));
            o.log(
                format!("{who} edited {key} while it runs: held for a person."),
                &i.id,
            );
        } else if ours_d {
            let kept = if ask { "" } else { "jira" };
            let mut x = conflict(
                "description",
                super::cut(c.description.trim(), 400),
                super::cut(i.brief.trim(), 400),
                kept,
            );
            x.coderhelm_text = i.brief.clone();
            o.conflict(x);
            if !ask {
                it.brief = plan::parts(&c.description).brief;
                if it.brief.is_empty() {
                    it.brief = c.description.trim().to_string();
                }
                changed = true;
            }
            o.log(
                format!(
                    "{key}'s description was edited in Jira ({who}) and in CoderHelm. {}",
                    if ask {
                        "It waits for a person."
                    } else {
                        "Jira's stands."
                    }
                ),
                &i.id,
            );
        } else {
            let base = if l.text.is_empty() {
                if made {
                    plan::ticket_text(i)
                } else {
                    i.brief.clone()
                }
            } else {
                l.text.clone()
            };
            for a in super::sync::text_edit_from(i, &base, &c.description, &key, "Jira") {
                match a {
                    super::sync::Action::Brief(b) => {
                        it.brief = b;
                        changed = true;
                        o.log(
                            format!("{who} edited {key}: the next round reads the new text."),
                            &i.id,
                        );
                    }
                    super::sync::Action::Propose(n) => {
                        o.log(
                            format!("{who} edited {key}: a change to what it does, proposed."),
                            &i.id,
                        );
                        o.needs.push(n);
                    }
                    _ => {}
                }
            }
        }
    } else if ours_d && !theirs_d && made {
        o.writes.push(Write::Edit {
            key: key.clone(),
            summary: None,
            description: Some(plan::ticket_text(i)),
        });
    }

    // Status: Jira closes or reopens items that aren't running; a run's
    // state is CoderHelm's.
    if l.category != c.category || (l.category.is_empty() && c.category == "done") {
        if c.category == "done" {
            if running(i) {
                o.conflict(conflict(
                    "status",
                    format!(
                        "{} ({})",
                        c.status,
                        if c.resolution.is_empty() {
                            "closed"
                        } else {
                            &c.resolution
                        }
                    ),
                    format!("CoderHelm: {}", state_words(i.state)),
                    "coderhelm",
                ));
                o.needs.push(need(
                    "conflict",
                    Some(i),
                    format!("{key} was closed in Jira while CoderHelm works on it"),
                    format!("{who} moved it to {}. The run goes on; Keep Jira's stops it and closes the item.", c.status),
                    &[("keep_coderhelm", "Keep the run going"), ("keep_tracker", "Stop the run and close it")],
                ));
                o.log(
                    format!(
                        "{who} moved {key} to {} while it runs: the run goes on.",
                        c.status
                    ),
                    &i.id,
                );
            } else if !i.state.is_finished() {
                let wont = c.wont_do();
                it.state = if wont {
                    ItemState::Dropped
                } else {
                    ItemState::Merged
                };
                it.status_line = if wont { WONT_IN_JIRA } else { DONE_IN_JIRA }.into();
                changed = true;
                o.log(
                    format!(
                        "{who} moved {key} to {}{}: {}.",
                        c.status,
                        if c.resolution.is_empty() {
                            String::new()
                        } else {
                            format!(" ({})", c.resolution)
                        },
                        if wont {
                            "the item is dropped"
                        } else {
                            "the item is done without a CoderHelm pull request"
                        }
                    ),
                    &i.id,
                );
            }
        } else if l.category == "done" {
            if closed_by_jira(i) {
                it.state = ItemState::Waiting;
                it.status_line = String::new();
                changed = true;
                o.log(
                    format!(
                        "{who} reopened {key} ({}): the item is back in the plan.",
                        c.status
                    ),
                    &i.id,
                );
            } else if i.state == ItemState::Merged {
                o.conflict(conflict(
                    "status",
                    format!("Reopened ({})", c.status),
                    "CoderHelm: merged".into(),
                    "coderhelm",
                ));
                o.needs.push(need(
                    "conflict",
                    Some(i),
                    format!("{key} was reopened in Jira after its pull request merged"),
                    format!(
                        "{who} moved it to {}. The item stays merged unless you run it again.",
                        c.status
                    ),
                    &[
                        ("keep_coderhelm", "Keep it merged"),
                        ("keep_tracker", "Run it again"),
                    ],
                ));
                o.log(format!("{who} reopened {key} after its merge: the item stays merged until a person says."), &i.id);
            }
        } else if !c.status.is_empty() && l.status != c.status {
            o.log(format!("{who} moved {key} to {}.", c.status), &i.id);
        }
    }

    // Assignee: Jira's; a new person answers afresh.
    if l.assignee != c.assignee && c.assignee != i.assignee {
        let ours_a = !l.assignee.is_empty() && l.assignee != i.assignee;
        if ours_a {
            o.conflict(conflict(
                "assignee",
                if c.assignee.is_empty() {
                    "Unassigned".into()
                } else {
                    c.assignee.clone()
                },
                i.assignee.clone(),
                if ask { "" } else { "jira" },
            ));
        }
        if !(ours_a && ask) {
            assign_from_jira(&mut it, &c.assignee);
            changed = true;
            o.log(
                if c.assignee.is_empty() {
                    format!("{who} unassigned {key}.")
                } else {
                    format!(
                        "{who} assigned {key} to {}: they answer afresh.",
                        c.assignee
                    )
                },
                &i.id,
            );
        }
    }

    // Estimate: Jira's.
    if l.points != c.points_text() {
        if let Some(p) = c.points {
            let s = size_from_points(p);
            if s != i.size {
                it.size = s;
                changed = true;
                o.log(
                    format!(
                        "{who} estimated {key} at {p} points: the item is {}.",
                        format!("{s:?}").to_lowercase()
                    ),
                    &i.id,
                );
            }
        }
    }

    if l.issue_type != c.issue_type && !l.issue_type.is_empty() && !c.issue_type.is_empty() {
        o.log(
            format!(
                "{who} changed {key} from a {} to a {}.",
                l.issue_type, c.issue_type
            ),
            &i.id,
        );
    }

    // Someone working on it by hand in Jira: CoderHelm leaves it to them
    // until it moves back (a run CoderHelm owns is never marked).
    let busy = if running(&it) || it.state.is_finished() {
        String::new()
    } else {
        in_progress_of(c)
    };
    if it.tracker_in_progress != busy {
        it.tracker_in_progress = busy;
        changed = true;
    }

    let mut s = snap_of(c, &it, &c.parent);
    s.pushed_state = l.pushed_state.clone();
    // A field this side refused to take (a running item's text, a pending
    // clash) keeps its old CoderHelm side, so it still shows as changed.
    s.item_title = text_hash(&it.title);
    s.item_text = text_hash(&item_text_for(&it));
    let _ = v;
    o.snaps.insert(i.id.clone(), s);
    if changed {
        *o.item(i) = it;
    }
}

/// A forwarded event's child with what events don't carry (rank,
/// estimate, links, resolution, parent) taken from the last read.
fn fill_from(c: &Child, l: &Snapshot) -> Child {
    let mut c = c.clone();
    if c.rank.is_empty() {
        c.rank = l.rank.clone();
    }
    if c.points.is_none() {
        c.points = l.points.as_deref().and_then(|p| p.parse().ok());
    }
    if c.blocked_by.is_empty() {
        c.blocked_by = l.blocked_by.clone();
    }
    if c.resolution.is_empty() && c.category == l.category {
        c.resolution = l.resolution.clone();
    }
    if c.parent.is_empty() {
        c.parent = l.parent.clone();
    }
    if c.issue_type.is_empty() {
        c.issue_type = l.issue_type.clone();
    }
    c
}

/// The assignee follows Jira: whoever it is now answers afresh, and a yes
/// to the old person doesn't carry over.
pub fn assign_from_jira(it: &mut Item, name: &str) {
    if it.assignee != name {
        it.assigned_by = String::new();
        it.assignee_id = String::new();
        it.assigned_by_id = String::new();
        it.accept = Default::default();
        it.accept_print = String::new();
        it.decline_reason = String::new();
    }
    it.assignee = name.to_string();
}

fn left_epic(v: &Voyage, i: &Item, g: &Gone, who: &str, now: &str, o: &mut Outcome) {
    let key = g.key.clone();
    let epic = v.sync.parent_key.clone();
    if g.hidden {
        return;
    }
    let why = if g.deleted {
        "was deleted in Jira".to_string()
    } else if g.hierarchy > 0 {
        format!(
            "became an {} in Jira",
            if g.issue_type.is_empty() {
                "epic"
            } else {
                &g.issue_type
            }
        )
    } else if g.hierarchy < 0 {
        format!(
            "became a sub-task of {} in Jira",
            if g.parent.is_empty() {
                "another issue"
            } else {
                &g.parent
            }
        )
    } else if g.parent.is_empty() {
        format!("was taken out of the epic {epic} in Jira")
    } else {
        format!("was moved to the epic {} in Jira", g.parent)
    };
    if i.state.is_finished() {
        if i.state == ItemState::Merged {
            o.log(
                format!(
                    "{key} {why} ({who}). Its item was merged already and stays in the voyage."
                ),
                &i.id,
            );
        }
        o.snaps.insert(
            i.id.clone(),
            Snapshot {
                key: key.clone(),
                parent: g.parent.clone(),
                ..Snapshot::default()
            },
        );
        return;
    }
    if running(i) {
        o.conflict(SyncConflict {
            id: format!("c-{}-epic", i.id),
            item_id: i.id.clone(),
            key: key.clone(),
            field: "epic".into(),
            jira: if g.deleted {
                "Deleted".into()
            } else if g.parent.is_empty() {
                "No epic".into()
            } else {
                g.parent.clone()
            },
            coderhelm: format!("In this voyage, {}", state_words(i.state)),
            kept: "coderhelm".into(),
            by: who.trim_end_matches(" in Jira").to_string(),
            at: now.to_string(),
            coderhelm_text: String::new(),
        });
        o.needs.push(need(
            "conflict",
            Some(i),
            format!("{key} {why} while CoderHelm works on it"),
            "The run goes on in this voyage. Keep Jira's stops the run and drops the item.".into(),
            &[
                ("keep_coderhelm", "Keep it in this voyage"),
                ("keep_tracker", "Stop the run and drop it"),
            ],
        ));
        o.log(
            format!("{key} {why} ({who}) while it runs: the run goes on until a person says."),
            &i.id,
        );
        return;
    }
    let it = o.item(i);
    it.state = ItemState::Dropped;
    it.status_line = format!("{key} {why}");
    o.log(
        format!("{key} {why} ({who}): its item left the voyage and its order rules were dropped."),
        &i.id,
    );
    if g.deleted {
        o.needs.push(need(
            "ticket_deleted",
            Some(i),
            format!("{key} was deleted in Jira"),
            "Its item left the voyage. Nothing merged is undone.".into(),
            &[("ok", "OK"), ("recreate", "Make the ticket again")],
        ));
    }
    o.snaps.insert(
        i.id.clone(),
        Snapshot {
            key,
            parent: g.parent.clone(),
            ..Snapshot::default()
        },
    );
}

fn links(
    v: &Voyage,
    view: &EpicView,
    snaps: &BTreeMap<String, Snapshot>,
    who: &str,
    now: &str,
    o: &mut Outcome,
) {
    let id_of = |key: &str| -> Option<String> {
        o.items
            .iter()
            .chain(v.items.iter())
            .find(|i| has_key(i, key) && i.state != ItemState::Dropped)
            .map(|i| i.id.clone())
    };
    let mut adds: Vec<(String, String, String)> = Vec::new(); // (item, dep, text)
    let mut removed: Vec<(String, String, String, String)> = Vec::new();
    for c in &view.children {
        let Some(me) = id_of(&c.key) else { continue };
        let base = o
            .items
            .iter()
            .chain(v.items.iter())
            .find(|i| i.id == me)
            .cloned()
            .expect("found above");
        let last = snaps.get(&me);
        for b in &c.blocked_by {
            let Some(dep) = id_of(b) else { continue };
            let had = last.is_some_and(|l| l.blocked_by.iter().any(|x| x.eq_ignore_ascii_case(b)));
            if !had && !base.depends_on.iter().any(|d| d.item == dep) && dep != me {
                adds.push((
                    me.clone(),
                    dep,
                    format!(
                        "{who} linked {b} blocks {} in Jira: {} now waits on it.",
                        c.key, c.key
                    ),
                ));
            }
        }
        // An order rule CoderHelm has between two children that Jira never
        // had: written as a "blocks" link (CoderHelm's links are its own).
        for d in &base.depends_on {
            let Some(k) = o
                .items
                .iter()
                .chain(v.items.iter())
                .find(|i| i.id == d.item)
                .and_then(|i| i.ticket.as_ref())
                .filter(|t| t.tracker == super::JIRA)
                .map(|t| t.key.clone())
            else {
                continue;
            };
            let in_jira = c.blocked_by.iter().any(|x| x.eq_ignore_ascii_case(&k));
            let was = last.is_some_and(|l| l.blocked_by.iter().any(|x| x.eq_ignore_ascii_case(&k)));
            // Removed in Jira and not settled yet: the link waits for a
            // person to keep CoderHelm's side.
            let clash = o.sync.conflicts.iter().any(|x| {
                x.field == "link" && x.item_id == me && link_blocker(x).eq_ignore_ascii_case(&k)
            });
            if !in_jira
                && !was
                && !clash
                && view.children.iter().any(|x| x.key.eq_ignore_ascii_case(&k))
            {
                o.writes.push(Write::Link {
                    blocker: k.clone(),
                    blocked: c.key.clone(),
                });
            }
        }
        if let Some(l) = last {
            for b in &l.blocked_by {
                if c.blocked_by.iter().any(|x| x.eq_ignore_ascii_case(b)) {
                    continue;
                }
                if let Some(dep) = id_of(b) {
                    if base.depends_on.iter().any(|d| d.item == dep) {
                        removed.push((me.clone(), dep, b.clone(), c.key.clone()));
                    }
                }
            }
        }
    }
    for (me, dep, text) in adds {
        let base = v
            .items
            .iter()
            .chain(o.items.clone().iter())
            .find(|i| i.id == me)
            .cloned();
        if let Some(b) = base {
            o.item(&b).depends_on.push(Dep {
                item: dep,
                condition: crate::course_model::Condition::Merged,
                why: "A \"blocks\" link in Jira".into(),
            });
            o.log(text, &me);
        }
    }
    for (me, _dep, blocker, blocked) in removed {
        // CoderHelm keeps its order: the clash is shown, the link isn't
        // made again unless a person keeps CoderHelm's.
        o.conflict(SyncConflict {
            id: format!("c-{me}-link-{}", blocker.to_ascii_lowercase()),
            item_id: me.clone(),
            key: blocked.clone(),
            field: "link".into(),
            jira: format!("{blocker} no longer blocks {blocked}"),
            coderhelm: format!("{blocked} waits on {blocker}"),
            kept: "coderhelm".into(),
            by: who.trim_end_matches(" in Jira").to_string(),
            at: now.to_string(),
            coderhelm_text: String::new(),
        });
        o.log(format!("{who} removed \"{blocker} blocks {blocked}\" in Jira. CoderHelm keeps the order until a person says."), &me);
    }
}

/// What keeping one side of a conflict does.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Settled {
    /// The item, changed.
    pub item: Option<Item>,
    pub writes: Vec<Write>,
    /// The decisions log line.
    pub text: String,
    /// The voyage pauses (the epic closed, Jira's kept).
    pub pause: bool,
    /// A run to stop (Jira's kept on a running item).
    pub stop_run: Option<String>,
}

/// Keeps `keep` (`jira` or `coderhelm`) for conflict `c` on `item` (none
/// for the epic's own). `snap` is the item's last snapshot (Jira's values).
pub fn settle(
    c: &SyncConflict,
    keep: &str,
    item: Option<&Item>,
    snap: Option<&Snapshot>,
) -> Result<Settled, String> {
    let jira = keep == "jira";
    if !jira && keep != "coderhelm" {
        return Err("Keep `jira` or `coderhelm`.".into());
    }
    let side = if jira { "Jira's" } else { "CoderHelm's" };
    let mut out = Settled {
        text: format!("{}: {side} {} kept", c.key, field_words(&c.field)),
        ..Settled::default()
    };
    if c.field == "epic_status" {
        out.pause = jira;
        if jira {
            out.text = format!(
                "{}: the epic is closed in Jira, so the voyage pauses",
                c.key
            );
        }
        return Ok(out);
    }
    let Some(i) = item else {
        return Err("That item isn't in the voyage any more.".into());
    };
    let mut it = i.clone();
    let made = i.ticket.as_ref().is_some_and(|t| !t.linked) && i.origin != "jira";
    match (c.field.as_str(), jira) {
        ("summary", true) => it.title = c.jira.clone(),
        ("summary", false) => {
            it.title = c.coderhelm.clone();
            out.writes.push(Write::Edit {
                key: c.key.clone(),
                summary: Some(c.coderhelm.clone()),
                description: None,
            });
        }
        ("description", true) => {
            let text = snap
                .map(|s| s.text.clone())
                .unwrap_or_else(|| c.jira.clone());
            let b = plan::parts(&text).brief;
            it.brief = if b.is_empty() {
                text.trim().to_string()
            } else {
                b
            };
        }
        ("description", false) => {
            // CoderHelm's text back in the item (Jira's had replaced it),
            // and in the ticket when CoderHelm made it.
            if !c.coderhelm_text.is_empty() {
                it.brief = c.coderhelm_text.clone();
            }
            if made {
                out.writes.push(Write::Edit {
                    key: c.key.clone(),
                    summary: None,
                    description: Some(plan::ticket_text(&it)),
                });
            }
        }
        ("assignee", true) => {
            assign_from_jira(&mut it, if c.jira == "Unassigned" { "" } else { &c.jira })
        }
        ("assignee", false) => it.assignee = c.coderhelm.clone(),
        ("status", true) => {
            if running(i) {
                out.stop_run = (!i.run_id.is_empty()).then(|| i.run_id.clone());
                if says_wont_do(&c.jira) {
                    it.state = ItemState::Dropped;
                    it.status_line = WONT_IN_JIRA.into();
                } else {
                    it.state = ItemState::Merged;
                    it.status_line = DONE_IN_JIRA.into();
                }
                out.text = format!("{}: closed as Jira says; its run stops", c.key);
            } else if i.state == ItemState::Merged {
                it.state = ItemState::Waiting;
                it.status_line = "Reopened in Jira: runs again".into();
                out.text = format!("{}: reopened as Jira says; it runs again", c.key);
            }
        }
        ("status", false) => {}
        ("epic", true) => {
            out.stop_run = (running(i) && !i.run_id.is_empty()).then(|| i.run_id.clone());
            it.state = ItemState::Dropped;
            it.status_line = format!("{} left the epic in Jira", c.key);
            out.text = format!("{}: left the voyage as Jira says; its run stops", c.key);
        }
        ("epic", false) => {}
        ("link", true) => {
            let blocker = c.jira.split(' ').next().unwrap_or("").to_string();
            // The dependency on the blocker's item goes; the caller maps the
            // key to an item id ([`drop_dep_on`]).
            out.text = format!(
                "{}: the order in Jira kept; it no longer waits on {blocker}",
                c.key
            );
        }
        ("link", false) => {
            let blocker = c.coderhelm.rsplit(' ').next().unwrap_or("").to_string();
            out.writes.push(Write::Link {
                blocker,
                blocked: c.key.clone(),
            });
        }
        _ => return Err("Unknown conflict.".into()),
    }
    if it != *i {
        out.item = Some(it);
    }
    Ok(out)
}

/// The key of the blocker in a `link` conflict.
pub fn link_blocker(c: &SyncConflict) -> String {
    c.jira.split(' ').next().unwrap_or("").to_string()
}

fn field_words(f: &str) -> &'static str {
    match f {
        "summary" => "summary",
        "description" => "description",
        "assignee" => "assignee",
        "status" => "status",
        "epic" => "epic",
        "link" => "order",
        _ => "value",
    }
}

/// The run-state moves a ticket owes: items whose state changed since the
/// ticket was last moved for them (a person moving it afterwards is never
/// fought).
pub fn state_moves(v: &Voyage, snaps: &BTreeMap<String, Snapshot>) -> Vec<(String, Write)> {
    let mut out = Vec::new();
    for i in &v.items {
        let Some(t) = i.ticket.as_ref().filter(|t| t.tracker == super::JIRA) else {
            continue;
        };
        let want = match i.state {
            ItemState::Running => "running",
            ItemState::InReview => "in_review",
            ItemState::Merged if !i.pr_url.is_empty() => "merged",
            _ => continue,
        };
        let pushed = snaps
            .get(&i.id)
            .map(|s| s.pushed_state.as_str())
            .unwrap_or("");
        if pushed == want {
            continue;
        }
        out.push((
            i.id.clone(),
            Write::Move {
                key: t.key.clone(),
                state: i.state,
            },
        ));
    }
    out
}

/// The pushed-state word for an item state ([`state_moves`]).
pub fn pushed_word(s: ItemState) -> &'static str {
    match s {
        ItemState::Running => "running",
        ItemState::InReview => "in_review",
        ItemState::Merged => "merged",
        _ => "",
    }
}

// ── Reading the app's answers ──────────────────────────────────────────────

fn s(v: &Value) -> String {
    v.as_str().unwrap_or("").to_string()
}

/// One issue as the app's `children` operation or a forwarded event gives
/// it (the event's `fields` shape, or the app's flat shape).
pub fn child_of(i: &Value) -> Option<Child> {
    let key = i["key"].as_str()?.to_string();
    let f = if i["fields"].is_object() {
        &i["fields"]
    } else {
        i
    };
    let flat = !i["fields"].is_object();
    let desc = match &f["description"] {
        Value::String(t) => t.clone(),
        Value::Null => String::new(),
        d => crate::jira_text::adf_text(d),
    };
    let (status, category) = if flat {
        (s(&f["status"]), s(&f["category"]))
    } else {
        (
            s(&f["status"]["name"]),
            s(&f["status"]["statusCategory"]["key"]),
        )
    };
    let hierarchy = f["issuetype"]["hierarchyLevel"]
        .as_i64()
        .or(f["hierarchy"].as_i64())
        .map(|n| n as i32)
        .unwrap_or_else(|| {
            if f["issuetype"]["subtask"] == true || f["subtask"] == true {
                -1
            } else if loose(&s(&f["issuetype"]["name"])) == "epic" {
                1
            } else {
                0
            }
        });
    let blocked_by = f["blocked_by"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|k| k.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_else(|| blocked_by_links(&f["issuelinks"]));
    Some(Child {
        key,
        summary: s(&f["summary"]),
        description: desc,
        status,
        category,
        resolution: f["resolution"]["name"]
            .as_str()
            .or(f["resolution"].as_str())
            .unwrap_or("")
            .to_string(),
        assignee: f["assignee"]["displayName"]
            .as_str()
            .or(f["assignee"].as_str())
            .unwrap_or("")
            .to_string(),
        assignee_account: s(&f["assignee"]["accountId"]),
        issue_type: f["issuetype"]["name"]
            .as_str()
            .or(f["issue_type"].as_str())
            .unwrap_or("")
            .to_string(),
        hierarchy,
        parent: f["parent"]["key"]
            .as_str()
            .or(f["parent"].as_str())
            .unwrap_or("")
            .to_string(),
        rank: s(&f["rank"]),
        points: f["points"].as_f64(),
        blocked_by,
    })
}

/// "is blocked by" keys from Jira's `issuelinks`.
pub fn blocked_by_links(links: &Value) -> Vec<String> {
    links
        .as_array()
        .into_iter()
        .flatten()
        .filter(|l| loose(&s(&l["type"]["name"])) == "blocks")
        .filter_map(|l| l["inwardIssue"]["key"].as_str().map(str::to_string))
        .collect()
}

/// Whether a forwarded event's changelog touches what only a whole read
/// answers: the parent (both the new `IssueParentAssociation` and the old
/// `Epic Link`, `Parent Link`, `Parent` and `Epic Child` items), the issue
/// type, or the rank.
pub fn needs_whole_read(payload: &Value) -> bool {
    payload["changelog"]["items"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|i| {
            let f = loose(&s(&i["field"]));
            let id = s(&i["fieldId"]);
            matches!(
                f.as_str(),
                "issueparentassociation"
                    | "epic link"
                    | "parent link"
                    | "parent"
                    | "epic child"
                    | "issuetype"
                    | "rank"
                    | "link"
            ) || id == "parent"
                || id == "issuetype"
        })
}

/// The epic a forwarded event names as the issue's parent now: the
/// `parent` field (sent by this app version and later), else the
/// changelog's parent item.
pub fn event_parent(payload: &Value) -> Option<String> {
    if let Some(p) = payload["issue"]["fields"]["parent"]["key"].as_str() {
        return Some(p.to_string());
    }
    payload["changelog"]["items"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|i| {
            matches!(
                loose(&s(&i["field"])).as_str(),
                "issueparentassociation" | "epic link" | "parent"
            )
        })
        .and_then(|i| i["toString"].as_str())
        .map(str::to_string)
        .filter(|k| crate::voyage_intake::links::jira_key(k).as_deref() == Some(k.as_str()))
}

#[cfg(test)]
#[path = "epic_tests.rs"]
mod tests;
