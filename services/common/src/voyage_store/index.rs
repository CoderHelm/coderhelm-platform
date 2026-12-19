//! The voyages list, kept ready to read a page at a time.
//!
//! Reading the list used to mean reading every voyage of the team and then
//! every item of every voyage on the tab. These rows let a page be one
//! bounded query, however many voyages a team has:
//!
//! - `VLIST#<tab>#<order>#<id>`: one row per voyage, on its tab and in its
//!   place. Its doc is the voyage row without what the list never shows
//!   ([`card`]); `title_lc` is the title in lower case, for search. The
//!   order is priority then age on Active and Planning, newest first on
//!   Done and Archived ([`order_key`]).
//! - `VSUM#<id>`: the voyage's progress as numbers (`n_merged`,
//!   `n_running`, ...), changed with every item write ([`item_delta`]).
//! - `VLISTCOUNT`: how many voyages are on each tab (`n_active`, ...), and
//!   how many voyages use each Jira project (`n_proj_<KEY>`), changed in
//!   the same transaction as the voyage row; `n_built` once the team's rows
//!   were first made ([`rebuild`]).
//!
//! Every write of a voyage row or an item row goes through
//! [`super::patch`], [`super::save_head`], [`super::save_new`],
//! [`super::save_item`], [`super::patch_item`] or [`super::remove_item`],
//! which write these rows in the same transaction, so they can't drift from
//! what they describe. [`reconcile`] puts a voyage's progress right again
//! from its items whenever the whole voyage is read anyway.

use std::collections::HashMap;

use crate::voyage::{Item, ItemState, StateCounts, Voyage, VoyageState};

use super::{from_doc, Attr, Op, Row, StoreError, VoyageStore};

/// The team's tab counts and Jira projects in use.
pub const COUNT_SK: &str = "VLISTCOUNT";
/// Set on [`COUNT_SK`] once [`rebuild`] made the team's list rows.
pub const BUILT: &str = "n_built";
/// The most rows one page of the list reads.
pub const MAX_PAGE: usize = 50;
/// The page size when the caller names none.
pub const DEFAULT_PAGE: usize = 25;

/// The tabs, in the order the page shows them.
pub const TABS: [&str; 4] = ["active", "planning", "done", "archived"];

/// Which tab a voyage is on.
pub fn tab_of(st: VoyageState) -> &'static str {
    match st {
        VoyageState::Describing | VoyageState::Reading | VoyageState::Breakdown => "planning",
        VoyageState::Done => "done",
        VoyageState::Archived | VoyageState::Abandoned => "archived",
        VoyageState::Creating
        | VoyageState::Running
        | VoyageState::Paused
        | VoyageState::OverBudget => "active",
    }
}

/// `VLIST#<tab>#`: where a tab's rows start.
pub fn list_prefix(tab: &str) -> String {
    format!("VLIST#{tab}#")
}

/// `VSUM#<id>`: a voyage's progress.
pub fn sum_sk(voyage_id: &str) -> String {
    format!("VSUM#{voyage_id}")
}

const FAR: i64 = 9_999_999_999_999;

/// Newest first as a key that sorts up: the time's distance from far away.
fn newest_first(at: &str) -> String {
    let ms = chrono::DateTime::parse_from_rfc3339(at)
        .map(|d| d.timestamp_millis())
        .unwrap_or(0)
        .clamp(0, FAR);
    format!("{:013}", FAR - ms)
}

/// A voyage's place on its tab: priority (1 first, none last) then the
/// oldest on Active and Planning; the newest finished first on Done; the
/// newest first on Archived.
pub fn order_key(v: &Voyage) -> String {
    match tab_of(v.state) {
        "done" => newest_first(if v.done_at.is_empty() {
            &v.created_at
        } else {
            &v.done_at
        }),
        "archived" => newest_first(&v.created_at),
        _ => {
            let p = if v.priority == 0 {
                u32::MAX
            } else {
                v.priority
            };
            format!("{p:010}#{}", v.created_at)
        }
    }
}

/// The voyage's list row key.
pub fn list_sk(v: &Voyage) -> String {
    format!("{}{}#{}", list_prefix(tab_of(v.state)), order_key(v), v.id)
}

/// The voyage id at the end of a list row key.
pub fn id_of(list_sk: &str) -> &str {
    list_sk.rsplit('#').next().unwrap_or("")
}

/// The voyage as its list row keeps it: the fields the list shows, nothing
/// that grows with the voyage (goal, turns, lanes, risks...).
pub fn card(v: &Voyage) -> Voyage {
    let mut c = v.clone();
    c.goal.clear();
    c.out_of_scope.clear();
    c.milestones.clear();
    c.items.clear();
    c.sources.clear();
    c.requirements.clear();
    c.questions.clear();
    c.reading = Default::default();
    c.turns.clear();
    c.so_far = Default::default();
    c.lanes.clear();
    c.since_yesterday.clear();
    c.recent_decisions.clear();
    c.scope = Default::default();
    c.sync.conflicts.clear();
    c.risks.clear();
    c.shape = Default::default();
    c.waves.clear();
    c.can.clear();
    c.viewer.clear();
    c.made_from_plan = None;
    c
}

/// The list row of a voyage.
pub fn card_row(v: &Voyage) -> Result<Row, StoreError> {
    Ok(Row {
        sk: list_sk(v),
        doc: super::to_doc(&card(v))?,
        rev: 1,
        attrs: vec![
            ("voyage_id".into(), Attr::S(v.id.clone())),
            ("title_lc".into(), Attr::S(v.title.to_lowercase())),
        ],
    })
}

/// The voyage on a list row.
pub fn card_of(row: &Row) -> Option<Voyage> {
    from_doc(row)
}

// ── Progress ────────────────────────────────────────────────────────────────

/// A voyage's items as the list counts them.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Progress {
    /// `merged` counts every merged item, those closed in Jira too;
    /// `done_in_jira` says how many of them were closed there.
    pub counts: StateCounts,
    /// Every item but the dropped ones (those closed in Jira included).
    pub total: u32,
    /// Items re-split from another.
    pub split: u32,
    pub reverted: u32,
    /// Merged or done without a CoderHelm run or pull request: done in the
    /// tracker (Jira) before or beside CoderHelm.
    pub done_outside: u32,
}

/// The counter each part of an item's state adds to.
fn names_of(i: &Item) -> Vec<&'static str> {
    let mut out = vec![match i.state {
        ItemState::Merged if i.done_in_jira() => "n_done_in_jira",
        ItemState::Merged => "n_merged",
        ItemState::Running | ItemState::InReview => "n_running",
        ItemState::Stuck | ItemState::Failed | ItemState::Reverted => "n_stuck",
        ItemState::NeedsAnswer => "n_needs_answer",
        ItemState::Waiting | ItemState::Ready | ItemState::AwaitingApproval => "n_waiting",
        ItemState::Draft | ItemState::NotStarted => "n_not_started",
        ItemState::Dropped => "n_dropped",
    }];
    // The stored counters keep the Jira closes apart (`n_merged` and
    // `n_total` leave them out; rows written before done was done did too),
    // and the read adds them back: see `progress_from`.
    if i.state != ItemState::Dropped && !i.done_in_jira() {
        out.push("n_total");
    }
    if i.origin == "split" {
        out.push("n_split");
    }
    if i.state == ItemState::Reverted {
        out.push("n_reverted");
    }
    if done_outside(i) {
        out.push("n_done_outside");
    }
    out
}

/// Merged with no CoderHelm run or pull request behind it.
pub fn done_outside(i: &Item) -> bool {
    i.state == ItemState::Merged && i.run_id.is_empty() && i.pr_url.is_empty()
}

/// What an item write changes in its voyage's progress (none when nothing
/// the list counts changed).
pub fn item_delta(old: Option<&Item>, new: Option<&Item>) -> Vec<(String, i64)> {
    let mut d: HashMap<&'static str, i64> = HashMap::new();
    for n in old.map(names_of).unwrap_or_default() {
        *d.entry(n).or_default() -= 1;
    }
    for n in new.map(names_of).unwrap_or_default() {
        *d.entry(n).or_default() += 1;
    }
    let mut out: Vec<(String, i64)> = d
        .into_iter()
        .filter(|(_, n)| *n != 0)
        .map(|(k, n)| (k.to_string(), n))
        .collect();
    out.sort();
    out
}

/// Progress from the items themselves.
pub fn progress_of(items: &[Item]) -> Progress {
    let mut n: HashMap<String, i64> = HashMap::new();
    for i in items {
        for k in names_of(i) {
            *n.entry(k.to_string()).or_default() += 1;
        }
    }
    progress_from(&n)
}

fn progress_from(n: &HashMap<String, i64>) -> Progress {
    let g = |k: &str| n.get(k).copied().unwrap_or(0).max(0) as u32;
    // Done is done: a close in Jira is merged and in the total.
    let jira = g("n_done_in_jira");
    Progress {
        counts: StateCounts {
            merged: g("n_merged") + jira,
            done_in_jira: jira,
            running: g("n_running"),
            stuck: g("n_stuck"),
            needs_answer: g("n_needs_answer"),
            waiting: g("n_waiting"),
            not_started: g("n_not_started"),
            dropped: g("n_dropped"),
        },
        total: g("n_total") + jira,
        split: g("n_split"),
        reverted: g("n_reverted"),
        done_outside: g("n_done_outside"),
    }
}

/// The numbers on a row (its `n_*` attributes).
pub fn numbers(row: &Row) -> HashMap<String, i64> {
    row.attrs
        .iter()
        .filter_map(|(k, v)| match v {
            Attr::N(n) => Some((k.clone(), *n)),
            _ => None,
        })
        .collect()
}

/// A voyage's progress from its `VSUM` row.
pub fn progress_of_row(row: &Row) -> Progress {
    progress_from(&numbers(row))
}

/// The `VSUM` row for a progress, every number set.
pub fn progress_row(voyage_id: &str, p: &Progress) -> Row {
    let c = &p.counts;
    let n = |k: &str, v: u32| (k.to_string(), Attr::N(v as i64));
    Row {
        sk: sum_sk(voyage_id),
        doc: String::new(),
        rev: 1,
        attrs: vec![
            // Stored apart, as `names_of` counts them; the read adds them.
            n("n_merged", c.merged.saturating_sub(c.done_in_jira)),
            n("n_done_in_jira", c.done_in_jira),
            n("n_running", c.running),
            n("n_stuck", c.stuck),
            n("n_needs_answer", c.needs_answer),
            n("n_waiting", c.waiting),
            n("n_not_started", c.not_started),
            n("n_dropped", c.dropped),
            n("n_total", p.total.saturating_sub(c.done_in_jira)),
            n("n_split", p.split),
            n("n_reverted", p.reverted),
            n("n_done_outside", p.done_outside),
        ],
    }
}

// ── Tab counts ──────────────────────────────────────────────────────────────

/// The Jira projects a voyage uses (its project and its epic's).
pub fn projects(v: &Voyage) -> Vec<String> {
    let t = &v.settings.tracker;
    if !t.jira {
        return Vec::new();
    }
    let mut out: Vec<String> = t
        .jira_project
        .iter()
        .cloned()
        .chain(
            t.jira_epic
                .as_deref()
                .and_then(|e| e.split('-').next())
                .map(str::to_string),
        )
        .map(|k| k.trim().to_ascii_uppercase())
        .filter(|k| !k.is_empty() && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
        .collect();
    out.sort();
    out.dedup();
    out
}

/// What a voyage row write changes in the team's counts.
pub fn count_delta(old: Option<&Voyage>, new: &Voyage) -> Vec<(String, i64)> {
    let mut d: HashMap<String, i64> = HashMap::new();
    if let Some(o) = old {
        *d.entry(format!("n_{}", tab_of(o.state))).or_default() -= 1;
        for p in projects(o) {
            *d.entry(format!("n_proj_{p}")).or_default() -= 1;
        }
    }
    *d.entry(format!("n_{}", tab_of(new.state))).or_default() += 1;
    for p in projects(new) {
        *d.entry(format!("n_proj_{p}")).or_default() += 1;
    }
    let mut out: Vec<(String, i64)> = d.into_iter().filter(|(_, n)| *n != 0).collect();
    out.sort();
    out
}

/// The team's counts, read once per list.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Counts {
    pub active: u32,
    pub planning: u32,
    pub done: u32,
    pub archived: u32,
    /// Jira projects some voyage uses.
    pub projects: Vec<String>,
    /// The team's list rows were made.
    pub built: bool,
}

impl Counts {
    pub fn of(&self, tab: &str) -> u32 {
        match tab {
            "active" => self.active,
            "planning" => self.planning,
            "done" => self.done,
            _ => self.archived,
        }
    }
}

pub fn counts_of_row(row: Option<&Row>) -> Counts {
    let Some(row) = row else {
        return Counts::default();
    };
    let n = numbers(row);
    let g = |k: &str| n.get(k).copied().unwrap_or(0).max(0) as u32;
    let mut projects: Vec<String> = n
        .iter()
        .filter(|(_, v)| **v > 0)
        .filter_map(|(k, _)| k.strip_prefix("n_proj_").map(str::to_string))
        .collect();
    projects.sort();
    Counts {
        active: g("n_active"),
        planning: g("n_planning"),
        done: g("n_done"),
        archived: g("n_archived"),
        projects,
        built: g(BUILT) > 0,
    }
}

/// The team's counts.
pub async fn counts(store: &dyn VoyageStore, team: &str) -> Result<Counts, String> {
    Ok(counts_of_row(store.get(team, COUNT_SK).await?.as_ref()))
}

// ── Writes ──────────────────────────────────────────────────────────────────

/// The list rows a voyage row write takes with it: the list row put (and
/// the old one taken away when the voyage moved), and the counts.
pub fn head_ops(old: Option<&Voyage>, new: &Voyage) -> Result<Vec<Op>, StoreError> {
    let mut ops = Vec::new();
    let row = card_row(new)?;
    if let Some(o) = old {
        let was = list_sk(o);
        if was != row.sk {
            ops.push(Op::Delete { sk: was });
        }
    }
    ops.push(Op::Put {
        row,
        expected: None,
    });
    let changed = match old {
        Some(o) => tab_of(o.state) != tab_of(new.state) || projects(o) != projects(new),
        None => true,
    };
    if changed {
        let add = count_delta(old, new);
        if !add.is_empty() {
            ops.push(Op::Add {
                sk: COUNT_SK.into(),
                add,
            });
        }
    }
    Ok(ops)
}

/// The progress change an item write takes with it.
pub fn item_ops(voyage_id: &str, old: Option<&Item>, new: Option<&Item>) -> Vec<Op> {
    let add = item_delta(old, new);
    if add.is_empty() {
        Vec::new()
    } else {
        vec![Op::Add {
            sk: sum_sk(voyage_id),
            add,
        }]
    }
}

// ── Making and mending ──────────────────────────────────────────────────────

/// Makes the team's list rows from its voyages and items, in one read of
/// every voyage row and item row (once per team: the list calls it while
/// [`BUILT`] is missing). Returns the counts.
pub async fn rebuild(store: &dyn VoyageStore, team: &str) -> Result<Counts, String> {
    let rows = store.query_prefix(team, "PLAN#", false).await?;
    let mut heads: Vec<Voyage> = Vec::new();
    let mut items: HashMap<String, Vec<Item>> = HashMap::new();
    for row in &rows {
        let Some(rest) = row.sk.strip_prefix("PLAN#") else {
            continue;
        };
        match rest.split_once("#TASK#") {
            Some((id, _)) if !id.contains('#') => {
                if let Some(i) = from_doc::<Item>(row) {
                    items.entry(id.to_string()).or_default().push(i);
                }
            }
            Some(_) => {}
            None if !rest.contains('#') => {
                // A plain plan's row doesn't read as a voyage.
                if let Some(v) = from_doc::<Voyage>(row).filter(|_| is_voyage(row)) {
                    heads.push(v);
                }
            }
            None => {}
        }
    }
    let mut add: HashMap<String, i64> = HashMap::new();
    let mut writes: Vec<Row> = Vec::with_capacity(heads.len() * 2);
    for v in &heads {
        for (k, n) in count_delta(None, v) {
            *add.entry(k).or_default() += n;
        }
        writes.push(card_row(v).map_err(|e| e.to_string())?);
        let p = progress_of(items.get(&v.id).map(Vec::as_slice).unwrap_or(&[]));
        writes.push(progress_row(&v.id, &p));
    }
    // Sixteen at a time: a team with thousands of voyages is made in seconds.
    for chunk in writes.chunks(16) {
        let puts: Vec<_> = chunk.iter().map(|row| store.put(team, row, None)).collect();
        for r in futures::future::join_all(puts).await {
            r?;
        }
    }
    let mut attrs: Vec<(String, Attr)> = TABS
        .iter()
        .map(|t| {
            (
                format!("n_{t}"),
                Attr::N(add.get(&format!("n_{t}")).copied().unwrap_or(0)),
            )
        })
        .collect();
    attrs.extend(
        add.iter()
            .filter(|(k, _)| k.starts_with("n_proj_"))
            .map(|(k, n)| (k.clone(), Attr::N(*n))),
    );
    attrs.push((BUILT.into(), Attr::N(1)));
    let row = Row {
        sk: COUNT_SK.into(),
        doc: String::new(),
        rev: 1,
        attrs,
    };
    store.put(team, &row, None).await?;
    Ok(counts_of_row(Some(&row)))
}

/// A voyage row is a voyage (not a plain plan): its doc has a voyage state.
fn is_voyage(row: &Row) -> bool {
    serde_json::from_str::<serde_json::Value>(&row.doc)
        .ok()
        .and_then(|d| d.get("state").and_then(|s| s.as_str()).map(|_| ()))
        .is_some()
}

/// Puts a whole voyage's list rows right: its progress from its items and
/// its list row from its voyage row. For callers that read the whole voyage
/// anyway (the voyage page).
pub async fn reconcile(store: &dyn VoyageStore, team: &str, v: &Voyage) -> Result<(), String> {
    let want = progress_of(&v.items);
    let have = store.get(team, &sum_sk(&v.id)).await?;
    if have.as_ref().map(progress_of_row) != Some(want.clone()) {
        store.put(team, &progress_row(&v.id, &want), None).await?;
    }
    if store.get(team, &list_sk(v)).await?.is_none() {
        store
            .put(team, &card_row(v).map_err(|e| e.to_string())?, None)
            .await?;
    }
    Ok(())
}

/// The counts when a tab was read to its end in one page: put right when
/// they drifted.
pub async fn settle_count(
    store: &dyn VoyageStore,
    team: &str,
    tab: &str,
    seen: u32,
    counts: &Counts,
) -> Result<(), String> {
    if counts.of(tab) == seen {
        return Ok(());
    }
    let mut row = store.get(team, COUNT_SK).await?.unwrap_or_default();
    row.sk = COUNT_SK.into();
    row.attrs = vec![(format!("n_{tab}"), Attr::N(seen as i64))];
    store.put(team, &row, None).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::voyage_store::{self as store, MemoryVoyages};
    use serde_json::json;

    const TEAM: &str = "TEAM#acme";

    fn voyage(n: usize, state: &str, priority: u32) -> Voyage {
        serde_json::from_value(json!({
            "id": format!("V{n:05}"), "title": format!("Voyage {n}"), "state": state,
            "owner": "USER#dana", "owner_name": "Dana Ortiz", "settings": {},
            "priority": priority, "created_at": format!("2026-11-01T00:00:{:02}Z", n % 60),
        }))
        .unwrap()
    }

    fn item(n: usize, state: &str) -> Item {
        serde_json::from_value(json!({
            "id": format!("I{n:05}"), "n": format!("1.{n}"), "key": format!("ACME-{n}"), "milestone_id": "M1", "repo": "acme/web",
            "title": format!("Issue {n}"), "state": state, "order": n,
        }))
        .unwrap()
    }

    #[test]
    fn active_orders_by_priority_with_none_last_and_done_newest_first() {
        let a = list_sk(&voyage(1, "running", 2));
        let b = list_sk(&voyage(2, "running", 1));
        let c = list_sk(&voyage(3, "running", 0));
        assert!(b < a && a < c);
        let mut old = voyage(4, "done", 0);
        old.done_at = "2026-11-02T00:00:00Z".into();
        let mut new = voyage(5, "done", 0);
        new.done_at = "2026-12-02T00:00:00Z".into();
        assert!(list_sk(&new) < list_sk(&old));
        assert_eq!(id_of(&list_sk(&new)), "V00005");
    }

    #[test]
    fn an_item_write_moves_one_count_and_done_in_jira_is_its_own() {
        let mut a = item(1, "waiting");
        let mut b = a.clone();
        b.state = ItemState::Merged;
        assert_eq!(
            item_delta(Some(&a), Some(&b)),
            vec![
                ("n_done_outside".to_string(), 1),
                ("n_merged".to_string(), 1),
                ("n_waiting".to_string(), -1)
            ]
        );
        a.state = ItemState::Merged;
        a.run_id = "run-1".into();
        assert_eq!(item_delta(Some(&a), Some(&a)), vec![]);
        let p = progress_of(&[a, b, item(3, "dropped")]);
        assert_eq!(
            (p.counts.merged, p.total, p.done_outside, p.counts.dropped),
            (2, 2, 1, 1)
        );
    }

    #[test]
    fn done_in_jira_is_merged_and_in_the_total_after_a_write_and_a_read() {
        let mut jira = item(1, "merged");
        jira.status_line = crate::voyage_sync::epic::DONE_IN_JIRA.into();
        let mut ours = item(2, "merged");
        ours.pr_url = "https://github.com/acme/web/pull/7".into();
        ours.pr_number = 7;
        let p = progress_of(&[jira.clone(), ours, item(3, "waiting")]);
        assert_eq!(
            (
                p.counts.done_in_jira,
                p.counts.merged,
                p.counts.waiting,
                p.total
            ),
            (1, 2, 1, 3)
        );
        let row = progress_row("V00001", &p);
        assert_eq!(progress_of_row(&row), p);
        // A row written before done was done (Jira closes apart) reads the
        // same way.
        let old: HashMap<String, i64> = [
            ("n_merged", 1),
            ("n_done_in_jira", 1),
            ("n_waiting", 1),
            ("n_total", 2),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
        let o = progress_from(&old);
        assert_eq!((o.counts.merged, o.counts.done_in_jira, o.total), (2, 1, 3));
        // Item writes move the stored counters; the read includes the close.
        let mut sum: HashMap<String, i64> = HashMap::new();
        let mut before = jira.clone();
        before.state = ItemState::Waiting;
        before.status_line.clear();
        for (k, d) in item_delta(None, Some(&before)) {
            *sum.entry(k).or_default() += d;
        }
        for (k, d) in item_delta(Some(&before), Some(&jira)) {
            *sum.entry(k).or_default() += d;
        }
        let r = progress_from(&sum);
        assert_eq!((r.counts.merged, r.counts.done_in_jira, r.total), (1, 1, 1));
        let mut back = jira.clone();
        back.state = ItemState::Waiting;
        back.status_line.clear();
        assert_eq!(
            item_delta(Some(&jira), Some(&back)),
            vec![
                ("n_done_in_jira".to_string(), -1),
                ("n_done_outside".to_string(), -1),
                ("n_total".to_string(), 1),
                ("n_waiting".to_string(), 1)
            ]
        );
    }

    #[tokio::test]
    async fn writes_keep_the_list_rows_and_counts_with_them() {
        let s = MemoryVoyages::default();
        let mut v = voyage(1, "breakdown", 0);
        v.settings.tracker.jira = true;
        v.settings.tracker.jira_epic = Some("ACME-511".into());
        v.items = vec![item(1, "merged"), item(2, "not_started")];
        store::save_new(&s, TEAM, &v).await.unwrap();
        let c = counts(&s, TEAM).await.unwrap();
        assert_eq!((c.planning, c.active), (1, 0));
        assert_eq!(c.projects, vec!["ACME".to_string()]);
        store::patch(&s, TEAM, "V00001", |v| v.state = VoyageState::Running)
            .await
            .unwrap();
        let c = counts(&s, TEAM).await.unwrap();
        assert_eq!((c.planning, c.active), (0, 1));
        let keys = s.keys(TEAM);
        assert_eq!(keys.iter().filter(|k| k.starts_with("VLIST#")).count(), 1);
        assert!(keys.iter().any(|k| k.starts_with("VLIST#active#")));
        store::remove_item(&s, TEAM, "V00001", "I00002")
            .await
            .unwrap();
        let sum = s.get(TEAM, &sum_sk("V00001")).await.unwrap().unwrap();
        assert_eq!(progress_of_row(&sum).total, 1);
    }

    #[tokio::test]
    async fn a_page_reads_its_rows_and_no_more_among_ten_thousand() {
        let s = MemoryVoyages::default();
        for n in 0..10_000 {
            let v = voyage(n, if n % 2 == 0 { "running" } else { "breakdown" }, 0);
            s.put(TEAM, &card_row(&v).unwrap(), None).await.unwrap();
        }
        let before = s.reads();
        let p = s
            .page(TEAM, &list_prefix("active"), None, DEFAULT_PAGE, None)
            .await
            .unwrap();
        assert_eq!(p.rows.len(), DEFAULT_PAGE);
        assert_eq!(s.reads() - before, DEFAULT_PAGE);
        let next = p.next.unwrap();
        let p2 = s
            .page(
                TEAM,
                &list_prefix("active"),
                Some(&next),
                DEFAULT_PAGE,
                None,
            )
            .await
            .unwrap();
        assert!(p2.rows.iter().all(|r| r.sk > next));
        assert_eq!(s.reads() - before, 2 * DEFAULT_PAGE);
    }

    #[tokio::test]
    async fn reconcile_puts_drifted_progress_right() {
        let s = MemoryVoyages::default();
        let mut v = voyage(1, "running", 1);
        v.items = vec![item(1, "merged"), item(2, "running")];
        store::save_new(&s, TEAM, &v).await.unwrap();
        s.put(TEAM, &progress_row(&v.id, &Progress::default()), None)
            .await
            .unwrap();
        reconcile(&s, TEAM, &v).await.unwrap();
        let sum = s.get(TEAM, &sum_sk(&v.id)).await.unwrap().unwrap();
        assert_eq!(progress_of_row(&sum), progress_of(&v.items));
    }
}
