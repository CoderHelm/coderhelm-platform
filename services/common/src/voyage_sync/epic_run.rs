//! Runs the epic sync ([`super::epic`]) against the stores and the Jira
//! app: linking a voyage to an epic, a whole read (on link, on "Sync now",
//! every 15 minutes from the worker's sweep, and when an event says the
//! epic's membership, a type or the rank changed), one forwarded event,
//! keeping one side of a conflict, and the run-state moves a ticket owes.
//!
//! A read that fails part way changes nothing: an issue missing from half a
//! read is never taken for one that left the epic.

use std::collections::BTreeMap;

use serde_json::Value;

use super::epic::{self, EpicView, Gone, Outcome, Source, Write};
use super::jira::{self, ForgeJira, Moment};
use super::store::{Snapshot, SyncRows, VoyageRows};
use super::TrackerError;
use crate::voyage::{Decision, DecisionKind, Item, ItemState, SyncState, Voyage};

/// What the sync works with.
pub struct Ports<'a> {
    pub team: &'a str,
    pub rows: &'a dyn VoyageRows,
    pub sync: &'a dyn SyncRows,
    /// The team's Jira app, when connected.
    pub jira: Option<&'a ForgeJira>,
    /// Why there is no Jira app, in words.
    pub jira_off: &'a str,
    /// The person who asked (a user id) and their name, or `coderhelm`.
    pub by: &'a str,
    pub by_name: &'a str,
    pub now: chrono::DateTime<chrono::Utc>,
}

impl Ports<'_> {
    fn ts(&self) -> String {
        self.now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    }
    fn site(&self) -> String {
        self.jira.map(|j| j.site.clone()).unwrap_or_default()
    }
    async fn log(
        &self,
        voyage_id: &str,
        text: String,
        affects: Vec<String>,
        from_jira: Option<&str>,
    ) {
        let (by, by_name) = match from_jira {
            Some(who) => ("jira".to_string(), who.to_string()),
            None => (self.by.to_string(), self.by_name.to_string()),
        };
        let d = Decision {
            id: ulid::Ulid::new().to_string(),
            kind: DecisionKind::Tracker,
            text,
            by,
            by_name,
            approved_by: String::new(),
            at: self.ts(),
            affects,
        };
        if let Err(e) = self.rows.decide(self.team, voyage_id, &d).await {
            tracing::warn!(voyage_id, "epic sync decision not written: {e}");
        }
    }
}

/// Why the sync couldn't do what was asked, in words for a person.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    NotFound,
    /// A bad request ("ACME-12 isn't an epic").
    Bad(String),
    /// Another voyage is synced with the epic already.
    Taken(String),
}

/// What a read did, for the response and the logs.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Report {
    pub changed: usize,
    pub added: usize,
    pub conflicts: usize,
    /// The sync state written.
    pub sync: SyncState,
}

/// The app on a site from before epic sync.
pub const OLD_EPIC_APP: &str = "The CoderHelm app on your Jira site is an older version: CoderHelm keeps writing to Jira, but can't read the epic back until the app updates. The update needs no new permissions, so Jira installs it on its own; a Jira admin can also update it under Apps, Manage apps.";

fn valid_key(k: &str) -> bool {
    crate::voyage_intake::links::jira_key(k).as_deref() == Some(k)
}

/// Syncs a voyage with the epic `key`: one epic per voyage, one voyage per
/// epic. The epic's children join the voyage as items.
pub async fn link(p: &Ports<'_>, voyage_id: &str, key: &str) -> Result<Report, Refused> {
    let key = key.trim().to_ascii_uppercase();
    if !valid_key(&key) {
        return Err(Refused::Bad(format!("\"{key}\" isn't a Jira issue key.")));
    }
    let v = p
        .rows
        .load(p.team, voyage_id)
        .await
        .map_err(Refused::Bad)?
        .ok_or(Refused::NotFound)?;
    let Some(j) = p.jira else {
        return Err(Refused::Bad(p.jira_off.to_string()));
    };
    for other in p
        .rows
        .find_by_epic(p.team, &key)
        .await
        .map_err(Refused::Bad)?
    {
        if other != v.id {
            let title = p
                .rows
                .load(p.team, &other)
                .await
                .ok()
                .flatten()
                .map(|o| o.title)
                .unwrap_or_else(|| "another voyage".into());
            return Err(Refused::Taken(format!(
                "{key} is synced with the voyage \"{title}\". An epic syncs with one voyage: unlink it there first."
            )));
        }
    }
    let e = j.epic(&key).await.map_err(|e| {
        if jira::is_old_op(&e) {
            Refused::Bad(OLD_EPIC_APP.into())
        } else if e.status == 404 {
            Refused::Bad(format!(
                "{key} can't be found: it doesn't exist, or the CoderHelm app can't see its project."
            ))
        } else {
            Refused::Bad(format!("Jira said: {}", e.reason))
        }
    })?;
    if e.archived {
        return Err(Refused::Bad(format!(
            "{} is archived in Jira. Restore it to sync with {key}.",
            e.project
        )));
    }
    let mut s = v.settings.clone();
    let before = s.tracker.jira_epic.clone();
    s.tracker.jira = true;
    s.tracker.jira_project = Some(e.project.clone());
    s.tracker.jira_epic = Some(key.clone());
    p.rows
        .save_settings(p.team, &v.id, &s)
        .await
        .map_err(Refused::Bad)?;
    let mut sync = v.sync.clone();
    if before.as_deref() != Some(key.as_str()) {
        sync = SyncState::default();
    }
    sync.parent_key = key.clone();
    sync.parent_url = format!("{}/browse/{key}", p.site());
    let _ = p.rows.save_sync(p.team, &v.id, &sync).await;
    p.log(
        &v.id,
        format!(
            "{} synced the voyage with the Jira epic {key} (\"{}\").",
            p.by_name, e.summary
        ),
        vec![],
        None,
    )
    .await;
    reconcile(
        p,
        &v.id,
        &Source {
            trigger: "link".into(),
            ..Source::default()
        },
        before.as_deref() != Some(key.as_str()),
    )
    .await
    .map_err(Refused::Bad)
}

/// Stops syncing: the voyage keeps its items and their tickets, Jira keeps
/// the epic. Nothing is deleted on either side.
pub async fn unlink(p: &Ports<'_>, voyage_id: &str, why: Option<String>) -> Result<(), Refused> {
    let v = p
        .rows
        .load(p.team, voyage_id)
        .await
        .map_err(Refused::Bad)?
        .ok_or(Refused::NotFound)?;
    let Some(key) = v.settings.tracker.jira_epic.clone() else {
        return Ok(());
    };
    let mut s = v.settings.clone();
    s.tracker.jira_epic = None;
    p.rows
        .save_settings(p.team, &v.id, &s)
        .await
        .map_err(Refused::Bad)?;
    let sync = SyncState {
        status: "off".into(),
        reason: why.clone().unwrap_or_default(),
        ..SyncState::default()
    };
    let _ = p.rows.save_sync(p.team, &v.id, &sync).await;
    match why {
        Some(w) => {
            p.log(
                &v.id,
                format!("{w} The voyage keeps its items and their tickets."),
                vec![],
                Some("Jira"),
            )
            .await
        }
        None => {
            p.log(
                &v.id,
                format!(
                    "{} stopped syncing the voyage with {key}. Both keep what they have.",
                    p.by_name
                ),
                vec![],
                None,
            )
            .await
        }
    }
    Ok(())
}

async fn failing(p: &Ports<'_>, v: &Voyage, mode: &str, reason: String) -> String {
    let mut s = v.sync.clone();
    s.status = if mode == "one_way" {
        "in_sync".into()
    } else {
        "failing".into()
    };
    s.mode = if mode.is_empty() {
        "two_way".into()
    } else {
        mode.into()
    };
    s.reason = reason.clone();
    let _ = p.rows.save_sync(p.team, &v.id, &s).await;
    reason
}

fn refusal_words(
    key: &str,
    e: &TrackerError,
    now: chrono::DateTime<chrono::Utc>,
) -> (String, String) {
    if jira::is_old_op(e) {
        return ("one_way".into(), OLD_EPIC_APP.into());
    }
    match e.status {
        429 => {
            let secs = e
                .reason
                .split_whitespace()
                .find_map(|w| w.parse::<i64>().ok())
                .unwrap_or(60);
            let at = (now + chrono::Duration::seconds(secs)).format("%H:%M UTC");
            (String::new(), format!("Jira asked CoderHelm to slow down. Nothing was changed; the next read is after {at}."))
        }
        401 | 403 => (String::new(), format!("The CoderHelm app isn't allowed to read {key}: Jira said \"{}\".", e.reason)),
        404 => (String::new(), format!("CoderHelm's Jira app can't see {key}: it was deleted, or the app lost access to its project.")),
        0 => (String::new(), "Jira couldn't be reached. Nothing was changed; the next read tries again.".into()),
        _ => (String::new(), format!("Jira said: {}", e.reason)),
    }
}

/// Reads the epic and every child (by rank, page by page), and syncs.
/// `first`: right after linking, children join directly.
pub async fn reconcile(
    p: &Ports<'_>,
    voyage_id: &str,
    src: &Source,
    first: bool,
) -> Result<Report, String> {
    let v = p
        .rows
        .load(p.team, voyage_id)
        .await?
        .ok_or("no such voyage")?;
    let Some(key) = v
        .settings
        .tracker
        .jira_epic
        .clone()
        .filter(|_| v.settings.tracker.jira)
    else {
        return Err("The voyage isn't synced with a Jira epic.".into());
    };
    let Some(j) = p.jira else {
        return Err(failing(p, &v, "", p.jira_off.to_string()).await);
    };
    let info = match j.epic(&key).await {
        Ok(e) => e,
        Err(e) => {
            let (mode, why) = refusal_words(&key, &e, p.now);
            return Err(failing(p, &v, &mode, why).await);
        }
    };
    if info.archived {
        return Err(failing(
            p,
            &v,
            "",
            format!(
                "{} is archived in Jira: nothing is read or written until it is restored.",
                info.project
            ),
        )
        .await);
    }
    let mut view = EpicView {
        epic: info,
        ..EpicView::default()
    };
    let mut page: Option<String> = None;
    loop {
        match j.children(&key, page.as_deref()).await {
            Ok((kids, next)) => {
                view.children.extend(kids);
                if view.children.len() >= epic::MAX_CHILDREN {
                    view.truncated = next.is_some() || view.children.len() > epic::MAX_CHILDREN;
                    view.children.truncate(epic::MAX_CHILDREN);
                    break;
                }
                match next {
                    Some(n) => page = Some(n),
                    None => break,
                }
            }
            Err(e) => {
                let (mode, why) = refusal_words(&key, &e, p.now);
                return Err(failing(p, &v, &mode, why).await);
            }
        }
    }
    let snaps = snapshots(p, &v).await;
    // Items that were children and aren't now: where did they go?
    let seen: std::collections::BTreeSet<String> = view
        .children
        .iter()
        .map(|c| c.key.to_ascii_uppercase())
        .collect();
    let missing: Vec<String> = v
        .items
        .iter()
        .filter(|i| i.state != ItemState::Dropped)
        .filter(|i| {
            snaps
                .get(&i.id)
                .is_some_and(|s| s.parent.eq_ignore_ascii_case(&key))
        })
        .filter_map(|i| i.ticket.as_ref().map(|t| t.key.clone()))
        .filter(|k| !seen.contains(&k.to_ascii_uppercase()))
        .collect();
    if !view.truncated {
        for chunk in missing.chunks(50) {
            match j.whereabouts(chunk).await {
                Ok(g) => view.gone.extend(g),
                Err(e) => {
                    let (mode, why) = refusal_words(&key, &e, p.now);
                    return Err(failing(p, &v, &mode, why).await);
                }
            }
        }
    }
    let o = epic::decide(&v, &view, &snaps, src, first, &p.site(), &p.ts());
    apply(p, &v, o, &snaps, src).await
}

/// One forwarded Jira event about a child (or the epic) of a synced
/// voyage. Events that change membership, a type, links or the rank read
/// the whole epic.
pub async fn on_event(p: &Ports<'_>, voyage_id: &str, payload: &Value) -> Result<Report, String> {
    let v = p
        .rows
        .load(p.team, voyage_id)
        .await?
        .ok_or("no such voyage")?;
    let epic_key = v.settings.tracker.jira_epic.clone().unwrap_or_default();
    // CoderHelm's own write coming back (Forge marks events its app
    // caused): nothing to do; the snapshot already holds what was written.
    if payload["self_generated"] == true {
        return Ok(Report::default());
    }
    let who = payload["user"]["displayName"]
        .as_str()
        .unwrap_or("")
        .to_string();
    let src = Source {
        by: who,
        trigger: "webhook".into(),
    };
    let key = payload["issue"]["key"].as_str().unwrap_or("").to_string();
    let deleted = payload["webhookEvent"]
        .as_str()
        .unwrap_or("")
        .contains("deleted");
    if key.eq_ignore_ascii_case(&epic_key) {
        if deleted {
            unlink(
                p,
                voyage_id,
                Some(format!("The epic {epic_key} was deleted in Jira, so the voyage stopped syncing with it.")),
            )
            .await
            .map_err(|e| format!("{e:?}"))?;
            return Ok(Report::default());
        }
        return reconcile(p, voyage_id, &src, false).await;
    }
    if deleted {
        let snaps = snapshots(p, &v).await;
        let view = EpicView {
            epic: epic::EpicInfo {
                key: epic_key,
                ..Default::default()
            },
            gone: vec![Gone {
                key: key.clone(),
                deleted: true,
                ..Gone::default()
            }],
            ..EpicView::default()
        };
        let o = epic::decide(&v, &view, &snaps, &src, false, &p.site(), &p.ts());
        return apply(p, &v, o, &snaps, &src).await;
    }
    let known = v.items.iter().any(|i| {
        i.ticket
            .as_ref()
            .is_some_and(|t| t.key.eq_ignore_ascii_case(&key))
    });
    if !known || epic::needs_whole_read(payload) {
        return reconcile(p, voyage_id, &src, false).await;
    }
    let Some(child) = epic::child_of(&payload["issue"]) else {
        return Ok(Report::default());
    };
    let snaps = snapshots(p, &v).await;
    let view = EpicView {
        epic: epic::EpicInfo {
            key: epic_key,
            ..Default::default()
        },
        children: vec![child],
        partial: true,
        ..EpicView::default()
    };
    let o = epic::decide(&v, &view, &snaps, &src, false, &p.site(), &p.ts());
    apply(p, &v, o, &snaps, &src).await
}

async fn snapshots(p: &Ports<'_>, v: &Voyage) -> BTreeMap<String, Snapshot> {
    let mut out = BTreeMap::new();
    for id in v
        .items
        .iter()
        .map(|i| i.id.as_str())
        .chain(std::iter::once(epic::EPIC_SNAP))
    {
        if let Ok(Some(s)) = p.sync.snapshot(p.team, &v.id, id).await {
            out.insert(id.to_string(), s);
        }
    }
    out
}

fn moment(s: ItemState) -> Option<Moment> {
    match s {
        ItemState::Running => Some(Moment::Started),
        ItemState::InReview => Some(Moment::PrOpen),
        ItemState::Merged => Some(Moment::Merged),
        _ => None,
    }
}

/// Writes an outcome: items, snapshots, decisions, needs-you, the sync
/// state, then the writes to Jira (whose refusals become the sync's words).
async fn apply(
    p: &Ports<'_>,
    v: &Voyage,
    mut o: Outcome,
    before: &BTreeMap<String, Snapshot>,
    src: &Source,
) -> Result<Report, String> {
    let mut report = Report {
        added: o
            .items
            .iter()
            .filter(|i| !v.items.iter().any(|x| x.id == i.id))
            .count(),
        ..Report::default()
    };
    report.changed = o.items.len() - report.added;
    // Numbers for new items: after the milestone's last.
    let mut after: Voyage = v.clone();
    for i in o.items.iter_mut() {
        if i.n.is_empty() {
            let m = after
                .milestones
                .iter()
                .position(|m| m.id == i.milestone_id)
                .map(|n| n + 1)
                .unwrap_or(1);
            i.n = format!("{m}.{}", i.order);
        }
        match after.items.iter_mut().find(|x| x.id == i.id) {
            Some(x) => *x = i.clone(),
            None => after.items.push(i.clone()),
        }
    }
    // Each item as the store has it now: only what this read changed is
    // written, so a run that started meanwhile, or a person's answer, stays.
    for i in &o.items {
        let r = match v.items.iter().find(|x| x.id == i.id) {
            Some(base) => {
                let (base, ours) = (base.clone(), i.clone());
                p.rows
                    .update_item(p.team, &v.id, &i.id, &move |cur: &mut Item| {
                        *cur = merge_item(&base, &ours, cur);
                    })
                    .await
                    .map(|_| ())
            }
            // New: its id comes from its issue key, so two reads that both
            // add it write the same item once.
            // (Already there from another read: what that read wrote stays.)
            None => {
                let there = p
                    .rows
                    .update_item(p.team, &v.id, &i.id, &|_: &mut Item| {})
                    .await;
                match there {
                    Ok(true) => Ok(()),
                    _ => p.rows.save_item(p.team, &v.id, i).await,
                }
            }
        };
        if let Err(e) = r {
            tracing::warn!(item = %i.id, "epic sync item not saved: {e}");
        }
    }
    if let Some(t) = o.title.clone() {
        let _ = p.rows.patch_head(p.team, &v.id, Some(t), false).await;
    }
    for n in &o.needs {
        let _ = p.sync.add_needs(p.team, &v.id, n).await;
    }
    // Who: the person in Jira when the event named them; CoderHelm for
    // its own writes; else Jira.
    let jira_who = if src.by.trim().is_empty() {
        "Jira".to_string()
    } else {
        format!("{} (Jira)", src.by.trim())
    };
    for (text, affects) in std::mem::take(&mut o.decisions) {
        if text.starts_with("CoderHelm ") {
            p.log(&v.id, text, affects, Some("CoderHelm")).await;
        } else {
            p.log(&v.id, text, affects, Some(&jira_who)).await;
        }
    }
    // The run-state moves the tickets owe.
    let mut snaps = o.snaps.clone();
    for (id, s) in before {
        snaps.entry(id.clone()).or_insert_with(|| s.clone());
    }
    for (id, w) in epic::state_moves(&after, &snaps) {
        o.writes.push(w);
        let _ = id;
    }
    let mut notes: Vec<String> = Vec::new();
    if let Some(j) = p.jira {
        for w in &o.writes {
            match w {
                Write::Edit {
                    key,
                    summary,
                    description,
                } => {
                    if let Err(e) = j
                        .edit(key, summary.as_deref(), description.as_deref())
                        .await
                    {
                        let what = if summary.is_some() {
                            "summary"
                        } else {
                            "description"
                        };
                        notes.push(format!(
                            "CoderHelm's {what} for {key} didn't reach Jira, so Jira's stands: {}",
                            e.reason
                        ));
                    }
                }
                Write::Comment { key, text } => {
                    let _ = j.comment(key, text).await;
                }
                Write::Link { blocker, blocked } => {
                    if let Err(e) = j.link(blocker, blocked).await {
                        notes.push(format!(
                            "\"{blocker} blocks {blocked}\" wasn't made in Jira: {}",
                            e.reason
                        ));
                    }
                }
                Write::Move { key, state } => {
                    let Some(m) = moment(*state) else { continue };
                    let item = after
                        .items
                        .iter()
                        .find(|i| i.ticket.as_ref().is_some_and(|t| &t.key == key));
                    match j.move_for(key, m).await {
                        Ok(moved) => {
                            if let Some(i) = item {
                                let s = snaps.entry(i.id.clone()).or_default();
                                s.pushed_state = epic::pushed_word(*state).into();
                                if moved.is_none()
                                    && *state == ItemState::Merged
                                    && s.category != "done"
                                {
                                    let text = format!(
                                        "CoderHelm merged {} for this issue. Its workflow has no move to a done status from here that CoderHelm can take (none, or one that asks for fields), so the issue stays where it is.",
                                        i.pr_url
                                    );
                                    let _ = j.comment(key, &text).await;
                                    notes.push(format!(
                                        "{key} stays open in Jira: its workflow has no done move CoderHelm can take."
                                    ));
                                }
                                if let Some(to) = moved {
                                    s.status = to;
                                }
                            }
                        }
                        Err(e) => notes.push(format!("{key} wasn't moved in Jira: {}", e.reason)),
                    }
                }
            }
        }
    }
    for (id, s) in &o.snaps {
        let mut s = s.clone();
        if let Some(n) = snaps.get(id) {
            s.pushed_state = n.pushed_state.clone();
        }
        let _ = p.sync.put_snapshot(p.team, &v.id, id, &s).await;
    }
    for (id, s) in &snaps {
        if !o.snaps.contains_key(id) && before.get(id) != Some(s) {
            let _ = p.sync.put_snapshot(p.team, &v.id, id, s).await;
        }
    }
    for n in &notes {
        p.log(&v.id, n.clone(), vec![], None).await;
    }
    if !notes.is_empty() {
        let joined = notes.join(" ");
        o.sync.reason = if o.sync.reason.is_empty() {
            joined
        } else {
            format!("{} {joined}", o.sync.reason)
        };
    }
    report.conflicts = o.sync.conflicts.len();
    let (base, ours) = (v.sync.clone(), o.sync.clone());
    let _ = p
        .rows
        .update_sync(p.team, &v.id, &move |cur: &mut SyncState| {
            *cur = merge_sync(&base, &ours, cur);
        })
        .await;
    report.sync = o.sync;
    Ok(report)
}

/// Fields a run owns: when the store's item changed one of them since the
/// read (a run started, a pull request opened, a person answered), the
/// store's value stands over the sync's.
const RUN_OWNED: &[&str] = &[
    "state",
    "status_line",
    "run_id",
    "runner",
    "pr_url",
    "pr_number",
    "started_at",
    "tokens",
    "failed_checks",
    "failed_runs",
    "accept",
    "accept_print",
    "answered_at",
    "decline_reason",
    "run_where",
    "run_where_by",
];

/// The item the sync writes: `current` (the store's now) with what the sync
/// changed from `base` (what it read) applied, field by field. A field the
/// sync didn't change keeps the store's value; a run-owned field changed in
/// the store since the read keeps the store's value too.
pub fn merge_item(base: &Item, ours: &Item, current: &Item) -> Item {
    let (
        Ok(serde_json::Value::Object(b)),
        Ok(serde_json::Value::Object(o)),
        Ok(serde_json::Value::Object(mut c)),
    ) = (
        serde_json::to_value(base),
        serde_json::to_value(ours),
        serde_json::to_value(current),
    )
    else {
        return current.clone();
    };
    let keys: std::collections::BTreeSet<String> = b.keys().chain(o.keys()).cloned().collect();
    for k in keys {
        let (bv, ov) = (b.get(&k), o.get(&k));
        if bv == ov {
            continue;
        }
        if RUN_OWNED.contains(&k.as_str()) && c.get(&k) != bv {
            continue;
        }
        match ov {
            Some(x) => {
                c.insert(k, x.clone());
            }
            None => {
                c.remove(&k);
            }
        }
    }
    serde_json::from_value(serde_json::Value::Object(c)).unwrap_or_else(|_| current.clone())
}

/// The sync state the read writes: its own, without a clash a person
/// settled while it read, and with one another read raised meanwhile.
pub fn merge_sync(base: &SyncState, ours: &SyncState, current: &SyncState) -> SyncState {
    let mut out = ours.clone();
    let had = |id: &str| base.conflicts.iter().any(|c| c.id == id);
    let has_now = |id: &str| current.conflicts.iter().any(|c| c.id == id);
    out.conflicts.retain(|c| !(had(&c.id) && !has_now(&c.id)));
    for c in &current.conflicts {
        if !had(&c.id) && !out.conflicts.iter().any(|x| x.id == c.id) {
            out.conflicts.push(c.clone());
        }
    }
    out.status = if out.conflicts.iter().any(|c| c.kept.is_empty()) {
        "conflict".into()
    } else if out.status == "conflict" {
        "in_sync".into()
    } else {
        out.status
    };
    out
}

/// Only the run-state moves the tickets owe (after a run started, opened
/// its pull request or merged). No read of the epic.
pub async fn push_moves(p: &Ports<'_>, voyage_id: &str) -> Result<(), String> {
    let v = p
        .rows
        .load(p.team, voyage_id)
        .await?
        .ok_or("no such voyage")?;
    if v.settings.tracker.jira_epic.is_none() {
        return Ok(());
    }
    let snaps = snapshots(p, &v).await;
    if epic::state_moves(&v, &snaps).is_empty() {
        return Ok(());
    }
    let o = Outcome {
        sync: v.sync.clone(),
        ..Outcome::default()
    };
    apply(p, &v, o, &snaps, &Source::default())
        .await
        .map(|_| ())
}

/// What keeping a side did: the caller stops the run and pauses the voyage.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Kept {
    pub stop_run: Option<String>,
    pub pause: bool,
    pub text: String,
}

/// Keeps `keep` (`jira` or `coderhelm`) for one conflict (by its id), or
/// for every open conflict of an item (`item:<id>`), and applies it.
pub async fn keep(
    p: &Ports<'_>,
    voyage_id: &str,
    which: &str,
    keep: &str,
) -> Result<Kept, Refused> {
    let v = p
        .rows
        .load(p.team, voyage_id)
        .await
        .map_err(Refused::Bad)?
        .ok_or(Refused::NotFound)?;
    let chosen: Vec<_> = v
        .sync
        .conflicts
        .iter()
        .filter(|c| match which.strip_prefix("item:") {
            Some(item) => c.item_id == item,
            None => c.id == which,
        })
        .cloned()
        .collect();
    if chosen.is_empty() {
        return Err(Refused::Bad("That conflict was settled already.".into()));
    }
    let mut out = Kept::default();
    let mut sync = v.sync.clone();
    let mut items: BTreeMap<String, Item> = BTreeMap::new();
    let mut writes = Vec::new();
    let mut texts = Vec::new();
    for c in &chosen {
        let item = items
            .get(&c.item_id)
            .cloned()
            .or_else(|| v.items.iter().find(|i| i.id == c.item_id).cloned());
        let snap = p
            .sync
            .snapshot(p.team, &v.id, &c.item_id)
            .await
            .ok()
            .flatten();
        let s = epic::settle(c, keep, item.as_ref(), snap.as_ref()).map_err(Refused::Bad)?;
        let mut changed = s.item.clone();
        if c.field == "link" && keep == "jira" {
            let blocker = epic::link_blocker(c);
            if let (Some(i), Some(dep)) = (
                item.as_ref(),
                v.items.iter().find(|x| {
                    x.ticket
                        .as_ref()
                        .is_some_and(|t| t.key.eq_ignore_ascii_case(&blocker))
                }),
            ) {
                let mut it = changed.clone().unwrap_or_else(|| i.clone());
                it.depends_on.retain(|d| d.item != dep.id);
                changed = Some(it);
            }
        }
        if let Some(it) = changed {
            items.insert(it.id.clone(), it);
        }
        writes.extend(s.writes);
        out.pause |= s.pause;
        if s.stop_run.is_some() {
            out.stop_run = s.stop_run;
        }
        texts.push(s.text);
        sync.conflicts.retain(|x| x.id != c.id);
        // A snapshot that now agrees: the same clash isn't raised again.
        if let (Some(mut sn), Some(it)) = (snap, items.get(&c.item_id).or(item.as_ref())) {
            sn.item_title = crate::voyage_sync::text_hash(&it.title);
            sn.item_text = crate::voyage_sync::text_hash(&epic::item_text_for(it));
            let _ = p.sync.put_snapshot(p.team, &v.id, &c.item_id, &sn).await;
        }
    }
    for it in items.values() {
        p.rows
            .save_item(p.team, &v.id, it)
            .await
            .map_err(Refused::Bad)?;
    }
    if let Some(j) = p.jira {
        for w in &writes {
            let r = match w {
                Write::Edit {
                    key,
                    summary,
                    description,
                } => {
                    j.edit(key, summary.as_deref(), description.as_deref())
                        .await
                }
                Write::Link { blocker, blocked } => j.link(blocker, blocked).await,
                Write::Comment { key, text } => j.comment(key, text).await,
                Write::Move { .. } => Ok(()),
            };
            if let Err(e) = r {
                texts.push(format!("Jira refused the change: {}", e.reason));
            }
        }
    }
    let ids: std::collections::BTreeSet<String> =
        chosen.iter().map(|c| c.item_id.clone()).collect();
    for id in &ids {
        let _ = p.sync.clear_needs(p.team, &v.id, id).await;
    }
    if out.pause {
        let _ = p.rows.patch_head(p.team, &v.id, None, true).await;
    }
    sync.status = if sync.conflicts.iter().any(|c| c.kept.is_empty()) {
        "conflict".into()
    } else if sync.status == "conflict" {
        "in_sync".into()
    } else {
        sync.status.clone()
    };
    let _ = p.rows.save_sync(p.team, &v.id, &sync).await;
    out.text = texts.join(". ");
    p.log(
        &v.id,
        format!("{}: {}.", p.by_name, out.text),
        ids.into_iter().filter(|i| !i.is_empty()).collect(),
        None,
    )
    .await;
    Ok(out)
}

/// The sweep reads each synced epic at most this often: missed webhooks
/// are caught within this time.
pub const PERIOD_SECS: i64 = 15 * 60;

/// Whether a voyage's epic is due a whole read: synced with an epic,
/// running, paused, over budget, or not started yet (its breakdown shows
/// the epic's issues, so it follows them too), and not read in the last
/// [`PERIOD_SECS`] (minus a minute, so a 15-minute sweep never skips).
pub fn due(v: &Voyage, now: chrono::DateTime<chrono::Utc>) -> bool {
    use crate::voyage::VoyageState as S;
    if !v.settings.tracker.jira || v.settings.tracker.jira_epic.is_none() {
        return false;
    }
    if !matches!(
        v.state,
        S::Breakdown | S::Running | S::Paused | S::OverBudget
    ) {
        return false;
    }
    match chrono::DateTime::parse_from_rfc3339(&v.sync.last_synced_at) {
        Ok(t) => (now - t.with_timezone(&chrono::Utc)).num_seconds() >= PERIOD_SECS - 60,
        Err(_) => true,
    }
}

#[cfg(test)]
#[path = "epic_run_tests.rs"]
mod tests;
