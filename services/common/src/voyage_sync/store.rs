//! What the ticket sync reads and writes.
//!
//! - [`VoyageRows`]: the voyage's own rows (the plan row, its items, the
//!   decisions log and the events). The model's store
//!   (`common::voyage_store`) implements it; until then [`MemStore`] does,
//!   for tests.
//! - [`SyncRows`]: this module's own rows: one claim per item and tracker
//!   (so a retry never makes a ticket twice), the text last synced with the
//!   tracker (so an edit on both sides is seen), and the needs-you entries a
//!   sync raised (conflicts, proposed scope changes). The gateway keeps them
//!   on the plans table under `VOYAGE#<id>#SYNC#...`.

use std::collections::BTreeMap;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::voyage::{Decision, Event, Item, NeedsYou, Settings, SyncState, TicketLink, Voyage};

/// A claim on making one ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Claim {
    /// Nobody made it: this caller makes it now.
    New,
    /// It was made (or linked) already: use it.
    Made { link: TicketLink },
    /// Another attempt took the claim at `since` (unix seconds) and hasn't
    /// recorded a ticket: it may be making it now, or it stopped half way.
    InFlight { since: i64 },
}

/// How long an attempt may hold a claim before another settles it.
pub const IN_FLIGHT_SECS: i64 = 120;

/// The text last synced between an item and its ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct Snapshot {
    /// The ticket key it was synced with.
    pub key: String,
    /// [`super::text_hash`] of the ticket's title and description then.
    pub tracker_title: String,
    pub tracker_text: String,
    /// The same of the item's title and the text CoderHelm wrote then.
    pub item_title: String,
    pub item_text: String,
    /// The ticket's description then, as text (to tell what an edit added).
    #[serde(default)]
    pub text: String,
    /// The tracker's status, assignee and sprint as last seen.
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub assignee: String,
    #[serde(default)]
    pub sprint: String,
    /// Epic sync: the parent (epic) key, status category, resolution,
    /// issue type, rank, story points and the child keys that block it,
    /// as last read from Jira.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub parent: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub category: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub resolution: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub issue_type: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub rank: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub points: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocked_by: Vec<String>,
    /// The item state whose status CoderHelm last moved the ticket for
    /// (so a person moving it back afterwards isn't fought).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub pushed_state: String,
}

/// The voyage's rows, as the model's store keeps them.
#[async_trait::async_trait]
pub trait VoyageRows: Send + Sync {
    async fn load(&self, team: &str, voyage_id: &str) -> Result<Option<Voyage>, String>;
    async fn save_item(&self, team: &str, voyage_id: &str, item: &Item) -> Result<(), String>;
    async fn save_settings(
        &self,
        team: &str,
        voyage_id: &str,
        settings: &Settings,
    ) -> Result<(), String>;
    async fn save_sync(&self, team: &str, voyage_id: &str, sync: &SyncState) -> Result<(), String>;
    /// Changes one item as the store has it now (revision-checked where the
    /// store keeps revisions), never a copy read earlier. `false` when the
    /// item isn't there.
    async fn update_item(
        &self,
        team: &str,
        voyage_id: &str,
        item_id: &str,
        f: &(dyn for<'x> Fn(&'x mut Item) + Send + Sync),
    ) -> Result<bool, String>;
    /// Changes the voyage's sync state as the store has it now.
    async fn update_sync(
        &self,
        team: &str,
        voyage_id: &str,
        f: &(dyn for<'x> Fn(&'x mut SyncState) + Send + Sync),
    ) -> Result<(), String>;
    /// The item's key becomes `new_key`; its old key is kept as an alias and
    /// its order rules are re-keyed (`order_rules::sync_source`).
    async fn rekey(
        &self,
        team: &str,
        voyage_id: &str,
        item_id: &str,
        new_key: &str,
    ) -> Result<(), String>;
    /// The voyage and item a ticket key (or alias) belongs to.
    async fn find_by_ticket(
        &self,
        team: &str,
        key: &str,
    ) -> Result<Option<(String, String)>, String>;
    async fn decide(&self, team: &str, voyage_id: &str, d: &Decision) -> Result<(), String>;
    async fn event(&self, team: &str, voyage_id: &str, e: &Event) -> Result<(), String>;
    /// The voyages synced with the Jira epic `key` (its
    /// `settings.tracker.jira_epic`), that aren't archived or abandoned.
    async fn find_by_epic(&self, team: &str, key: &str) -> Result<Vec<String>, String>;
    /// The voyage's title becomes `title` (the epic was renamed), and a
    /// running voyage pauses when `pause` (the epic closed, Jira's kept).
    async fn patch_head(
        &self,
        team: &str,
        voyage_id: &str,
        title: Option<String>,
        pause: bool,
    ) -> Result<(), String>;
    /// Every voyage of the team in any state, rows only (no items): what
    /// epic discovery checks before it makes one.
    async fn all(&self, team: &str) -> Result<Vec<Voyage>, String>;
    /// Writes a new voyage (refused when its id is taken).
    async fn create(&self, team: &str, v: &Voyage) -> Result<(), String>;
}

/// A voyage that still takes part in a sync: not archived or abandoned.
pub fn syncs(v: &Voyage) -> bool {
    !matches!(
        v.state,
        crate::voyage::VoyageState::Archived | crate::voyage::VoyageState::Abandoned
    )
}

fn head(v: &mut Voyage, title: Option<&str>, pause: bool) {
    if let Some(t) = title.map(str::trim).filter(|t| !t.is_empty()) {
        v.title = crate::truncate_str(t, 120).to_string();
    }
    if pause && v.state == crate::voyage::VoyageState::Running {
        v.state = crate::voyage::VoyageState::Paused;
    }
}

fn epic_is(v: &Voyage, key: &str) -> bool {
    v.settings.tracker.jira
        && v.settings
            .tracker
            .jira_epic
            .as_deref()
            .is_some_and(|e| e.trim().eq_ignore_ascii_case(key.trim()))
}

/// The sync's own rows.
#[async_trait::async_trait]
pub trait SyncRows: Send + Sync {
    /// Takes the claim on `key` ([`super::claim_key`]) at `now`, or says who
    /// has it. A claim in flight longer than [`IN_FLIGHT_SECS`] is answered
    /// as in flight too: the caller settles it by finding the ticket's
    /// marker, then [`SyncRows::made`] or [`SyncRows::retake`].
    async fn claim(&self, team: &str, key: &str, now: i64) -> Result<Claim, String>;
    /// Takes over a claim in flight since `since` (only if it still is).
    async fn retake(&self, team: &str, key: &str, since: i64, now: i64) -> Result<bool, String>;
    /// Records the ticket made (or linked) for `key`.
    async fn made(&self, team: &str, key: &str, link: &TicketLink) -> Result<(), String>;
    /// Gives a claim back after the tracker refused: the next try makes it.
    async fn release(&self, team: &str, key: &str) -> Result<(), String>;
    /// Forgets a made ticket (it was deleted in the tracker and is made again).
    async fn forget(&self, team: &str, key: &str) -> Result<(), String>;
    /// Every ticket recorded for the voyage, by claim key.
    async fn made_for(
        &self,
        team: &str,
        voyage_id: &str,
    ) -> Result<BTreeMap<String, TicketLink>, String>;
    async fn snapshot(
        &self,
        team: &str,
        voyage_id: &str,
        item_id: &str,
    ) -> Result<Option<Snapshot>, String>;
    async fn put_snapshot(
        &self,
        team: &str,
        voyage_id: &str,
        item_id: &str,
        s: &Snapshot,
    ) -> Result<(), String>;
    /// A needs-you entry the sync raised (`conflict`, `scope_proposal`,
    /// `ticket_deleted`), kept until a person answers it.
    async fn add_needs(&self, team: &str, voyage_id: &str, n: &NeedsYou) -> Result<(), String>;
    async fn needs(&self, team: &str, voyage_id: &str) -> Result<Vec<NeedsYou>, String>;
    /// Removes the needs-you entries the sync raised for `item_id` (all of
    /// its kinds), once a person answered.
    async fn clear_needs(&self, team: &str, voyage_id: &str, item_id: &str) -> Result<(), String>;
}

/// Both, in memory: for tests, and a model for the stores that implement them.
#[derive(Default)]
pub struct MemStore {
    pub voyages: Mutex<BTreeMap<(String, String), Voyage>>,
    pub decisions: Mutex<Vec<(String, Decision)>>,
    pub events: Mutex<Vec<(String, Event)>>,
    pub claims: Mutex<BTreeMap<(String, String), Claim>>,
    pub snapshots: Mutex<BTreeMap<(String, String, String), Snapshot>>,
    pub needs: Mutex<Vec<(String, String, NeedsYou)>>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl MemStore {
    pub fn with(team: &str, v: Voyage) -> MemStore {
        let s = MemStore::default();
        lock(&s.voyages).insert((team.to_string(), v.id.clone()), v);
        s
    }
    pub fn voyage(&self, team: &str, id: &str) -> Option<Voyage> {
        lock(&self.voyages)
            .get(&(team.to_string(), id.to_string()))
            .cloned()
    }
    pub fn decisions(&self) -> Vec<Decision> {
        lock(&self.decisions).iter().map(|d| d.1.clone()).collect()
    }
    pub fn events(&self) -> Vec<Event> {
        lock(&self.events).iter().map(|d| d.1.clone()).collect()
    }
}

#[async_trait::async_trait]
impl VoyageRows for MemStore {
    async fn load(&self, team: &str, voyage_id: &str) -> Result<Option<Voyage>, String> {
        Ok(self.voyage(team, voyage_id))
    }
    async fn save_item(&self, team: &str, voyage_id: &str, item: &Item) -> Result<(), String> {
        let mut m = lock(&self.voyages);
        let v = m
            .get_mut(&(team.to_string(), voyage_id.to_string()))
            .ok_or("no such voyage")?;
        match v.items.iter_mut().find(|i| i.id == item.id) {
            Some(i) => *i = item.clone(),
            None => v.items.push(item.clone()),
        }
        Ok(())
    }
    async fn save_settings(
        &self,
        team: &str,
        voyage_id: &str,
        settings: &Settings,
    ) -> Result<(), String> {
        let mut m = lock(&self.voyages);
        let v = m
            .get_mut(&(team.to_string(), voyage_id.to_string()))
            .ok_or("no such voyage")?;
        v.settings = settings.clone();
        Ok(())
    }
    async fn save_sync(&self, team: &str, voyage_id: &str, sync: &SyncState) -> Result<(), String> {
        let mut m = lock(&self.voyages);
        let v = m
            .get_mut(&(team.to_string(), voyage_id.to_string()))
            .ok_or("no such voyage")?;
        v.sync = sync.clone();
        Ok(())
    }
    async fn update_item(
        &self,
        team: &str,
        voyage_id: &str,
        item_id: &str,
        f: &(dyn for<'x> Fn(&'x mut Item) + Send + Sync),
    ) -> Result<bool, String> {
        let mut m = lock(&self.voyages);
        let v = m
            .get_mut(&(team.to_string(), voyage_id.to_string()))
            .ok_or("no such voyage")?;
        Ok(match v.items.iter_mut().find(|i| i.id == item_id) {
            Some(i) => {
                f(i);
                true
            }
            None => false,
        })
    }
    async fn update_sync(
        &self,
        team: &str,
        voyage_id: &str,
        f: &(dyn for<'x> Fn(&'x mut SyncState) + Send + Sync),
    ) -> Result<(), String> {
        let mut m = lock(&self.voyages);
        let v = m
            .get_mut(&(team.to_string(), voyage_id.to_string()))
            .ok_or("no such voyage")?;
        f(&mut v.sync);
        Ok(())
    }
    async fn rekey(
        &self,
        team: &str,
        voyage_id: &str,
        item_id: &str,
        new_key: &str,
    ) -> Result<(), String> {
        let mut m = lock(&self.voyages);
        let v = m
            .get_mut(&(team.to_string(), voyage_id.to_string()))
            .ok_or("no such voyage")?;
        let i = v
            .items
            .iter_mut()
            .find(|i| i.id == item_id)
            .ok_or("no such item")?;
        if i.key != new_key {
            let old = std::mem::replace(&mut i.key, new_key.to_string());
            if !old.is_empty() && !i.aliases.contains(&old) {
                i.aliases.push(old);
            }
        }
        Ok(())
    }
    async fn find_by_ticket(
        &self,
        team: &str,
        key: &str,
    ) -> Result<Option<(String, String)>, String> {
        Ok(lock(&self.voyages)
            .iter()
            .filter(|((t, _), _)| t == team)
            .find_map(|((_, vid), v)| {
                v.items
                    .iter()
                    .find(|i| {
                        i.key.eq_ignore_ascii_case(key)
                            || i.aliases.iter().any(|a| a.eq_ignore_ascii_case(key))
                            || i.ticket
                                .as_ref()
                                .is_some_and(|t| t.key.eq_ignore_ascii_case(key))
                    })
                    .map(|i| (vid.clone(), i.id.clone()))
            }))
    }
    async fn decide(&self, _team: &str, voyage_id: &str, d: &Decision) -> Result<(), String> {
        lock(&self.decisions).push((voyage_id.to_string(), d.clone()));
        Ok(())
    }
    async fn event(&self, _team: &str, voyage_id: &str, e: &Event) -> Result<(), String> {
        lock(&self.events).push((voyage_id.to_string(), e.clone()));
        Ok(())
    }
    async fn patch_head(
        &self,
        team: &str,
        voyage_id: &str,
        title: Option<String>,
        pause: bool,
    ) -> Result<(), String> {
        let mut m = lock(&self.voyages);
        let v = m
            .get_mut(&(team.to_string(), voyage_id.to_string()))
            .ok_or("no such voyage")?;
        head(v, title.as_deref(), pause);
        Ok(())
    }
    async fn find_by_epic(&self, team: &str, key: &str) -> Result<Vec<String>, String> {
        Ok(lock(&self.voyages)
            .iter()
            .filter(|((t, _), v)| t == team && syncs(v) && epic_is(v, key))
            .map(|((_, id), _)| id.clone())
            .collect())
    }
    async fn all(&self, team: &str) -> Result<Vec<Voyage>, String> {
        Ok(lock(&self.voyages)
            .iter()
            .filter(|((t, _), _)| t == team)
            .map(|(_, v)| {
                let mut v = v.clone();
                v.items.clear();
                v
            })
            .collect())
    }
    async fn create(&self, team: &str, v: &Voyage) -> Result<(), String> {
        let mut m = lock(&self.voyages);
        let k = (team.to_string(), v.id.clone());
        if m.contains_key(&k) {
            return Err("A voyage with this id already exists.".into());
        }
        m.insert(k, v.clone());
        Ok(())
    }
}

#[async_trait::async_trait]
impl SyncRows for MemStore {
    async fn claim(&self, team: &str, key: &str, now: i64) -> Result<Claim, String> {
        let mut m = lock(&self.claims);
        let k = (team.to_string(), key.to_string());
        Ok(match m.get(&k) {
            Some(c) => c.clone(),
            None => {
                m.insert(k, Claim::InFlight { since: now });
                Claim::New
            }
        })
    }
    async fn retake(&self, team: &str, key: &str, since: i64, now: i64) -> Result<bool, String> {
        let mut m = lock(&self.claims);
        let k = (team.to_string(), key.to_string());
        if m.get(&k) == Some(&Claim::InFlight { since }) {
            m.insert(k, Claim::InFlight { since: now });
            return Ok(true);
        }
        Ok(false)
    }
    async fn made(&self, team: &str, key: &str, link: &TicketLink) -> Result<(), String> {
        lock(&self.claims).insert(
            (team.to_string(), key.to_string()),
            Claim::Made { link: link.clone() },
        );
        Ok(())
    }
    async fn release(&self, team: &str, key: &str) -> Result<(), String> {
        let mut m = lock(&self.claims);
        let k = (team.to_string(), key.to_string());
        if matches!(m.get(&k), Some(Claim::InFlight { .. })) {
            m.remove(&k);
        }
        Ok(())
    }
    async fn forget(&self, team: &str, key: &str) -> Result<(), String> {
        lock(&self.claims).remove(&(team.to_string(), key.to_string()));
        Ok(())
    }
    async fn made_for(
        &self,
        team: &str,
        voyage_id: &str,
    ) -> Result<BTreeMap<String, TicketLink>, String> {
        let prefix = format!("{voyage_id}#");
        Ok(lock(&self.claims)
            .iter()
            .filter(|((t, k), _)| t == team && k.starts_with(&prefix))
            .filter_map(|((_, k), c)| match c {
                Claim::Made { link } => Some((k.clone(), link.clone())),
                _ => None,
            })
            .collect())
    }
    async fn snapshot(
        &self,
        team: &str,
        voyage_id: &str,
        item_id: &str,
    ) -> Result<Option<Snapshot>, String> {
        Ok(lock(&self.snapshots)
            .get(&(team.to_string(), voyage_id.to_string(), item_id.to_string()))
            .cloned())
    }
    async fn put_snapshot(
        &self,
        team: &str,
        voyage_id: &str,
        item_id: &str,
        s: &Snapshot,
    ) -> Result<(), String> {
        lock(&self.snapshots).insert(
            (team.to_string(), voyage_id.to_string(), item_id.to_string()),
            s.clone(),
        );
        Ok(())
    }
    async fn add_needs(&self, team: &str, voyage_id: &str, n: &NeedsYou) -> Result<(), String> {
        lock(&self.needs).push((team.to_string(), voyage_id.to_string(), n.clone()));
        Ok(())
    }
    async fn needs(&self, team: &str, voyage_id: &str) -> Result<Vec<NeedsYou>, String> {
        Ok(lock(&self.needs)
            .iter()
            .filter(|(t, v, _)| t == team && v == voyage_id)
            .map(|x| x.2.clone())
            .collect())
    }
    async fn clear_needs(&self, team: &str, voyage_id: &str, item_id: &str) -> Result<(), String> {
        lock(&self.needs)
            .retain(|(t, v, n)| !(t == team && v == voyage_id && n.item_id == item_id));
        Ok(())
    }
}

/// [`VoyageRows`] on the model's store (`crate::voyage_store`) and the order
/// store: what the gateway uses.
pub struct StoreRows {
    pub voyages: std::sync::Arc<dyn crate::voyage_store::VoyageStore>,
    pub rules: std::sync::Arc<dyn crate::order_rules::RuleStore>,
}

fn se(e: crate::voyage_store::StoreError) -> String {
    e.to_string()
}

#[async_trait::async_trait]
impl VoyageRows for StoreRows {
    async fn load(&self, team: &str, voyage_id: &str) -> Result<Option<Voyage>, String> {
        crate::voyage_store::load(self.voyages.as_ref(), team, voyage_id).await
    }
    async fn save_item(&self, team: &str, voyage_id: &str, item: &Item) -> Result<(), String> {
        crate::voyage_store::save_item(self.voyages.as_ref(), team, voyage_id, item)
            .await
            .map_err(se)?;
        if item.state == crate::voyage::ItemState::Dropped {
            // A dropped item's order rules go, with the edges that named it.
            if let Some(mut v) = self.load(team, voyage_id).await? {
                v.items.retain(|i| i.id != item.id);
                for i in v.items.iter_mut() {
                    i.depends_on.retain(|d| d.item != item.id);
                }
                crate::voyage_store::sync_rules(self.rules.as_ref(), team, &v, &|_| None)
                    .await
                    .map_err(|e| format!("{e:?}"))?;
            }
        }
        Ok(())
    }
    async fn save_settings(
        &self,
        team: &str,
        voyage_id: &str,
        settings: &Settings,
    ) -> Result<(), String> {
        let s = settings.clone();
        crate::voyage_store::patch(self.voyages.as_ref(), team, voyage_id, move |v| {
            v.settings = s.clone();
        })
        .await
        .map(|_| ())
        .map_err(se)
    }
    async fn save_sync(&self, team: &str, voyage_id: &str, sync: &SyncState) -> Result<(), String> {
        let s = sync.clone();
        crate::voyage_store::patch(self.voyages.as_ref(), team, voyage_id, move |v| {
            v.sync = s.clone();
        })
        .await
        .map(|_| ())
        .map_err(se)
    }
    async fn update_item(
        &self,
        team: &str,
        voyage_id: &str,
        item_id: &str,
        f: &(dyn for<'x> Fn(&'x mut Item) + Send + Sync),
    ) -> Result<bool, String> {
        match crate::voyage_store::patch_item(
            self.voyages.as_ref(),
            team,
            voyage_id,
            item_id,
            |i| f(i),
        )
        .await
        {
            Ok(_) => Ok(true),
            Err(crate::voyage_store::StoreError::NotFound) => Ok(false),
            Err(e) => Err(se(e)),
        }
    }
    async fn update_sync(
        &self,
        team: &str,
        voyage_id: &str,
        f: &(dyn for<'x> Fn(&'x mut SyncState) + Send + Sync),
    ) -> Result<(), String> {
        crate::voyage_store::patch(self.voyages.as_ref(), team, voyage_id, |v| f(&mut v.sync))
            .await
            .map(|_| ())
            .map_err(se)
    }
    async fn rekey(
        &self,
        team: &str,
        voyage_id: &str,
        item_id: &str,
        new_key: &str,
    ) -> Result<(), String> {
        crate::voyage_store::rekey(
            self.voyages.as_ref(),
            self.rules.as_ref(),
            team,
            voyage_id,
            item_id,
            new_key,
        )
        .await
        .map(|_| ())
        .map_err(se)
    }
    async fn find_by_ticket(
        &self,
        team: &str,
        key: &str,
    ) -> Result<Option<(String, String)>, String> {
        let key = key.trim();
        for v in crate::voyage_store::list(self.voyages.as_ref(), team).await? {
            let Some(v) = crate::voyage_store::load(self.voyages.as_ref(), team, &v.id).await?
            else {
                continue;
            };
            if let Some(i) = v.items.iter().find(|i| {
                i.key.eq_ignore_ascii_case(key)
                    || i.aliases.iter().any(|a| a.eq_ignore_ascii_case(key))
                    || i.ticket
                        .as_ref()
                        .is_some_and(|t| t.key.eq_ignore_ascii_case(key))
            }) {
                return Ok(Some((v.id.clone(), i.id.clone())));
            }
        }
        Ok(None)
    }
    async fn decide(&self, team: &str, voyage_id: &str, d: &Decision) -> Result<(), String> {
        crate::voyage_store::add_decision(self.voyages.as_ref(), team, voyage_id, d.clone())
            .await
            .map(|_| ())
            .map_err(se)
    }
    async fn event(&self, team: &str, voyage_id: &str, e: &Event) -> Result<(), String> {
        crate::voyage_store::add_event(self.voyages.as_ref(), team, voyage_id, e.clone())
            .await
            .map(|_| ())
            .map_err(se)
    }
    async fn patch_head(
        &self,
        team: &str,
        voyage_id: &str,
        title: Option<String>,
        pause: bool,
    ) -> Result<(), String> {
        crate::voyage_store::patch(self.voyages.as_ref(), team, voyage_id, move |v| {
            head(v, title.as_deref(), pause);
        })
        .await
        .map(|_| ())
        .map_err(se)
    }
    async fn find_by_epic(&self, team: &str, key: &str) -> Result<Vec<String>, String> {
        let mut out = Vec::new();
        for v in crate::voyage_store::list(self.voyages.as_ref(), team).await? {
            if syncs(&v) && epic_is(&v, key) {
                out.push(v.id.clone());
            }
        }
        Ok(out)
    }
    async fn all(&self, team: &str) -> Result<Vec<Voyage>, String> {
        crate::voyage_store::list(self.voyages.as_ref(), team).await
    }
    async fn create(&self, team: &str, v: &Voyage) -> Result<(), String> {
        crate::voyage_store::save_new(self.voyages.as_ref(), team, v)
            .await
            .map_err(se)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::order_rules::{MemoryRules, RuleStore};
    use crate::voyage_store::{save_new, MemoryVoyages};
    use std::sync::Arc;

    #[tokio::test]
    async fn the_model_store_rekeys_and_finds_items_by_ticket() {
        let mut v = crate::voyage_sync::plan::tests::voyage(
            vec![
                crate::voyage_sync::plan::tests::item("a", "1.1", "Table", "acme/web", &[]),
                crate::voyage_sync::plan::tests::item("b", "1.2", "API", "acme/web", &["a"]),
            ],
            crate::voyage::Tracker::default(),
        );
        v.items[0].state = crate::voyage::ItemState::Waiting;
        let voyages = Arc::new(MemoryVoyages::default());
        let rules = Arc::new(MemoryRules::default());
        save_new(voyages.as_ref(), "TEAM#acme", &v).await.unwrap();
        let rows = StoreRows {
            voyages: voyages.clone(),
            rules: rules.clone(),
        };
        let loaded = rows.load("TEAM#acme", "v1").await.unwrap().unwrap();
        crate::voyage_store::sync_rules(rules.as_ref(), "TEAM#acme", &loaded, &|_| None)
            .await
            .unwrap();
        rows.rekey("TEAM#acme", "v1", "a", "ACME-512")
            .await
            .unwrap();
        let v = rows.load("TEAM#acme", "v1").await.unwrap().unwrap();
        let a = v.items.iter().find(|i| i.id == "a").unwrap();
        assert_eq!(a.key, "ACME-512");
        assert_eq!(a.aliases, vec!["HELM-11".to_string()]);
        let snap = rules.read("TEAM#acme").await.unwrap();
        assert!(
            snap.rules
                .iter()
                .any(|r| r.object_key.as_deref() == Some("ACME-512")),
            "{:?}",
            snap.rules
        );
        assert_eq!(
            rows.find_by_ticket("TEAM#acme", "HELM-11").await.unwrap(),
            Some(("v1".to_string(), "a".to_string()))
        );
        assert_eq!(
            rows.find_by_ticket("TEAM#acme", "ACME-999").await.unwrap(),
            None
        );
        let mut s = v.settings.clone();
        s.tracker.jira_epic = Some("ACME-511".into());
        rows.save_settings("TEAM#acme", "v1", &s).await.unwrap();
        let mut b = v.items.iter().find(|i| i.id == "b").unwrap().clone();
        b.state = crate::voyage::ItemState::Dropped;
        rows.save_item("TEAM#acme", "v1", &b).await.unwrap();
        let v = rows.load("TEAM#acme", "v1").await.unwrap().unwrap();
        assert_eq!(v.settings.tracker.jira_epic.as_deref(), Some("ACME-511"));
        assert!(rules
            .read("TEAM#acme")
            .await
            .unwrap()
            .rules
            .iter()
            .all(|r| !r.id.starts_with("plan-v1-")));
    }
}
