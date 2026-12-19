//! Bringing a team's Jira epics into Voyages.
//!
//! A team that connected Jira finds its open epics on the Voyages page:
//! each open epic in the projects the team uses with CoderHelm becomes one
//! voyage, synced with it through the epic sync ([`super::epic_run`]), in
//! the breakdown state. Its child issues show as items and nothing runs
//! until a person presses Start.
//!
//! - The read lists open epics a page at a time, oldest first. A read that
//!   fails on any page changes nothing: no voyage is made from half a list.
//! - Every epic gets one voyage, ever: a claim on `epic#<KEY>` is taken
//!   (`_epics#<KEY>#jira`)
//!   before the voyage is made, and an epic that has a voyage in any state
//!   (archived and abandoned too) or had one that was unlinked
//!   ([`crate::voyage::Voyage::from_jira_epic`]) is never made again.
//! - At most [`PER_ROUND`] voyages are made per round; the rest wait for the
//!   next round, which the caller runs straight away or on its next sweep.
//! - A new epic arrives with Jira's "created" event ([`created_epic`]) and
//!   on the next read. A closed epic is never brought in; one that closes
//!   after follows the epic sync's own closed handling.
//! - The team's admin setting "Bring Jira epics into Voyages" (on unless
//!   turned off) decides whether any of this runs. Turning it off makes
//!   nothing and removes nothing.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::ToSchema;

use super::epic::Source;
use super::epic_run::{self, Ports};
use super::store::{Claim, IN_FLIGHT_SECS};
use crate::voyage::{
    DecisionKind, Milestone, Settings, SyncState, TicketLink, Tracker, Voyage, VoyageState,
};

/// The most open epics one read takes in (twenty pages of 100).
pub const MAX_EPICS: usize = 2000;

/// The most voyages one round makes.
pub const PER_ROUND: usize = 25;

/// How often the team's epics are read again, at most.
pub const PERIOD_SECS: i64 = 15 * 60;

/// One open epic, as the app lists it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OpenEpic {
    pub key: String,
    pub summary: String,
    pub status: String,
    /// `new`, `indeterminate` or `done`.
    pub category: String,
    pub project: String,
}

fn s(v: &Value) -> String {
    v.as_str().unwrap_or("").trim().to_string()
}

fn valid_key(k: &str) -> bool {
    crate::voyage_intake::links::jira_key(k).as_deref() == Some(k)
}

/// One epic of the app's `epics` answer.
pub fn open_epic_of(v: &Value) -> Option<OpenEpic> {
    let key = s(&v["key"]).to_ascii_uppercase();
    if !valid_key(&key) {
        return None;
    }
    let project = Some(s(&v["project"]))
        .filter(|p| !p.is_empty())
        .unwrap_or_else(|| key.split('-').next().unwrap_or("").to_string());
    Some(OpenEpic {
        summary: s(&v["summary"]),
        status: s(&v["status"]),
        category: s(&v["category"]),
        project: project.to_ascii_uppercase(),
        key,
    })
}

/// An epic Jira's "created" event announces: the issue is an epic (its
/// hierarchy level, or its type's name) and not already done.
pub fn created_epic(payload: &Value) -> Option<OpenEpic> {
    let ev = payload["webhookEvent"].as_str().unwrap_or("");
    if !ev.contains("created") || ev.contains("comment") {
        return None;
    }
    let i = &payload["issue"];
    let f = &i["fields"];
    let level = f["issuetype"]["hierarchyLevel"]
        .as_i64()
        .unwrap_or_else(|| {
            if s(&f["issuetype"]["name"]).eq_ignore_ascii_case("epic") {
                1
            } else {
                0
            }
        });
    if level < 1 {
        return None;
    }
    let key = s(&i["key"]).to_ascii_uppercase();
    if !valid_key(&key) {
        return None;
    }
    let category = s(&f["status"]["statusCategory"]["key"]);
    if category == "done" {
        return None;
    }
    let project = Some(s(&f["project"]["key"]))
        .filter(|p| !p.is_empty())
        .unwrap_or_else(|| key.split('-').next().unwrap_or("").to_string());
    Some(OpenEpic {
        summary: s(&f["summary"]),
        status: s(&f["status"]["name"]),
        category,
        project: project.to_ascii_uppercase(),
        key,
    })
}

/// The Jira projects the team uses with CoderHelm: the projects turned on
/// under Settings, Integrations, Jira (`rows`: key and whether it is on),
/// the default project, and the projects of its voyages' Jira tickets.
/// Sorted, without repeats.
pub fn projects_in_use(
    rows: &[(String, bool)],
    default_project: &str,
    voyages: &[Voyage],
) -> Vec<String> {
    let keys: Vec<String> = voyages
        .iter()
        .filter(|v| v.settings.tracker.jira)
        .flat_map(|v| {
            v.settings.tracker.jira_project.clone().into_iter().chain(
                v.settings
                    .tracker
                    .jira_epic
                    .as_deref()
                    .and_then(|e| e.split('-').next())
                    .map(str::to_string),
            )
        })
        .collect();
    projects_in_use_keys(rows, default_project, &keys)
}

/// [`projects_in_use`] from the voyages' project keys alone (the list's
/// counts keep them, so the list never reads every voyage for them).
pub fn projects_in_use_keys(
    rows: &[(String, bool)],
    default_project: &str,
    voyage_projects: &[String],
) -> Vec<String> {
    let mut out: Vec<String> = rows
        .iter()
        .filter(|(_, on)| *on)
        .map(|(k, _)| k.clone())
        .chain(std::iter::once(default_project.to_string()))
        .chain(voyage_projects.iter().cloned())
        .map(|k| k.trim().to_ascii_uppercase())
        .filter(|k| {
            !k.is_empty()
                && k.len() <= 20
                && k.chars().next().is_some_and(|c| c.is_ascii_uppercase())
                && k.chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
        })
        .collect();
    out.sort();
    out.dedup();
    out
}

/// Whether the epic `key` has (or had) its voyage: one synced with it in
/// any state, or one brought in from it and since unlinked.
pub fn has_voyage(voyages: &[Voyage], key: &str) -> bool {
    voyages.iter().any(|v| {
        v.from_jira_epic.eq_ignore_ascii_case(key)
            || v.settings
                .tracker
                .jira_epic
                .as_deref()
                .is_some_and(|e| e.trim().eq_ignore_ascii_case(key))
    })
}

/// The epics to bring in this round, oldest first, at most `limit`; and
/// how many more wait for the next round.
pub fn to_make(open: &[OpenEpic], voyages: &[Voyage], limit: usize) -> (Vec<OpenEpic>, usize) {
    let mut seen = std::collections::BTreeSet::new();
    let new: Vec<&OpenEpic> = open
        .iter()
        .filter(|e| e.category != "done")
        .filter(|e| seen.insert(e.key.clone()))
        .filter(|e| !has_voyage(voyages, &e.key))
        .collect();
    let rest = new.len().saturating_sub(limit);
    (new.into_iter().take(limit).cloned().collect(), rest)
}

/// The claim key of an epic's voyage (one voyage per epic, across retries
/// and the event racing the sweep), in the sync's `voyage#item#tracker`
/// form under the team-wide `_epics`.
pub fn claim_key(key: &str) -> String {
    super::claim_key("_epics", &key.to_ascii_uppercase(), super::JIRA)
}

/// The voyage an epic becomes: in the breakdown state, synced with the
/// epic from its first moment, one milestone for the epic's children. It
/// belongs to nobody in particular (CoderHelm brought it in); whoever
/// starts it is in the decisions log.
pub fn new_voyage(e: &OpenEpic, id: &str, site: &str, now: &str) -> Voyage {
    let mut v: Voyage = serde_json::from_value(serde_json::json!({
        "id": id,
        "title": crate::truncate_str(e.summary.trim(), 120),
        "state": "breakdown",
        "owner": "",
        "owner_name": "",
        "settings": Settings::default(),
        "created_at": now,
    }))
    .expect("a voyage from fixed fields");
    if v.title.is_empty() {
        v.title = e.key.clone();
    }
    v.state = VoyageState::Breakdown;
    v.health = crate::voyage::Health::None;
    v.from_jira_epic = e.key.clone();
    v.settings.tracker = Tracker {
        jira: true,
        jira_project: Some(e.project.clone()),
        jira_epic: Some(e.key.clone()),
        ..v.settings.tracker.clone()
    };
    let m: Milestone = serde_json::from_value(serde_json::json!({
        "id": format!("{id}-m1"),
        "n": 1,
        "title": v.title,
    }))
    .expect("a milestone from fixed fields");
    v.milestones = vec![m];
    v.sync = SyncState {
        status: "in_sync".into(),
        mode: "two_way".into(),
        parent_key: e.key.clone(),
        parent_url: format!("{}/browse/{}", site.trim_end_matches('/'), e.key),
        epic_title: e.summary.clone(),
        epic_status: e.status.clone(),
        ..SyncState::default()
    };
    v
}

// ── What the Voyages page says about it ────────────────────────────────────

/// Bringing the team's Jira epics into Voyages, as the Voyages page and the
/// API show it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema, Default)]
pub struct EpicDiscovery {
    /// `none` (Jira isn't connected through the CoderHelm app), `off` (an
    /// admin turned it off), `no_projects`, `reading` (the first read, or
    /// more epics still to bring in), `ready` or `failing`.
    #[schema(example = json!("ready"))]
    pub state: String,
    /// What the page says, in words ("Reading your Jira epics", or why the
    /// last read failed).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = json!("Jira asked CoderHelm to slow down. Nothing was changed; the next read is after 14:20 UTC."))]
    pub text: String,
    /// When the epics were last read whole (RFC 3339).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = json!("2026-12-16T14:05:00Z"))]
    pub read_at: String,
    /// Open epics found at the last read.
    #[serde(default)]
    #[schema(example = json!(4))]
    pub found: u32,
    /// The projects read.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schema(example = json!(["ENG"]))]
    pub projects: Vec<String>,
}

/// What the last read left on the team's Jira record.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Stored {
    /// `reading`, `ready`, `failing`, `no_projects`, or empty (never read).
    pub state: String,
    pub text: String,
    pub read_at: String,
    pub found: u32,
}

/// The words of the first read.
pub const READING: &str = "Reading your Jira epics. Each open epic becomes a voyage with its issues as items; nothing runs until you start it.";
/// The words when no project is picked.
pub const NO_PROJECTS: &str = "CoderHelm brings in the open epics of the Jira projects it works in. Turn on a project under Settings, Integrations, Jira.";

/// What the page says, from the setting, whether the app is there and the
/// last read.
pub fn discovery(on: bool, app: bool, projects: &[String], last: &Stored) -> EpicDiscovery {
    let base = EpicDiscovery {
        projects: projects.to_vec(),
        read_at: last.read_at.clone(),
        found: last.found,
        ..EpicDiscovery::default()
    };
    if !app {
        return EpicDiscovery {
            state: "none".into(),
            ..EpicDiscovery::default()
        };
    }
    if !on {
        return EpicDiscovery {
            state: "off".into(),
            ..base
        };
    }
    if projects.is_empty() {
        return EpicDiscovery {
            state: "no_projects".into(),
            text: NO_PROJECTS.into(),
            ..base
        };
    }
    match last.state.as_str() {
        "ready" => EpicDiscovery {
            state: "ready".into(),
            ..base
        },
        "failing" => EpicDiscovery {
            state: "failing".into(),
            text: last.text.clone(),
            ..base
        },
        _ => EpicDiscovery {
            state: "reading".into(),
            text: READING.into(),
            ..base
        },
    }
}

/// Whether the team's epics are due a read: never read, more left to bring
/// in, the last read failed a while ago, or read [`PERIOD_SECS`] ago (minus
/// a minute, so a 15-minute sweep never skips).
pub fn due(last: &Stored, now: chrono::DateTime<chrono::Utc>) -> bool {
    if last.state == "reading" || last.read_at.is_empty() {
        return true;
    }
    match chrono::DateTime::parse_from_rfc3339(&last.read_at) {
        Ok(t) => (now - t.with_timezone(&chrono::Utc)).num_seconds() >= PERIOD_SECS - 60,
        Err(_) => true,
    }
}

// ── Running it ──────────────────────────────────────────────────────────────

/// What one round did.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Report {
    /// Open epics found.
    pub found: usize,
    /// Voyages made: the epic's key and the voyage's id.
    pub made: Vec<(String, String)>,
    /// Epics still to bring in (the next round makes them).
    pub more: usize,
}

impl Report {
    /// What the team's record keeps after this round.
    pub fn stored(&self, now: &str) -> Stored {
        Stored {
            state: if self.more > 0 { "reading" } else { "ready" }.into(),
            text: String::new(),
            read_at: now.to_string(),
            found: self.found as u32,
        }
    }
}

/// Why a read failed, in words for the page (nothing was changed).
pub fn failed_words(e: &super::TrackerError, now: chrono::DateTime<chrono::Utc>) -> String {
    if super::jira::is_old_op(e) {
        return "The CoderHelm app on your Jira site is an older version: it can't list epics until it updates. The update needs no new permissions, so Jira installs it on its own; a Jira admin can also update it under Apps, Manage apps.".into();
    }
    match e.status {
        429 => {
            let secs = e
                .reason
                .split_whitespace()
                .find_map(|w| w.parse::<i64>().ok())
                .unwrap_or(60);
            let at = (now + chrono::Duration::seconds(secs)).format("%H:%M UTC");
            format!("Jira asked CoderHelm to slow down. Nothing was changed; the next read is after {at}.")
        }
        401 | 403 => format!(
            "The CoderHelm app isn't allowed to list the epics: Jira said \"{}\".",
            e.reason
        ),
        0 => "Jira couldn't be reached. Nothing was changed; the next read tries again.".into(),
        _ => format!("Jira said: {}", e.reason),
    }
}

/// Reads every page of the open epics in `projects`. A refusal on any
/// page is the whole read's: nothing from the other pages is used.
pub async fn read_open(
    j: &super::jira::ForgeJira,
    projects: &[String],
) -> Result<Vec<OpenEpic>, super::TrackerError> {
    let mut out = Vec::new();
    let mut page: Option<String> = None;
    loop {
        let (list, next) = j.epics(projects, page.as_deref()).await?;
        out.extend(list);
        if out.len() >= MAX_EPICS {
            out.truncate(MAX_EPICS);
            break;
        }
        match next {
            Some(n) if Some(&n) != page.as_ref() => page = Some(n),
            _ => break,
        }
    }
    Ok(out)
}

/// One round: reads the open epics of `projects` and brings in at most
/// [`PER_ROUND`] that have no voyage yet. `Err` (with words for the page)
/// when the read failed: then nothing was made.
pub async fn discover(p: &Ports<'_>, projects: &[String]) -> Result<Report, String> {
    let Some(j) = p.jira else {
        return Err(p.jira_off.to_string());
    };
    if projects.is_empty() {
        return Err(NO_PROJECTS.into());
    }
    let open = read_open(j, projects)
        .await
        .map_err(|e| failed_words(&e, p.now))?;
    let voyages = p.rows.all(p.team).await?;
    let (now_list, more) = to_make(&open, &voyages, PER_ROUND);
    let mut report = Report {
        found: open.len(),
        more,
        ..Report::default()
    };
    for e in &now_list {
        match bring_in(p, e).await {
            Ok(Some(id)) => report.made.push((e.key.clone(), id)),
            Ok(None) => {}
            Err(why) => {
                tracing::warn!(team = p.team, epic = %e.key, "epic not brought into Voyages: {why}");
                report.more += 1;
            }
        }
    }
    Ok(report)
}

/// Makes the voyage of one open epic, once: `Ok(None)` when it has one
/// already (or another attempt is making it now).
pub async fn bring_in(p: &Ports<'_>, e: &OpenEpic) -> Result<Option<String>, String> {
    let ck = claim_key(&e.key);
    let now = p.now.timestamp();
    match p.sync.claim(p.team, &ck, now).await? {
        Claim::Made { .. } => return Ok(None),
        Claim::InFlight { since } => {
            if now - since < IN_FLIGHT_SECS {
                return Ok(None);
            }
            // A round that stopped half way: its voyage may exist.
            let all = p.rows.all(p.team).await?;
            if has_voyage(&all, &e.key) {
                let _ = p.sync.made(p.team, &ck, &epic_link(p, &e.key)).await;
                return Ok(None);
            }
            if !p.sync.retake(p.team, &ck, since, now).await? {
                return Ok(None);
            }
        }
        Claim::New => {}
    }
    // A person may have synced a voyage with it by hand since the read.
    let all = match p.rows.all(p.team).await {
        Ok(a) => a,
        Err(why) => {
            let _ = p.sync.release(p.team, &ck).await;
            return Err(why);
        }
    };
    if has_voyage(&all, &e.key) {
        let _ = p.sync.made(p.team, &ck, &epic_link(p, &e.key)).await;
        return Ok(None);
    }
    let id = ulid::Ulid::new().to_string();
    let site = p.jira.map(|j| j.site.clone()).unwrap_or_default();
    let v = new_voyage(
        e,
        &id,
        &site,
        &p.now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    );
    if let Err(why) = p.rows.create(p.team, &v).await {
        let _ = p.sync.release(p.team, &ck).await;
        return Err(why);
    }
    let _ = p.sync.made(p.team, &ck, &epic_link(p, &e.key)).await;
    let d = crate::voyage::Decision {
        id: ulid::Ulid::new().to_string(),
        kind: DecisionKind::Tracker,
        text: format!(
            "CoderHelm brought in the Jira epic {} (\"{}\") with its issues as items. Nothing runs until someone starts the voyage.",
            e.key,
            e.summary.trim()
        ),
        by: "coderhelm".into(),
        by_name: "CoderHelm".into(),
        approved_by: String::new(),
        at: p.now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        affects: vec![],
    };
    let _ = p.rows.decide(p.team, &id, &d).await;
    // The first read of its children. A refusal here leaves the voyage
    // saying why on its sync state; the sweep reads it again.
    let src = Source {
        trigger: "discover".into(),
        ..Source::default()
    };
    if let Err(why) = epic_run::reconcile(p, &id, &src, true).await {
        tracing::info!(team = p.team, epic = %e.key, "brought-in epic's first read: {why}");
    }
    Ok(Some(id))
}

/// The team's setting and where the last read left off, as a sweep or an
/// event needs them.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Setup {
    /// "Bring Jira epics into Voyages" (on unless an admin turned it off).
    pub on: bool,
    /// [`projects_in_use`].
    pub projects: Vec<String>,
    pub last: Stored,
    /// Read now even when not [`due`] (the first look at Voyages, the
    /// setting just turned on).
    pub force: bool,
}

/// One sweep for the team: as many rounds as it takes to bring every open
/// epic in (at most `rounds`). Returns what the team's record keeps, or
/// `None` when nothing was read (turned off, or not due).
pub async fn sweep(p: &Ports<'_>, setup: &Setup, rounds: usize) -> Option<Stored> {
    if !setup.on || p.jira.is_none() {
        return None;
    }
    if setup.projects.is_empty() {
        return Some(Stored {
            state: "no_projects".into(),
            text: NO_PROJECTS.into(),
            ..setup.last.clone()
        });
    }
    if !setup.force && !due(&setup.last, p.now) {
        return None;
    }
    let now = p.now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let mut last: Option<Report> = None;
    for _ in 0..rounds.max(1) {
        match discover(p, &setup.projects).await {
            Ok(r) => {
                let more = r.more > 0 && !r.made.is_empty();
                last = Some(r);
                if !more {
                    break;
                }
            }
            Err(text) => {
                return Some(Stored {
                    state: "failing".into(),
                    text,
                    read_at: setup.last.read_at.clone(),
                    found: setup.last.found,
                })
            }
        }
    }
    last.map(|r| r.stored(&now))
}

/// Jira's "created" event: a new open epic in a project the team uses
/// becomes its voyage now. The voyage's id, or `None` when the event isn't
/// one or the setting is off.
pub async fn on_created(p: &Ports<'_>, setup: &Setup, payload: &Value) -> Option<String> {
    if !setup.on || p.jira.is_none() {
        return None;
    }
    let e = created_epic(payload)?;
    if !setup.projects.iter().any(|k| k == &e.project) {
        return None;
    }
    match bring_in(p, &e).await {
        Ok(id) => id,
        Err(why) => {
            tracing::warn!(team = p.team, epic = %e.key, "new epic not brought into Voyages: {why}");
            None
        }
    }
}

fn epic_link(p: &Ports<'_>, key: &str) -> TicketLink {
    let site = p.jira.map(|j| j.site.clone()).unwrap_or_default();
    TicketLink {
        tracker: super::JIRA.into(),
        key: key.to_string(),
        url: format!("{}/browse/{key}", site.trim_end_matches('/')),
        linked: true,
    }
}

#[cfg(test)]
#[path = "epic_discover_tests.rs"]
mod tests;
