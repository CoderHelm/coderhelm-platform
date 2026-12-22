//! Voyages: what each API route does (model, store, list, edits, settings,
//! decisions, items). Owner: the model builder. The routes and their types are
//! in [`crate::routes::voyages`]; the MCP tools and Chat call these same
//! functions. Every read and write goes through [`common::voyage_store`].

pub mod assign;
pub mod edits;
pub mod epic_discover;
pub mod epic_sync;
pub mod from_plan;
pub mod hands;
pub mod intake;
pub mod run;
pub mod tickets;

use std::sync::Arc;

use axum::{http::StatusCode, Json};
use common::order_rules::{DynamoRules, RuleStore};
use common::voyage::{
    Decision, DecisionKind, Event, Health, Item, ItemState, QuestionOption, Readiness, RunWhere,
    Settings, Size, Voyage, VoyageState,
};
use common::voyage_store::{self as store, DynamoVoyages, StoreError, VoyageStore};
use tracing::warn;

use crate::models::Claims;
use crate::permissions::VOYAGES_AUTORUN;
use crate::routes::voyages::*;
use crate::AppState;

type Res<T> = Result<Json<T>, StatusCode>;

/// Days a finished voyage stays under "done recently".
const DONE_RECENTLY_DAYS: i64 = 30;

// ── Shared parts ────────────────────────────────────────────────────────────

/// The voyage store on the gateway's tables.
pub fn voyages(state: &AppState) -> DynamoVoyages {
    DynamoVoyages {
        dynamo: state.dynamo.clone(),
        plans_table: state.config.plans_table_name.clone(),
        settings_table: state.config.settings_table_name.clone(),
        jira_config_table: state.config.jira_config_table_name.clone(),
    }
}

/// The order store on the gateway's tables.
pub fn order_store(state: &AppState) -> DynamoRules {
    DynamoRules {
        dynamo: state.dynamo.clone(),
        settings_table: state.config.settings_table_name.clone(),
    }
}

/// The status a store error answers with.
pub fn status_of(e: &StoreError) -> StatusCode {
    match e {
        StoreError::NotFound => StatusCode::NOT_FOUND,
        StoreError::Conflict => StatusCode::CONFLICT,
        StoreError::Refused(_) => StatusCode::BAD_REQUEST,
        StoreError::Store(e) => {
            warn!(error = %e, "Voyage store failed");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}

fn internal(e: impl std::fmt::Display) -> StatusCode {
    warn!(error = %e, "Voyage store failed");
    StatusCode::INTERNAL_SERVER_ERROR
}

/// The caller's name as pages show it: their GitHub login, else the part of
/// their email before the `@`.
pub fn name_of(claims: &Claims) -> String {
    claims
        .github_login
        .clone()
        .filter(|l| !l.is_empty())
        .unwrap_or_else(|| {
            claims
                .email
                .split('@')
                .next()
                .unwrap_or(&claims.email)
                .to_string()
        })
}

/// Whether the caller may turn on auto-run and reorder voyages.
pub fn can_autorun(claims: &Claims) -> bool {
    claims.holder().holds(VOYAGES_AUTORUN)
}

/// What the caller may do on a voyage, for its `can`.
pub fn can_list(claims: &Claims) -> Vec<String> {
    let mut can = Vec::new();
    if claims.role_level() >= 1 {
        can.push("edit".to_string());
        can.push("abandon".to_string());
    }
    if can_autorun(claims) {
        can.push("autorun".to_string());
    }
    if claims.role_level() >= 3 {
        can.push("budget_above_default".to_string());
    }
    can
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// "14 Dec", as people say a day.
pub fn day_words(at: &str) -> String {
    parse_day(at)
        .map(|d| d.format("%-d %b").to_string())
        .unwrap_or_default()
}

/// "Tue 22 Dec".
pub fn weekday_words(at: &str) -> String {
    parse_day(at)
        .map(|d| d.format("%a %-d %b").to_string())
        .unwrap_or_default()
}

fn parse_day(at: &str) -> Option<chrono::NaiveDate> {
    let at = at.trim();
    chrono::NaiveDate::parse_from_str(at.get(..10)?, "%Y-%m-%d").ok()
}

/// The voyage, or 404 (a plain plan, another team's, or none).
pub async fn load(
    state: &AppState,
    claims: &Claims,
    voyage_id: &str,
) -> Result<Voyage, StatusCode> {
    store::load(&voyages(state), &claims.team_id, voyage_id)
        .await
        .map_err(internal)?
        .ok_or(StatusCode::NOT_FOUND)
}

/// Logs a decision, best effort (a failed log never undoes the change).
pub async fn log(
    state: &AppState,
    claims: &Claims,
    voyage_id: &str,
    kind: DecisionKind,
    text: String,
    affects: Vec<String>,
) {
    let d = Decision {
        id: String::new(),
        kind,
        text,
        by: claims.sub.clone(),
        by_name: name_of(claims),
        approved_by: String::new(),
        at: String::new(),
        affects,
    };
    if let Err(e) = store::add_decision(&voyages(state), &claims.team_id, voyage_id, d).await {
        warn!(voyage_id, error = %e, "Could not log a voyage decision");
    }
}

/// Records an event for "since yesterday", best effort.
pub async fn event(
    state: &AppState,
    claims: &Claims,
    voyage_id: &str,
    kind: &str,
    title: String,
    item_id: &str,
) {
    let e = Event {
        at: String::new(),
        kind: kind.to_string(),
        title,
        detail: String::new(),
        runner: None,
        item_id: item_id.to_string(),
    };
    if let Err(e) = store::add_event(&voyages(state), &claims.team_id, voyage_id, e).await {
        warn!(voyage_id, error = %e, "Could not record a voyage event");
    }
}

/// The voyage as the page reads it: loaded, with the project manager's
/// parts ([`run::enrich`]), the newest decisions and what the caller may do.
pub async fn view(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
) -> Result<Voyage, StatusCode> {
    let mut v = load(state, claims, voyage_id).await?;
    // The whole voyage is read anyway: put its list rows right if they
    // drifted (a write that raced the first build of the list).
    if let Err(e) = store::index::reconcile(&voyages(state), &claims.team_id, &v).await {
        warn!(voyage_id = %v.id, error = %e, "Could not check the voyage's list rows");
    }
    finish(state, claims, &mut v).await;
    Ok(v)
}

async fn finish(state: &Arc<AppState>, claims: &Claims, v: &mut Voyage) {
    let s = voyages(state);
    match store::decisions(&s, &claims.team_id, &v.id, None, store::MAX_DECISIONS).await {
        Ok(all) => {
            v.decision_count = all.len() as u32;
            v.recent_decisions = all.into_iter().take(5).collect();
        }
        Err(e) => warn!(voyage_id = %v.id, error = %e, "Could not read the decisions log"),
    }
    if v.scope.now == 0 && v.scope.at_start == 0 {
        v.scope.now = edits::size(v);
        v.scope.at_start = v.scope.now;
    }
    v.can = can_list(claims);
    v.viewer = assign::user_id(&claims.sub);
    // The answer as it stands: a yes to an item edited since is a request
    // again (`voyage_assign::answer_now`).
    for it in v.items.iter_mut() {
        it.accept = common::voyage_assign::answer_now(it);
    }
    let run_ids: Vec<String> = v
        .items
        .iter()
        .map(|i| i.run_id.clone())
        .filter(|id| !id.is_empty())
        .collect();
    v.run_places = crate::routes::run_places::places_of(state, claims, &run_ids).await;
    run::enrich(state, claims, v).await;
}

fn refuse(state_now: VoyageState) -> Result<(), StatusCode> {
    match state_now {
        VoyageState::Archived | VoyageState::Abandoned => Err(StatusCode::CONFLICT),
        _ => Ok(()),
    }
}

// ── The list ────────────────────────────────────────────────────────────────

pub use store::index::tab_of;

/// How the voyage's tickets are kept, in a few words.
pub fn tracker_text(s: &Settings) -> String {
    let t = &s.tracker;
    match (t.jira, t.github) {
        (true, true) => "Jira and GitHub".to_string(),
        (true, false) => match t.jira_epic.as_deref().or(t.jira_project.as_deref()) {
            Some(k) if !k.is_empty() => format!("Jira {k}"),
            _ => "Jira".to_string(),
        },
        (false, true) => "GitHub issues".to_string(),
        (false, false) => "CoderHelm only".to_string(),
    }
}

/// One voyage as the list shows it, from the whole voyage (the list itself
/// reads [`summary_with`] from its rows).
#[cfg(test)]
pub fn summary(v: &Voyage) -> VoyageSummary {
    let mut s = summary_with(v, &store::index::progress_of(&v.items));
    if v.needs_you.is_empty() {
        s.needs = needs_of_items(&v.items);
    }
    s
}

/// The items that need someone, by name ("ACME-12 needs an answer").
#[cfg(test)]
fn needs_of_items(items: &[Item]) -> Vec<String> {
    let label = |i: &Item| {
        if i.key.is_empty() {
            i.n.clone()
        } else {
            i.key.clone()
        }
    };
    items
        .iter()
        .filter(|i| i.state == ItemState::NeedsAnswer)
        .map(|i| format!("{} needs an answer", label(i)))
        .chain(
            items
                .iter()
                .filter(|i| i.state == ItemState::Stuck)
                .map(|i| format!("{} is stuck", label(i))),
        )
        .collect()
}

/// "1 item", "3 items".
fn items_word(n: u32) -> String {
    if n == 1 {
        "1 item".into()
    } else {
        format!("{n} items")
    }
}

/// One voyage as the list shows it, from its list row and its progress
/// (no item is read).
pub fn summary_with(v: &Voyage, p: &store::index::Progress) -> VoyageSummary {
    let c = p.counts.clone();
    let total = p.total;
    let mut needs: Vec<String> = v
        .needs_you
        .iter()
        .map(|n| {
            if n.item_key.is_empty() {
                n.title.clone()
            } else {
                format!("{}: {}", n.item_key, n.title)
            }
        })
        .collect();
    if needs.is_empty() {
        if c.needs_answer > 0 {
            let verb = if c.needs_answer == 1 { "needs" } else { "need" };
            needs.push(format!("{} {verb} an answer", items_word(c.needs_answer)));
        }
        if c.stuck > 0 {
            let verb = if c.stuck == 1 { "is" } else { "are" };
            needs.push(format!("{} {verb} stuck", items_word(c.stuck)));
        }
    }
    let started = !v.started_at.is_empty()
        || !matches!(
            v.state,
            VoyageState::Describing | VoyageState::Reading | VoyageState::Breakdown
        );
    let (forecast_text, forecast_sub) = match v.state {
        VoyageState::Done => (format!("Done {}", weekday_words(&v.done_at)), String::new()),
        // Nothing to forecast before CoderHelm starts: say when it will be,
        // never "Not started" beside work the tracker already finished.
        _ if v.forecast.likely.is_empty() && !started => (
            "No forecast yet".to_string(),
            "Forecast once it starts".to_string(),
        ),
        _ if v.forecast.likely.is_empty() => ("No forecast yet".to_string(), String::new()),
        _ => (
            format!("Likely {}", weekday_words(&v.forecast.likely)),
            if !v.forecast.p80.is_empty() {
                format!("8 in 10 by {}", weekday_words(&v.forecast.p80))
            } else if !v.forecast.target.is_empty() {
                format!("Target {}", weekday_words(&v.forecast.target))
            } else {
                String::new()
            },
        ),
    };
    let done_note = if v.state == VoyageState::Done {
        format!(
            "{} items, {} split, {} reverted",
            c.merged, p.split, p.reverted
        )
    } else {
        String::new()
    };
    VoyageSummary {
        id: v.id.clone(),
        title: v.title.clone(),
        state: v.state,
        health: v.health,
        priority: v.priority,
        owner: v.owner.clone(),
        owner_name: v.owner_name.clone(),
        repos: v.repos.clone(),
        tracker_text: tracker_text(&v.settings),
        merged: c.merged,
        total,
        counts: c,
        forecast_text,
        forecast_sub,
        needs,
        waits_on: v.waits_on.clone(),
        paused_note: if v.state == VoyageState::Paused {
            v.health_note.clone()
        } else {
            String::new()
        },
        done_note,
        done_at: v.done_at.clone(),
        epic: epic_line(v),
        done_outside: p.done_outside,
        started,
    }
}

/// The Jira epic a voyage is synced with, for its line in the list.
pub fn epic_line(v: &Voyage) -> Option<EpicLine> {
    let t = &v.settings.tracker;
    let key = t.jira_epic.clone().filter(|_| t.jira)?;
    Some(EpicLine {
        url: if v.sync.parent_url.is_empty() {
            String::new()
        } else {
            v.sync.parent_url.clone()
        },
        status: v.sync.epic_status.clone(),
        children: v.sync.children,
        last_synced_at: v.sync.last_synced_at.clone(),
        sync: if v.sync.status.is_empty() {
            "in_sync".into()
        } else {
            v.sync.status.clone()
        },
        from_jira: v.from_jira_epic.eq_ignore_ascii_case(&key),
        key,
    })
}

/// Priority order: set priorities first (1 is first), then the oldest.
fn by_priority(a: &Voyage, b: &Voyage) -> std::cmp::Ordering {
    let p = |v: &Voyage| {
        if v.priority == 0 {
            u32::MAX
        } else {
            v.priority
        }
    };
    p(a).cmp(&p(b))
        .then_with(|| a.created_at.cmp(&b.created_at))
}

fn done_recently(v: &Voyage, now: chrono::DateTime<chrono::Utc>) -> bool {
    v.state == VoyageState::Done
        && chrono::DateTime::parse_from_rfc3339(&v.done_at).is_ok_and(|d| {
            now.signed_duration_since(d) <= chrono::Duration::days(DONE_RECENTLY_DAYS)
        })
}

/// A page's place in a tab, as the address carries it.
fn cursor_of(sk: &str) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sk)
}

/// The list row a cursor points after; refused when it isn't on `tab`.
fn after_of(cursor: &str, tab: &str) -> Result<String, StatusCode> {
    use base64::Engine;
    let sk = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor.trim())
        .ok()
        .and_then(|b| String::from_utf8(b).ok())
        .ok_or(StatusCode::BAD_REQUEST)?;
    if !sk.starts_with(&store::index::list_prefix(tab)) {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(sk)
}

/// The voyages on a tab, one page at a time. A page is one query of the
/// tab's list rows (at most [`store::index::MAX_PAGE`]) and one batch read
/// of their progress, whatever the team's size; the tab counts are one row.
pub async fn list(state: &Arc<AppState>, claims: &Claims, q: ListQuery) -> Res<VoyageList> {
    let tab = q.tab.as_deref().unwrap_or("active");
    if !store::index::TABS.contains(&tab) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let limit = q
        .limit
        .unwrap_or(store::index::DEFAULT_PAGE as u32)
        .clamp(1, store::index::MAX_PAGE as u32) as usize;
    let after = q.cursor.as_deref().map(|c| after_of(c, tab)).transpose()?;
    let needle =
        q.q.as_deref()
            .map(|t| t.trim().to_lowercase())
            .filter(|t| !t.is_empty());
    let team = claims.team_id.as_str();
    let s = voyages(state);
    let mut counts = store::index::counts(&s, team).await.map_err(internal)?;
    if !counts.built {
        // Once per team: its list rows are made from its voyages.
        counts = store::index::rebuild(&s, team).await.map_err(internal)?;
    }
    let first = after.is_none();
    let prefix = store::index::list_prefix(tab);
    let done_prefix = store::index::list_prefix("done");
    let recent_wanted = tab == "active" && first && needle.is_none();
    let (page, recent, jira_epics, capacity) = tokio::join!(
        s.page(team, &prefix, after.as_deref(), limit, needle.as_deref()),
        async {
            if recent_wanted {
                s.page(team, &done_prefix, None, 5, None).await
            } else {
                Ok(store::Page::default())
            }
        },
        async {
            if first {
                epic_discover::discovery_for(state, team, &counts.projects).await
            } else {
                Default::default()
            }
        },
        async {
            if q.capacity.unwrap_or(false) {
                run::capacity(state, claims).await
            } else {
                Vec::new()
            }
        },
    );
    let page = page.map_err(internal)?;
    let recent = recent.map_err(internal)?;
    // A tab read to its end in one page says exactly how many it has.
    if first && needle.is_none() && page.next.is_none() {
        let seen = page.rows.len() as u32;
        if let Err(e) = store::index::settle_count(&s, team, tab, seen, &counts).await {
            warn!(error = %e, "Could not settle the voyage tab count");
        }
        set_count(&mut counts, tab, seen);
    }
    let now = chrono::Utc::now();
    let cards: Vec<Voyage> = page.rows.iter().filter_map(store::index::card_of).collect();
    let done: Vec<Voyage> = recent
        .rows
        .iter()
        .filter_map(store::index::card_of)
        .filter(|v| done_recently(v, now))
        .collect();
    let sums: Vec<String> = cards
        .iter()
        .chain(done.iter())
        .map(|v| store::index::sum_sk(&v.id))
        .collect();
    let progress: std::collections::HashMap<String, store::index::Progress> = s
        .get_many(team, &sums)
        .await
        .map_err(internal)?
        .iter()
        .map(|r| {
            (
                r.sk.trim_start_matches("VSUM#").to_string(),
                store::index::progress_of_row(r),
            )
        })
        .collect();
    let line = |v: &Voyage| summary_with(v, progress.get(&v.id).unwrap_or(&Default::default()));
    Ok(Json(VoyageList {
        jira_epics,
        voyages: cards.iter().map(line).collect(),
        done_recently: done.iter().map(line).collect(),
        capacity,
        counts: ListCounts {
            active: counts.active,
            planning: counts.planning,
            done: counts.done,
            archived: counts.archived,
        },
        can_reorder: can_autorun(claims),
        next_cursor: page.next.as_deref().map(cursor_of),
    }))
}

fn set_count(c: &mut store::index::Counts, tab: &str, n: u32) {
    match tab {
        "active" => c.active = n,
        "planning" => c.planning = n,
        "done" => c.done = n,
        _ => c.archived = n,
    }
}

/// Who has room this week: the cloud, each laptop, people and tokens. Read
/// apart from the list, so a page of voyages never waits on it.
pub async fn capacity(state: &Arc<AppState>, claims: &Claims) -> Res<CapacityList> {
    Ok(Json(CapacityList {
        capacity: run::capacity(state, claims).await,
    }))
}

/// The most items one page of a voyage's items reads.
const MAX_ITEMS_PAGE: u32 = 100;

/// A voyage's items a page at a time: one bounded query of its item rows.
pub async fn items_page(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    q: ItemsQuery,
) -> Res<ItemPage> {
    use base64::Engine;
    let s = voyages(state);
    let team = claims.team_id.as_str();
    if store::load_head(&s, team, voyage_id)
        .await
        .map_err(internal)?
        .is_none()
    {
        return Err(StatusCode::NOT_FOUND);
    }
    let prefix = format!("{}#TASK#", store::plan_sk(voyage_id));
    let after = match q.cursor.as_deref() {
        Some(c) => {
            let sk = base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(c.trim())
                .ok()
                .and_then(|b| String::from_utf8(b).ok())
                .filter(|sk| sk.starts_with(&prefix))
                .ok_or(StatusCode::BAD_REQUEST)?;
            Some(sk)
        }
        None => None,
    };
    let limit = q.limit.unwrap_or(50).clamp(1, MAX_ITEMS_PAGE) as usize;
    let page = s
        .page(team, &prefix, after.as_deref(), limit, None)
        .await
        .map_err(internal)?;
    Ok(Json(ItemPage {
        items: page
            .rows
            .iter()
            .filter_map(|r| serde_json::from_str::<Item>(&r.doc).ok())
            .map(|mut i| {
                i.accept = common::voyage_assign::answer_now(&i);
                i
            })
            .collect(),
        next_cursor: page.next.as_deref().map(cursor_of),
    }))
}

/// The most voyages one reorder names (the pages the person has open).
const MAX_REORDER: usize = 200;

/// The voyage templates, as the API shows them.
pub fn builtin_templates() -> Vec<VoyageTemplate> {
    common::voyage_template::builtin()
        .iter()
        .map(|t| VoyageTemplate {
            id: t.id.to_string(),
            title: t.title.to_string(),
            text: t.text.to_string(),
            builtin: true,
            milestones: t.milestones.clone(),
            checks: t.checks.iter().map(|c| c.to_string()).collect(),
            gates: common::voyage_template::gates(t),
        })
        .collect()
}

/// The voyage templates. Only voyage templates: a plan template (Plans,
/// Save as template) is one plan's tasks, not a voyage's shape, so the
/// team's plan templates never list here.
pub async fn templates(_state: &Arc<AppState>, _claims: &Claims) -> Res<TemplateList> {
    Ok(Json(TemplateList {
        templates: builtin_templates(),
    }))
}

/// The new priorities of reordered voyages: the places they held among
/// themselves, handed out in their new order, so a reorder never moves a
/// voyage it didn't name. Voyages without a priority (they sort last) get
/// the places after the highest one.
pub fn new_priorities(now: &[u32]) -> Vec<u32> {
    let mut set: Vec<u32> = now.iter().copied().filter(|p| *p > 0).collect();
    set.sort_unstable();
    let top = set.last().copied().unwrap_or(0);
    let unset = now.iter().filter(|p| **p == 0).count() as u32;
    set.extend((1..=unset).map(|k| top + k));
    for i in 1..set.len() {
        if set[i] <= set[i - 1] {
            set[i] = set[i - 1] + 1;
        }
    }
    set
}

pub async fn set_priority(
    state: &Arc<AppState>,
    claims: &Claims,
    body: PriorityOrder,
) -> Res<VoyageList> {
    if !can_autorun(claims) {
        return Err(StatusCode::FORBIDDEN);
    }
    let s = voyages(state);
    let team = claims.team_id.as_str();
    let mut order: Vec<String> = Vec::new();
    for id in &body.order {
        if !order.contains(id) {
            order.push(id.clone());
        }
    }
    if order.len() > MAX_REORDER {
        return Err(StatusCode::BAD_REQUEST);
    }
    let sks: Vec<String> = order.iter().map(|id| store::plan_sk(id)).collect();
    let heads: std::collections::HashMap<String, Voyage> = s
        .get_many(team, &sks)
        .await
        .map_err(internal)?
        .iter()
        .filter_map(|r| serde_json::from_str::<Voyage>(&r.doc).ok())
        .filter(|v| tab_of(v.state) != "archived")
        .map(|v| (v.id.clone(), v))
        .collect();
    order.retain(|id| heads.contains_key(id));
    let now: Vec<u32> = {
        let mut named: Vec<&Voyage> = order.iter().filter_map(|id| heads.get(id)).collect();
        named.sort_by(|a, b| by_priority(a, b));
        named.iter().map(|v| v.priority).collect()
    };
    for (id, want) in order.iter().zip(new_priorities(&now)) {
        if heads.get(id).is_some_and(|v| v.priority == want) {
            continue;
        }
        store::patch(&s, team, id, |v| v.priority = want)
            .await
            .map_err(|e| status_of(&e))?;
    }
    list(
        state,
        claims,
        ListQuery {
            tab: None,
            cursor: None,
            limit: Some(
                order
                    .len()
                    .clamp(store::index::DEFAULT_PAGE, store::index::MAX_PAGE)
                    as u32,
            ),
            q: None,
            capacity: None,
        },
    )
    .await
}

// ── One voyage ──────────────────────────────────────────────────────────────

pub async fn get(state: &Arc<AppState>, claims: &Claims, voyage_id: &str) -> Res<Voyage> {
    Ok(Json(view(state, claims, voyage_id).await?))
}

pub async fn answer(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: Answer,
) -> Res<Voyage> {
    let v = load(state, claims, voyage_id).await?;
    refuse(v.state)?;
    let Some(q) = v
        .questions
        .iter()
        .find(|q| q.id == body.question_id)
        .cloned()
    else {
        return Err(StatusCode::NOT_FOUND);
    };
    let text = body
        .text
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty());
    let (answer, answer_text) = if body.leave_open {
        ("open".to_string(), String::new())
    } else if let Some(o) = body.option.as_deref() {
        let Some(opt) = q.options.iter().find(|x| x.id == o) else {
            return Err(StatusCode::BAD_REQUEST);
        };
        (opt.id.clone(), opt.label.clone())
    } else if let Some(t) = text {
        ("text".to_string(), t.to_string())
    } else {
        return Err(StatusCode::BAD_REQUEST);
    };
    let s = voyages(state);
    let who = name_of(claims);
    store::patch_question(&s, &claims.team_id, voyage_id, &q.id, |x| {
        x.answer = Some(answer.clone());
        x.answer_text = answer_text.clone();
        x.answered_by = who.clone();
    })
    .await
    .map_err(|e| status_of(&e))?;
    // The items it affects: named ones, or every item not finished.
    let affected: Vec<&Item> = v
        .items
        .iter()
        .filter(|i| !i.state.is_finished())
        .filter(|i| q.affects.is_empty() || q.affects.contains(&i.id))
        .collect();
    let open = body.leave_open;
    for i in &affected {
        let qid = q.id.clone();
        store::patch_item(&s, &claims.team_id, voyage_id, &i.id, |it| {
            if open {
                if !it.open_questions.contains(&qid) {
                    it.open_questions.push(qid.clone());
                }
                if it.readiness == Readiness::Ready {
                    it.readiness = Readiness::NeedsAnswer;
                }
                if matches!(
                    it.state,
                    ItemState::Ready | ItemState::Waiting | ItemState::NotStarted
                ) {
                    it.state = ItemState::NeedsAnswer;
                }
            } else {
                it.open_questions.retain(|x| *x != qid);
                if it.open_questions.is_empty() {
                    if it.readiness == Readiness::NeedsAnswer {
                        it.readiness = Readiness::Ready;
                    }
                    if it.state == ItemState::NeedsAnswer {
                        it.state = if it.depends_on.is_empty() {
                            ItemState::Ready
                        } else {
                            ItemState::Waiting
                        };
                    }
                }
            }
        })
        .await
        .map_err(|e| status_of(&e))?;
    }
    let affects: Vec<String> = affected.iter().map(|i| i.id.clone()).collect();
    let text = if open {
        format!(
            "Left open: {} It holds {} items.",
            q.text.trim(),
            affects.len()
        )
    } else {
        format!("{} {}", q.text.trim(), answer_text)
    };
    log(
        state,
        claims,
        voyage_id,
        DecisionKind::Answer,
        text,
        affects,
    )
    .await;
    event(
        state,
        claims,
        voyage_id,
        "answered",
        format!("{} answered: {}", name_of(claims), q.text.trim()),
        "",
    )
    .await;
    get(state, claims, voyage_id).await
}

pub async fn edit(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: Edits,
) -> Res<EditResult> {
    let before = load(state, claims, voyage_id).await?;
    refuse(before.state)?;
    if before.state == VoyageState::Done {
        return Err(StatusCode::CONFLICT);
    }
    let s = voyages(state);
    let rules = order_store(state);
    let team_rules = rules.read(&claims.team_id).await.map_err(internal)?.rules;
    let at = now();
    let new_id = store::new_id;
    let mut me = vec![name_of(claims), claims.sub.clone(), claims.email.clone()];
    if let Some(l) = &claims.github_login {
        me.push(l.clone());
    }
    let team_members = assign::members(state, &claims.team_id).await;
    let logins: std::collections::BTreeMap<String, String> = team_members
        .iter()
        .filter(|(_, _, l)| !l.is_empty())
        .map(|(m, _, l)| (m.id.clone(), l.clone()))
        .collect();
    let members: Vec<common::voyage_assign::Member> =
        team_members.into_iter().map(|(m, _, _)| m).collect();
    let ctx = edits::Ctx {
        me_id: assign::user_id(&claims.sub),
        members: &members,
        me,
        my_name: name_of(claims),
        today: day_words(&at),
        now: at.clone(),
        team_rules: &team_rules,
        new_id: &new_id,
    };
    let mut v = before.clone();
    let mut refused = Vec::new();
    let mut notes = Vec::new();
    let mut decisions = Vec::new();
    let mut scope = Vec::new();
    // "Ask CoderHelm to change it" becomes concrete edits first (intake).
    let ops = intake::expand_asks(state, claims, &before, body.ops, &mut notes).await;
    for op in &ops {
        match edits::apply(&mut v, op, &ctx) {
            Ok(a) => {
                decisions.extend(a.decisions);
                notes.extend(a.notes);
                scope.extend(a.scope);
            }
            Err(why) => refused.push(why),
        }
    }
    // Every item gets a key, so its order can be kept in the order store.
    store::ensure_keys(&s, &claims.team_id, &mut v)
        .await
        .map_err(internal)?;
    // Write what changed: items, milestones, then the voyage's size.
    for item in &v.items {
        if before.items.iter().find(|b| b.id == item.id) != Some(item) {
            store::save_item(&s, &claims.team_id, voyage_id, item)
                .await
                .map_err(|e| status_of(&e))?;
        }
    }
    for gone in before
        .items
        .iter()
        .filter(|b| !v.items.iter().any(|i| i.id == b.id))
    {
        store::remove_item(&s, &claims.team_id, voyage_id, &gone.id)
            .await
            .map_err(|e| status_of(&e))?;
    }
    for m in &v.milestones {
        if before.milestones.iter().find(|b| b.id == m.id) != Some(m) {
            store::save_milestone(&s, &claims.team_id, voyage_id, m)
                .await
                .map_err(|e| status_of(&e))?;
        }
    }
    let size_now = edits::size(&v);
    let size_before = edits::size(&before);
    let planning = edits::planning(v.state);
    store::patch(&s, &claims.team_id, voyage_id, |h| {
        if planning {
            h.scope.at_start = size_now;
        } else if h.scope.at_start == 0 {
            // Started before the size was kept: it was this big then.
            h.scope.at_start = size_before;
        }
        h.scope.now = size_now;
        h.scope.changes.extend(scope.iter().cloned());
    })
    .await
    .map_err(|e| status_of(&e))?;
    // Once tickets exist, the order lives in the order store.
    if !planning {
        let others = store::list(&s, &claims.team_id).await.unwrap_or_default();
        let mut full_others = Vec::new();
        for o in others.iter().filter(|o| o.id != v.id) {
            if let Ok(Some(f)) = store::load(&s, &claims.team_id, &o.id).await {
                full_others.push(f);
            }
        }
        let keys = store::keys_by_ref(&full_others);
        let resolve = move |r: &str| keys.get(r).cloned();
        match store::sync_rules(&rules, &claims.team_id, &v, &resolve).await {
            Ok(left_out) => {
                for (r, why) in left_out {
                    notes.push(format!("{} is not kept: {}", r.text(), why.message()));
                }
            }
            Err(e) => {
                warn!(voyage_id, error = %e.message(), "Voyage order not written to the order store")
            }
        }
    }
    // Items given to someone (or to no one): their tickets name the new
    // assignee too, while planning as well, once the item has a ticket (a
    // voyage brought in from a Jira epic plans with real tickets).
    let given = edits::reassigned(&before, &v, &decisions);
    if !given.is_empty() {
        notes.extend(tickets::push_assignees(state, claims, &given, &logins).await);
    }
    // "Starts after" rules between items with Jira tickets: a "Blocks" link
    // there too. A link Jira doesn't take never undoes the rule here.
    let changes = edits::rule_links(&before, &v, &ops);
    if !changes.is_empty() {
        let ctx = tickets::ctx_for(state, claims).await;
        notes.extend(tickets::write_rule_links(&ctx, &changes).await);
    }
    for (kind, text, affects) in decisions {
        if kind == DecisionKind::Assignment {
            assign::audit(state, claims, format!("Voyage \"{}\": {text}", v.title)).await;
        }
        log(state, claims, voyage_id, kind, text, affects).await;
    }
    // Runs going on a machine for items now given to the cloud, when the
    // person chose to move them at once (the handover preview said which).
    let mut moving = Vec::new();
    for op in &ops {
        if let EditOp::Assign {
            items,
            how: Some(RunWhere::Cloud),
            move_now: true,
            ..
        } = op
        {
            if let Ok(ks) = hands::targets(&before, items) {
                moving.extend(hands::moving_now(&before, &ks, true));
            }
        }
    }
    if !moving.is_empty() {
        run::move_to_cloud_now(state, &claims.team_id, voyage_id, &moving).await;
    }
    let voyage = view(state, claims, voyage_id).await?;
    Ok(Json(EditResult {
        voyage,
        refused,
        notes,
    }))
}

/// The words for what changed between two settings, one line each.
pub fn settings_changes(old: &Settings, new: &Settings) -> Vec<String> {
    let a = serde_json::to_value(old).unwrap_or_default();
    let b = serde_json::to_value(new).unwrap_or_default();
    let words = |k: &str| match k {
        "auto_run" => "auto-run",
        "run_where" => "where items run",
        "parallel" => "items at once",
        "plan_approval" => "plan approval",
        "stop_between_milestones" => "stop between milestones",
        "token_budget" => "token budget",
        "count_laptop_tokens" => "counting laptop tokens",
        "pr_mode" => "pull requests",
        "fail_checks" => "failed checks before stuck",
        "fail_runs" => "failed runs before stuck",
        "growth_cap" => "ask before growing past",
        "tracker" => "where tickets live",
        "on_conflict" => "when both change the same thing",
        "on_deleted" => "deleted tickets",
        "digest_hour" => "daily digest",
        "digest_to" => "who gets the digest",
        "weekly" => "weekly summary",
        "slack_channel" => "Slack channel",
        "retention_days" => "days uploads are kept",
        _ => "a setting",
    };
    let show = |v: &serde_json::Value| match v {
        serde_json::Value::Bool(true) => "on".to_string(),
        serde_json::Value::Bool(false) => "off".to_string(),
        serde_json::Value::Null => "off".to_string(),
        serde_json::Value::String(s) => s.replace('_', " "),
        serde_json::Value::Number(n) => n.to_string(),
        _ => "changed".to_string(),
    };
    let (Some(a), Some(b)) = (a.as_object(), b.as_object()) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (k, nv) in b {
        let ov = a.get(k).cloned().unwrap_or_default();
        if &ov == nv {
            continue;
        }
        if nv.is_object() || nv.is_array() {
            out.push(format!("{} changed", words(k)));
        } else {
            out.push(format!("{} from {} to {}", words(k), show(&ov), show(nv)));
        }
    }
    out
}

pub async fn update_settings(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: Settings,
) -> Res<Voyage> {
    let s = voyages(state);
    let Some((old, _)) = store::load_head(&s, &claims.team_id, voyage_id)
        .await
        .map_err(internal)?
    else {
        return Err(StatusCode::NOT_FOUND);
    };
    refuse(old.state)?;
    let mut next = body;
    let clamped = next.clamp();
    if next.auto_run && !old.settings.auto_run && !can_autorun(claims) {
        return Err(StatusCode::FORBIDDEN);
    }
    let team = s.team_settings(&claims.team_id).await.map_err(internal)?;
    if next.token_budget > team.default_budget()
        && next.token_budget != old.settings.token_budget
        && claims.role_level() < 3
    {
        return Err(StatusCode::FORBIDDEN);
    }
    // Once tickets exist, where they live changes only by a switch (with
    // its own log), never as a side effect of saving settings.
    if !edits::planning(old.state) {
        next.tracker = old.settings.tracker.clone();
    }
    // "Run on" changes only through `PUT /run-on`, where a machine is
    // checked against its owner's consent.
    next.run_on = old.settings.run_on.clone();
    next.run_on_label = old.settings.run_on_label.clone();
    let changes = settings_changes(&old.settings, &next);
    let saved = next.clone();
    store::patch(&s, &claims.team_id, voyage_id, |v| {
        v.settings = saved.clone()
    })
    .await
    .map_err(|e| status_of(&e))?;
    if !changes.is_empty() {
        let mut text = format!("Changed {}.", changes.join("; "));
        if !clamped.is_empty() {
            text.push_str(&format!(
                " Kept in range: {}.",
                clamped
                    .iter()
                    .map(|c| c.replace('_', " "))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        log(
            state,
            claims,
            voyage_id,
            DecisionKind::Setting,
            text,
            Vec::new(),
        )
        .await;
    }
    get(state, claims, voyage_id).await
}

pub async fn archive(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    note: Note,
) -> Res<Voyage> {
    let s = voyages(state);
    let Some((v, _)) = store::load_head(&s, &claims.team_id, voyage_id)
        .await
        .map_err(internal)?
    else {
        return Err(StatusCode::NOT_FOUND);
    };
    match v.state {
        VoyageState::Archived => return get(state, claims, voyage_id).await,
        // A running voyage is paused or abandoned first; archiving only hides.
        VoyageState::Creating | VoyageState::Running | VoyageState::OverBudget => {
            return Err(StatusCode::CONFLICT)
        }
        _ => {}
    }
    store::patch(&s, &claims.team_id, voyage_id, |v| {
        v.state = VoyageState::Archived;
        v.priority = 0;
    })
    .await
    .map_err(|e| status_of(&e))?;
    let words = note.note.as_deref().map(str::trim).unwrap_or("");
    let text = if words.is_empty() {
        "Archived the voyage.".to_string()
    } else {
        format!("Archived the voyage: {words}")
    };
    log(
        state,
        claims,
        voyage_id,
        DecisionKind::Setting,
        text,
        Vec::new(),
    )
    .await;
    get(state, claims, voyage_id).await
}

pub async fn abandon(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    note: Note,
) -> Res<AbandonResult> {
    let v = load(state, claims, voyage_id).await?;
    if matches!(v.state, VoyageState::Abandoned | VoyageState::Done) {
        return Err(StatusCode::CONFLICT);
    }
    let s = voyages(state);
    let words = note
        .note
        .as_deref()
        .map(str::trim)
        .unwrap_or("")
        .to_string();
    // The items: started ones stop (the worker), the rest are dropped here.
    let mut stopping = Vec::new();
    let mut dropped = 0usize;
    for i in &v.items {
        match i.state {
            ItemState::Merged | ItemState::Dropped | ItemState::Reverted => continue,
            ItemState::Running | ItemState::InReview | ItemState::Stuck | ItemState::Failed => {
                stopping.push(common::messages::VoyageAbandonItem {
                    item_id: i.id.clone(),
                    key: i.key.clone(),
                    repo: i.repo.clone(),
                    run_id: i.run_id.clone(),
                    pr_number: i.pr_number,
                })
            }
            _ => dropped += 1,
        }
        store::patch_item(&s, &claims.team_id, voyage_id, &i.id, |it| {
            it.state = ItemState::Dropped;
        })
        .await
        .map_err(|e| status_of(&e))?;
    }
    let merged = v
        .items
        .iter()
        .filter(|i| i.state == ItemState::Merged)
        .count();
    let rules_gone = store::drop_rules(&order_store(state), &claims.team_id, voyage_id)
        .await
        .map_err(|e| internal(e.message()))?;
    let at = now();
    store::patch(&s, &claims.team_id, voyage_id, |h| {
        h.state = VoyageState::Abandoned;
        h.health = Health::None;
        h.priority = 0;
        h.done_at = at.clone();
    })
    .await
    .map_err(|e| status_of(&e))?;
    let tickets: Vec<String> = v
        .items
        .iter()
        .filter_map(|i| i.ticket.as_ref().map(|t| t.key.clone()))
        .collect();
    let msg = crate::models::WorkerMessage::VoyageAbandon(common::messages::VoyageAbandonMessage {
        team_id: claims.team_id.clone(),
        voyage_id: voyage_id.to_string(),
        by: claims.sub.clone(),
        note: words.clone(),
        items: stopping.clone(),
        tickets: tickets.clone(),
        close_tickets: false,
    });
    let body = serde_json::to_string(&msg).map_err(internal)?;
    if let Err(e) = state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .send()
        .await
    {
        // The bookkeeping stands; the clean-up is told again by hand.
        warn!(voyage_id, error = %e, "Could not send the voyage's clean-up to the worker");
    }
    let mut summary = Vec::new();
    if !stopping.is_empty() {
        let prs = stopping.iter().filter(|i| i.pr_number > 0).count();
        summary.push(format!(
            "{} started items stop at their next checkpoint.",
            stopping.len()
        ));
        if prs > 0 {
            summary.push(format!(
                "{prs} open pull requests are closed with a comment and their branches deleted."
            ));
        }
    }
    if dropped > 0 {
        summary.push(format!("{dropped} items not started are dropped."));
    }
    if rules_gone > 0 {
        summary.push(format!(
            "{rules_gone} order rules from this voyage are removed."
        ));
    }
    if !tickets.is_empty() {
        summary.push(format!(
            "{} tickets get a comment and stay open.",
            tickets.len()
        ));
    }
    summary.push(format!("Merged code stays: {merged} items."));
    let text = if words.is_empty() {
        "Abandoned the voyage.".to_string()
    } else {
        format!("Abandoned the voyage: {words}")
    };
    log(
        state,
        claims,
        voyage_id,
        DecisionKind::Drop,
        text,
        v.items.iter().map(|i| i.id.clone()).collect(),
    )
    .await;
    event(
        state,
        claims,
        voyage_id,
        "abandoned",
        format!("{} abandoned the voyage", name_of(claims)),
        "",
    )
    .await;
    let voyage = view(state, claims, voyage_id).await?;
    Ok(Json(AbandonResult { summary, voyage }))
}

pub async fn set_health(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: SetHealth,
) -> Res<Voyage> {
    let note = body.note.trim().to_string();
    if note.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let s = voyages(state);
    let (v, _) = store::patch(&s, &claims.team_id, voyage_id, |v| {
        v.health = body.health;
        v.health_note = note.clone();
    })
    .await
    .map_err(|e| status_of(&e))?;
    let words = match v.health {
        Health::OnTrack => "on track",
        Health::AtRisk => "at risk",
        Health::OffTrack => "off track",
        Health::None => "not shown",
    };
    log(
        state,
        claims,
        voyage_id,
        DecisionKind::ForecastOverruled,
        format!("Set the voyage {words}: {note}"),
        Vec::new(),
    )
    .await;
    get(state, claims, voyage_id).await
}

pub async fn decisions(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    q: DecisionsQuery,
) -> Res<DecisionList> {
    let s = voyages(state);
    if store::load_head(&s, &claims.team_id, voyage_id)
        .await
        .map_err(internal)?
        .is_none()
    {
        return Err(StatusCode::NOT_FOUND);
    }
    let decisions = store::decisions(
        &s,
        &claims.team_id,
        voyage_id,
        q.q.as_deref(),
        store::MAX_DECISIONS,
    )
    .await
    .map_err(internal)?;
    Ok(Json(DecisionList { decisions }))
}

// ── One item ────────────────────────────────────────────────────────────────

fn stages(i: &Item) -> Vec<Stage> {
    let at = match i.state {
        ItemState::Draft
        | ItemState::Waiting
        | ItemState::Ready
        | ItemState::NotStarted
        | ItemState::NeedsAnswer
        | ItemState::AwaitingApproval => 0,
        ItemState::Running if i.pr_number == 0 => 1,
        ItemState::Running | ItemState::Stuck | ItemState::Failed => 2,
        ItemState::InReview => 3,
        ItemState::Merged | ItemState::Reverted | ItemState::Dropped => 5,
    };
    let failed = matches!(i.state, ItemState::Stuck | ItemState::Failed);
    [
        ("plan", "Plan"),
        ("code", "Code"),
        ("check", "Checks"),
        ("review", "Review"),
        ("merge", "Merge"),
    ]
    .iter()
    .enumerate()
    .map(|(k, (id, label))| Stage {
        id: id.to_string(),
        label: label.to_string(),
        status: if k < at {
            "done"
        } else if k == at && failed {
            "failed"
        } else if k == at && i.state != ItemState::Dropped {
            "now"
        } else {
            "todo"
        }
        .to_string(),
    })
    .collect()
}

fn days(s: Size) -> u32 {
    match s {
        Size::Small => 1,
        Size::Medium => 2,
        Size::Large => 4,
    }
}

/// One item for its side panel.
pub fn item_detail(v: &Voyage, i: &Item, history: Vec<Event>) -> ItemDetail {
    let ms = v.milestones.iter().find(|m| m.id == i.milestone_id);
    let label = |x: &Item| {
        if x.key.is_empty() {
            x.n.clone()
        } else {
            x.key.clone()
        }
    };
    let quotes = i
        .covers
        .iter()
        .filter_map(|r| v.requirements.iter().find(|q| &q.id == r))
        .map(|r| {
            let src = v
                .sources
                .iter()
                .find(|s| s.id == r.source_id)
                .map(|s| s.name.clone())
                .unwrap_or_default();
            SourceQuote {
                text: r.text.clone(),
                anchor: format!("{src} {} · quoted as written", r.anchor)
                    .trim()
                    .to_string(),
            }
        })
        .collect();
    let touches = i
        .touches
        .iter()
        .map(|p| {
            let others: Vec<String> = v
                .items
                .iter()
                .filter(|o| o.id != i.id && o.state != ItemState::Dropped && o.touches.contains(p))
                .map(|o| {
                    let after = o.depends_on.iter().any(|d| d.item == i.id);
                    let before = i.depends_on.iter().any(|d| d.item == o.id);
                    format!(
                        "{}{}",
                        label(o),
                        if after {
                            ", after this"
                        } else if before {
                            ", before this"
                        } else {
                            ""
                        }
                    )
                })
                .collect();
            Touch {
                path: p.clone(),
                note: if others.is_empty() {
                    String::new()
                } else {
                    format!("also {}", others.join("; "))
                },
            }
        })
        .collect();
    let order = i
        .depends_on
        .iter()
        .map(|d| {
            let other = v.items.iter().find(|o| o.id == d.item);
            let name = other.map(label).unwrap_or_else(|| d.item.clone());
            let met = other.is_some_and(|o| match d.condition {
                common::course_model::Condition::Merged => o.state == ItemState::Merged,
                _ => false,
            });
            OrderLine {
                text: format!(
                    "Starts after {name} {}",
                    match d.condition {
                        common::course_model::Condition::Merged => "merges",
                        common::course_model::Condition::OnStaging => "is on staging",
                        common::course_model::Condition::InProduction => "is in production",
                    }
                ),
                note: if met {
                    "Met".to_string()
                } else if !d.why.is_empty() {
                    d.why.clone()
                } else {
                    "From the breakdown".to_string()
                },
                met,
            }
        })
        .collect();
    let (who, who_why) = match (&i.runner, i.runs_where(&v.settings)) {
        (Some(r), _) => (r.label.clone(), String::new()),
        (None, RunWhere::Cloud) => (
            "CoderHelm cloud".to_string(),
            "because this item runs in the cloud".to_string(),
        ),
        (None, RunWhere::Person) => (
            if i.assignee.is_empty() {
                "A person".to_string()
            } else {
                i.assignee.clone()
            },
            "because this item is done by hand".to_string(),
        ),
        (None, RunWhere::Machine) => (
            format!("{}'s machine", i.assignee),
            format!("because {} picked their own machine", i.assignee),
        ),
        (None, _) if !i.assignee.is_empty() => (
            format!("{}'s machine or the cloud", i.assignee),
            format!("because {} is the assignee", i.assignee),
        ),
        (None, _) => (
            "CoderHelm cloud".to_string(),
            "because nobody is assigned".to_string(),
        ),
    };
    let size_words = match i.size {
        Size::Small => "Small",
        Size::Medium => "Medium",
        Size::Large => "Large",
    };
    let n = days(i.size);
    let plan_text = match (v.settings.plan_approval, ms) {
        (common::voyage::PlanApproval::None, _) => "No plan approval on this voyage".to_string(),
        (_, Some(m)) if !m.approved_by.is_empty() => {
            format!("Approved with milestone {}, by {}", m.n, m.approved_by)
        }
        _ => "Its plan waits for a yes before it runs".to_string(),
    };
    let mut actions = Vec::new();
    let act = |id: &str, label: &str| QuestionOption {
        id: id.to_string(),
        label: label.to_string(),
    };
    if !i.run_id.is_empty() {
        actions.push(act("open_run", "Open the run"));
    }
    match i.state {
        ItemState::Stuck | ItemState::Failed => actions.push(act("replan", "Replan")),
        ItemState::Ready if !v.settings.auto_run => actions.push(act("start", "Start")),
        _ => {}
    }
    if i.run_where == Some(RunWhere::Machine) && !i.state.is_finished() {
        actions.push(act("send_to_cloud", "Send to the cloud"));
    }
    if !i.state.is_finished() {
        actions.push(act("give", "Give to a person"));
    }
    ItemDetail {
        item: i.clone(),
        milestone_title: ms.map(|m| m.title.clone()).unwrap_or_default(),
        stages: stages(i),
        now_text: i.status_line.clone(),
        quotes,
        touches,
        order,
        who,
        who_why,
        size_text: format!(
            "{size_words} · forecast {n} day{}",
            if n == 1 { "" } else { "s" }
        ),
        plan_text,
        branch: String::new(),
        ticket_status: String::new(),
        history,
        actions,
    }
}

pub async fn item(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    item_id: &str,
) -> Res<ItemDetail> {
    let v = load(state, claims, voyage_id).await?;
    let Some(k) = edits::find(&v, item_id) else {
        return Err(StatusCode::NOT_FOUND);
    };
    let i = v.items[k].clone();
    let history = store::events_since(&voyages(state), &claims.team_id, voyage_id, "")
        .await
        .map_err(internal)?
        .into_iter()
        .filter(|e| e.item_id == i.id)
        .collect();
    Ok(Json(item_detail(&v, &i, history)))
}

#[cfg(test)]
mod list_tests;
#[cfg(test)]
mod tests;
