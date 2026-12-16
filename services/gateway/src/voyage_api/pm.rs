//! The project manager's parts of a voyage, filled when it is read
//! ([`enrich`]), and the list's capacity strip ([`capacity`]). Owner: the
//! project manager builder. The work is in [`common::voyage_pm`] and
//! [`common::voyage_forecast`]; this file reads the facts they need:
//! machines and queued rounds from local runs, run records, events and
//! decisions.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use chrono::{DateTime, NaiveDate, Utc};
use common::voyage::{Event, Item, ItemState, SyncState, Voyage, VoyageState};
use common::voyage_forecast::{self, Inputs, TeamSample};
use common::voyage_pm::{self as pm, Facts, ItemRun, Machine, OtherItem, Room};
use common::voyage_store::{self, DynamoVoyages, VoyageStore};

use crate::models::Claims;
use crate::routes::voyages::CapacityTile;
use crate::AppState;

/// Decisions shown on the page's rail.
pub const RECENT_DECISIONS: usize = 4;

fn now() -> i64 {
    Utc::now().timestamp()
}

fn ts(s: &str) -> i64 {
    DateTime::parse_from_rfc3339(s)
        .map(|d| d.timestamp())
        .unwrap_or(0)
}

/// The local date at `t` in `tz`.
pub fn local_date(t: i64, tz: &str) -> NaiveDate {
    pm::local_date(t, tz)
}

/// The team's machines as lanes and the strip see them, with the time a
/// queued round of each person's goes to the cloud.
pub async fn machines(state: &AppState, team: &str, now: i64) -> Vec<Machine> {
    let t = crate::routes::local_runs::tables(state);
    let (devices, works) = tokio::join!(t.devices(team), t.team_works(team));
    let works = works.unwrap_or_default();
    devices
        .unwrap_or_default()
        .into_iter()
        .filter(|d| d.active())
        .map(|d| {
            let beat = d.beat.clone().unwrap_or_default();
            let online = now - d.last_seen <= common::local_runs::route::ONLINE_SECS;
            let cloud_at = works
                .iter()
                .filter(|w| {
                    w.person_id == d.person_id && w.state == "queued" && w.fallback_at > now
                })
                .map(|w| w.fallback_at)
                .min()
                .unwrap_or(0);
            let first = d
                .person_name
                .split_whitespace()
                .next()
                .unwrap_or("Someone")
                .to_string();
            let busy = works
                .iter()
                .filter(|w| w.device == d.device_id && w.state == "claimed")
                .count() as u32;
            Machine {
                device_id: d.device_id.clone(),
                person_id: d.person_id.clone(),
                person_name: d.person_name.clone(),
                label: if d.machine_name.is_empty() {
                    format!("{first}'s machine")
                } else {
                    format!("{first}'s {}", d.machine_name)
                },
                online,
                last_seen: d.last_seen,
                slots: (beat.free_slots + busy).max(1),
                free_slots: if online { beat.free_slots } else { 0 },
                paused: d.paused || beat.paused,
                cloud_at,
                fell_back_week: 0,
            }
        })
        .collect()
}

/// What the runs table holds of each item's latest run, as stuck
/// detection reads it.
pub async fn item_runs(state: &AppState, team: &str, v: &Voyage) -> BTreeMap<String, ItemRun> {
    let ids: Vec<String> = v
        .items
        .iter()
        .filter(|i| !i.run_id.is_empty() && !i.state.is_finished())
        .map(|i| i.run_id.clone())
        .collect();
    if ids.is_empty() {
        return BTreeMap::new();
    }
    let rows = crate::routes::prs::run_items(state, team, &ids).await;
    let s = |r: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
             k: &str| {
        r.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let mut out = BTreeMap::new();
    for r in &rows {
        let run_id = s(r, "run_id");
        let Some(it) = v.items.iter().find(|i| i.run_id == run_id) else {
            continue;
        };
        let status = s(r, "status");
        let updated = ts(&s(r, "updated_at"));
        let run = common::course_facts::RunFacts {
            id: run_id.clone(),
            state: status.clone(),
            started_at: ts(&s(r, "created_at")),
            last_event_at: updated,
            waiting_since: if status == "needs_input" { updated } else { 0 },
            failure: s(r, "error_message"),
            ..Default::default()
        };
        out.insert(
            it.id.clone(),
            ItemRun {
                failure: run.failure.clone(),
                run: Some(run),
                prs: vec![],
                fails_on_main: false,
            },
        );
    }
    out
}

/// The merge date of each merged item, from the voyage's `merged` events.
pub fn merged_on(v: &Voyage, events: &[Event], tz: &str) -> BTreeMap<String, NaiveDate> {
    let mut out = BTreeMap::new();
    for e in events.iter().filter(|e| e.kind == "merged") {
        let Some(it) = v.items.iter().find(|i| i.id == e.item_id) else {
            continue;
        };
        if it.state == ItemState::Merged {
            out.insert(it.id.clone(), local_date(ts(&e.at), tz));
        }
    }
    out
}

/// Fills the project manager's parts of a voyage from its facts. Pure:
/// [`enrich`] reads the facts, this writes them in.
pub fn apply(v: &mut Voyage, f: &Facts, team: &[TeamSample], quiet: &BTreeSet<NaiveDate>) {
    let all = pm::stuck(v, f);
    let top = pm::top_stuck(&all);
    let reasons = pm::stuck_reasons(&top, v);
    let previous = v.forecast.clone();
    let today = local_date(f.now, &f.tz);
    let start_s = if v.started_at.is_empty() {
        &v.created_at
    } else {
        &v.started_at
    };
    let start = local_date(ts(start_s).max(1), &f.tz);
    let target = NaiveDate::parse_from_str(&previous.target, "%Y-%m-%d").ok();
    let at_start = if v.scope.at_start > 0 {
        v.scope.at_start
    } else {
        v.items
            .iter()
            .filter(|i| i.origin == "breakdown" && i.state != ItemState::Dropped)
            .count() as u32
    };
    let inp = Inputs {
        state: v.state,
        items: &v.items,
        merged_on: merged_on(v, &f.events, &f.tz),
        start,
        today,
        quiet: quiet.clone(),
        team,
        parallel: v.settings.parallel,
        at_start,
        target,
        previous: (!previous.likely.is_empty()).then_some(&previous),
        stuck: reasons,
        seed: voyage_forecast::seed_of(&v.id),
    };
    let mut fc = voyage_forecast::forecast(&inp);
    if fc.moved.is_empty() && previous.likely == fc.likely {
        // Nothing moved since: keep the last words of what did.
        fc.moved = previous.moved.clone();
    }
    v.forecast = fc;
    let (health, note) = pm::status(v, &v.forecast);
    v.health = health;
    v.health_note = note;
    v.needs_you = pm::needs_you(v, f, &top);
    v.lanes = pm::lanes(v, f, &top);
    if !f.events.is_empty() {
        v.since_yesterday = pm::since_yesterday(&f.events, f.now);
    }
    v.risks = pm::risks(v, f);
    let decisions = if f.decisions.is_empty() {
        v.recent_decisions.clone()
    } else {
        f.decisions.clone()
    };
    // While the breakdown is drafted every item is a draft: keep the scope
    // the edits keep. From Create on, it counts made items against the start.
    if !matches!(
        v.state,
        VoyageState::Describing | VoyageState::Reading | VoyageState::Breakdown
    ) {
        v.scope = pm::scope(v, &decisions, at_start);
    }
    if !f.decisions.is_empty() {
        let mut d = f.decisions.clone();
        d.sort_by_key(|x| std::cmp::Reverse(ts(&x.at)));
        v.decision_count = v.decision_count.max(d.len() as u32);
        d.truncate(RECENT_DECISIONS);
        v.recent_decisions = d;
    }
    if v.sync.status.is_empty() {
        v.sync = SyncState {
            status: if v.settings.tracker.is_coderhelm_only() {
                "off".into()
            } else if f.conflicts.is_empty() {
                "in_sync".into()
            } else {
                "conflict".into()
            },
            ..v.sync.clone()
        };
    }
}

/// The team's time zone for words, the digest hour and working days
/// (`voyage_pm::team_time_zone`: the owner's, else the team's schedules').
pub async fn team_tz(state: &AppState, team: &str, owner: &str) -> String {
    pm::team_time_zone(
        &state.dynamo,
        &state.config.settings_table_name,
        team,
        owner,
    )
    .await
}

/// The voyage store on the plans table.
pub fn store(state: &AppState) -> DynamoVoyages {
    DynamoVoyages {
        dynamo: state.dynamo.clone(),
        plans_table: state.config.plans_table_name.clone(),
        settings_table: state.config.settings_table_name.clone(),
        jira_config_table: state.config.jira_config_table_name.clone(),
    }
}

/// Other voyages read for overlap and the team's history, at most.
pub const OTHER_VOYAGES: usize = 12;

/// The team's other voyages, whole (items included), newest first.
async fn others(store: &dyn VoyageStore, team: &str, not: &str) -> Vec<Voyage> {
    let mut heads = voyage_store::list(store, team).await.unwrap_or_default();
    heads.retain(|v| {
        v.id != not
            && !matches!(
                v.state,
                VoyageState::Describing | VoyageState::Reading | VoyageState::Abandoned
            )
    });
    heads.sort_by(|a, b| b.created_at.cmp(&a.created_at));
    heads.truncate(OTHER_VOYAGES);
    let loads = heads.iter().map(|h| voyage_store::load(store, team, &h.id));
    futures::future::join_all(loads)
        .await
        .into_iter()
        .filter_map(|r| r.ok().flatten())
        .collect()
}

/// The open items of other voyages, for overlap risks.
pub fn other_items(others: &[Voyage]) -> Vec<OtherItem> {
    others
        .iter()
        .filter(|o| !matches!(o.state, VoyageState::Done | VoyageState::Archived))
        .flat_map(|o| {
            o.items.iter().map(move |i| OtherItem {
                voyage_id: o.id.clone(),
                voyage_title: o.title.clone(),
                item_id: i.id.clone(),
                key: i.key.clone(),
                touches: i.touches.clone(),
                finished: i.state.is_finished(),
            })
        })
        .collect()
}

/// The team's merged items with their size and the working days from start
/// to merge, newest first, from the `started` and `merged` events of its
/// voyages.
pub fn team_samples(
    voyages: &[(Voyage, Vec<Event>)],
    tz: &str,
    quiet: &BTreeSet<NaiveDate>,
) -> Vec<TeamSample> {
    let mut out: Vec<(i64, TeamSample)> = Vec::new();
    for (v, events) in voyages {
        for it in v.items.iter().filter(|i| i.state == ItemState::Merged) {
            let at = |kind: &str| {
                events
                    .iter()
                    .filter(|e| e.kind == kind && e.item_id == it.id)
                    .map(|e| ts(&e.at))
                    .min()
            };
            let (Some(start), Some(merged)) = (at("started"), at("merged")) else {
                continue;
            };
            if merged < start {
                continue;
            }
            let (a, b) = (local_date(start, tz), local_date(merged, tz));
            let days = voyage_forecast::working_between(a, b, quiet).max(1) as f64;
            out.push((
                merged,
                TeamSample {
                    size: it.size,
                    days,
                },
            ));
        }
    }
    out.sort_by_key(|(t, _)| std::cmp::Reverse(*t));
    out.into_iter()
        .take(voyage_forecast::TEAM_SAMPLES)
        .map(|(_, s)| s)
        .collect()
}

/// The facts of one voyage, with the team's history for the forecast.
pub async fn facts(state: &AppState, team: &str, v: &Voyage) -> (Facts, Vec<TeamSample>) {
    let t = now();
    let st = store(state);
    let (machines, runs, tz, events, decisions, settings, others) = tokio::join!(
        machines(state, team, t),
        item_runs(state, team, v),
        team_tz(state, team, &v.owner),
        voyage_store::events_since(&st, team, &v.id, ""),
        voyage_store::decisions(&st, team, &v.id, None, voyage_store::MAX_DECISIONS),
        st.team_settings(team),
        others(&st, team, &v.id),
    );
    let history: Vec<(Voyage, Vec<Event>)> = {
        let reads = others
            .iter()
            .map(|o| voyage_store::events_since(&st, team, &o.id, ""));
        let evs = futures::future::join_all(reads).await;
        others
            .iter()
            .cloned()
            .zip(evs.into_iter().map(|e| e.unwrap_or_default()))
            .collect()
    };
    let mut own = vec![(v.clone(), Vec::new())];
    let events = events.unwrap_or_default();
    own[0].1 = events.clone();
    let samples = team_samples(
        &history.into_iter().chain(own).collect::<Vec<_>>(),
        &tz,
        &BTreeSet::new(),
    );
    let budget = if v.settings.token_budget > 0 {
        v.settings.token_budget
    } else {
        settings
            .map(|s| s.default_budget())
            .unwrap_or(voyage_store::DEFAULT_TOKEN_BUDGET)
    };
    let f = Facts {
        now: t,
        tz,
        machines,
        runs,
        events,
        decisions: decisions.unwrap_or_default(),
        others: other_items(&others),
        budget,
        ..Facts::default()
    };
    (f, samples)
}

/// Fills the project manager's parts of a loaded voyage: forecast, needs
/// you, lanes, since yesterday, risks, scope, sync status and recent
/// decisions. `get` calls it.
pub async fn enrich(state: &Arc<AppState>, claims: &Claims, voyage: &mut Voyage) {
    if matches!(voyage.state, VoyageState::Describing | VoyageState::Reading) {
        return;
    }
    let (f, team) = facts(state, &claims.team_id, voyage).await;
    apply(voyage, &f, &team, &BTreeSet::new());
    // What the tracker sync raised: conflicts, scope proposals, deleted tickets.
    let sync = {
        use common::voyage_sync::store::SyncRows;
        crate::voyage_api::tickets::PlansSync::of(state)
            .needs(&claims.team_id, &voyage.id)
            .await
            .unwrap_or_default()
    };
    if !sync.is_empty() {
        let mine = std::mem::take(&mut voyage.needs_you);
        voyage.needs_you = pm::merge_sync_needs(mine, sync, &voyage.owner_name);
        if voyage.needs_you.iter().any(|n| n.kind == "conflict") {
            voyage.sync.status = "conflict".into();
        }
    }
}

/// The viewer's voyage cards for For you: each running voyage's needs-you
/// cards that wait on them (`voyage_pm::foryou_items`).
pub async fn foryou_rows(
    state: &Arc<AppState>,
    claims: &Claims,
    voyages: Vec<Voyage>,
    viewer_name: &str,
) -> Vec<serde_json::Value> {
    let app = common::public_urls::app_url_from_env();
    let mut out = Vec::new();
    for mut v in voyages.into_iter().filter(|v| {
        matches!(
            v.state,
            VoyageState::Running | VoyageState::Paused | VoyageState::OverBudget
        )
    }) {
        enrich(state, claims, &mut v).await;
        out.extend(pm::foryou_items(
            &v,
            &v.needs_you,
            &claims.sub,
            viewer_name,
            app,
        ));
    }
    out
}

/// The viewer's name on their member record (how items name assignees).
async fn viewer_name(state: &AppState, claims: &Claims) -> String {
    let sk = if claims.sub.starts_with("USER#") {
        claims.sub.clone()
    } else {
        format!("USER#{}", claims.sub)
    };
    state
        .dynamo
        .get_item()
        .table_name(&state.config.users_table_name)
        .key(
            "pk",
            aws_sdk_dynamodb::types::AttributeValue::S(claims.team_id.clone()),
        )
        .key("sk", aws_sdk_dynamodb::types::AttributeValue::S(sk))
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|i| i.get("name").and_then(|v| v.as_s().ok()).cloned())
        .unwrap_or_default()
}

/// For you's voyage cards for the viewer, from the team's running voyages.
pub async fn foryou_for(state: &Arc<AppState>, claims: &Claims) -> Vec<serde_json::Value> {
    let st = store(state);
    let (all, name) = tokio::join!(others(&st, &claims.team_id, ""), viewer_name(state, claims));
    foryou_rows(state, claims, all, &name).await
}

/// The parallel room the team's next voyage has earned, and the sentence
/// that says so, from its finished voyages' breakdown-quality records
/// (newest first). Shown as it is; never used as a threat in a prompt.
pub async fn earned_room(state: &AppState, team: &str, base: u8) -> (u8, String) {
    let r = state
        .dynamo
        .query()
        .table_name(&state.config.settings_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
        .expression_attribute_values(
            ":pk",
            aws_sdk_dynamodb::types::AttributeValue::S(team.to_string()),
        )
        .expression_attribute_values(
            ":p",
            aws_sdk_dynamodb::types::AttributeValue::S(pm::QUALITY_PREFIX.to_string()),
        )
        .send()
        .await;
    let mut records: Vec<pm::BreakdownQuality> = r
        .ok()
        .map(|r| {
            r.items()
                .iter()
                .filter_map(|i| i.get("data").and_then(|v| v.as_s().ok()))
                .filter_map(|d| serde_json::from_str(d).ok())
                .collect()
        })
        .unwrap_or_default();
    records.sort_by(|a, b| b.done_at.cmp(&a.done_at));
    pm::earned_parallel(&records, base)
}

/// The strip from the team's voyages and machines (pure).
pub fn capacity_of(voyages: &[Voyage], machines: Vec<Machine>, tz: &str) -> Vec<CapacityTile> {
    let running: Vec<&Voyage> = voyages
        .iter()
        .filter(|v| {
            matches!(
                v.state,
                VoyageState::Running | VoyageState::Paused | VoyageState::OverBudget
            )
        })
        .collect();
    let live = |i: &&Item| {
        matches!(
            i.state,
            ItemState::Running | ItemState::InReview | ItemState::Stuck
        )
    };
    let cloud_running = running
        .iter()
        .flat_map(|v| v.items.iter())
        .filter(live)
        .filter(|i| i.runner.as_ref().is_none_or(|r| r.kind == "cloud"))
        .count() as u32;
    let mut held: BTreeMap<String, u32> = BTreeMap::new();
    let mut people: BTreeSet<String> = BTreeSet::new();
    for v in &running {
        people.insert(v.owner_name.clone());
        for i in v.items.iter().filter(|i| !i.assignee.is_empty()) {
            people.insert(i.assignee.clone());
            let e = held.entry(i.assignee.clone()).or_default();
            if !i.state.is_finished() {
                *e += 1;
            }
        }
    }
    let room = Room {
        cloud_running,
        cloud_limit: None,
        voyage_limits: running.iter().map(|v| v.settings.parallel as u32).sum(),
        machines,
        held,
        people,
        tokens_week: running.iter().map(|v| v.tokens).sum(),
        laptop_tokens_week: running.iter().map(|v| v.laptop_tokens).sum(),
        voyages: running.len() as u32,
        tz: tz.into(),
    };
    pm::capacity(&room)
        .into_iter()
        .map(|t| CapacityTile {
            kind: t.kind,
            label: t.label,
            value: t.value,
            of: t.of,
            text: t.text,
            tone: t.tone,
        })
        .collect()
}

/// The capacity strip of the list: the cloud, each laptop, people, tokens.
pub async fn capacity(state: &Arc<AppState>, claims: &Claims) -> Vec<CapacityTile> {
    let t = now();
    let st = store(state);
    let (machines, tz, all) = tokio::join!(
        machines(state, &claims.team_id, t),
        team_tz(state, &claims.team_id, &claims.sub),
        others(&st, &claims.team_id, "")
    );
    capacity_of(&all, machines, &tz)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fake_aws;
    use serde_json::json;

    fn voyage() -> Voyage {
        serde_json::from_value(json!({
            "id": "v1", "title": "Saved addresses at checkout", "state": "running",
            "owner": "USER#dana", "owner_name": "Dana Ortiz",
            "settings": {"parallel": 3},
            "created_at": "2026-12-07T09:00:00Z", "started_at": "2026-12-07T10:00:00Z",
            "items": [
                {"id": "i1", "n": "1.1", "key": "ACME-512", "milestone_id": "m1", "title": "Add the table",
                 "repo": "acme/api", "state": "merged"},
                {"id": "i2", "n": "1.2", "key": "ACME-517", "milestone_id": "m1", "title": "Preselect the default address",
                 "repo": "acme/web", "state": "running", "assignee": "Dana Ortiz", "run_id": "r2",
                 "runner": {"kind": "machine", "label": "Dana's MacBook", "user": "USER#dana"}},
                {"id": "i3", "n": "1.3", "key": "ACME-518", "milestone_id": "m1", "title": "Quote again",
                 "repo": "acme/web", "state": "waiting", "run_where": "cloud",
                 "depends_on": [{"item": "i2"}]}
            ],
            "questions": [{"id": "q1", "text": "How far back should addresses be copied?", "affects": ["i3"],
                           "options": [{"id": "o1", "label": "The last 12 months"}]}]
        }))
        .unwrap()
    }

    fn claims() -> Claims {
        serde_json::from_value(json!({
            "sub": "USER#dana", "team_id": "TEAM#acme", "email": "dana@example.com",
            "role": "admin", "exp": 4_000_000_000u64, "iat": 0
        }))
        .unwrap()
    }

    fn seed(fake: &fake_aws::Fake, state: &AppState) {
        let device = json!({
            "device_id": "d1", "team_id": "TEAM#acme", "person_id": "USER#dana",
            "person_name": "Dana Ortiz", "machine_name": "MacBook", "os": "macos",
            "os_user": "dana", "arch": "arm64", "created_at": "2026-12-01T00:00:00Z",
            "state": "active", "removed_reason": "", "paused": false, "refresh_hash": "",
            "refresh_until": 0, "last_seen": 0, "beat": null
        });
        let n = now();
        fake.store.put(
            &state.config.settings_table_name,
            &[
                ("pk", json!("TEAM#acme")),
                ("sk", json!("RUNNER#d1")),
                ("data", json!(device.to_string())),
                ("state", json!("active")),
                ("last_seen", json!(n - 5)),
                ("beat", json!(json!({"free_slots": 0}).to_string())),
            ],
        );
        fake.store.put(
            &state.config.runs_table_name,
            &[
                ("team_id", json!("TEAM#acme")),
                ("run_id", json!("r2")),
                ("status", json!("running")),
                (
                    "created_at",
                    json!(crate::routes::local_runs::rfc(n - 3 * 3_600)),
                ),
                (
                    "updated_at",
                    json!(crate::routes::local_runs::rfc(n - 2 * 3_600)),
                ),
            ],
        );
    }

    #[tokio::test]
    async fn enrich_fills_the_project_managers_parts() {
        let fake = fake_aws::start().await;
        let state = fake_aws::state_all_tables(&fake.url);
        seed(&fake, &state);
        // Saved through the store, read back as `get` reads it, then enriched.
        let st = store(&state);
        voyage_store::save_new(&st, "TEAM#acme", &voyage())
            .await
            .unwrap();
        let merged = Event {
            at: crate::routes::local_runs::rfc(now() - 2 * 3_600),
            kind: "merged".into(),
            title: "ACME-512 merged".into(),
            detail: String::new(),
            runner: None,
            item_id: "i1".into(),
        };
        voyage_store::add_event(&st, "TEAM#acme", "v1", merged)
            .await
            .unwrap();
        {
            use common::voyage_sync::store::SyncRows;
            let deleted = common::voyage::NeedsYou {
                kind: "ticket_deleted".into(),
                item_id: "i3".into(),
                item_key: "ACME-518".into(),
                item_title: "Quote again".into(),
                title: String::new(),
                text: "ACME-518 was deleted in Jira.".into(),
                when: String::new(),
                actions: vec![],
                question_id: String::new(),
                waits_on: String::new(),
            };
            crate::voyage_api::tickets::PlansSync::of(&state)
                .add_needs("TEAM#acme", "v1", &deleted)
                .await
                .unwrap();
        }
        let mut v = voyage_store::load(&st, "TEAM#acme", "v1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(v.items.len(), 3);
        enrich(&state, &claims(), &mut v).await;
        assert_eq!(v.since_yesterday.len(), 1, "{:?}", v.since_yesterday);
        // The forecast says it uses the team's history below 5 merged.
        assert_eq!(v.forecast.basis, "team");
        assert_eq!((v.forecast.merged, v.forecast.total), (1, 3));
        assert!(!v.forecast.likely.is_empty() && v.forecast.p80 >= v.forecast.likely);
        // The run has been quiet for two hours: Navigator's stuck signal.
        assert!(
            v.needs_you
                .iter()
                .any(|n| n.kind == "stuck" && n.item_key == "ACME-517"),
            "{:?}",
            v.needs_you
        );
        assert!(v.needs_you.iter().any(|n| n.kind == "question"));
        // Lanes: the cloud and Dana's machine from local runs.
        let labels: Vec<&str> = v.lanes.iter().map(|l| l.runner.label.as_str()).collect();
        assert_eq!(labels, vec!["CoderHelm cloud", "Dana's MacBook"]);
        assert_eq!(v.lanes[1].runner.presence, "online");
        assert!(v.risks.iter().any(|r| r.kind == "open_question"));
        // The sync's deleted ticket is a conflict card, and the rail says so.
        let gone = v
            .needs_you
            .iter()
            .find(|n| n.item_id == "i3" && n.kind == "conflict");
        assert_eq!(
            gone.map(|n| n.text.as_str()),
            Some("ACME-518 was deleted in Jira.")
        );
        assert_eq!(v.sync.status, "conflict");
    }

    #[tokio::test]
    async fn capacity_shows_each_laptop() {
        let fake = fake_aws::start().await;
        let state = fake_aws::state_all_tables(&fake.url);
        seed(&fake, &state);
        voyage_store::save_new(&store(&state), "TEAM#acme", &voyage())
            .await
            .unwrap();
        let tiles = capacity(&state, &claims()).await;
        let kinds: Vec<&str> = tiles.iter().map(|t| t.kind.as_str()).collect();
        assert_eq!(kinds, vec!["cloud", "machine", "people", "tokens"]);
        assert_eq!(tiles[1].label, "Dana's MacBook");
        assert!(tiles[1].text.starts_with("Online"));
        // The saved voyage's running item runs on Dana's machine, so the
        // cloud is empty and Dana holds one item.
        assert_eq!(tiles[0].value, "0");
        assert_eq!(tiles[2].text, "Dana has 1 item");
        // Across voyages, the cloud counts their running items.
        let mut v = voyage();
        v.items[2].state = ItemState::Running;
        v.tokens = 2_100_000;
        let tiles = capacity_of(&[v], vec![], "UTC");
        assert_eq!(tiles[0].value, "1");
        assert_eq!(tiles[0].of, "of 3");
        assert_eq!(tiles[1].text, "Dana has 1 item");
        assert_eq!(tiles[2].value, "2.1M");
    }
}
