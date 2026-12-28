//! Give the sprint to CoderHelm, from Navigator (`common::give_queue`).
//!
//! - `GET /api/navigator/give-all` ([`status`]): the sprint's queue as it
//!   stands ("4 of 9 done, running ACME-412, next ACME-415"), whether the
//!   viewer may give tickets, and, with no queue running, how many tickets
//!   CoderHelm recommends giving (Navigator's suggestion).
//! - `GET /api/navigator/give-all/preview` ([`preview`]): every ticket of
//!   the sprint in Navigator's order, what is skipped and why, where each
//!   runs, and what is recommended (pre-ticked) with one line why. No model
//!   call: the recommendation is read from what CoderHelm already knows.
//! - `POST /api/navigator/give-all` ([`start`]): the ticked tickets. Each
//!   after the first waits for the one before it to merge (an order rule,
//!   held by the worker like any other), then each is given the way For you
//!   gives one. One open queue per sprint; a second start is refused.
//! - `POST /api/navigator/give-all/{pause,resume,stop}`.
//!
//! Who started it, what it gave, and pauses and stops go to the audit log.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use axum::{
    extract::{Query, State},
    http::StatusCode,
    Extension, Json,
};
use common::give_queue::{
    self, Candidate, DynamoQueues, Live, Queue, QueueState, QueueStore, Row, StoreError,
};
use common::order_rules::{self, Draft, RuleStore, Source};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::{info, warn};

use super::foryou::{self, Sprint, SprintTicket};
use super::foryou_link::user_of;
use crate::behind::on_heap;
use crate::models::Claims;
use crate::AppState;

type Refusal = (StatusCode, Json<Value>);

fn refuse(code: StatusCode, msg: &str) -> Refusal {
    (code, Json(json!({ "error": msg })))
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn store(state: &AppState) -> DynamoQueues {
    DynamoQueues {
        dynamo: state.dynamo.clone(),
        table: state.config.settings_table_name.clone(),
    }
}

fn failed(e: StoreError) -> Refusal {
    match e {
        StoreError::Conflict => refuse(
            StatusCode::CONFLICT,
            "Someone changed this queue a moment ago. Look again.",
        ),
        StoreError::Failed(e) => {
            warn!(error = %e, "Give-all: the queue couldn't be read or written");
            refuse(
                StatusCode::INTERNAL_SERVER_ERROR,
                "The queue couldn't be read. Try again.",
            )
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct Where {
    pub board: Option<String>,
    pub sprint: Option<String>,
}

/// The sprint as Navigator reads it (everyone's tickets), and the id its
/// queue is kept under.
async fn sprint_of(
    state: &Arc<AppState>,
    claims: &Claims,
    w: &Where,
) -> Result<(Value, String, String), Refusal> {
    let p = super::course::Params {
        board: w.board.clone(),
        sprint: w.sprint.clone(),
        view: Some("everyone".into()),
        refresh: None,
    };
    let nav = on_heap(|| super::course::overview_value(state, claims, &p)).await?;
    if nav["state"].as_str().is_some_and(|s| s != "ok") {
        return Err(refuse(
            StatusCode::CONFLICT,
            "Navigator couldn't read the sprint, so nothing can be given from here now.",
        ));
    }
    let (id, name) = match nav["sprint"]["id"].as_str() {
        Some(id) => (
            id.to_string(),
            nav["sprint"]["name"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
        ),
        None => (
            format!("board-{}", nav["board"]["id"].as_str().unwrap_or("team")),
            nav["board"]["name"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
        ),
    };
    Ok((nav, id, name))
}

/// Whether this person may give tickets now: their role, and a proven Jira
/// link (only a ticket's assignee gives it).
fn may_give(claims: &Claims) -> bool {
    claims.require_role(1).is_ok() && claims.support_view.is_none()
}

// ── The preview ─────────────────────────────────────────────────────────────

/// Everything the preview reads, for every ticket of the sprint.
async fn rows_of(
    state: &Arc<AppState>,
    claims: &Claims,
    nav: &Value,
    w: &Where,
) -> Result<(Vec<Row>, bool), Refusal> {
    let team = claims.team_id.as_str();
    // Navigator's readiness verdict per ticket: a ticket that isn't ready
    // isn't recommended, and its row says why. An older answer, or one that
    // couldn't be read, leaves the recommendation to its own signals.
    let sprint = super::readiness::SprintQuery {
        board: w.board.clone(),
        sprint: w.sprint.clone(),
    };
    let ready = on_heap(|| super::readiness::sprint_value(state, claims, &sprint))
        .await
        .map(|v| super::readiness::give_verdicts(&v))
        .unwrap_or_default();
    let proof = crate::identity::jira_proof(state, team, &user_of(claims)).await;
    let account = proof.proven().map(str::to_string);
    let r = on_heap(|| foryou::reads(state, claims, account.as_deref(), false)).await;
    let mine: Vec<SprintTicket> = match (&account, &r.sprint) {
        (Some(_), Sprint::Ok(list)) => list.iter().map(foryou::sprint_ticket).collect(),
        _ => Vec::new(),
    };
    let linked = account.is_some();
    let repos = super::brain::load_repos(state, team).await;
    let names: Vec<String> = repos.iter().map(|x| x.name.clone()).collect();
    let hints: BTreeMap<String, Vec<String>> = mine
        .iter()
        .map(|t| (t.key.clone(), foryou::repo_hints(t, &names, &r.runs).0))
        .collect();
    let mut single: Vec<String> = hints
        .values()
        .filter(|h| h.len() == 1)
        .map(|h| h[0].clone())
        .collect();
    single.sort();
    single.dedup();
    let tests = super::foryou_tests::for_repos(state, team, &single).await;
    let place = Placement::read(state, claims).await;
    // CoderHelm's past runs per repository: merged, and failed.
    let mut history: BTreeMap<String, (u32, u32)> = BTreeMap::new();
    for i in &r.runs {
        let s = |k: &str| {
            i.get(k)
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default()
        };
        let e = history.entry(s("repo").to_ascii_lowercase()).or_default();
        match s("status").as_str() {
            common::run_status::MERGED => e.0 += 1,
            common::run_status::FAILED => e.1 += 1,
            _ => {}
        }
    }
    let unplanned: BTreeSet<&str> = nav["unplanned"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let waves: Vec<Vec<&str>> = nav["waves"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|w| {
            w["keys"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect()
        })
        .collect();
    let asks: BTreeSet<&str> = nav["stuck"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|s| s["kind"] == "needs_input")
        .filter_map(|s| s["key"].as_str())
        .collect();
    let mine_by: BTreeMap<&str, &SprintTicket> = mine.iter().map(|t| (t.key.as_str(), t)).collect();
    let items = nav["items"].as_array().cloned().unwrap_or_default();
    let cands: Vec<Candidate> = items
        .iter()
        .enumerate()
        .map(|(pos, it)| {
            let key = it["key"].as_str().unwrap_or_default();
            let t = mine_by.get(key).copied();
            let hint = hints.get(key).cloned().unwrap_or_default();
            let run_state = it["run"]["state"].as_str().unwrap_or_default();
            let facts = t.map(|t| common::foryou::TicketFacts {
                key: t.key.clone(),
                title: t.title.clone(),
                description: t.description.clone(),
                issue_type: t.issue_type.clone(),
                labels: t.labels.clone(),
                components: t.components.clone(),
                priority: t.priority.clone(),
                points: t.points,
                repos: hint.clone(),
                repo_source: String::new(),
                tests: hint.first().filter(|_| hint.len() == 1).and_then(|h| {
                    common::foryou::tests_signal(
                        h,
                        tests.get(h),
                        &common::foryou::named_files(&t.description),
                    )
                    .0
                }),
                tests_why: String::new(),
            });
            let (merged, failed) = hint
                .first()
                .and_then(|h| history.get(&h.to_ascii_lowercase()).copied())
                .unwrap_or_default();
            Candidate {
                key: key.to_string(),
                title: it["title"].as_str().unwrap_or_default().to_string(),
                stage: it["stage"].as_str().unwrap_or_default().to_string(),
                mine: t.is_some(),
                assignee_name: match it["assignee"]["kind"].as_str() {
                    Some("person") => it["assignee"]["name"]
                        .as_str()
                        .unwrap_or("Someone")
                        .to_string(),
                    _ => String::new(),
                },
                coderhelm_has: it["assignee"]["kind"] == "coderhelm" || run_has_it(run_state),
                decision: (asks.contains(key) || run_state == common::run_status::NEEDS_INPUT)
                    .then(|| "its run asks a question".to_string()),
                repos: hint.clone(),
                priority: t.map(|t| t.priority.clone()).unwrap_or_default(),
                wave: waves.iter().position(|w| w.contains(&key)),
                pos,
                runs_where: place.words(hint.first().map(String::as_str)),
                fit: facts.as_ref().map(common::foryou::fit),
                criteria: t.map_or(0, |t| criteria_of(&t.description)),
                description_len: t.map_or(0, |t| t.description.trim().len()),
                for_person: it["for_person"].as_str().map(str::to_string),
                touches: it["touches"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect(),
                tests: facts.as_ref().and_then(|f| f.tests),
                similar_merged: merged,
                similar_failed: failed,
                plan_written: !unplanned.contains(key),
                words: t
                    .map(|t| {
                        format!(
                            "{} {} {}",
                            t.title,
                            t.labels.join(" "),
                            t.components.join(" ")
                        )
                    })
                    .unwrap_or_default(),
                // Navigator's readiness verdict decides the recommendation
                // when the ticket isn't ready for work.
                readiness: ready.get(key).cloned(),
            }
        })
        .collect();
    Ok((give_queue::preview(&cands), linked))
}

/// A run that means CoderHelm has the ticket now.
fn run_has_it(status: &str) -> bool {
    use common::run_status as rs;
    !status.is_empty()
        && !matches!(
            status,
            rs::FAILED
                | rs::CANCELLED
                | rs::CLOSED
                | rs::RETRIED
                | rs::ARCHIVED
                | rs::MERGED
                | rs::NO_CHANGE
        )
}

fn criteria_of(desc: &str) -> usize {
    desc.lines()
        .map(str::trim)
        .filter(|l| l.starts_with("- [ ]") || l.starts_with("[ ]") || l.starts_with("AC:"))
        .count()
}

/// Where the person's tickets run, by the local-runs rule: their laptop
/// when the team runs tickets on laptops and theirs is set up for the
/// repository, else CoderHelm's cloud.
struct Placement {
    laptop: Option<Vec<String>>,
}

impl Placement {
    async fn read(state: &AppState, claims: &Claims) -> Placement {
        let team = claims.team_id.as_str();
        let Ok(t) = super::local_runs::team(state, team).await else {
            return Placement { laptop: None };
        };
        if !t.on() || t.paused() {
            return Placement { laptop: None };
        }
        let tables = super::local_runs::tables(state);
        let settings = tables
            .settings_of(team, &claims.sub)
            .await
            .unwrap_or_default();
        let devices = tables.devices(team).await.unwrap_or_default();
        let has = devices
            .iter()
            .any(|d| d.person_id == claims.sub && d.active());
        Placement {
            laptop: (settings.on && !settings.paused && has).then_some(settings.repos),
        }
    }

    fn words(&self, repo: Option<&str>) -> String {
        match (&self.laptop, repo) {
            (Some(repos), Some(r))
                if repos.is_empty() || repos.iter().any(|x| x.eq_ignore_ascii_case(r)) =>
            {
                "Your laptop".into()
            }
            _ => "CoderHelm cloud".into(),
        }
    }
}

/// GET /api/navigator/give-all/preview
pub async fn preview(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(w): Query<Where>,
) -> Result<Json<Value>, Refusal> {
    let (nav, sprint, name) = sprint_of(&state, &claims, &w).await?;
    let (rows, linked) = on_heap(|| rows_of(&state, &claims, &nav, &w)).await?;
    // Not proven: what the sheet shows inline to prove it there.
    let proof = if linked {
        Value::Null
    } else {
        let p = crate::identity::jira_proof(&state, &claims.team_id, &user_of(&claims)).await;
        crate::identity::needs_proof_for(&state, &claims.team_id, &p).await
    };
    Ok(Json(json!({
        "sprint": {"id": sprint, "name": name},
        "rows": rows,
        "linked": linked,
        "proof": proof,
        "can_give": may_give(&claims),
        "parallel": 1,
        "max_parallel": give_queue::MAX_PARALLEL,
        // Read from what CoderHelm already knows: no model was asked.
        "tokens_used": 0,
    })))
}

// ── The queue as it stands ──────────────────────────────────────────────────

/// Each ticket's place now, from Navigator's answer.
fn live_of(nav: &Value) -> impl Fn(&str) -> Live + '_ {
    move |key: &str| {
        let Some(it) = nav["items"]
            .as_array()
            .and_then(|a| a.iter().find(|i| i["key"] == key))
        else {
            return Live::Gone;
        };
        if matches!(it["stage"].as_str(), Some("merged" | "deployed" | "done")) {
            return Live::Done;
        }
        let state = it["run"]["state"].as_str().unwrap_or_default();
        use common::run_status as rs;
        match state {
            "" => Live::Open,
            rs::FAILED => Live::Ended("Its run failed".into()),
            rs::CANCELLED | rs::CLOSED => Live::Ended("Its run was stopped".into()),
            rs::AWAITING_CHANGE => Live::Held,
            rs::MERGED => Live::Done,
            _ => Live::Working,
        }
    }
}

fn queue_json(q: &Queue, nav: &Value) -> Value {
    let v = give_queue::view(q, &live_of(nav));
    json!({
        "sprint": q.sprint,
        "sprint_name": q.sprint_name,
        "state": q.state,
        "pause": q.pause,
        "parallel": q.parallel,
        "started_by": q.started_by_name,
        "started_at": q.started_at,
        "words": v.words,
        "done": v.done,
        "total": v.total,
        "failed": v.failed,
        "running": v.running,
        "next": v.next,
        "finished": v.finished,
        "entries": v.entries,
    })
}

/// The open queue of the sprint, closed as finished once nothing runs or
/// waits (so the sprint can be given again).
async fn open_queue(
    state: &AppState,
    team: &str,
    sprint: &str,
    nav: &Value,
) -> Result<Option<Queue>, Refusal> {
    let Some(mut q) = store(state).get(team, sprint).await.map_err(failed)? else {
        return Ok(None);
    };
    if q.state.is_open() && give_queue::view(&q, &live_of(nav)).finished {
        q.state = QueueState::Finished;
        q.pause = None;
        q.updated_at = now();
        match store(state).put(team, &q).await {
            Ok(n) => q = n,
            Err(StoreError::Conflict) => {}
            Err(e) => return Err(failed(e)),
        }
    }
    Ok(Some(q))
}

/// GET /api/navigator/give-all
pub async fn status(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(w): Query<Where>,
) -> Result<Json<Value>, Refusal> {
    let team = claims.team_id.as_str();
    let (nav, sprint, name) = sprint_of(&state, &claims, &w).await?;
    let q = open_queue(&state, team, &sprint, &nav).await?;
    let can_give = may_give(&claims);
    let running = q.as_ref().is_some_and(|q| q.state.is_open());
    // Navigator's suggestion: with the order set and nothing running, the
    // tickets CoderHelm recommends that nobody holds yet.
    let unplanned = nav["unplanned"].as_array().map_or(0, Vec::len);
    let offer = if can_give && !running && unplanned == 0 {
        let (rows, _) = on_heap(|| rows_of(&state, &claims, &nav, &w)).await?;
        let keys: Vec<&str> = rows
            .iter()
            .filter(|r| r.recommended)
            .map(|r| r.key.as_str())
            .collect();
        (!keys.is_empty()).then(|| json!({"recommended": keys.len(), "keys": keys}))
    } else {
        None
    };
    Ok(Json(json!({
        "sprint": {"id": sprint, "name": name},
        "queue": q.as_ref().map(|q| queue_json(q, &nav)),
        "can_give": can_give,
        "offer": offer,
    })))
}

// ── Starting it ─────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct StartBody {
    #[serde(default)]
    pub board: Option<String>,
    #[serde(default)]
    pub sprint: Option<String>,
    pub keys: Vec<String>,
    /// 1 (the default): one after the other; 2: two at a time.
    #[serde(default)]
    pub parallel: Option<u8>,
    /// Where the tickets' plans are written (`mac` or `cloud`); absent:
    /// each person's "Plan on this Mac too".
    #[serde(default)]
    pub plan_on: Option<String>,
}

/// POST /api/navigator/give-all
pub async fn start(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<StartBody>,
) -> Result<(StatusCode, Json<Value>), Refusal> {
    let denied = |c| refuse(c, "Your role can't give tickets to CoderHelm.");
    claims.require_role(1).map_err(denied)?;
    let team = claims.team_id.as_str();
    let w = Where {
        board: body.board.clone(),
        sprint: body.sprint.clone(),
    };
    let (nav, sprint, name) = sprint_of(&state, &claims, &w).await?;
    if let Some(q) = open_queue(&state, team, &sprint, &nav).await? {
        if q.state.is_open() {
            return Err(refuse(
                StatusCode::CONFLICT,
                &format!(
                    "{} already gave {} to CoderHelm: {}.",
                    if q.started_by_name.is_empty() {
                        "Someone"
                    } else {
                        q.started_by_name.as_str()
                    },
                    if name.is_empty() {
                        "this sprint"
                    } else {
                        name.as_str()
                    },
                    give_queue::view(&q, &live_of(&nav)).words
                ),
            ));
        }
    }
    let (rows, linked) = on_heap(|| rows_of(&state, &claims, &nav, &w)).await?;
    if !linked {
        let proof = crate::identity::jira_proof(&state, team, &user_of(&claims)).await;
        return Err((
            StatusCode::CONFLICT,
            Json(crate::identity::needs_proof_for(&state, team, &proof).await),
        ));
    }
    let chosen =
        give_queue::chosen(&rows, &body.keys).map_err(|e| refuse(StatusCode::BAD_REQUEST, &e))?;
    let by_name = super::run_close::profile_name(&state, &claims)
        .await
        .unwrap_or_else(|| claims.email.clone());
    let t = now();
    let q = Queue::new(
        &sprint,
        &name,
        nav["board"]["id"].as_str().unwrap_or_default(),
        body.parallel.unwrap_or(1),
        &claims.sub,
        &by_name,
        &chosen,
        t,
    );
    // One queue per sprint: the write itself refuses a second one.
    let mut q = store(&state).put(team, &q).await.map_err(|e| match e {
        StoreError::Conflict => refuse(
            StatusCode::CONFLICT,
            "This sprint is already being given to CoderHelm. Look again.",
        ),
        e => failed(e),
    })?;
    let keys: Vec<String> = chosen.iter().map(|(k, _)| k.clone()).collect();
    let rules = super::course::rules_store(&state);
    let sprint_keys: Vec<String> = nav["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|i| i["key"].as_str().map(str::to_string))
        .collect();
    // The order first: each waits for the one before it to merge.
    for (subject, object) in give_queue::chain(&keys, q.parallel) {
        if let Err(e) = add_rule(
            &rules,
            team,
            &subject,
            Some(&object),
            &q.rule_by(),
            &sprint_keys,
            t,
        )
        .await
        {
            warn!(team_id = team, error = %e, "Give-all: an order rule wasn't written");
            undo_rules(&rules, team, &q.rule_by()).await;
            give_queue::stop(&mut q, &claims.sub, &keys, t).ok();
            let _ = store(&state).put(team, &q).await;
            return Err(refuse(
                StatusCode::CONFLICT,
                &format!("The order couldn't be saved, so nothing was given: {e}."),
            ));
        }
    }
    // Then each give, the way For you gives one (four at a time).
    use futures::StreamExt;
    let plan_on = body.plan_on.clone();
    let gives: Vec<(String, Result<(), String>)> = futures::stream::iter(keys.clone())
        .map(|key| {
            let (state, claims, plan_on) = (state.clone(), claims.clone(), plan_on.clone());
            async move {
                let r = give_one(&state, &claims, &key, plan_on.as_deref()).await;
                (key, r)
            }
        })
        .buffered(4)
        .collect()
        .await;
    let mut alive = keys.clone();
    for (key, r) in &gives {
        let Err(why) = r else { continue };
        give_queue::flag(&mut q, key, why, t);
        // Who waited on it waits on what it waited on instead.
        if let Some((after, before)) = give_queue::rechain(&alive, q.parallel, key) {
            if let Ok(s) = rules.read(team).await {
                for r in s.rules.iter().filter(|r| {
                    r.created_by == q.rule_by()
                        && r.subject_key == after
                        && r.object_key.as_deref() == Some(key.as_str())
                }) {
                    let _ = order_rules::remove(&rules, team, &r.id).await;
                }
            }
            if let Some(b) = before {
                let _ = add_rule(
                    &rules,
                    team,
                    &after,
                    Some(&b),
                    &q.rule_by(),
                    &sprint_keys,
                    t,
                )
                .await;
            }
        }
        alive.retain(|k| k != key);
    }
    let q = match store(&state).put(team, &q).await {
        Ok(n) => n,
        Err(e) => {
            warn!(team_id = team, error = ?e, "Give-all: the queue's flags weren't written");
            q
        }
    };
    let given: Vec<&str> = gives
        .iter()
        .filter(|(_, r)| r.is_ok())
        .map(|(k, _)| k.as_str())
        .collect();
    audit(
        &state,
        &claims,
        format!(
            "Gave {} to CoderHelm, {}: {}",
            if name.is_empty() {
                "the sprint".to_string()
            } else {
                name.clone()
            },
            if q.parallel == 1 {
                "one after the other".to_string()
            } else {
                format!("{} at a time", q.parallel)
            },
            keys.join(", ")
        ),
    )
    .await;
    super::course::forget_all(&state, team).await;
    super::foryou::person_changed(&state, &claims).await;
    super::give_start::check_waiting(&state, team).await;
    info!(
        team_id = team,
        tickets = keys.len(),
        given = given.len(),
        "Give-all: a sprint was given to CoderHelm"
    );
    let refused = keys.len() - given.len();
    let message = match (given.len(), refused) {
        (0, _) => {
            "Nothing was given: Jira didn't take any of them. Each ticket says why.".to_string()
        }
        (n, 0) => format!(
            "CoderHelm has {n} {}. {} first; each next one starts when the one before it merges.",
            if n == 1 { "ticket" } else { "tickets" },
            given[0]
        ),
        (n, r) => format!(
            "CoderHelm has {n} of {} tickets; {r} couldn't be given and {} flagged.",
            keys.len(),
            if r == 1 { "is" } else { "are" }
        ),
    };
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({"queue": queue_json(&q, &nav), "message": message})),
    ))
}

async fn add_rule(
    rules: &dyn RuleStore,
    team: &str,
    subject: &str,
    object: Option<&str>,
    by: &str,
    sprint: &[String],
    t: i64,
) -> Result<(), String> {
    let draft = Draft {
        subject_key: subject.to_string(),
        kind: Some(common::course_model::RuleKind::StartAfter),
        object_key: object.map(str::to_string),
        condition: Some(common::course_model::Condition::Merged),
        ..Draft::default()
    };
    let rule =
        order_rules::draft_to_rule(&draft, Source::Person, true, by, t).map_err(|e| e.message())?;
    order_rules::add(rules, team, rule, sprint)
        .await
        .map(|_| ())
        .map_err(|e| e.message())
}

/// The queue's own order rules, removed (a stop, or a start that failed).
async fn undo_rules(rules: &dyn RuleStore, team: &str, by: &str) {
    let Ok(s) = rules.read(team).await else {
        return;
    };
    for r in s.rules.iter().filter(|r| r.created_by == by) {
        if let Err(e) = order_rules::remove(rules, team, &r.id).await {
            warn!(team_id = team, error = %e.message(), "Give-all: a queue rule wasn't removed");
        }
    }
}

/// One give, as For you makes it. Already CoderHelm's counts as given (a
/// re-click never gives twice: the give and `ticket_lock` refuse a second).
async fn give_one(
    state: &Arc<AppState>,
    claims: &Claims,
    key: &str,
    plan_on: Option<&str>,
) -> Result<(), String> {
    let body = super::foryou_give::GiveBody {
        key: key.to_string(),
        plan_first: false,
        start_after: None,
        start_now: false,
        run_where: None,
        plan_on: plan_on.map(str::to_string),
    };
    match super::foryou_give::give(State(state.clone()), Extension(claims.clone()), Json(body))
        .await
    {
        Ok(_) => Ok(()),
        Err((StatusCode::CONFLICT, Json(v)))
            if v["error"].as_str().is_some_and(|e| {
                e.starts_with("CoderHelm is already working on")
                    || e.starts_with("CoderHelm already has")
            }) =>
        {
            Ok(())
        }
        Err((_, Json(v))) => Err(v["error"]
            .as_str()
            .unwrap_or("It couldn't be given")
            .trim_end_matches('.')
            .to_string()),
    }
}

async fn audit(state: &AppState, claims: &Claims, detail: String) {
    let wrote = super::roles::record(
        state,
        claims,
        super::roles::AuditEntry {
            action: "give_all",
            role_id: "",
            role_name: "",
            detail,
        },
    )
    .await;
    if wrote.is_err() {
        warn!("Give-all: the audit line wasn't written");
    }
}

// ── Pause, resume, stop ─────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct QueueBody {
    pub sprint: String,
    #[serde(default)]
    pub board: Option<String>,
}

async fn change<F>(
    state: &Arc<AppState>,
    claims: &Claims,
    body: &QueueBody,
    f: F,
) -> Result<(Queue, Value), Refusal>
where
    F: FnOnce(&mut Queue) -> Result<(), String>,
{
    let denied = |c| refuse(c, "Your role can't change what CoderHelm runs.");
    claims.require_role(1).map_err(denied)?;
    let team = claims.team_id.as_str();
    let w = Where {
        board: body.board.clone(),
        sprint: Some(body.sprint.clone()).filter(|s| !s.starts_with("board-")),
    };
    let (nav, sprint, _) = sprint_of(state, claims, &w).await?;
    let Some(mut q) = store(state).get(team, &sprint).await.map_err(failed)? else {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            "Nothing is being given to CoderHelm in this sprint.",
        ));
    };
    f(&mut q).map_err(|e| refuse(StatusCode::CONFLICT, &e))?;
    let q = store(state).put(team, &q).await.map_err(failed)?;
    super::course::forget_all(state, team).await;
    Ok((q, nav))
}

/// POST /api/navigator/give-all/pause
pub async fn pause(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<QueueBody>,
) -> Result<Json<Value>, Refusal> {
    let denied = |c| refuse(c, "Your role can't change what CoderHelm runs.");
    claims.require_role(1).map_err(denied)?;
    let name = super::run_close::profile_name(&state, &claims)
        .await
        .unwrap_or_else(|| claims.email.clone());
    let (q, nav) = change(&state, &claims, &body, |q| {
        give_queue::pause_by_person(q, &name, now())
    })
    .await?;
    audit(
        &state,
        &claims,
        format!("Paused the CoderHelm queue for {}", label(&q)),
    )
    .await;
    Ok(Json(json!({
        "queue": queue_json(&q, &nav),
        "message": "Paused. What is running keeps going; nothing new starts until you resume.",
    })))
}

/// POST /api/navigator/give-all/resume
pub async fn resume(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<QueueBody>,
) -> Result<Json<Value>, Refusal> {
    let denied = |c| refuse(c, "Your role can't change what CoderHelm runs.");
    claims.require_role(1).map_err(denied)?;
    let (q, nav) = change(&state, &claims, &body, |q| give_queue::resume(q, now())).await?;
    super::give_start::check_waiting(&state, &claims.team_id).await;
    audit(
        &state,
        &claims,
        format!("Resumed the CoderHelm queue for {}", label(&q)),
    )
    .await;
    Ok(Json(json!({
        "queue": queue_json(&q, &nav),
        "message": "Resumed. The next ticket starts when its turn comes.",
    })))
}

/// POST /api/navigator/give-all/stop: the tickets whose turn hasn't come
/// are given back and the queue's order rules removed; what runs keeps
/// going.
pub async fn stop(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<QueueBody>,
) -> Result<Json<Value>, Refusal> {
    let denied = |c| refuse(c, "Your role can't change what CoderHelm runs.");
    claims.require_role(1).map_err(denied)?;
    let team = claims.team_id.as_str();
    let w = Where {
        board: body.board.clone(),
        sprint: Some(body.sprint.clone()).filter(|s| !s.starts_with("board-")),
    };
    let (nav, sprint, _) = sprint_of(&state, &claims, &w).await?;
    let Some(q) = store(&state).get(team, &sprint).await.map_err(failed)? else {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            "Nothing is being given to CoderHelm in this sprint.",
        ));
    };
    if !q.state.is_open() {
        return Err(refuse(StatusCode::CONFLICT, "This queue has ended."));
    }
    let live = live_of(&nav);
    let waiting: Vec<String> = q
        .entries
        .iter()
        .filter(|e| {
            e.state == give_queue::EntryState::Given
                && matches!(live(&e.key), Live::Held | Live::Open)
        })
        .map(|e| e.key.clone())
        .collect();
    let mut back = Vec::new();
    let mut kept = Vec::new();
    for key in &waiting {
        match super::give_start::give_back(
            State(state.clone()),
            Extension(claims.clone()),
            axum::extract::Path(key.clone()),
        )
        .await
        {
            Ok(_) => back.push(key.clone()),
            Err((_, Json(v))) => kept.push(format!(
                "{key} ({})",
                v["error"]
                    .as_str()
                    .unwrap_or("it couldn't be given back")
                    .trim_end_matches('.')
            )),
        }
    }
    undo_rules(&super::course::rules_store(&state), team, &q.rule_by()).await;
    let (q, nav) = change(&state, &claims, &body, |q| {
        give_queue::stop(q, &claims.sub, &back, now())
    })
    .await?;
    super::give_start::check_waiting(&state, team).await;
    audit(
        &state,
        &claims,
        format!(
            "Stopped the CoderHelm queue for {}; gave back {}",
            label(&q),
            if back.is_empty() {
                "nothing".into()
            } else {
                back.join(", ")
            }
        ),
    )
    .await;
    let mut message = if back.is_empty() {
        "Stopped. Nothing was waiting its turn.".to_string()
    } else {
        format!("Stopped. {} went back to you.", back.join(", "))
    };
    if !q
        .entries
        .iter()
        .all(|e| !matches!(live(&e.key), Live::Working))
    {
        message.push_str(" What is running keeps going: give it back from its ticket to stop it.");
    }
    if !kept.is_empty() {
        message.push_str(&format!(" Not given back: {}.", kept.join(", ")));
    }
    Ok(Json(
        json!({"queue": queue_json(&q, &nav), "message": message}),
    ))
}

fn label(q: &Queue) -> String {
    if q.sprint_name.is_empty() {
        "the sprint".into()
    } else {
        q.sprint_name.clone()
    }
}
