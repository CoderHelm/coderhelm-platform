//! A person holding a cloud run (`common::hold`): taking it over, typing in
//! its machine, and giving it back. The worker moves the hold from stage to
//! stage (`passes::cloud_hold`); this asks for the moves and is the only way
//! into the machine's terminal.
//!
//! - `GET /api/runs/:run_id/takeover`: who has it, how long, whether this
//!   person may take it.
//! - `POST .../takeover`, `POST .../giveback`
//! - `POST .../takeover/input`: what the holder types.
//! - `GET .../takeover/patch`: changes that couldn't go on the branch.
//! - `GET` and `PUT /api/settings/cloud-takeover`: the team's switch and
//!   times (admins).
//!
//! Every call reads the team from the session, the role from the member's
//! record and the holder from the run, each time: an open page is never
//! enough. The browser never gets the machine's address or token. What a
//! person types is kept on the run's terminal as theirs, a line at a time and
//! secrets masked: the machine's program puts the keys together, so a secret
//! typed key by key is still known, and leaves out what is typed unseen.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use common::hold::{self, Due, Ending, Hold, Limits, Policy, Refused, Stage, Store};
use common::machine::{Fault, Machines, Token, LIVE_PORT};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::{error, warn};

use super::run_messages::{refuse, Refusal};
use crate::models::Claims;
use crate::AppState;

/// The most typed in one call: a pasted file, not an upload.
const MAX_INPUT: usize = 32 * 1024;

fn store(state: &AppState) -> Store {
    Store {
        dynamo: state.dynamo.clone(),
        runs_table: state.config.runs_table_name.clone(),
    }
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn not_found() -> Refusal {
    refuse(StatusCode::NOT_FOUND, "No run with this id in the team.")
}

fn broken(what: &str, run_id: &str, e: String) -> Refusal {
    error!(run_id, error = %e, "takeover: {what}");
    refuse(
        StatusCode::INTERNAL_SERVER_ERROR,
        "That didn't work on CoderHelm's side. Try again.",
    )
}

/// The people who may steer a run, as for a message to it.
fn may_steer(claims: &Claims) -> Result<(), Refusal> {
    claims.require_role(1).map_err(|code| {
        refuse(
            code,
            "Only members can take over a run. Ask an admin for member access.",
        )
    })
}

async fn policy(state: &AppState, team: &str) -> Policy {
    // Not read is off: a takeover never starts on a guess.
    hold::policy(&state.dynamo, &state.config.settings_table_name, team)
        .await
        .unwrap_or_else(|e| {
            warn!(team_id = team, error = %e, "takeover: the team's setting wasn't read");
            Policy::default()
        })
}

/// What the page shows of a hold. The machine's address stays here.
fn shown(h: &Hold, claims: &Claims, policy: Policy, possible: bool) -> Value {
    let limits = policy.limits.within();
    let at = now();
    let stops_in = match h.due(limits, at) {
        Due::Warn(secs) => Some(secs),
        _ => None,
    };
    json!({
        "possible": possible && policy.on,
        "may_take": possible && policy.on && claims.require_role(1).is_ok() && !h.active(),
        "active": h.active(),
        "stage": h.stage,
        "by": h.by_name,
        "may_end": h.active() && may_end(h, claims),
        "patch": !h.active()
            && !h.save_problem.is_empty()
            && h.held_at > 0
            && may_end(h, claims),
        "yours": !h.id.is_empty() && h.by == claims.sub,
        "since": h.held_at,
        "ends_at": h.ends_at,
        "stops_in_secs": stops_in,
        "minutes": h.minutes(at),
        "branch": h.branch,
        "base": h.base,
        "ending": h.ending,
        "note": h.note,
        "problem": h.save_problem,
        "commit": h.commit,
        "files": h.files,
        "limits": limits,
    })
}

/// The holder, or an admin for them: who gives it back, and who may read
/// changes that weren't committed.
fn may_end(h: &Hold, claims: &Claims) -> bool {
    claims.require_role(1).is_ok() && (h.by == claims.sub || claims.role_level() >= 3)
}

async fn read(state: &AppState, team: &str, run_id: &str) -> Result<Hold, Refusal> {
    if run_id.is_empty() || run_id.len() > 64 {
        return Err(not_found());
    }
    store(state)
        .read(team, run_id)
        .await
        .map_err(|e| broken("the run wasn't read", run_id, e))?
        .map(|(h, _)| h)
        .ok_or_else(not_found)
}

/// GET /api/runs/:run_id/takeover
pub async fn get(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
) -> Result<Json<Value>, Refusal> {
    let h = read(&state, &claims.team_id, &run_id).await?;
    let p = policy(&state, &claims.team_id).await;
    Ok(Json(shown(&h, &claims, p, hold::machines().is_some())))
}

/// POST /api/runs/:run_id/takeover: the agent stops before its next step
/// and a fresh machine starts at the run's branch.
pub async fn take(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
) -> Result<Json<Value>, Refusal> {
    let possible = hold::machines().is_some();
    take_with(&state, &claims, &run_id, possible).await
}

async fn take_with(
    state: &AppState,
    claims: &Claims,
    run_id: &str,
    possible: bool,
) -> Result<Json<Value>, Refusal> {
    may_steer(claims)?;
    let team = &claims.team_id;
    let p = policy(state, team).await;
    if !possible {
        return Err(refuse(
            StatusCode::CONFLICT,
            "This install can't start the machine a takeover needs.",
        ));
    }
    if !p.on {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "Taking over cloud runs is off for the team. An admin turns it on in Settings, Agents.",
        ));
    }
    let item = super::run_messages::read_run(state, team, run_id).await?;
    let text = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .map(String::as_str)
            .unwrap_or("")
    };
    if text("executor") == "local" {
        return Err(refuse(
            StatusCode::CONFLICT,
            "This run works on someone's machine: take it over there.",
        ));
    }
    if text("branch").is_empty() {
        return Err(refuse(
            StatusCode::CONFLICT,
            "This run has no branch yet. Take it over once it starts writing.",
        ));
    }
    if super::github_webhook::check_run_budget(state, team)
        .await
        .is_some()
    {
        return Err(refuse(
            StatusCode::TOO_MANY_REQUESTS,
            "The team's monthly limit is reached, so no machine can start.",
        ));
    }
    if common::billing::gate::build_gate(team).await.is_some() {
        return Err(refuse(
            StatusCode::TOO_MANY_REQUESTS,
            "The team's build minutes for this month are used, so no machine can start.",
        ));
    }
    let working = matches!(
        common::steer::route_for(text("status"), 0),
        Ok(common::steer::Route::Live)
    );
    let name = super::local_runs::dash::caller_name(state, claims).await;
    let h = store(state)
        .ask(team, run_id, &claims.sub, &name, working, now())
        .await
        .map_err(|e| refusal(run_id, e))?;
    audit(state, claims, hold::AUDIT_TAKEN, run_id, &h.id).await;
    // The first look comes even when the step ends without saying so.
    tell_worker(state, team, run_id).await?;
    Ok(Json(shown(&h, claims, p, possible)))
}

fn refusal(run_id: &str, e: Refused) -> Refusal {
    match e {
        Refused::NoRun => not_found(),
        Refused::Not(h) if h.active() => refuse(
            StatusCode::CONFLICT,
            &format!("{} has this run now.", h.by_name),
        ),
        Refused::Not(_) => refuse(StatusCode::CONFLICT, "Nobody holds this run now."),
        Refused::Store(e) => broken("the run wasn't changed", run_id, e),
    }
}

async fn tell_worker(state: &AppState, team: &str, run_id: &str) -> Result<(), Refusal> {
    let tick = common::messages::WorkerMessage::LocalTick(common::local_runs::TickMessage {
        team_id: team.into(),
        run_id: run_id.into(),
        round: 0,
        tick: common::local_runs::Tick::Hold,
    });
    super::local_runs::to_worker(state, &tick)
        .await
        .map_err(|e| broken("the worker wasn't told", run_id, e))
}

async fn audit(state: &AppState, claims: &Claims, action: &str, run_id: &str, detail: &str) {
    super::local_runs::tables(state)
        .audit(&claims.team_id, &claims.email, action, run_id, detail)
        .await;
}

#[derive(Debug, Default, Deserialize)]
pub struct GiveBack {
    /// What the agent should know, in the person's words.
    #[serde(default)]
    note: String,
}

/// POST /api/runs/:run_id/giveback: by the holder, or by an admin for them.
pub async fn give_back(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
    Json(body): Json<GiveBack>,
) -> Result<Json<Value>, Refusal> {
    may_steer(&claims)?;
    let team = &claims.team_id;
    let before = read(&state, team, &run_id).await?;
    let theirs = before.by == claims.sub;
    if before.active() && !may_end(&before, &claims) {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            &format!(
                "{} has this run: they or an admin give it back.",
                before.by_name
            ),
        ));
    }
    let (why, note) = if theirs {
        (Ending::GivenBack, body.note.as_str())
    } else {
        // The agent reads the holder's words only.
        (Ending::Admin, "")
    };
    let h = store(&state)
        .change(team, &run_id, |h| {
            h.id == before.id && h.end(why, note, now())
        })
        .await
        .map_err(|e| refusal(&run_id, e))?;
    audit(&state, &claims, hold::AUDIT_BACK, &run_id, &h.id).await;
    tell_worker(&state, team, &run_id).await?;
    let p = policy(&state, team).await;
    Ok(Json(shown(&h, &claims, p, hold::machines().is_some())))
}

/// GET /api/runs/:run_id/takeover/patch: the changes of the last hold that
/// couldn't go on the branch.
pub async fn patch(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
) -> Result<Json<Value>, Refusal> {
    may_steer(&claims)?;
    let team = &claims.team_id;
    let h = read(&state, team, &run_id).await?;
    let gone = || {
        refuse(
            StatusCode::NOT_FOUND,
            "No changes are kept for this takeover.",
        )
    };
    if h.id.is_empty() {
        return Err(gone());
    }
    // A secret in them is one of the reasons they weren't committed.
    if !may_end(&h, &claims) {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "Only the person who made these changes or an admin can read them.",
        ));
    }
    let key = hold::patch_key(team, &run_id, &h.id);
    let text: Option<String> = super::local_runs::tables(&state)
        .blob(&key)
        .await
        .map_err(|e| broken("the kept changes weren't read", &run_id, e))?;
    Ok(Json(json!({ "patch": text.ok_or_else(gone)? })))
}

#[derive(Debug, Deserialize)]
pub struct Typed {
    /// Unique for each call, so one sent twice is typed once.
    id: String,
    #[serde(default)]
    text: String,
    /// The page's terminal now has this many columns and rows.
    size: Option<(u16, u16)>,
}

/// A token to the machine's program. Used again for as long as it lasts, or
/// each key would wait for a new one. It is no permission: who may do what
/// is checked on every call, and the end of a hold stops the machine.
pub(super) async fn token(machines: &dyn Machines, team: &str, id: &str) -> Result<Token, Fault> {
    static KEPT: Mutex<Option<HashMap<(String, String), Token>>> = Mutex::new(None);
    let key = (team.to_string(), id.to_string());
    let kept = |f: &mut dyn FnMut(&mut HashMap<(String, String), Token>)| {
        f(KEPT
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert_with(HashMap::new))
    };
    let mut found = None;
    kept(&mut |k| {
        k.retain(|_, t| t.expires_at > now() + 60);
        found = k.get(&key).cloned();
    });
    if let Some(t) = found {
        return Ok(t);
    }
    let t = machines.token(team, id, &[LIVE_PORT], 5).await?;
    kept(&mut |k| {
        k.insert(key.clone(), t.clone());
    });
    Ok(t)
}

/// POST /api/runs/:run_id/takeover/input
pub async fn input(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
    Json(body): Json<Typed>,
) -> Result<StatusCode, Refusal> {
    let Some(m) = hold::machines() else {
        return Err(refuse(StatusCode::CONFLICT, "Nobody holds this run now."));
    };
    input_with(&state, &claims, &run_id, body, m).await
}

async fn input_with(
    state: &AppState,
    claims: &Claims,
    run_id: &str,
    body: Typed,
    machines: &dyn Machines,
) -> Result<StatusCode, Refusal> {
    may_steer(claims)?;
    let team = &claims.team_id;
    let good_id = (8..=64).contains(&body.id.len())
        && body
            .id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-');
    if !good_id || (body.text.is_empty() && body.size.is_none()) || body.text.len() > MAX_INPUT {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            "Paste at most 32 KB at a time.",
        ));
    }
    let p = policy(state, team).await;
    // Typing keeps the hold alive; the write also proves they still hold it.
    let h = store(state)
        .change(team, run_id, |h| {
            if !p.on || !h.is_held_by(&claims.sub) {
                return false;
            }
            // One write in a while: keys come faster than the record needs.
            if now() - h.used_at >= 15 {
                h.used_at = now();
            }
            true
        })
        .await
        .map_err(|e| match e {
            Refused::Not(h) if h.by == claims.sub && h.stage == Stage::Saving => refuse(
                StatusCode::CONFLICT,
                "Your changes are being saved. Nothing more is typed into this machine.",
            ),
            Refused::Not(h) if h.is_held_by(&claims.sub) => refuse(
                StatusCode::FORBIDDEN,
                "Taking over cloud runs was turned off for the team.",
            ),
            other => refusal(run_id, other),
        })?;
    let token = token(machines, team, &h.machine)
        .await
        .map_err(|e| match e {
            Fault::Busy(_) => refuse(
                StatusCode::TOO_MANY_REQUESTS,
                "Too much at once. Try again.",
            ),
            e => broken("no token for the machine", run_id, e.to_string()),
        })?;
    let post = |path: &str, text: String| {
        let ask = hold::request(
            &state.http,
            reqwest::Method::POST,
            &h.endpoint,
            LIVE_PORT,
            &token,
            path,
        )
        .header("x-id", &body.id)
        .body(text)
        .timeout(std::time::Duration::from_secs(10));
        async move {
            let sent = ask.send().await.and_then(|r| r.error_for_status());
            sent.map_err(|e| {
                broken(
                    "the machine didn't take the input",
                    run_id,
                    e.without_url().to_string(),
                )
            })
        }
    };
    if let Some((cols, rows)) = body.size {
        post(&format!("/size?cols={cols}&rows={rows}"), String::new()).await?;
    }
    if body.text.is_empty() {
        return Ok(StatusCode::NO_CONTENT);
    }
    let lines = lines_of(post("/input", body.text.clone()).await?).await;
    let said = common::terminal::typed(&lines);
    if !said.is_empty() {
        // Not kept is an error: sent again with its id, the machine types
        // nothing twice and answers with the same lines.
        common::terminal::Store {
            dynamo: state.dynamo.clone(),
            table: state.config.traces_table_name.clone(),
            team: team.clone(),
            run: run_id.to_string(),
        }
        .add(&h.by_name, common::terminal::Kind::Typed, &said, None)
        .await
        .map_err(|e| broken("what was typed wasn't kept", run_id, e))?;
    }
    Ok(StatusCode::NO_CONTENT)
}

/// The lines the machine says were typed. Its word: whoever holds a machine
/// is root in it, so this is a record for the team, not proof against them.
async fn lines_of(mut res: reqwest::Response) -> Vec<String> {
    let mut body = Vec::new();
    while let Ok(Some(part)) = res.chunk().await {
        body.extend_from_slice(&part);
        if body.len() > 4 * MAX_INPUT {
            return vec!["(more was typed than is kept)".into()];
        }
    }
    serde_json::from_slice(&body).unwrap_or_default()
}

/// GET /api/settings/cloud-takeover
pub async fn get_policy(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Json<Value> {
    let p = policy(&state, &claims.team_id).await;
    Json(json!({
        "on": p.on,
        "limits": p.limits.within(),
        "longest": Limits::default(),
        "possible": hold::machines().is_some(),
    }))
}

/// PUT /api/settings/cloud-takeover (admins). Turned off, nobody types any
/// more and the worker saves and gives back every held run at its next look.
pub async fn put_policy(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Policy>,
) -> Result<Json<Value>, Refusal> {
    claims
        .require_role(3)
        .map_err(|code| refuse(code, "Only admins can change this."))?;
    let p = Policy {
        on: body.on,
        limits: body.limits.within(),
    };
    let text = serde_json::to_string(&p)
        .map_err(|e| broken("the setting wasn't written", "", e.to_string()))?;
    let s = |v: &str| aws_sdk_dynamodb::types::AttributeValue::S(v.to_string());
    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", s(&claims.team_id))
        .item("sk", s(hold::POLICY_SK))
        .item("policy", s(&text))
        .item("updated_by", s(&claims.sub))
        .item("updated_at", s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await
        .map_err(|e| {
            broken(
                "the setting wasn't saved",
                "",
                aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string(),
            )
        })?;
    audit(&state, &claims, hold::AUDIT_POLICY, "", &text).await;
    Ok(Json(json!({ "on": p.on, "limits": p.limits })))
}

#[cfg(test)]
#[path = "run_takeover_flows.rs"]
mod flows;
