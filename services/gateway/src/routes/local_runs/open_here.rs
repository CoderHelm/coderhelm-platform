//! "Work on it in Claude Code" on the run page (`runner_api::open_here`):
//! the person's own machine opens Claude in the run's copy.
//!
//! - `POST /api/runs/{run_id}/local/open`: takes the run over when it isn't
//!   the person's yet, and asks the machine that has the copy to open it.
//!   Everything is checked before anything is taken: the machine is the
//!   caller's own, active, heard from lately and new enough. Nobody else, an
//!   admin or an API key included, can open a window on a person's machine.
//! - [`asked_open`]: the poll's `open`, told once, and only to the machine
//!   that keeps the copy for the person who took the run over. It names the
//!   run and nothing else.
//! - [`view`]: the run page's part, for the run's own person only.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::Extension;
use common::local_runs::store::{Device, RunRecord, Tables, Write};
use runner_api::handed::{NoPush, CAN_HAND_OVER};
use runner_api::machines::{Executor, LocalState};
use runner_api::open_here::{
    CantOpen, ClaudeHere, CopyHere, CopyStep, GiveBackWay, NoWindow, OpenAsk, ANSWERS_WITHIN_SECS,
    CAN_GIVE_BACK_BY_BRANCH, CAN_OPEN_CLAUDE, CAN_OPEN_WITHOUT_COPY, OFFLINE_SECS,
    OPEN_WITHIN_SECS,
};
use runner_api::poll::PollRequest;
use runner_api::{ErrorBody, ErrorCode};
use serde::{Deserialize, Serialize};

use super::{fail, now, ok, rfc, tables, unavailable, Shared};
use crate::models::Claims;
use crate::AppState;

type Item = HashMap<String, AttributeValue>;

/// When the person last asked their machine to open Claude for the run;
/// empty once the machine was told.
pub const OPEN_AT: &str = "local_open_at";

/// When a machine was told of a press, in this takeover: the name of that
/// press ([`OpenAsk::ask`]). And how long the page waits for what a machine
/// that named no copy says to it.
pub const TOLD_AT: &str = "local_open_told";
const SAYS_WITHIN_SECS: i64 = 30;

/// When the person took the run over.
const TAKEN_AT: &str = "local_taken_over_at";

/// What the worker keeps for the run's next round
/// (`passes::local_run::fix_route`).
const NEXT_FIELD: &str = "local_follow_next";

/// The audit line for a window asked for.
pub const ASKED_TO_OPEN: &str = "local_run_open_asked";

/// A machine's "nothing of the run is here": which press it answers, and
/// which machine says it.
pub(super) struct NoCopy {
    pub told: String,
    pub device: String,
}

/// Why a run its machine has nothing of doesn't go back.
pub(super) const KEPT_WORK: &str = "You can't give it back from here: CoderHelm keeps work of this run that isn't on its branch yet. To get it, run coderhelm takeover with this ticket in a terminal on that machine. CoderHelm puts the work on the branch first, so your copy has it, and you can give it back from there. If that can't be done, it tells you when you give the run back.";

/// Presses a minute, per person.
const PER_MINUTE: u64 = 10;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn text(item: &Item, k: &str) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn conflict(msg: &str) -> Response {
    fail(StatusCode::CONFLICT, ErrorCode::Invalid, msg)
}

fn can(d: &Device, word: &str) -> bool {
    d.beat
        .as_ref()
        .is_some_and(|b| b.can.iter().any(|c| c == word))
}

/// Why `d` can't be asked to open Claude now, if it can't.
fn cant(d: &Device, at: i64) -> Option<CantOpen> {
    if !d.active() {
        Some(CantOpen::NoCopy)
    } else if at - d.last_seen > OFFLINE_SECS {
        Some(CantOpen::Offline)
    } else if !can(d, CAN_OPEN_CLAUDE) || !can(d, CAN_HAND_OVER) {
        Some(CantOpen::OldRunner)
    } else {
        None
    }
}

fn machine(d: &Device) -> &str {
    if d.machine_name.trim().is_empty() {
        "Your machine"
    } else {
        &d.machine_name
    }
}

/// What to do about it, for the person who pressed.
fn words(why: CantOpen, name: &str) -> String {
    match why {
        CantOpen::Offline => format!("{name} is offline. Wake it up and try again."),
        CantOpen::OldRunner => {
            format!("CoderHelm on {name} is too old for this. It updates by itself between runs.")
        }
        CantOpen::NoCopy => "No machine of yours has this run's copy.".into(),
    }
}

/// The answer to a press.
#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct Opening {
    pub run_id: String,
    /// The machine Claude opens on.
    pub machine: String,
}

/// `POST /api/runs/{run_id}/local/open`.
#[utoipa::path(post, path = "/api/runs/{run_id}/local/open", tag = "Local runs",
    params(("run_id" = String, Path)),
    responses((status = 200, description = "The machine was asked; the run is the person's", body = Opening),
        (status = 403, body = ErrorBody), (status = 404, body = ErrorBody), (status = 409, body = ErrorBody),
        (status = 429, body = ErrorBody)))]
pub async fn open(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
) -> Response {
    let forbidden = |msg: &str| fail(StatusCode::FORBIDDEN, ErrorCode::NotYours, msg);
    if claims.require_role(1).is_err() {
        return forbidden("Your role can't do that.");
    }
    if crate::middleware::rate_limit::allow_shared(
        &state,
        "local_open_claude",
        &claims.sub,
        PER_MINUTE,
        60,
    )
    .await
    .is_err()
    {
        return fail(
            StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::RateLimited,
            "That was asked a few times just now. Try again in a minute.",
        );
    }
    let team = claims.team_id.clone();
    let t = tables(&state);
    let item = match super::dash::run_item(&state, &team, &run_id).await {
        Ok(i) => i,
        Err(r) => return r,
    };
    let rec = RunRecord::from_item(&item);
    let taken = rec.state == Some(LocalState::TakenOver);
    if taken && text(&item, "local_taken_over_by") != claims.sub {
        return forbidden("Somebody else took this run over.");
    }
    let id = if taken {
        text(&item, "local_handed_device")
    } else {
        rec.lease
            .holder
            .strip_prefix("local:")
            .unwrap_or_default()
            .to_string()
    };
    if let Some(why) = super::session::being_checked(&rec).filter(|_| !taken) {
        return conflict(why);
    }
    if id.is_empty() {
        return conflict(&words(CantOpen::NoCopy, ""));
    }
    let d = match t.device(&team, &id).await {
        Ok(Some(d)) => d,
        Ok(None) => return conflict(&words(CantOpen::NoCopy, "")),
        Err(e) => return unavailable("Machine not read to open Claude", e),
    };
    // The one check that decides whose screen a window opens on.
    if d.person_id.is_empty() || d.person_id != claims.sub {
        return forbidden("This run is on somebody else's machine. Only they can open it there.");
    }
    if let Some(why) = cant(&d, now()) {
        return conflict(&words(why, machine(&d)));
    }
    if taken {
        if super::handed::over(&rec.status) {
            return conflict("This run has ended. Your copy stays on the machine.");
        }
        match t
            .set_while_theirs(&team, &run_id, &claims.sub, &id, OPEN_AT, &rfc(now()))
            .await
        {
            Ok(Write::Done) => {}
            Ok(Write::Refused) => {
                return conflict("The run moved on just now. Look at it again and try once more.")
            }
            Err(e) => return unavailable("Opening Claude not recorded", e),
        }
        // The last press counts: a "Give it back" that got no answer is over.
        let over = [("local_give_back_at", s("")), (super::handed::TOLD, s(""))];
        if let Err(e) = t.set_run(&team, &run_id, &over).await {
            return unavailable("Give-back not taken off a run to open", e);
        }
        if can(&d, CAN_OPEN_WITHOUT_COPY) {
            if let Err(e) = ask_there(&t, &d, &run_id, false).await {
                return unavailable("Opening Claude not asked of the machine", e);
            }
        }
    } else {
        // Taken over and asked in one write, only while this machine's
        // lease still holds the run.
        let r = {
            let on = super::session::On {
                open: Some(&id),
                ..Default::default()
            };
            super::session::takeover_as(&state, &claims, &run_id, on).await
        };
        if !r.status().is_success() {
            return r;
        }
    }
    t.audit(&team, &claims.email, ASKED_TO_OPEN, &run_id, &d.device_id)
        .await;
    ok(Opening {
        run_id,
        machine: machine(&d).to_string(),
    })
}

/// One press, on the machine's own record: a poll is told of a run by what
/// it names, and what this one named may not be in the next.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Ask {
    run: String,
    /// Epoch seconds.
    at: i64,
    /// "Give it back" ([`OpenAsk::look`]).
    #[serde(default)]
    look: bool,
}

/// The asks on `d` that still count: a window opens only for a while, and a
/// give-back waits until the machine is on again.
fn asks(d: &Device) -> Vec<Ask> {
    let mut v: Vec<Ask> = serde_json::from_str(&d.open_asks).unwrap_or_default();
    v.retain(|a| a.look || now() - a.at <= OPEN_WITHIN_SECS);
    v
}

/// Asks `d` whether anything of a run is there that its person gives back,
/// unless it keeps a copy then. The answer comes with its next polls
/// ([`super::handed::back_without_a_copy`]).
pub(super) async fn look_there(t: &Tables, d: &Device, run: &str) -> Result<(), String> {
    if !can(d, CAN_OPEN_WITHOUT_COPY) {
        return Ok(());
    }
    // The last press counts: no window opens for an earlier one.
    t.set_run(&d.team_id, run, &[(OPEN_AT, s(""))]).await?;
    ask_there(t, d, run, true).await
}

/// Writes the press down on the machine's record.
async fn ask_there(t: &Tables, d: &Device, run: &str, look: bool) -> Result<(), String> {
    let mut d = d.clone();
    for _ in 0..4 {
        let mut v = asks(&d);
        v.retain(|a| a.run != run);
        v.push(Ask {
            run: run.into(),
            at: now(),
            look,
        });
        let to = serde_json::to_string(&v).map_err(|e| e.to_string())?;
        let done = t.swap_open_asks(&d.team_id, &d.device_id, &d.open_asks, &to);
        if done.await? == Write::Done {
            return Ok(());
        }
        // Another press, or the machine was told just now.
        d = t
            .device(&d.team_id, &d.device_id)
            .await?
            .ok_or("the machine is gone")?;
    }
    Err("the machine's asks changed four times".into())
}

/// The runs its person asked to open or to give back that nothing else in
/// this poll tells `d` of: each is told once, and no window opens after
/// [`OPEN_WITHIN_SECS`].
pub async fn asked_there(state: &AppState, d: &Device, req: &PollRequest) -> Vec<OpenAsk> {
    let mut out = Vec::new();
    if d.open_asks.is_empty() {
        return out;
    }
    let t = tables(state);
    match t
        .swap_open_asks(&d.team_id, &d.device_id, &d.open_asks, "")
        .await
    {
        Ok(Write::Done) => {}
        // Another press came: the next poll reads both.
        Ok(Write::Refused) => return out,
        Err(e) => {
            tracing::warn!(error = %e, "A machine's asks to open Claude weren't taken");
            return out;
        }
    }
    for Ask { run, look, .. } in asks(d) {
        // Told with the others: a window for any run it names
        // ([`asked_open`]), a give-back only for a copy it keeps
        // ([`super::handed::asked_back`]). It names a run it has nothing of
        // too, to say so.
        let told = if look {
            req.handed.contains(&run)
        } else {
            req.copies.iter().any(|c| c.run_id == run)
        };
        if told {
            continue;
        }
        let Ok(item) = super::dash::run_item(state, &d.team_id, &run).await else {
            continue;
        };
        let pressed = if look { "local_give_back_at" } else { OPEN_AT };
        // Given back, ended or on another machine meanwhile: dropped, since
        // the press is off the machine's record by now.
        if !theirs(&item, d) || text(&item, pressed).is_empty() {
            continue;
        }
        let ask = chrono::Utc::now().to_rfc3339();
        let told = [(OPEN_AT, s("")), (TOLD_AT, s(&ask))];
        match t.set_run(&d.team_id, &run, &told).await {
            Ok(()) => out.push(OpenAsk {
                run_id: run,
                late: false,
                ask,
                look,
            }),
            Err(e) => tracing::warn!(run, error = %e, "A press to open Claude wasn't kept as told"),
        }
    }
    out
}

/// Whether the run is with the person of `d`, with its copy there, and goes
/// on.
fn theirs(item: &Item, d: &Device) -> bool {
    let rec = RunRecord::from_item(item);
    rec.state == Some(LocalState::TakenOver)
        && !super::handed::over(&rec.status)
        && !d.person_id.is_empty()
        && text(item, "local_taken_over_by") == d.person_id
        && text(item, "local_handed_device") == d.device_id
}

/// The press `d` answered with "nothing of the run is here", when that is
/// what it says now, to the last press of this takeover. Not being in its
/// list says nothing: that names ten, and a copy can be on its way.
pub(super) fn no_copy_there(item: &Item, d: &Device) -> Option<NoCopy> {
    let run = text(item, "run_id");
    let told = text(item, TOLD_AT);
    if !theirs(item, d)
        || told.is_empty()
        || cant(d, now()).is_some()
        || !text(item, OPEN_AT).is_empty()
        || asks(d).iter().any(|a| a.run == run)
    {
        return None;
    }
    let c = d.beat.as_ref()?.copies.iter().find(|c| c.run_id == run)?;
    (c.step == CopyStep::NotOpened && c.no_copy == told).then(|| NoCopy {
        told,
        device: d.device_id.clone(),
    })
}

/// `d` looked for a run its person gives back, and what it found isn't a
/// copy it can send. Said in its own words ([`CopyHere::failed`]).
pub(super) fn cant_send(item: &Item, d: &Device) -> bool {
    let run = text(item, "run_id");
    let at = |k: &str| {
        let t = chrono::DateTime::parse_from_rfc3339(&text(item, k));
        t.ok().map(|t| t.timestamp_millis())
    };
    // Told after that press, so what it says now is the answer.
    let answered = matches!((at("local_give_back_at"), at(TOLD_AT)), (Some(p), Some(t)) if t >= p);
    let copies = d.beat.as_ref().map_or(&[][..], |b| &b.copies);
    answered
        && theirs(item, d)
        && text(item, OPEN_AT).is_empty()
        && !asks(d).iter().any(|a| a.run == run)
        && copies.iter().any(|c| {
            c.run_id == run
                && c.step == CopyStep::NotOpened
                && c.no_copy.is_empty()
                && !c.failed.is_empty()
        })
}

/// How long ago `at` was, in seconds; `None` when nothing was asked.
fn age(at: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(at)
        .ok()
        .map(|t| now() - t.timestamp())
}

/// The runs among `copies` (those that are with the person on this machine)
/// whose person asked to open Claude: each press is told once. Not by
/// `handed`: that also names copies from an earlier time, and the press
/// waits for the one that is on its way.
pub async fn asked_open(state: &AppState, d: &Device, copies: &[CopyHere]) -> Vec<OpenAsk> {
    let mut out = Vec::new();
    for run in copies.iter().take(10).map(|c| &c.run_id) {
        let Ok(item) = super::dash::run_item(state, &d.team_id, run).await else {
            continue;
        };
        let Some(age) = age(&text(&item, OPEN_AT)) else {
            continue;
        };
        if !theirs(&item, d) {
            continue;
        }
        let ask = chrono::Utc::now().to_rfc3339();
        let told = [(OPEN_AT, s("")), (TOLD_AT, s(&ask))];
        match tables(state).set_run(&d.team_id, run, &told).await {
            Ok(()) => out.push(OpenAsk {
                run_id: run.clone(),
                late: age > OPEN_WITHIN_SECS,
                ask,
                look: false,
            }),
            Err(e) => tracing::warn!(run, error = %e, "A press to open Claude wasn't kept as told"),
        }
    }
    out
}

/// Whether something was said to the run that it takes up once it goes on:
/// a message to it, or what was written on its pull request.
fn said_since(item: &Item) -> bool {
    let kept: Vec<serde_json::Value> =
        serde_json::from_str(&text(item, NEXT_FIELD)).unwrap_or_default();
    let on_pull = kept.iter().any(|n| {
        let ids = n["ids"].as_array();
        // A look at the checks is nobody's words.
        !ids.is_some_and(|i| i.len() == 1 && i[0] == "resume")
    });
    on_pull || common::steer::of_item(item).iter().any(|m| m.waiting())
}

/// What "Give it back" on the page came to, while the machine hasn't
/// answered it: `None` when nothing was pressed, or it has.
fn back_pressed(item: &Item, last_seen: i64) -> Option<CopyStep> {
    let at = |k: &str| {
        chrono::DateTime::parse_from_rfc3339(&text(item, k))
            .ok()
            .map(|t| t.timestamp())
    };
    let pressed = match at("local_give_back_at") {
        Some(p) => p,
        // Told: its next word is the answer.
        None => at(super::handed::TOLD).filter(|told| last_seen <= *told)?,
    };
    Some(if now() - pressed > ANSWERS_WITHIN_SECS {
        CopyStep::NoAnswer
    } else {
        CopyStep::BackPressed
    })
}

/// The run page's "in Claude Code" part: for the person whose machine has
/// the run, and nobody else. `None` leaves the page as it was.
pub async fn view(
    state: &AppState,
    claims: &Claims,
    team: &str,
    item: &Item,
    rec: &RunRecord,
) -> Option<ClaudeHere> {
    let taken = rec.state == Some(LocalState::TakenOver);
    let planning = rec.kind == runner_api::run::RoundKind::Plan;
    let id = if taken {
        if text(item, "local_taken_over_by") != claims.sub {
            return None;
        }
        text(item, "local_handed_device")
    } else {
        if rec.executor != Executor::Local
            || !super::session::TAKEABLE.contains(&rec.status.as_str())
        {
            return None;
        }
        rec.lease.holder.strip_prefix("local:")?.to_string()
    };
    let d = if id.is_empty() {
        None
    } else {
        match tables(state).device(team, &id).await {
            Ok(d) => d,
            Err(e) => {
                tracing::warn!(error = %e, "The run's machine wasn't read for its page");
                return None;
            }
        }
    };
    let Some(d) = d.filter(|d| d.person_id == claims.sub) else {
        // Taken over with no copy on a machine: say so. Anything else is
        // somebody else's machine.
        return (taken && id.is_empty()).then_some(ClaudeHere {
            machine: String::new(),
            can_open: false,
            cant_open: Some(CantOpen::NoCopy),
            step: None,
            why: None,
            failed: String::new(),
            no_copy: false,
            back_asked: false,
            back_failed: String::new(),
            back_again: false,
            waiting: false,
            give_back: GiveBackWay::Older,
            planning,
            no_push: None,
        });
    };
    let why_not = cant(&d, now());
    let copy = d
        .beat
        .as_ref()
        .and_then(|b| b.copies.iter().find(|c| c.run_id == rec.run_id).cloned());
    // Asked only for a run that is theirs, on a runner that gives back so.
    let no_push = if !taken || !can(&d, CAN_GIVE_BACK_BY_BRANCH) {
        None
    } else {
        super::by_branch::page_says(state, team, rec, item)
            .await
            .err()
    };
    // What the give-back itself refuses isn't offered.
    let nothing_there = taken && no_copy_there(item, &d).is_some();
    let no_push = match no_push {
        None if nothing_there && super::handed::kept_here(item, team, rec) => Some(NoPush {
            code: "kept_work".into(),
            message: KEPT_WORK.into(),
        }),
        p => p,
    };
    let no_copy = nothing_there && no_push.as_ref().is_none_or(|w| w.code == "planning");
    let mut v = ClaudeHere {
        machine: d.machine_name.clone(),
        can_open: why_not.is_none(),
        cant_open: why_not,
        step: None,
        why: None,
        failed: copy.as_ref().map(|c| c.failed.clone()).unwrap_or_default(),
        no_copy,
        back_asked: copy.as_ref().is_some_and(|c| c.back_asked),
        back_failed: copy
            .as_ref()
            .map(|c| c.back_failed.clone())
            .unwrap_or_default(),
        back_again: copy.as_ref().is_some_and(|c| c.back_again),
        waiting: false,
        give_back: if !can(&d, CAN_OPEN_CLAUDE) {
            GiveBackWay::Older
        } else if can(&d, CAN_GIVE_BACK_BY_BRANCH) && no_push.is_none() {
            GiveBackWay::Branch
        } else {
            GiveBackWay::Not
        },
        planning,
        no_push,
    };
    if !taken {
        v.no_push = super::by_branch::says_first(rec, item).and_then(Result::err);
        return Some(v);
    }
    let (step, why) = match (age(&text(item, OPEN_AT)), copy) {
        // The machine never heard of the press in time.
        (Some(a), _) if a > OPEN_WITHIN_SECS => (CopyStep::NotOpened, Some(NoWindow::Late)),
        (Some(_), None) if asks(&d).iter().any(|a| a.run == rec.run_id) => {
            (CopyStep::Opening, None)
        }
        (Some(_), None) => (CopyStep::Stopping, None),
        (Some(_), _) => (CopyStep::Opening, None),
        (None, Some(c)) => (c.step, c.why),
        (None, None) if age(&text(item, TOLD_AT)).is_some_and(|a| a <= SAYS_WITHIN_SECS) => {
            (CopyStep::Opening, None)
        }
        // A copy that comes at all is there by now: the person goes on from
        // here, whatever became of it.
        (None, None) if age(&text(item, TAKEN_AT)).is_none_or(|a| a > OPEN_WITHIN_SECS) => {
            (CopyStep::NotOpened, Some(NoWindow::Failed))
        }
        (None, None) => (CopyStep::Stopping, None),
    };
    v.step = Some(step);
    v.why = why;
    if v.why != Some(NoWindow::Failed) {
        v.failed.clear();
    }
    v.waiting = said_since(item);
    if let Some(step) = back_pressed(item, d.last_seen).filter(|_| can(&d, CAN_OPEN_CLAUDE)) {
        v.step = Some(step);
        v.why = None;
        v.back_failed.clear();
    }
    Some(v)
}
