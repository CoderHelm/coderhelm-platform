//! Sticky follow-through on the run page: the "Where follow-ups run" card
//! (`RunLocal.follow`) and what the run's person can do about its
//! follow-ups (`POST /api/runs/{run_id}/local/follow-up`).
//!
//! The routing itself is the worker's (`common::local_runs::follow`); this
//! reads what it wrote: where the run started, the round waiting for the
//! machine (the person's `Work`), the machine's state, the day's counts.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::{Extension, Json};
use common::local_runs::follow::RunChoice;
use common::local_runs::route::ONLINE_SECS;
use common::local_runs::store::{action, Device, RunRecord, Work};
use runner_api::machines::{
    Executor, FollowAction, FollowRequest, FollowUps, FollowView, PendingFollowUp, PersonSettings,
    RouteReason,
};
use runner_api::policy::{Fallback, FollowThrough, LocalRunsPolicy};
use runner_api::ErrorCode;

use super::{fail, now, rfc, tables, unavailable, Shared};
use crate::models::Claims;
use crate::AppState;

type Item = HashMap<String, AttributeValue>;

fn gs(i: &Item, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn gn(i: &Item, k: &str) -> u32 {
    i.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

fn today() -> String {
    chrono::Utc::now().format("%Y-%m-%d").to_string()
}

/// The state a waiting follow-up shows: `waiting_for_machine` (the machine
/// is off), `queued_behind` (busy with another ticket), `offered` or
/// `running`.
pub fn pending_state(w: &Work) -> &'static str {
    match w.state.as_str() {
        "claimed" => "running",
        "offered" => "offered",
        _ if w.late_reason == Some(RouteReason::OriginMachineBusyCloud) => "queued_behind",
        _ => "waiting_for_machine",
    }
}

/// The machine as the card shows it: `ready`, `busy`, `asleep`, `paused`
/// or `removed`.
pub fn machine_state(d: Option<&Device>, busy: bool, now: i64) -> &'static str {
    match d {
        None => "removed",
        Some(d) if !d.active() => "removed",
        Some(d) if d.paused => "paused",
        Some(d) if now - d.last_seen > ONLINE_SECS => "asleep",
        Some(_) if busy => "busy",
        Some(_) => "ready",
    }
}

/// Where the run's follow-ups go now, as one word.
pub fn goes_to(
    origin_executor: &str,
    choice: RunChoice,
    person: FollowUps,
    team: FollowThrough,
) -> &'static str {
    if choice == RunChoice::Cloud || person == FollowUps::Cloud {
        return "cloud";
    }
    if team == FollowThrough::AssigneeRule {
        return "assignee_rule";
    }
    if person == FollowUps::AnyMachine {
        return "any_machine";
    }
    if origin_executor == "local" || choice == RunChoice::LocalOnce {
        "origin_machine"
    } else {
        "cloud"
    }
}

/// What the card shows, from what the worker and the machines wrote.
#[allow(clippy::too_many_arguments)]
pub fn view(
    rec: &RunRecord,
    item: &Item,
    policy: &LocalRunsPolicy,
    settings: &PersonSettings,
    devices: &[Device],
    works: &[Work],
    person_today: u32,
    viewer: &Claims,
    admin: bool,
    t_now: i64,
) -> Option<FollowView> {
    let work = works.iter().find(|w| w.run_id == rec.run_id && w.follow_up);
    if rec.origin_executor.is_empty() && work.is_none() {
        return None;
    }
    let mine = !rec.person.is_empty() && rec.person == viewer.sub;
    let device = devices.iter().find(|d| d.device_id == rec.origin_device);
    // What holds the machine now: another run's claimed round.
    let holding: Vec<&Work> = works
        .iter()
        .filter(|w| w.run_id != rec.run_id && w.state == "claimed" && w.device == rec.origin_device)
        .collect();
    let first = rec.person_name.split(' ').next().unwrap_or("").to_string();
    let machine = match device {
        _ if rec.origin_executor != "local" => String::new(),
        Some(d) if mine || admin => d.machine_name.clone(),
        _ if first.is_empty() => "The assignee's machine".to_string(),
        _ => format!("{first}'s machine"),
    };
    let if_off = settings
        .machine_offline
        .get(&rec.origin_device)
        .copied()
        .unwrap_or(policy.fallback);
    let pr_today = if gs(item, "local_fix_day") == today() {
        gn(item, "local_fix_today")
    } else {
        0
    };
    let pending = work.map(|w| {
        let due = if w.fallback_at > 0 {
            w.fallback_at
        } else {
            w.hold_until
        };
        let state = pending_state(w);
        PendingFollowUp {
            round: w.round,
            kind: w.kind(),
            state: state.to_string(),
            what: w.what.join(" and "),
            asked_at: w.created_at.clone(),
            cloud_at: if due > 0 && state != "running" {
                rfc(due)
            } else {
                String::new()
            },
            after_ticket: if state == "queued_behind" {
                holding
                    .first()
                    .map(|h| h.ticket_key.clone())
                    .unwrap_or_default()
            } else {
                String::new()
            },
            ahead: if state == "queued_behind" {
                holding.len().max(1) as u32
            } else {
                0
            },
            parts: w.what.len() as u32,
        }
    });
    Some(FollowView {
        goes_to: goes_to(
            &rec.origin_executor,
            RunChoice::parse(&rec.follow_choice),
            settings.follow_ups,
            policy.follow_through,
        )
        .to_string(),
        origin_executor: if rec.origin_executor == "local" {
            Executor::Local
        } else {
            Executor::Cloud
        },
        machine,
        machine_state: if rec.origin_executor == "local" {
            machine_state(device, !holding.is_empty(), t_now).to_string()
        } else {
            String::new()
        },
        if_off,
        if_off_minutes: match if_off {
            Fallback::WaitThenCloud => policy.fallback_minutes,
            Fallback::CloudNow => 0,
            Fallback::Wait => policy.max_hold_hours * 60,
        },
        max_hold_hours: policy.max_hold_hours,
        busy_wait_minutes: policy.busy_wait_minutes,
        pr_rounds_today: pr_today,
        max_pr_rounds: policy.max_fix_rounds_per_pr_day,
        person_rounds_today: person_today,
        max_person_rounds: policy.max_fix_rounds_per_person_day,
        run_choice: rec.follow_choice.clone(),
        pending,
        can_act: mine,
    })
}

/// The person's local rounds today (`LOCAL_FIXCOUNT#`, the worker's count).
async fn person_today(state: &AppState, team: &str, person: &str) -> u32 {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team.to_string()))
        .key(
            "sk",
            AttributeValue::S(format!("LOCAL_FIXCOUNT#{person}#{}", today())),
        )
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .map(|i| gn(&i, "n"))
        .unwrap_or(0)
}

/// The card for the run page (`super::dash::run_view`); `None` when the
/// run has no follow-ups to show or something can't be read.
pub async fn for_run(
    state: &AppState,
    claims: &Claims,
    team: &str,
    rec: &RunRecord,
    item: &Item,
    admin: bool,
) -> Option<FollowView> {
    if rec.person.is_empty() {
        return None;
    }
    let t = tables(state);
    let policy = super::team_policy(state, team).await.ok()?.local_runs;
    // A failed read shows no card rather than one built on an empty view.
    let settings = t.settings_of(team, &rec.person).await.ok()?;
    let devices = t.devices(team).await.ok()?;
    let works = t.team_works(team).await.ok()?;
    let today = person_today(state, team, &rec.person).await;
    view(
        rec,
        item,
        &policy,
        &settings,
        &devices,
        &works,
        today,
        claims,
        admin,
        now(),
    )
}

/// `POST /api/runs/{run_id}/local/follow-up`: the run's person acts on its
/// follow-ups. Anyone else is refused: these act on the person's own run
/// and their own machine.
#[utoipa::path(post, path = "/api/runs/{run_id}/local/follow-up", tag = "Local runs",
    params(("run_id" = String, Path)), request_body = FollowRequest,
    responses((status = 200, body = super::dash::RunLocalAnswer), (status = 403, body = runner_api::ErrorBody), (status = 409, body = runner_api::ErrorBody)))]
pub async fn run_follow_up(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
    Json(body): Json<FollowRequest>,
) -> Response {
    if claims.require_role(1).is_err() {
        return fail(
            StatusCode::FORBIDDEN,
            ErrorCode::NotYours,
            "Your role can't do that.",
        );
    }
    let team = claims.team_id.clone();
    let item = match super::dash::run_item(&state, &team, &run_id).await {
        Ok(i) => i,
        Err(r) => return r,
    };
    let rec = RunRecord::from_item(&item);
    let person = if rec.person.is_empty() {
        rec.assignee_id.clone()
    } else {
        rec.person.clone()
    };
    if person.is_empty() || person != claims.sub {
        return fail(
            StatusCode::FORBIDDEN,
            ErrorCode::NotYours,
            "Only the person whose run it is can change where its follow-ups run.",
        );
    }
    let t = tables(&state);
    let waiting = match t.work(&team, &person, &run_id).await {
        Ok(w) => w.filter(|w| w.follow_up && w.state != "claimed"),
        Err(e) => return unavailable("Waiting round not read", e),
    };
    let set_choice = |c: RunChoice| {
        let t = t.clone();
        let (team, run_id) = (team.clone(), run_id.clone());
        async move {
            t.set_run(
                &team,
                &run_id,
                &[("local_follow_choice", AttributeValue::S(c.as_str().into()))],
            )
            .await
        }
    };
    match body.action {
        FollowAction::CloudNow => {
            let Some(w) = waiting else {
                return fail(
                    StatusCode::CONFLICT,
                    ErrorCode::Invalid,
                    "No follow-up is waiting for your machine.",
                );
            };
            if let Err(e) = super::send_to_cloud_at(
                &state,
                &team,
                &run_id,
                w.round,
                RouteReason::OverrideCloud.as_str(),
                Some(rec.lease.epoch),
            )
            .await
            {
                return unavailable("Follow-up not moved to the cloud", e);
            }
        }
        FollowAction::WaitForMachine => {
            let Some(mut w) = waiting else {
                return fail(
                    StatusCode::CONFLICT,
                    ErrorCode::Invalid,
                    "No follow-up is waiting for your machine.",
                );
            };
            let pol = match super::team_policy(&state, &team).await {
                Ok(p) => p.local_runs,
                Err(e) => return unavailable("Team policy not read", e),
            };
            // Bounded by the team's longest hold, as every wait is.
            w.wait_longer(pol.max_hold_hours, now());
            let until = w.fallback_at;
            if let Err(e) = t.put_work(&w).await {
                return unavailable("Waiting round not saved", e);
            }
            if let Err(e) = t
                .set_run(
                    &team,
                    &run_id,
                    &[("local_fallback_at", AttributeValue::N(until.to_string()))],
                )
                .await
            {
                return unavailable("Run not updated", e);
            }
        }
        FollowAction::FollowUpsToCloud => {
            if let Err(e) = set_choice(RunChoice::Cloud).await {
                return unavailable("Run not updated", e);
            }
            if let Some(w) = waiting {
                if let Err(e) = super::send_to_cloud_at(
                    &state,
                    &team,
                    &run_id,
                    w.round,
                    RouteReason::OverrideCloud.as_str(),
                    Some(rec.lease.epoch),
                )
                .await
                {
                    return unavailable("Follow-up not moved to the cloud", e);
                }
            }
        }
        FollowAction::FollowUpsToMachine => {
            if let Err(e) = set_choice(RunChoice::None).await {
                return unavailable("Run not updated", e);
            }
        }
        FollowAction::NextOnMyMachine => {
            // What they switched off stays off: no machine would take it.
            let settings = match t.settings_of(&team, &person).await {
                Ok(s) => s,
                Err(e) => return unavailable("Settings not read", e),
            };
            use common::local_runs::route;
            let closed = match rec.team_kind {
                Some(_) => route::team_work_closed_by(&settings),
                None => route::closed_by(&settings, &rec.repo),
            };
            if let Some(why) = closed {
                return fail(
                    StatusCode::CONFLICT,
                    ErrorCode::Invalid,
                    match why {
                        runner_api::machines::WhereWhy::RepoNotPicked => {
                            "You didn't pick this repository to run on your machine. Pick it in your settings first."
                        }
                        _ => {
                            "Runs on your machine are switched off or paused. Turn them on in your settings first."
                        }
                    },
                );
            }
            if let Err(e) = set_choice(RunChoice::LocalOnce).await {
                return unavailable("Run not updated", e);
            }
        }
    }
    t.audit(
        &team,
        &claims.email,
        action::WHERE_CHOSEN,
        &run_id,
        &format!("follow-up {:?}", body.action),
    )
    .await;
    // A run that only ever coded in the cloud takes the choice as well: the
    // answer is the one its page reads.
    super::dash::run_answer_response(&state, &claims, &run_id).await
}

#[cfg(test)]
mod unit {
    use super::*;
    use runner_api::run::RoundKind;

    const NOW: i64 = 1_800_000_000;

    fn claims(sub: &str) -> Claims {
        serde_json::from_value(serde_json::json!({
            "sub": sub, "team_id": "TEAM#acme", "email": "dana@acme.dev", "role": "member",
            "exp": 2_000_000_000u64, "iat": 1_800_000_000u64
        }))
        .unwrap()
    }

    fn rec() -> RunRecord {
        RunRecord {
            run_id: "run_412".into(),
            person: "USER#dana".into(),
            person_name: "Dana Ortiz".into(),
            origin_executor: "local".into(),
            origin_device: "dana-mbp".into(),
            ..Default::default()
        }
    }

    fn device(seen_ago: i64) -> Device {
        Device {
            device_id: "dana-mbp".into(),
            machine_name: "Dana's MacBook".into(),
            person_id: "USER#dana".into(),
            state: "active".into(),
            last_seen: NOW - seen_ago,
            ..Default::default()
        }
    }

    fn work(state: &str, late: RouteReason) -> Work {
        Work {
            run_id: "run_412".into(),
            person_id: "USER#dana".into(),
            round: 2,
            kind: Some(RoundKind::ReviewFix),
            state: state.into(),
            created_at: "2026-12-15T18:05:00Z".into(),
            fallback_at: NOW + 420,
            follow_up: true,
            target_device: "dana-mbp".into(),
            late_reason: Some(late),
            what: vec!["2 review findings".into()],
            ..Default::default()
        }
    }

    #[test]
    fn the_card_for_an_asleep_machine() {
        let p = LocalRunsPolicy::default();
        let v = view(
            &rec(),
            &Item::new(),
            &p,
            &PersonSettings::default(),
            &[device(900)],
            &[work("queued", RouteReason::OriginMachineWaited)],
            4,
            &claims("USER#dana"),
            false,
            NOW,
        )
        .unwrap();
        assert_eq!(v.goes_to, "origin_machine");
        assert_eq!(v.machine, "Dana's MacBook");
        assert_eq!(v.machine_state, "asleep");
        // Nobody chose: wait for the machine.
        assert_eq!(v.if_off, Fallback::Wait);
        assert_eq!(v.if_off_minutes, 16 * 60);
        assert_eq!((v.max_pr_rounds, v.person_rounds_today), (3, 4));
        assert!(v.can_act);
        let p = v.pending.unwrap();
        assert_eq!(p.state, "waiting_for_machine");
        assert_eq!(p.what, "2 review findings");
        assert_eq!(p.cloud_at, rfc(NOW + 420));
    }

    #[test]
    fn the_card_for_a_busy_machine_names_what_holds_it() {
        let p = LocalRunsPolicy::default();
        let other = Work {
            run_id: "run_415".into(),
            ticket_key: "ACME-415".into(),
            state: "claimed".into(),
            device: "dana-mbp".into(),
            ..Default::default()
        };
        let v = view(
            &rec(),
            &Item::new(),
            &p,
            &PersonSettings::default(),
            &[device(5)],
            &[work("queued", RouteReason::OriginMachineBusyCloud), other],
            0,
            &claims("USER#sam"),
            false,
            NOW,
        )
        .unwrap();
        assert_eq!(v.machine_state, "busy");
        // Someone else sees "Dana's machine", and no buttons.
        assert_eq!(v.machine, "Dana's machine");
        assert!(!v.can_act);
        let p = v.pending.unwrap();
        assert_eq!(p.state, "queued_behind");
        assert_eq!(p.after_ticket, "ACME-415");
        assert_eq!(p.ahead, 1);
    }

    #[test]
    fn where_follow_ups_go() {
        use FollowThrough::*;
        assert_eq!(
            goes_to("local", RunChoice::None, FollowUps::Origin, OriginMachine),
            "origin_machine"
        );
        assert_eq!(
            goes_to("cloud", RunChoice::None, FollowUps::Origin, OriginMachine),
            "cloud"
        );
        assert_eq!(
            goes_to(
                "cloud",
                RunChoice::LocalOnce,
                FollowUps::Origin,
                OriginMachine
            ),
            "origin_machine"
        );
        assert_eq!(
            goes_to("local", RunChoice::Cloud, FollowUps::Origin, OriginMachine),
            "cloud"
        );
        assert_eq!(
            goes_to(
                "local",
                RunChoice::None,
                FollowUps::AnyMachine,
                OriginMachine
            ),
            "any_machine"
        );
        assert_eq!(
            goes_to("local", RunChoice::None, FollowUps::Origin, AssigneeRule),
            "assignee_rule"
        );
        assert_eq!(machine_state(None, false, NOW), "removed");
        assert_eq!(machine_state(Some(&device(5)), false, NOW), "ready");
        // A run that never had follow-ups: no card.
        let none = view(
            &RunRecord::default(),
            &Item::new(),
            &LocalRunsPolicy::default(),
            &PersonSettings::default(),
            &[],
            &[],
            0,
            &claims("USER#dana"),
            false,
            NOW,
        );
        assert!(none.is_none());
    }
}
