//! The worker's side of the hosted Free plan (`common::billing::gate`):
//!
//! - [`start_gate`]: before a new run's first pass, the run waits instead
//!   of starting when the team has no model provider connected, its build
//!   minutes are used up, or its runs are (the run is counted once, by its
//!   marker, when it starts). It waits with its continuation kept, exactly
//!   like a run waiting on the token limit.
//! - [`wake_team`]: a `plan_wake` message (an upgrade, a key saved) and
//!   the 15-minute sweep start the team's waiting runs in place, and send
//!   skipped pull requests to review again: every one after an upgrade; at
//!   the month's turn only runs that waited a week or less and pull requests
//!   pushed to in the last week.
//!
//! Nothing here acts on a self-hosted install, or on hosted while billing
//! isn't enforced: no gate pauses anything then, and nothing waits on it.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::billing::gate::{self, SkippedReview, Waiter};
use common::run_wait::WaitingOn;
use common::token_room::Pause;
use tracing::{info, warn};

use super::attr_s;
use crate::models::{ReviewMessage, TicketMessage};
use crate::WorkerState;

type Item = HashMap<String, AttributeValue>;

fn s<'a>(item: &'a Item, k: &str) -> &'a str {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .map(|x| x.as_str())
        .unwrap_or("")
}

/// The pause a waiting run's record holds when it waits on the plan or a
/// model key.
pub fn billing_pause(item: &Item) -> Option<Pause> {
    WaitingOn::of_item(item)
        .and_then(|w| w.pause)
        .filter(Pause::billing_wait)
}

/// Whether a team's settings item holds a model key (the plain or the
/// sealed field). On Bedrock the install's own role calls the model: a team
/// needs no key, so it always has one.
pub fn key_present(item: Option<&Item>, bedrock: bool) -> bool {
    bedrock
        || item.is_some_and(|i| {
            ["api_key", "api_key_sealed"]
                .iter()
                .any(|k| !s(i, k).trim().is_empty())
        })
}

/// Whether the team has a model key saved (either the plain or the sealed
/// field), or needs none (Bedrock). A read that fails answers yes: our own
/// fault never holds work.
pub async fn has_model_key(state: &WorkerState, team_id: &str) -> bool {
    if key_present(None, common::model_provider::is_bedrock()) {
        return true;
    }
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s("SETTINGS#MODEL_PROVIDER"))
        .projection_expression("api_key, api_key_sealed")
        .send()
        .await;
    match r {
        Ok(out) => key_present(out.item(), false),
        Err(e) => {
            warn!(team_id, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Model key not read; the run goes on");
            true
        }
    }
}

/// Before a new run's first pass: the wait, or `None` to start.
pub async fn start_gate(state: &WorkerState, msg: &TicketMessage, run_id: &str) -> Option<Pause> {
    if !gate::hosted() {
        return None;
    }
    if gate::enforced_here().await && !has_model_key(state, &msg.team_id).await {
        return Some(Pause::no_model_key());
    }
    // Builds first: a run that can't build waits uncounted.
    if let Some(p) = gate::build_gate(&msg.team_id).await {
        return Some(p);
    }
    gate::run_gate(&msg.team_id, run_id).await
}

/// The team's runs that wait on the plan or a model key.
async fn waiting_runs(state: &WorkerState, team_id: &str) -> Vec<Item> {
    let filter = super::team_runs::Filter {
        expr: "#s = :w",
        names: vec![("#s", "status")],
        values: vec![(":w", attr_s(common::run_wake::WAITING))],
        projection: None,
    };
    match super::team_runs::of_team(state, team_id, &filter).await {
        Ok(items) => items
            .into_iter()
            .filter(|i| billing_pause(i).is_some())
            .collect(),
        Err(e) => {
            warn!(team_id, error = %e, "Runs waiting on the plan not read");
            Vec::new()
        }
    }
}

fn waiter_of(item: &Item) -> Option<Waiter> {
    let wait = WaitingOn::of_item(item)?;
    let pause = wait.pause.filter(Pause::billing_wait)?;
    Some(Waiter {
        run_id: s(item, "run_id").to_string(),
        since: if wait.since.is_empty() {
            s(item, "updated_at").to_string()
        } else {
            wait.since
        },
        pause,
    })
}

/// Starts what the team may start now: waiting runs ([`gate::plan_wakes`])
/// and skipped reviews ([`gate::reviews_to_wake`]). `items`: its waiting
/// runs when the caller already read them. Returns the runs started.
pub async fn wake_team(state: &WorkerState, team_id: &str, items: Option<Vec<Item>>) -> usize {
    if !gate::hosted() {
        return 0;
    }
    common::billing::entitlements::invalidate(team_id);
    let ent = common::billing::entitlements(team_id).await;
    let items = match items {
        Some(i) => i,
        None => waiting_runs(state, team_id).await,
    };
    let waiters: Vec<Waiter> = items.iter().filter_map(waiter_of).collect();
    let now = chrono::Utc::now();
    let mut started = 0;
    if !waiters.is_empty() {
        let needs_key = waiters
            .iter()
            .any(|w| w.pause.kind == common::token_room::PauseKind::NoModelKey);
        let has_key = !needs_key || has_model_key(state, team_id).await;
        let plan = gate::plan_wakes(&waiters, ent.limits.runs, ent.usage.runs, has_key, now);
        for id in &plan.start {
            if let Some(item) = items.iter().find(|i| s(i, "run_id") == id) {
                let what = match billing_pause(item).map(|p| p.kind) {
                    Some(common::token_room::PauseKind::NoModelKey) => {
                        "the team's model provider was connected"
                    }
                    _ if ent.limits.runs.is_none() => "the team's plan allowed runs again",
                    _ => "the month turned and the Free plan's runs started again",
                };
                // A woken run starts as a continuation, past the start
                // gate: it is counted here, once (its marker), and stays
                // waiting if the plan has no room for it after all.
                if gate::run_gate(team_id, id).await.is_some() {
                    continue;
                }
                if super::token_room::resume_in_place(state, item, what).await {
                    started += 1;
                }
            }
        }
        if !plan.stale.is_empty() {
            gate::notify_once(
                team_id,
                common::billing::Template::FreeWaitingRuns,
                &ent.usage.month,
            )
            .await;
        }
        info!(
            team_id,
            started,
            stale = plan.stale.len(),
            "Runs waiting on the plan read"
        );
    }
    wake_reviews(state, &ent).await;
    started
}

/// Sends the team's skipped pull requests to review again, while the
/// plan lets each one count (it stops at the limit).
async fn wake_reviews(state: &WorkerState, ent: &common::billing::Entitlements) {
    let Some(rt) = common::billing::runtime() else {
        return;
    };
    let now = chrono::Utc::now();
    let this = ent.usage.month.clone();
    let last = {
        use chrono::Datelike;
        (now - chrono::Duration::days(i64::from(now.day())))
            .format("%Y-%m")
            .to_string()
    };
    for month in [last, this] {
        let skips = gate::skipped_reviews(rt.table.as_ref(), &ent.team, &month).await;
        if skips.is_empty() {
            continue;
        }
        // A skip from this month waits for the plan to allow it; one from
        // last month waits only for the turn.
        for skip in gate::reviews_to_wake(&skips, now) {
            let g = gate::review_gate(
                &ent.team,
                &format!("{}/{}", skip.repo_owner, skip.repo_name),
                skip.pr,
            )
            .await;
            if !g.is_go() {
                break;
            }
            if send_review(state, &ent.team, &skip).await {
                gate::forget_skip(rt.table.as_ref(), &ent.team, &month, &skip).await;
            }
        }
    }
}

/// The review job for a skipped pull request's last skipped head. A pull
/// request closed since is left alone by the review itself.
pub fn review_message(team_id: &str, skip: &SkippedReview) -> ReviewMessage {
    ReviewMessage {
        team_id: team_id.to_string(),
        installation_id: skip.installation_id,
        repo_owner: skip.repo_owner.clone(),
        repo_name: skip.repo_name.clone(),
        pr_number: skip.pr,
        // Empty: the review reads the pull request's head when it starts.
        head_sha: String::new(),
        label: skip.label.clone(),
        trigger: "plan_wake".to_string(),
        dedup_key: format!("plan_wake#{}", skip.head_sha),
        ..Default::default()
    }
}

async fn send_review(state: &WorkerState, team_id: &str, skip: &SkippedReview) -> bool {
    let msg = review_message(team_id, skip);
    super::review_pr::enqueue_review(state, &msg, 0).await
}

/// The 15-minute sweep's part: teams whose waiting work is due at this
/// month's turn (skipped reviews included), woken once.
pub async fn wake_due_at_turn(state: &WorkerState) -> usize {
    if !gate::hosted() {
        return 0;
    }
    let month = chrono::Utc::now().format("%Y-%m").to_string();
    let mut started = 0;
    for team in gate::due_teams(&month).await {
        started += wake_team(state, &team, None).await;
        gate::turn_done(&team, &month).await;
    }
    started
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_skipped_review_goes_back_as_a_head_less_review_job() {
        let skip = SkippedReview {
            repo_owner: "acme".into(),
            repo_name: "web".into(),
            pr: 12,
            installation_id: 7,
            head_sha: "a1b2c3d".into(),
            pushed_at: "2026-12-30T00:00:00Z".into(),
            label: String::new(),
            commented: false,
        };
        let m = review_message("TEAM#acme", &skip);
        assert_eq!(m.pr_number, 12);
        assert!(m.head_sha.is_empty());
        assert_eq!(m.dedup_key, "plan_wake#a1b2c3d");
        let body = super::super::review_sweep::review_job_body(&m);
        assert!(body.contains("\"type\":\"review\""), "{body}");
    }

    #[test]
    fn bedrock_teams_never_wait_for_a_key() {
        assert!(key_present(None, true));
        assert!(!key_present(None, false));
        let empty: Item = HashMap::from([("api_key".into(), attr_s(" "))]);
        assert!(!key_present(Some(&empty), false));
        let sealed: Item = HashMap::from([("api_key_sealed".into(), attr_s("c2VhbGVk"))]);
        assert!(key_present(Some(&sealed), false));
    }

    #[test]
    fn a_woken_run_is_counted_before_it_resumes() {
        let src = include_str!("plan_wake.rs");
        let body = &src[src.find("pub async fn wake_team").unwrap()..];
        let body = &body[..body.find("\n}\n").unwrap()];
        let gate_at = body
            .find("gate::run_gate(team_id, id)")
            .expect("wake counts the run");
        let resume_at = body.find("resume_in_place(state, item, what)").unwrap();
        assert!(gate_at < resume_at, "counted before it resumes");
    }

    #[test]
    fn only_billing_pauses_are_read_as_plan_waits() {
        let wait = |p: Option<Pause>| -> Item {
            let w = WaitingOn {
                action: "Waits on the plan".into(),
                pause: p,
                ..Default::default()
            };
            HashMap::from([
                ("run_id".into(), attr_s("r1")),
                ("status".into(), attr_s("needs_input")),
                (common::run_wait::FIELD_WAITING_ON.into(), w.to_attr()),
            ])
        };
        assert!(billing_pause(&wait(Some(Pause::no_model_key()))).is_some());
        assert!(billing_pause(&wait(Some(Pause::plan_limit(
            common::token_room::PLAN_RUNS,
            25,
            25,
            "2027-01-01T00:00:00Z"
        ))))
        .is_some());
        let token = Pause::no_room("new tokens", 1, 2, 0, 1, chrono::Utc::now());
        assert!(billing_pause(&wait(Some(token))).is_none());
        assert!(billing_pause(&wait(None)).is_none());
    }
}
