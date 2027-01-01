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
//! - [`provider_pause`]: a run whose model provider refused the team's key
//!   (revoked, out of credit) or stayed busy pauses instead of failing
//!   (spec 6.4), and [`wake_team`] starts it again: a busy wait when its
//!   time comes, a refused key's once one check call works (the 15-minute
//!   sweep, and a key saved).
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

/// Whether CoderHelm's first own step of a run its person started comes now:
/// the run was theirs until they gave it back, so it hasn't counted yet. A
/// record that can't be read is asked again at the run's next step.
pub async fn uncounted(state: &WorkerState, team_id: &str, run_id: &str) -> bool {
    use common::local_runs::route::{FIELD_PERSON_COUNTED, FIELD_PERSON_STARTED};
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#started, #counted")
        .expression_attribute_names("#started", FIELD_PERSON_STARTED)
        .expression_attribute_names("#counted", FIELD_PERSON_COUNTED)
        .consistent_read(true)
        .send()
        .await;
    match r {
        Ok(out) => out.item().is_some_and(|i| {
            !s(i, FIELD_PERSON_STARTED).is_empty() && s(i, FIELD_PERSON_COUNTED).is_empty()
        }),
        Err(e) => {
            warn!(team_id, run_id, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Whether the run counted wasn't read; its next step asks again");
            false
        }
    }
}

/// The run passed [`start_gate`], so no later step of it counts again.
pub async fn counted(state: &WorkerState, team_id: &str, run_id: &str) {
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #counted = :now")
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_names("#counted", common::local_runs::route::FIELD_PERSON_COUNTED)
        .expression_attribute_values(":now", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
    if let Err(e) = r {
        // The run's marker keeps it at one in the month.
        warn!(team_id, run_id, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "The run's count wasn't noted");
    }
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
    let mut started = wake_provider_waits(state, team_id, &items, &waiters, now).await;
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

/// Waiting on the team's model provider: one check call when a refused
/// key's run waits, then the runs [`gate::provider_wakes`] starts, each
/// resumed in place (they were counted when they started).
async fn wake_provider_waits(
    state: &WorkerState,
    team_id: &str,
    items: &[Item],
    waiters: &[Waiter],
    now: chrono::DateTime<chrono::Utc>,
) -> usize {
    use common::token_room::PauseKind;
    let refused = waiters
        .iter()
        .any(|w| w.pause.kind == PauseKind::ProviderRefused);
    let busy = waiters
        .iter()
        .any(|w| w.pause.kind == PauseKind::ProviderBusy);
    if !refused && !busy {
        return 0;
    }
    // One check call per model a run was refused on (the primary as ""),
    // never more than a few a sweep.
    let mut works = Vec::new();
    if refused {
        for model in refused_models(waiters) {
            if key_works(state, team_id, &model).await {
                works.push(model);
            }
        }
    }
    let mut started = 0;
    for id in gate::provider_wakes(waiters, &works, now) {
        let Some(item) = items.iter().find(|i| s(i, "run_id") == id) else {
            continue;
        };
        let what = match billing_pause(item).map(|p| p.kind) {
            Some(PauseKind::ProviderRefused) => "the team's model key worked again",
            _ => "the model provider answered again",
        };
        if super::token_room::resume_in_place(state, item, what).await {
            count_provider_resume(state, item).await;
            started += 1;
        }
    }
    if started > 0 {
        info!(
            team_id,
            started, "Runs waiting on the model provider resumed"
        );
    }
    started
}

/// How long the check call of a refused key may take.
const KEY_CHECK_SECS: u64 = 30;
/// The most models one sweep checks a refused key on.
const KEY_CHECK_MODELS: usize = 3;

/// The models the waiting runs were refused on, each once, oldest wait
/// first ("" is the primary model), at most [`KEY_CHECK_MODELS`].
fn refused_models(waiters: &[Waiter]) -> Vec<String> {
    use common::token_room::PauseKind;
    let mut sorted: Vec<&Waiter> = waiters
        .iter()
        .filter(|w| w.pause.kind == PauseKind::ProviderRefused)
        .collect();
    sorted.sort_by(|a, b| a.since.cmp(&b.since));
    let mut out: Vec<String> = Vec::new();
    for w in sorted {
        if !out.contains(&w.pause.model) {
            out.push(w.pause.model.clone());
        }
    }
    out.truncate(KEY_CHECK_MODELS);
    out
}

/// Adds one to the run's count of resumes from a provider wait
/// ([`common::token_room::FIELD_PROVIDER_RESUMES`]).
async fn count_provider_resume(state: &WorkerState, item: &Item) {
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(s(item, "team_id")))
        .key("run_id", attr_s(s(item, "run_id")))
        .update_expression("ADD #c :one")
        .expression_attribute_names("#c", common::token_room::FIELD_PROVIDER_RESUMES)
        .expression_attribute_values(
            ":one",
            aws_sdk_dynamodb::types::AttributeValue::N("1".into()),
        )
        .send()
        .await
    {
        warn!(error = %e, "Could not count the run's provider resume");
    }
}

/// The run's count of resumes from a provider wait (0 when unread).
async fn provider_resumes(state: &WorkerState, team_id: &str, run_id: &str) -> u32 {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#c")
        .expression_attribute_names("#c", common::token_room::FIELD_PROVIDER_RESUMES)
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|i| {
            i.get(common::token_room::FIELD_PROVIDER_RESUMES)
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse().ok())
        })
        .unwrap_or(0)
}

/// Whether a run that resumed `resumes` times from provider waits pauses
/// again; past [`common::token_room::PROVIDER_RESUMES_MAX`] it fails with
/// the provider's words instead.
fn pauses_again(resumes: u32) -> bool {
    resumes < common::token_room::PROVIDER_RESUMES_MAX
}

/// One check call with the team's key on `model` (its primary model when
/// empty; one token out, metered to the team like any call): whether the
/// provider answers now. Anything else (no key, a refusal, no answer in
/// time) is "not yet".
pub async fn key_works(state: &WorkerState, team_id: &str, model: &str) -> bool {
    let check = async {
        let provider = crate::agent::provider::ModelProvider::load_for_team(
            &state.dynamo,
            &state.config.settings_table_name,
            team_id,
        )
        .await
        .ok()?;
        let mut usage = crate::models::TokenUsage::default();
        let model = if model.is_empty() {
            provider.primary_model_id()
        } else {
            model
        };
        crate::agent::anthropic::probe(&provider.client(), model, &mut usage)
            .await
            .map_err(|e| info!(team_id, error = %e, "Model key still refused"))
            .ok()
    };
    matches!(
        tokio::time::timeout(std::time::Duration::from_secs(KEY_CHECK_SECS), check).await,
        Ok(Some(()))
    )
}

/// The pause for a run whose model call the team's provider refused or
/// kept busy (`common::provider_wait`), on hosted while billing is
/// enforced; `None` otherwise (the error ends the run as before), and once
/// the run has resumed from these waits
/// [`common::token_room::PROVIDER_RESUMES_MAX`] times. A refused key also
/// emails the people who can change it, once a day.
pub async fn provider_pause(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    error: &str,
) -> Option<common::run_recovery::NeedsYou> {
    if !gate::hosted() {
        return None;
    }
    let trouble = common::provider_wait::read(error)?;
    if !gate::enforced_here().await {
        return None;
    }
    // Resumed from these waits enough times: the run fails with the
    // provider's words instead of waiting again.
    let resumes = provider_resumes(state, team_id, run_id).await;
    if !pauses_again(resumes) {
        info!(
            team_id,
            run_id, resumes, "Provider waits used up; the run fails"
        );
        return None;
    }
    let now = chrono::Utc::now();
    let pause = match trouble {
        common::provider_wait::Trouble::Busy => Pause::provider_busy(now),
        common::provider_wait::Trouble::Refused(said) => {
            // Off the run's path: the email never holds up the pause.
            let day = now.format("%Y-%m-%d").to_string();
            let (team, key) = (team_id.to_string(), format!("{day}|{said}"));
            tokio::spawn(async move {
                gate::notify_once_as(
                    &team,
                    common::billing::Template::ModelKeyRefused,
                    &day,
                    &key,
                )
                .await;
            });
            Pause::provider_refused(&said)
                .for_model(&common::provider_wait::model_of(error).unwrap_or_default())
        }
    };
    Some(common::run_recovery::paused(pause))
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

    #[tokio::test]
    async fn a_provider_refusal_changes_nothing_while_billing_is_off() {
        // No billing runtime (self-hosted, or before it loads): the run
        // ends as it did before this pause existed.
        let credit =
            r#"Anthropic API error (400): {"error":{"message":"Your credit balance is too low."}}"#;
        assert!(common::provider_wait::read(credit).is_some());
        assert!(!gate::hosted(), "no billing runtime in tests");
    }

    #[test]
    fn a_failed_run_reads_its_provider_before_it_is_written() {
        let src = include_str!("mod.rs");
        let body = &src[src.find("\nasync fn end_with(").unwrap()..];
        let body = &body[..body.find("\n}\n").unwrap()];
        let read = body
            .find("plan_wake::provider_pause(state, &msg.team_id, run_id, e)")
            .expect("end_with reads the provider's refusal");
        let write = body.find("common::run_fail::update(").unwrap();
        assert!(read < write, "the pause decides the write");
        // The pause keeps the run's continuation for its wake.
        assert!(body.contains("needs.pause.is_some()"));
    }

    #[test]
    fn a_run_pauses_on_its_provider_three_times_then_fails() {
        assert!(pauses_again(0));
        assert!(pauses_again(2));
        assert!(!pauses_again(3));
        assert!(!pauses_again(9));
        // The count is read before the pause, and added on each resume.
        let src = include_str!("plan_wake.rs");
        let pause = &src[src.find("pub async fn provider_pause(").unwrap()..];
        let read = pause
            .find("provider_resumes(state, team_id, run_id)")
            .unwrap();
        let made = pause.find("Pause::provider_busy(now)").unwrap();
        assert!(read < made);
        let wake = &src[src.find("async fn wake_provider_waits(").unwrap()..];
        let wake = &wake[..wake.find("\n}\n").unwrap()];
        assert!(wake.contains("count_provider_resume(state, item)"));
    }

    #[test]
    fn a_refused_key_is_checked_on_the_model_it_was_refused_on() {
        let w = |id: &str, since: &str, p: Pause| Waiter {
            run_id: id.into(),
            since: since.into(),
            pause: p,
        };
        let waiters = vec![
            w(
                "b",
                "2026-12-12T09:10:00Z",
                Pause::provider_refused("x").for_model("claude-opus-4-8"),
            ),
            w("a", "2026-12-12T09:00:00Z", Pause::provider_refused("x")),
            w(
                "c",
                "2026-12-12T09:20:00Z",
                Pause::provider_refused("x").for_model("claude-opus-4-8"),
            ),
            w(
                "d",
                "2026-12-12T09:30:00Z",
                Pause::provider_busy(chrono::Utc::now()),
            ),
        ];
        assert_eq!(
            refused_models(&waiters),
            vec![String::new(), "claude-opus-4-8".to_string()]
        );
        // The refusal's words name the model, and the pause keeps it.
        let e = common::model_retry::ModelCallError::new(
            common::model_retry::ModelErrorKind::Status(403),
            "permission_error: no access",
        )
        .for_model("claude-opus-4-8")
        .to_string();
        assert_eq!(
            common::provider_wait::model_of(&e).as_deref(),
            Some("claude-opus-4-8")
        );
        let src = include_str!("plan_wake.rs");
        assert!(
            src.contains(".for_model(&common::provider_wait::model_of(error).unwrap_or_default())")
        );
    }

    #[test]
    fn provider_waits_are_the_plans_to_wake() {
        let wait = |p: Pause| -> Item {
            let w = WaitingOn {
                action: p.line.clone(),
                pause: Some(p),
                ..Default::default()
            };
            HashMap::from([
                ("run_id".into(), attr_s("r1")),
                ("status".into(), attr_s("needs_input")),
                (common::run_wait::FIELD_WAITING_ON.into(), w.to_attr()),
            ])
        };
        let refused = wait(Pause::provider_refused("invalid x-api-key"));
        assert!(billing_pause(&refused).is_some());
        assert!(waiter_of(&refused).is_some());
        let busy = wait(Pause::provider_busy(chrono::Utc::now()));
        assert!(billing_pause(&busy).is_some());
        // The 15-minute sweep reads it (a typed pause) and hands it to the
        // plan's wake; the token limit's wake never takes it.
        assert!(common::token_room::waits_on_limit(&busy));
        assert!(!super::super::token_room::is_token_wait(&busy));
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
