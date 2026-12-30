use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
};
use common::pr_outcome::human_commit_count;
use serde_json::Value;
use std::sync::Arc;
use tracing::{debug, error, info, warn};

use crate::auth::verify::verify_github_signature;
use crate::models::{
    AwaitMergeMessage, FeedbackMessage, GraphIndexMessage, MarkReadyMessage, OnboardMessage,
    OnboardRepo, PlanTaskContinueMessage, ReleaseNotesMessage, ResumeMessage, ReviewMessage,
    TicketMessage, TicketSource, WorkerMessage,
};
use crate::AppState;
use common::deliveries::{self, Delivery, Direction, Status};
use common::merge_gate;

/// Look up team_id by GitHub installation_id using the teams table GSI.
/// Returns None if no team has linked this installation yet.
pub async fn resolve_team_by_installation(
    state: &AppState,
    installation_id: u64,
) -> Option<String> {
    installation_owner_of(state, installation_id)
        .await
        .unwrap_or_default()
}

/// The same, with a read that failed told apart from "no team has it".
pub async fn installation_owner_of(
    state: &AppState,
    installation_id: u64,
) -> Result<Option<String>, String> {
    let result = match state
        .dynamo
        .query()
        .table_name(&state.config.teams_table_name)
        .index_name("github-installation-index")
        .key_condition_expression("github_installation_id = :iid")
        .expression_attribute_values(
            ":iid",
            aws_sdk_dynamodb::types::AttributeValue::N(installation_id.to_string()),
        )
        .limit(10)
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            tracing::error!(installation_id, error = %e, "Failed to query teams table for installation");
            return Err("the installation's teams weren't read".into());
        }
    };

    let items = result.items();

    // Several teams can carry the same installation (older sign-ins created a
    // fresh team per person). Pick the OWNER deterministically — never
    // whichever DynamoDB lists first, which routed webhooks to the wrong team.
    if items.len() > 1 {
        let team_ids: Vec<String> = items
            .iter()
            .filter_map(|i| i.get("team_id").and_then(|v| v.as_s().ok()).cloned())
            .collect();
        // The owner, once chosen, is recorded and stands (one read, no
        // member counts per event, no owner that moves when people join).
        let recorded = super::installation_owner::recorded(state, installation_id).await;
        if let Some(owner) = super::installation_owner::choose(&team_ids, recorded.as_deref(), None)
        {
            super::installation_owner::release_others(state, installation_id, &owner, &team_ids)
                .await;
            return Ok(Some(owner));
        }
        let mut candidates: Vec<InstallationCandidate> = items
            .iter()
            .filter_map(|item| {
                let s = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
                Some(InstallationCandidate {
                    team_id: s("team_id")?,
                    linked_at: s("installation_linked_at").filter(|v| !v.is_empty()),
                    created_at: s("created_at").unwrap_or_default(),
                    members: 0,
                })
            })
            .collect();
        // Member counts are only needed for records linked before
        // `installation_linked_at` existed.
        // A count that fails routes nowhere (the delivery fails visibly and
        // GitHub redelivers) rather than to a team that merely looked biggest
        // because the real one could not be counted.
        if candidates.iter().all(|c| c.linked_at.is_none()) {
            for c in candidates.iter_mut() {
                c.members = match state
                    .dynamo
                    .query()
                    .table_name(&state.config.users_table_name)
                    .key_condition_expression("pk = :pk AND begins_with(sk, :u)")
                    .expression_attribute_values(":pk", attr_s(&c.team_id))
                    .expression_attribute_values(":u", attr_s("USER#"))
                    .select(aws_sdk_dynamodb::types::Select::Count)
                    .send()
                    .await
                {
                    Ok(r) => r.count,
                    Err(e) => {
                        tracing::error!(installation_id, team_id = %c.team_id, error = %e, "Could not count team members — not routing this delivery");
                        return Err("a team's members weren't counted".into());
                    }
                };
            }
        }
        let picked = pick_installation_owner(&candidates);
        let rule = if candidates.iter().any(|c| c.linked_at.is_some()) {
            "first_link"
        } else {
            "most_members"
        };
        let owner = match picked {
            Some(p) => Some(
                super::installation_owner::record(state, installation_id, &p, &team_ids, rule)
                    .await,
            ),
            None => None,
        };
        if first_time_seen_shared(installation_id) {
            tracing::warn!(
                installation_id,
                team_count = candidates.len(),
                owner = owner.as_deref().unwrap_or(""),
                rule,
                "Installation is linked to several teams: routing to its recorded owner; the other links are stale (Teams page in admin)"
            );
        }
        return Ok(owner);
    }

    Ok(items
        .first()
        .and_then(|item| item.get("team_id").and_then(|v| v.as_s().ok()).cloned()))
}

/// One team that carries an installation, as the owner choice sees it.
#[derive(Debug, Clone)]
pub struct InstallationCandidate {
    pub team_id: String,
    /// When this team linked the installation (set on link since the owner
    /// rule exists; absent on older records).
    pub linked_at: Option<String>,
    pub created_at: String,
    pub members: i32,
}

/// The team that owns an installation shared by several teams:
/// 1. the FIRST to link it, when link times are recorded;
/// 2. otherwise (records from before link times) the team with the most
///    members — what routing used before, so existing tenants keep their
///    webhooks — then the oldest team, then the smallest id. Always the same
///    answer for the same records.
pub fn pick_installation_owner(c: &[InstallationCandidate]) -> Option<String> {
    if let Some(first) = c
        .iter()
        .filter(|x| x.linked_at.is_some())
        .min_by(|a, b| (&a.linked_at, &a.team_id).cmp(&(&b.linked_at, &b.team_id)))
    {
        return Some(first.team_id.clone());
    }
    c.iter()
        .min_by(|a, b| {
            b.members
                .cmp(&a.members)
                // Empty created_at sorts last, not first.
                .then_with(|| a.created_at.is_empty().cmp(&b.created_at.is_empty()))
                .then_with(|| a.created_at.cmp(&b.created_at))
                .then_with(|| a.team_id.cmp(&b.team_id))
        })
        .map(|x| x.team_id.clone())
}

/// True the first time this process sees `installation_id` shared, so the
/// warning is logged once per installation, not on every webhook.
fn first_time_seen_shared(installation_id: u64) -> bool {
    static SEEN: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<u64>>> =
        std::sync::OnceLock::new();
    SEEN.get_or_init(Default::default)
        .lock()
        .map(|mut s| s.insert(installation_id))
        .unwrap_or(false)
}

/// Look up ALL team_ids linked to a GitHub installation_id.
pub async fn resolve_all_teams_by_installation(
    state: &AppState,
    installation_id: u64,
) -> Vec<String> {
    let result = state
        .dynamo
        .query()
        .table_name(&state.config.teams_table_name)
        .index_name("github-installation-index")
        .key_condition_expression("github_installation_id = :iid")
        .expression_attribute_values(
            ":iid",
            aws_sdk_dynamodb::types::AttributeValue::N(installation_id.to_string()),
        )
        .send()
        .await;

    match result {
        Ok(r) => r
            .items()
            .iter()
            .filter_map(|item| item.get("team_id").and_then(|v| v.as_s().ok()).cloned())
            .collect(),
        Err(e) => {
            tracing::error!(installation_id, error = %e, "Failed to query teams for uninstall");
            vec![]
        }
    }
}

#[utoipa::path(
    post,
    path = "/webhooks/github",
    tag = "Webhooks",
    operation_id = "receiveGithubEvent",
    summary = "GitHub App events",
    description = "Where GitHub sends every event of the CoderHelm GitHub App. Installing the app \
        sets this up; you only call it yourself when you self-host. Each request is signed with \
        the app's webhook secret in `X-Hub-Signature-256` (`sha256=` and the hex HMAC-SHA256 of \
        the raw body), compared in constant time. The event type comes from `X-GitHub-Event` and \
        the body must name an installation. Events CoderHelm doesn't act on, and events from an \
        installation not linked to a team, are accepted with `200` and ignored.",
    params(
        ("X-GitHub-Event" = String, Header, description = "The event type, such as `issues`, `pull_request` or `push`.", example = "issues"),
        ("X-GitHub-Delivery" = Option<String>, Header, description = "GitHub's id for this delivery."),
    ),
    request_body(content = Object, description = "The event payload, as GitHub defines it for each event type. It must include `installation.id`.", content_type = "application/json"),
    responses(
        (status = 200, description = "Accepted."),
        (status = 400, description = "The body is not JSON or names no installation."),
        (status = 401, description = "The signature is missing or wrong."),
    ),
    security(("github_signature" = [])),
)]
pub async fn handle(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, StatusCode> {
    let event_type = headers
        .get("x-github-event")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown")
        .to_string();
    let mut d = inbound_delivery(&headers, &body, &event_type);

    // Verify signature
    let signature = headers
        .get("x-hub-signature-256")
        .and_then(|v| v.to_str().ok());
    let verified = signature.is_some_and(|sig| {
        verify_github_signature(&state.secrets.github_webhook_secret, &body, sig)
    });
    if !verified {
        warn!("Invalid GitHub webhook signature");
        // Recorded on a self-hosted install, where a mismatch is a setup
        // problem its admins fix; on the hosted side it's just noise.
        if super::setup_checks::self_hosted() {
            d.finish(
                Status::Failed,
                "Signature didn't match",
                "signature_mismatch",
            );
            super::deliveries::save(&state, super::deliveries::UNROUTED, &d).await;
        }
        return Err(StatusCode::UNAUTHORIZED);
    }

    let payload: Value = serde_json::from_slice(&body).map_err(|e| {
        error!("Failed to parse webhook body: {e}");
        StatusCode::BAD_REQUEST
    })?;

    // A GitHub advisory is global: GitHub may send it without an
    // installation, and then it goes to every team with security fixes on.
    if event_type == "security_advisory" && payload["installation"]["id"].as_u64().is_none() {
        info!(
            event_type,
            "GitHub advisory received without an installation"
        );
        return super::security::on_security_advisory(&state, &payload, 0, "").await;
    }

    let installation_id = payload["installation"]["id"]
        .as_u64()
        .ok_or(StatusCode::BAD_REQUEST)?;

    info!(event_type, installation_id, "GitHub webhook received");

    // An installation changed (new permissions accepted, suspended, ...):
    // the broker reads its permissions again before the next token.
    if event_type == "installation" {
        super::hybrid::forget_installation_permissions(&state, installation_id).await;
    }

    // Hosted side of hybrid: an installation linked to a self-hosted install
    // is forwarded there (re-signed) instead of being handled here.
    let action = payload["action"].as_str().unwrap_or("");
    if let Some(code) = super::hybrid::relay_github(
        &state,
        installation_id,
        &event_type,
        action,
        &headers,
        &body,
    )
    .await
    {
        // An installation has one team here too, though its events are
        // handled elsewhere. Asked after the event is on its way: what comes
        // of it never holds the event up.
        let _ = installation_owner_of(&state, installation_id).await;
        return Ok(code);
    }

    process(&state, &event_type, &payload, installation_id, &mut d).await
}

/// The delivery record for one GitHub event, before anything is decided.
pub(crate) fn inbound_delivery(headers: &HeaderMap, body: &[u8], event_type: &str) -> Delivery {
    let payload: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let action = payload["action"].as_str().unwrap_or("");
    let event = if action.is_empty() {
        event_type.to_string()
    } else {
        format!("{event_type}.{action}")
    };
    let mut d = Delivery::new(Direction::Inbound, "github", &event, "")
        .with_headers(
            headers
                .iter()
                .filter_map(|(k, v)| Some((k.as_str(), v.to_str().ok()?))),
        )
        .with_payload(body);
    d.external_id = headers
        .get("x-github-delivery")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    d.repo = payload["repository"]["full_name"]
        .as_str()
        .unwrap_or("")
        .to_string();
    d.pr = payload["pull_request"]["number"]
        .as_u64()
        .or_else(|| {
            payload["issue"]["pull_request"]
                .is_object()
                .then(|| payload["issue"]["number"].as_u64())
                .flatten()
        })
        .or_else(|| payload["check_run"]["pull_requests"][0]["number"].as_u64());
    d.redeliver = Some(deliveries::Redeliver::Github);
    d
}

/// The event types CoderHelm acts on (the rest are acknowledged and ignored).
pub const HANDLED_EVENTS: &[&str] = &[
    "installation",
    "installation_repositories",
    "issues",
    "issue_comment",
    "pull_request",
    "pull_request_review",
    "pull_request_review_comment",
    "push",
    "check_run",
    "check_suite",
    "status",
    "repository",
    "workflow_run",
    "deployment_status",
    "dependabot_alert",
    "security_advisory",
];

/// Handles one verified GitHub event (from GitHub, or from CoderHelm's relay
/// on a hybrid install) and records the delivery with what happened.
pub(crate) async fn process(
    state: &AppState,
    event_type: &str,
    payload: &Value,
    installation_id: u64,
    d: &mut Delivery,
) -> Result<StatusCode, StatusCode> {
    let started = std::time::Instant::now();
    let (r, pk) = route(state, event_type, payload, installation_id, d).await;
    d.duration_ms = started.elapsed().as_millis() as u64;
    match (&r, d.status) {
        (Err(code), _) => {
            let reason = if code.as_u16() >= 500 {
                "enqueue_failed"
            } else {
                "handler_error"
            };
            d.finish(Status::Failed, "Handling failed", reason);
        }
        (Ok(_), Status::Received) => {
            if HANDLED_EVENTS.contains(&event_type) {
                d.finish(Status::Handled, "Handled", "");
            } else {
                d.finish(Status::Ignored, "Not an event CoderHelm acts on", "");
            }
        }
        _ => {}
    }
    let pk = if pk.is_empty() && super::setup_checks::self_hosted() {
        super::deliveries::UNROUTED.to_string()
    } else {
        pk
    };
    if !pk.is_empty() {
        super::deliveries::save(state, &pk, d).await;
    }
    r
}

/// Asks for the team's open pull requests to be read once, in the background.
async fn ask_for_open_prs(state: &AppState, team: &str, installation_id: u64) {
    let sync = WorkerMessage::PrRecordsSync(common::messages::PrRecordsSyncMessage {
        team_id: team.to_string(),
        installation_id,
    });
    if let Err(e) = send_to_queue(state, &state.config.ticket_queue_url, &sync).await {
        warn!(error = ?e, "Could not ask for the team's open pull requests to be read");
    }
}

/// Routes a verified event; returns the result and the team it went to.
async fn route(
    state: &AppState,
    event_type: &str,
    payload: &Value,
    installation_id: u64,
    d: &mut Delivery,
) -> (Result<StatusCode, StatusCode>, String) {
    // Installation events handle their own team resolution/creation
    if event_type == "installation" || event_type == "installation_repositories" {
        // Nobody has it yet: it joins the team of whoever installed the app,
        // with its repositories, and there is nothing more to handle.
        if resolve_team_by_installation(state, installation_id)
            .await
            .is_none()
        {
            if let Some(team) = super::installation_link::link_for_sender(
                state,
                event_type,
                payload,
                installation_id,
            )
            .await
            {
                ask_for_open_prs(state, &team, installation_id).await;
                d.target = team.clone();
                return (Ok(StatusCode::CREATED), team);
            }
        }
        let r = if event_type == "installation" {
            handle_installation(state, payload, installation_id).await
        } else {
            handle_installation_repos(state, payload, installation_id).await
        };
        let team = resolve_team_by_installation(state, installation_id)
            .await
            .unwrap_or_default();
        // Access granted on GitHub: the runs that waited for it go on by
        // themselves (`run_wake`).
        if let Some(added) = super::run_wake::access_granted(event_type, payload) {
            if !team.is_empty() && r.is_ok() {
                super::run_wake::wake_team(
                    state,
                    &team,
                    common::run_wake::Wake::Access,
                    &added,
                    "GitHub reported the access granted",
                )
                .await;
            }
        }
        // Installed, or repositories added: the team's open pull requests
        // are read once, in the background (`pr_records` in the worker).
        if !team.is_empty()
            && r.is_ok()
            && matches!(
                payload["action"].as_str(),
                Some("created" | "added" | "new_permissions_accepted" | "unsuspend")
            )
        {
            ask_for_open_prs(state, &team, installation_id).await;
        }
        d.target = team.clone();
        return (r, team);
    }

    // For all other events, resolve team_id from the installation
    let team_id = match resolve_team_by_installation(state, installation_id).await {
        Some(tid) => tid,
        None => {
            warn!(
                installation_id,
                event_type, "No team linked to this GitHub installation"
            );
            d.finish(Status::Failed, "No team for this installation", "no_team");
            return (Ok(StatusCode::OK), String::new());
        }
    };
    d.target = team_id.clone();
    // Which GitHub account the team uses, for the hosted Free plan's
    // counters (hosted only; once per instance).
    super::plan_gate::note_account(&team_id, payload).await;
    let team_id = team_id.as_str();
    let delivery_id = d.external_id.clone();
    let r = dispatch(
        state,
        event_type,
        payload,
        installation_id,
        team_id,
        &delivery_id,
    )
    .await;
    (r, team_id.to_string())
}

async fn dispatch(
    state: &AppState,
    event_type: &str,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
    delivery_id: &str,
) -> Result<StatusCode, StatusCode> {
    // People's pushback on a CoderHelm review (a reply, a PR comment, a
    // dismissal, a close over its change request) queues one judgment per PR.
    super::review_lessons::on_webhook(state, event_type, payload, installation_id, team_id).await;

    let r = route_event(
        state,
        event_type,
        payload,
        installation_id,
        team_id,
        delivery_id,
    )
    .await;
    // Activity on a pull request takes CoderHelm's stale label off now.
    super::stale_prs::on_webhook(state, event_type, payload, team_id).await;
    // Every pull request's record follows its events, people's pull
    // requests as much as CoderHelm's (the pull requests view).
    if matches!(
        event_type,
        "pull_request"
            | "pull_request_review"
            | "pull_request_review_comment"
            | "issue_comment"
            | "check_run"
            | "check_suite"
            | "status"
            | "push"
            | "workflow_job"
    ) {
        super::prs::on_webhook(state, team_id, event_type, payload).await;
    }
    // A pull request CoderHelm keeps ready is looked at again.
    super::pr_care::on_webhook(state, team_id, installation_id, event_type, payload).await;
    // The run's check wait follows each check (a start, a hold for an
    // approval, a finish), so it never names a check that has ended.
    if event_type == "check_run" {
        super::run_ci_wait::on_check_run(state, team_id, payload).await;
    }
    // What For you kept of Navigator's stuck work rests on these: read again.
    super::foryou_cache::on_github_event(state, team_id, event_type).await;
    // A plan task's pull request moved: its plan's state follows.
    if matches!(
        event_type,
        "pull_request" | "pull_request_review" | "check_suite"
    ) {
        super::plans::on_pr_event(state, team_id, event_type, payload).await;
    }
    r
}

async fn route_event(
    state: &AppState,
    event_type: &str,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
    delivery_id: &str,
) -> Result<StatusCode, StatusCode> {
    match event_type {
        "issues" => {
            // The tasks people set up to start on a label.
            if let Some(e) = super::auto_tasks::issue_labeled(payload, delivery_id) {
                super::auto_tasks::on_event(state, team_id, e).await;
            }
            handle_issue_event(state, payload, installation_id, team_id).await
        }
        "issue_comment" => handle_issue_comment(state, payload, installation_id, team_id).await,
        "pull_request" => {
            handle_pull_request(state, payload, installation_id, team_id, delivery_id).await
        }
        "pull_request_review" => handle_pr_review(state, payload, installation_id, team_id).await,
        "pull_request_review_comment" => {
            handle_review_comment(state, payload, installation_id, team_id).await
        }
        "pull_request_review_thread" => Ok(StatusCode::OK),
        "push" => handle_push(state, payload, installation_id, team_id).await,
        "check_run" => handle_check_run(state, payload, installation_id, team_id).await,
        "check_suite" => handle_check_suite(state, payload, installation_id, team_id).await,
        "status" => handle_status(state, payload, installation_id, team_id).await,
        "repository" => handle_repository_event(state, payload, installation_id, team_id).await,
        "workflow_run" => handle_workflow_run(state, payload, installation_id, team_id).await,
        // A deploy finished (Navigator): written down, waiting runs read again.
        "deployment_status" => {
            super::course_hooks::on_deploy(state, payload, team_id, event_type).await;
            Ok(StatusCode::OK)
        }
        // Log-only events — acknowledge but no action needed
        "workflow_dispatch" | "workflow_job" => {
            info!(event_type, "Workflow event received — logged");
            Ok(StatusCode::OK)
        }
        "sub_issues" => {
            info!(event_type, "Sub-issue event received — logged");
            Ok(StatusCode::OK)
        }
        "meta" => {
            info!("GitHub App webhook deleted (meta event)");
            Ok(StatusCode::OK)
        }
        "security_advisory" => {
            super::security::on_security_advisory(state, payload, installation_id, team_id).await
        }
        "dependabot_alert" => {
            super::security::on_dependabot_alert(state, payload, installation_id, team_id).await
        }
        _ => {
            info!(event_type, "Ignoring unhandled event type");
            Ok(StatusCode::OK)
        }
    }
}

async fn handle_issue_event(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Result<StatusCode, StatusCode> {
    // A voyage's issue: edits, deletions and an early trigger label are the
    // voyage's (two-way sync); a released item's label goes on below.
    if crate::voyage_api::tickets::on_github_issue(state, team_id, payload).await
        == crate::voyage_api::tickets::Hook::Stop
    {
        return Ok(StatusCode::OK);
    }
    // Trigger on: issue assigned to coderhelm[bot], or labeled "coderhelm".
    // One rule for the trigger and for the failed-run cap, which never
    // blocks a person's retry gesture.
    let retry_gesture = super::trigger_gate::github_retry_gesture(payload);
    if !retry_gesture {
        return Ok(StatusCode::OK);
    }
    let issue = &payload["issue"];
    let repo = &payload["repository"];
    // The issue's assignee as a member: the assignee rule and "Where work
    // runs" read it.
    let assignee_id = super::local_runs::member_of_github_issue(state, team_id, issue).await;

    let message = WorkerMessage::Ticket(TicketMessage {
        team_id: team_id.to_string(),
        installation_id,
        source: TicketSource::Github,
        // The event carries the issue's assignees as they are now.
        route_from: Some(if assignee_id.is_some() {
            common::local_runs::assignee::Settled::Tracker
        } else {
            common::local_runs::assignee::Settled::Nobody
        }),
        assignee_id,
        ticket_id: format!("GH-{}", issue["number"].as_u64().unwrap_or(0)),
        title: issue["title"].as_str().unwrap_or("").to_string(),
        body: issue["body"].as_str().unwrap_or("").to_string(),
        repo_owner: repo["owner"]["login"].as_str().unwrap_or("").to_string(),
        repo_name: repo["name"].as_str().unwrap_or("").to_string(),
        issue_number: issue["number"].as_u64().unwrap_or(0),
        sender: payload["sender"]["login"]
            .as_str()
            .unwrap_or("")
            .to_string(),
        requester: common::requester::Requester::github(
            payload["sender"]["login"].as_str().unwrap_or(""),
        ),
        image_attachments: vec![],
        ticket_type: common::messages::ticket_type_of_github(issue),
        ..Default::default()
    });

    // At the token limit the issue still starts: the worker pauses its run
    // at the start, typed, and it goes on by itself when the month turns or
    // the limit is raised (`token_room`). An issue is never dropped.
    if check_run_budget(state, team_id).await.is_some() {
        info!(team_id, "Token limit reached: the run starts paused");
    }

    // Trigger gate: block while a run is in flight; on a completed latest
    // run, re-trigger only if the issue content changed (re-labeling an
    // edited issue reworks it; re-labeling an unchanged one is a no-op).
    // Failed/needs_input runs no longer block — the old any-run-exists check
    // made GitHub tickets unretriable by re-label. Every issue event that
    // gets here is a person's retry gesture (the label added, or CoderHelm
    // assigned), so it retries a failed issue even past the failed-run cap.
    let ticket_id_str = format!("GH-{}", issue["number"].as_u64().unwrap_or(0));
    let context_hash = common::ticket_context_hash(
        issue["title"].as_str().unwrap_or(""),
        issue["body"].as_str().unwrap_or(""),
        &[],
    );
    let own_repo = format!(
        "{}/{}",
        repo["owner"]["login"].as_str().unwrap_or(""),
        repo["name"].as_str().unwrap_or("")
    );
    match super::trigger_gate::gate_ticket_trigger(
        state,
        team_id,
        &ticket_id_str,
        Some(&context_hash),
        false,
        false,
        Some(&own_repo),
        retry_gesture,
    )
    .await
    {
        super::trigger_gate::TicketGate::Enqueue => {}
        super::trigger_gate::TicketGate::OpenPr(pr) => {
            // The issue's PR is open: the edit is feedback on it, never a
            // second run.
            let note = super::trigger_gate::edit_note(
                &pr,
                issue["title"].as_str().unwrap_or(""),
                issue["body"].as_str().unwrap_or(""),
            );
            info!(ticket_id = %ticket_id_str, pr = pr.pr_number, "Issue edited while its PR is open — sending to that PR");
            let feedback = WorkerMessage::Feedback(crate::models::FeedbackMessage {
                team_id: team_id.to_string(),
                installation_id,
                run_id: pr.run_id.clone(),
                repo_owner: pr.repo_owner.clone(),
                repo_name: pr.repo_name.clone(),
                pr_number: pr.pr_number,
                review_id: 0,
                // An app's edit is this round's alone.
                said: common::standing::is_persons(&payload["sender"])
                    .then(|| {
                        let by = payload["sender"]["login"].as_str().unwrap_or("");
                        common::messages::Said::now(by, &note)
                    })
                    .into_iter()
                    .collect(),
                review_body: note,
                comments: vec![],
                trigger_author: String::new(),
                ..Default::default()
            });
            return send_to_queue(state, &state.config.ticket_queue_url, &feedback).await;
        }
        _ => {
            info!(ticket_id = %ticket_id_str, "Skipping — trigger gate blocked");
            return Ok(StatusCode::OK);
        }
    }

    send_to_queue(state, &state.config.ticket_queue_url, &message).await
}

/// A comment addressed to the reviewer, by any of CoderHelm's names or the
/// link GitHub makes of them, outside quoted text and code, or
/// `/coderhelm …` at the start. One parser for every surface: conversation
/// comments, inline thread replies, review bodies (`common::address`).
pub(crate) use common::address::{
    addressed_text, ask_added_by_edit, parse_ask as parse_reviewer_ask, ReviewerAsk,
};

/// A CoderHelm account (the app's bot user), read from GitHub's structured
/// user type and the app's login. A person whose login happens to contain
/// "coderhelm" is still a person.
pub(crate) fn is_coderhelm_user(user: &Value) -> bool {
    let login = user["login"].as_str().unwrap_or("").to_ascii_lowercase();
    login.contains("coderhelm")
        && (user["type"].as_str() == Some("Bot") || login.ends_with("[bot]"))
}

/// What a reply's words say, for telling two versions of a reply apart:
/// the text without quoted lines and without any address to CoderHelm,
/// lower case, letters and digits only. Adding or removing a mention, a
/// space or punctuation leaves it unchanged.
pub(crate) fn reply_fingerprint(body: &str) -> String {
    use sha2::{Digest, Sha256};
    let text: String = body
        .lines()
        .filter(|l| !l.trim_start().starts_with('>'))
        .collect::<Vec<_>>()
        .join("\n");
    let text = common::address::strip_address(&text)
        .to_ascii_lowercase()
        .replace(common::address::SLASH, " ");
    let key: String = text.chars().filter(|c| c.is_alphanumeric()).collect();
    hex::encode(&Sha256::digest(key.as_bytes())[..6])
}

/// What to do with a `pull_request_review_comment` event, decided from the
/// payload alone. Every way out names its reason, so a reply that isn't
/// handled is never dropped without a log line.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReviewCommentRoute {
    Ignore(&'static str),
    /// A reply in a thread (`root` is the thread's first comment). Handled
    /// in CoderHelm's own threads with or without a mention, and in other
    /// threads only when it addresses CoderHelm (the worker checks whose
    /// thread it is).
    ThreadReply {
        comment_id: u64,
        root: u64,
        ask: Option<ReviewerAsk>,
        fingerprint: String,
    },
    /// A new top-level inline comment that addresses CoderHelm.
    Ask {
        comment_id: u64,
        ask: ReviewerAsk,
    },
}

/// The worker's claim key for a thread reply: the comment and the version
/// of its words. A duplicate delivery, or an edit that only adds a mention,
/// gives the same key and is handled once.
pub(crate) fn thread_reply_key(comment_id: u64, fingerprint: &str) -> String {
    format!("thread#{comment_id}#{fingerprint}")
}

pub(crate) fn route_review_comment(payload: &Value) -> ReviewCommentRoute {
    use ReviewCommentRoute::*;
    let action = payload["action"].as_str().unwrap_or("");
    if action != "created" && action != "edited" {
        return Ignore("not a new or edited comment");
    }
    let c = &payload["comment"];
    if is_coderhelm_user(&c["user"]) {
        return Ignore("CoderHelm's own comment");
    }
    if c["user"]["type"].as_str() == Some("Bot") {
        return Ignore("written by a bot account");
    }
    let body = c["body"].as_str().unwrap_or("");
    if body.trim().is_empty() {
        return Ignore("empty comment");
    }
    let comment_id = c["id"].as_u64().unwrap_or(0);
    if comment_id == 0 {
        return Ignore("no comment id");
    }
    let ask = parse_reviewer_ask(body);
    let root = c["in_reply_to_id"].as_u64().filter(|r| *r != 0);
    let old = payload["changes"]["body"]["from"].as_str();
    match root {
        Some(root) => {
            let fingerprint = reply_fingerprint(body);
            if action == "edited" {
                // An edit counts when it changed what the reply says, or
                // when it added the address (a reply in a person's thread
                // is handled only once it addresses CoderHelm). Each version
                // is handled once: the worker's claim is keyed by the
                // comment and these words, so an edit that only adds a
                // mention to a reply already answered is not answered again.
                let Some(old) = old else {
                    return Ignore("an edit that didn't change the text");
                };
                let words_changed = reply_fingerprint(old) != fingerprint;
                let address_added = ask_added_by_edit(old, body).is_some();
                if !words_changed && !address_added {
                    return Ignore("an edit that didn't change what the reply says");
                }
            }
            ThreadReply {
                comment_id,
                root,
                ask,
                fingerprint,
            }
        }
        None => {
            let ask = if action == "edited" {
                ask_added_by_edit(old.unwrap_or(""), body)
            } else {
                ask
            };
            match ask {
                Some(ask) => Ask { comment_id, ask },
                None => Ignore("a new inline comment that doesn't address CoderHelm"),
            }
        }
    }
}

/// A comment inside an inline review thread (`pull_request_review_comment`).
///
/// On a person's PR: a reply in a thread CoderHelm started (one of its
/// findings) is the author answering it, and is handled with or without a
/// mention: the reviewer acknowledges the answer, settles the finding
/// (resolving the thread when the answer settles it) and re-checks its
/// verdict. A reply in anyone else's thread, or a new inline comment, is
/// handled when it addresses CoderHelm (`@coderhelm re-review` /
/// `@coderhelm <question>`). The answer goes back into that thread. On
/// CoderHelm's own PRs only a re-review ask is handled here; other thread
/// replies there are fix requests, handled by the feedback path
/// (pull_request_review).
async fn handle_review_comment(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Result<StatusCode, StatusCode> {
    let repo = &payload["repository"];
    let owner = repo["owner"]["login"].as_str().unwrap_or("");
    let name = repo["name"].as_str().unwrap_or("");
    let pr = &payload["pull_request"];
    let pr_number = pr["number"].as_u64().unwrap_or(0);
    let commenter = payload["comment"]["user"]["login"].as_str().unwrap_or("");
    let ignored = |reason: &str| {
        info!(
            owner,
            name,
            pr_number,
            commenter,
            action = payload["action"].as_str().unwrap_or(""),
            reason,
            "Reviewer: review comment not handled"
        );
        Ok(StatusCode::OK)
    };
    let route = route_review_comment(payload);
    let (comment_id, ask, thread) = match route {
        ReviewCommentRoute::Ignore(reason) => return ignored(reason),
        ReviewCommentRoute::Ask { comment_id, ask } => (comment_id, Some(ask), None),
        ReviewCommentRoute::ThreadReply {
            comment_id,
            root,
            ask,
            fingerprint,
        } => (comment_id, ask, Some((root, fingerprint))),
    };
    if !may_start_work(
        state,
        team_id,
        installation_id,
        payload,
        &payload["comment"],
        "review thread reply",
    )
    .await
    {
        if ask.is_some() {
            let line = common::review_ack::Ack::new(comment_id, true, false);
            refuse(
                state,
                team_id,
                installation_id,
                owner,
                name,
                pr_number,
                &line,
                common::review_ack::Refusal::NoStanding,
            )
            .await;
        }
        return ignored("the author has no standing in the repository or on the team");
    }
    if let Some(control) = ask
        .as_ref()
        .and_then(|a| a.question.as_deref())
        .and_then(merge_gate::parse_control)
    {
        return super::merge_control::on_comment(
            state,
            team_id,
            installation_id,
            owner,
            name,
            pr_number,
            commenter,
            control,
            super::merge_control::CommentRef::ReviewThread(comment_id),
        )
        .await;
    }
    if ask.as_ref().is_some_and(|a| !a.rereview)
        && super::pr_care::takes(state, team_id, payload, &pr["number"]).await
    {
        return ignored("said to the round that keeps this pull request ready");
    }
    let bot_pr = is_coderhelm_user(&pr["user"])
        || pr["user"]["login"]
            .as_str()
            .unwrap_or("")
            .contains("coderhelm");
    let rereview = ask.as_ref().is_some_and(|a| a.rereview);
    if bot_pr && !rereview {
        return ignored("CoderHelm's own PR: thread replies there go to the fix loop");
    }
    let cfg = load_review_config(state, team_id, owner, name).await?;
    if !cfg.enabled || cfg.killed || pr_number == 0 {
        if ask.is_some() {
            let line = common::review_ack::Ack::new(comment_id, true, false);
            refuse(
                state,
                team_id,
                installation_id,
                owner,
                name,
                pr_number,
                &line,
                common::review_ack::Refusal::ReviewerOff,
            )
            .await;
        }
        return ignored("review is off for this repo");
    }
    if let Some(reason) = check_run_budget(state, team_id).await {
        post_limit_comment(state, installation_id, owner, name, pr_number, &reason).await;
        return ignored("the team's token limit is reached");
    }
    let body = payload["comment"]["body"].as_str().unwrap_or("");
    // A thread reply that isn't a re-review command goes to the worker as
    // a thread reply: it checks whose thread it is and answers there.
    let message = match thread {
        Some((root, fingerprint)) if !rereview => {
            let question = ask
                .as_ref()
                .and_then(|a| a.question.clone())
                .filter(|q| !q.trim().is_empty())
                .unwrap_or_else(|| body.trim().to_string());
            info!(
                owner,
                name,
                pr_number,
                comment_id,
                root,
                mentioned = ask.is_some(),
                "Reviewer: thread reply: review job"
            );
            ReviewMessage {
                team_id: team_id.to_string(),
                installation_id,
                repo_owner: owner.to_string(),
                repo_name: name.to_string(),
                pr_number,
                head_sha: String::new(),
                label: cfg.label,
                question: Some(question),
                trigger: "thread_reply".to_string(),
                // One job per version of the reply's words: a duplicate
                // delivery, or an edit that only adds a mention, is the
                // same job.
                dedup_key: thread_reply_key(comment_id, &fingerprint),
                reply_to_comment_id: Some(comment_id),
                thread_root_id: Some(root),
                mentioned: ask.is_some(),
                requested_by: commenter.to_string(),
                by_person: common::standing::is_persons(&payload["comment"]["user"]),
                // A reply that addressed CoderHelm is a command: seen, then
                // answered. One that didn't may not be for CoderHelm.
                ack: ask
                    .is_some()
                    .then(|| common::review_ack::Ack::new(comment_id, true, false)),
                ..Default::default()
            }
        }
        _ => {
            let Some(ask) = ask else {
                return ignored("not addressed to CoderHelm");
            };
            info!(
                owner,
                name,
                pr_number,
                is_rereview = ask.rereview,
                "Reviewer: thread reply: review job"
            );
            let dedup_key = common::address::ask_key(comment_id, edited_at(payload));
            if ask.rereview {
                record_rereview(state, team_id, owner, name, pr_number, &dedup_key).await;
            }
            ReviewMessage {
                team_id: team_id.to_string(),
                installation_id,
                repo_owner: owner.to_string(),
                repo_name: name.to_string(),
                pr_number,
                head_sha: String::new(),
                label: cfg.label,
                ack: Some(common::review_ack::Ack::new(comment_id, true, ask.rereview)),
                question: ask.question,
                trigger: "reply".to_string(),
                dedup_key,
                reply_to_comment_id: Some(comment_id),
                mentioned: true,
                requested_by: commenter.to_string(),
                by_person: common::standing::is_persons(&payload["comment"]["user"]),
                ..Default::default()
            }
        }
    };
    let head = pr["head"]["sha"].as_str().unwrap_or("");
    send_review_job(state, message, head, 0).await
}

/// True when the comment's author is a bot account, read from GitHub's
/// structured `comment.user.type` field (not the login text).
fn is_bot_comment(payload: &serde_json::Value) -> bool {
    payload["comment"]["user"]["type"].as_str() == Some("Bot")
}

/// Whether the author of a comment or review (`item` is the `comment` or
/// `review` object) may start a run, re-run, review or fix pass. People with
/// standing in the repository may, and so may a person whose GitHub account
/// is linked to a member of this team. Bot accounts are apps the
/// repository's owners installed (CI, other review tools) and keep working
/// as before. Anyone else is ignored, with an info log.
pub(crate) async fn may_start_work(
    state: &AppState,
    team_id: &str,
    installation_id: u64,
    payload: &Value,
    item: &Value,
    surface: &str,
) -> bool {
    if common::standing::shown_by_github(item) {
        return true;
    }
    let association = item["author_association"].as_str().unwrap_or("");
    let login = item["user"]["login"].as_str().unwrap_or("");
    if let Some(github_id) = item["user"]["id"].as_u64() {
        if is_linked_team_member(state, team_id, github_id).await {
            return true;
        }
    }
    // GitHub labels a member who keeps their organization membership private
    // as a CONTRIBUTOR, so ask for the person's own permission on the repo.
    let repo = &payload["repository"];
    let owner = repo["owner"]["login"].as_str().unwrap_or("");
    let name = repo["name"].as_str().unwrap_or("");
    if has_repo_write_access(state, installation_id, owner, name, login).await {
        return true;
    }
    info!(
        team_id,
        login,
        association,
        surface,
        "Ignoring request from a person without standing in the repository"
    );
    false
}

/// A GitHub repository name: letters, digits, `-`, `_` and `.`, never `.` or
/// `..` alone, so it is safe in an API path.
fn valid_repo_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 100
        && name != "."
        && name != ".."
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

/// Does `login` have write, maintain or admin access to `owner/name`? Any
/// failure counts as no (fail closed).
async fn has_repo_write_access(
    state: &AppState,
    installation_id: u64,
    owner: &str,
    name: &str,
    login: &str,
) -> bool {
    use super::merge_control::{gh_get, valid_login};
    if !valid_login(login) || !valid_login(owner) || !valid_repo_name(name) {
        return false;
    }
    let token = match crate::auth::github_app::get_installation_token(state, installation_id).await
    {
        Ok(t) => t,
        Err(e) => {
            warn!(owner, name, error = %e, "Standing: no installation token");
            return false;
        }
    };
    let url =
        format!("https://api.github.com/repos/{owner}/{name}/collaborators/{login}/permission");
    match gh_get(state, &token, &url).await {
        Ok((code, body)) if code < 300 => common::merge_gate::has_write_access(&body),
        Ok((code, _)) => {
            info!(owner, name, login, code, "Standing: no permission answer");
            false
        }
        Err(e) => {
            warn!(owner, name, login, error = %e, "Standing: permission read failed");
            false
        }
    }
}

/// Is this GitHub account linked to a user of `team_id`? A failed read counts
/// as no (fail closed).
async fn is_linked_team_member(state: &AppState, team_id: &str, github_id: u64) -> bool {
    match state
        .dynamo
        .query()
        .table_name(&state.config.users_table_name)
        .index_name("gsi1")
        .key_condition_expression("gsi1pk = :gpk AND gsi1sk = :team")
        .expression_attribute_values(":gpk", attr_s(&format!("GHUSER#{github_id}")))
        .expression_attribute_values(":team", attr_s(team_id))
        .limit(1)
        .send()
        .await
    {
        Ok(r) => !r.items().is_empty(),
        Err(e) => {
            warn!(team_id, github_id, error = %e, "Could not check team membership — treating as not a member");
            false
        }
    }
}

/// The comment quotes something (a `> ` line) and says something of its own.
pub(crate) fn is_quote_reply(body: &str) -> bool {
    let quoted = body.lines().any(|l| {
        let t = l.trim_start();
        t.starts_with('>') && t.trim_start_matches('>').trim().len() >= 8
    });
    let own = addressed_text(body).trim().len() >= 2;
    quoted && own
}

/// A person's PR-conversation comment that quotes text: when the PR is one
/// CoderHelm reviewed, the worker checks whether the quote is from its
/// review or replies and, if so, answers it like a reply in its thread.
async fn handle_quote_reply(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Result<StatusCode, StatusCode> {
    let repo = &payload["repository"];
    let owner = repo["owner"]["login"].as_str().unwrap_or("");
    let name = repo["name"].as_str().unwrap_or("");
    let pr_number = payload["issue"]["number"].as_u64().unwrap_or(0);
    let comment_id = payload["comment"]["id"].as_u64().unwrap_or(0);
    let commenter = payload["comment"]["user"]["login"].as_str().unwrap_or("");
    let ignored = |reason: &str| {
        info!(
            owner,
            name, pr_number, commenter, reason, "Reviewer: quote reply not handled"
        );
        Ok(StatusCode::OK)
    };
    if pr_number == 0 || comment_id == 0 {
        return ignored("no PR or comment id");
    }
    if !super::review_lessons::reviewed_by_coderhelm(state, team_id, owner, name, pr_number).await {
        return ignored("CoderHelm hasn't reviewed this PR");
    }
    if !may_start_work(
        state,
        team_id,
        installation_id,
        payload,
        &payload["comment"],
        "quote reply",
    )
    .await
    {
        return ignored("the author has no standing in the repository or on the team");
    }
    let cfg = load_review_config(state, team_id, owner, name).await?;
    if !cfg.enabled || cfg.killed {
        return ignored("review is off for this repo");
    }
    if check_run_budget(state, team_id).await.is_some() {
        return ignored("the team's token limit is reached");
    }
    let body = payload["comment"]["body"].as_str().unwrap_or("");
    info!(
        owner,
        name, pr_number, comment_id, "Reviewer: quote reply: review job"
    );
    let message = ReviewMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        pr_number,
        head_sha: String::new(),
        label: cfg.label,
        question: Some(body.trim().to_string()),
        trigger: "quote_reply".to_string(),
        dedup_key: format!("quote#{comment_id}#{}", reply_fingerprint(body)),
        requested_by: commenter.to_string(),
        by_person: common::standing::is_persons(&payload["comment"]["user"]),
        ..Default::default()
    };
    send_review_job(state, message, "", 0).await
}

async fn handle_issue_comment(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Result<StatusCode, StatusCode> {
    let action = payload["action"].as_str().unwrap_or("");
    let not_handled = |reason: &str| {
        info!(
            issue = payload["issue"]["number"].as_u64().unwrap_or(0),
            commenter = payload["comment"]["user"]["login"].as_str().unwrap_or(""),
            action,
            reason,
            "Comment not handled"
        );
        Ok(StatusCode::OK)
    };
    if action != "created" && action != "edited" {
        return not_handled("not a new or edited comment");
    }
    // An edit counts only when it adds a command to the reviewer; every
    // other edit is ignored (the original comment was already handled).
    if action == "edited" {
        let old = payload["changes"]["body"]["from"].as_str().unwrap_or("");
        let new = payload["comment"]["body"].as_str().unwrap_or("");
        if ask_added_by_edit(old, new).is_none() {
            return not_handled("an edit that didn't add an ask to CoderHelm");
        }
    }

    // Comments from bot accounts (CI coverage/preview/E2E reports, other apps)
    // are never instructions. They used to reach the feedback fixer as
    // review_id 0 and spawn unbudgeted fix cycles.
    if is_bot_comment(payload) {
        return not_handled("written by a bot account");
    }
    let body = payload["comment"]["body"].as_str().unwrap_or("");
    let commenter = payload["comment"]["user"]["login"].as_str().unwrap_or("");

    // A comment addressed to the bot (any of its names or the link GitHub
    // makes of them, in any case, or "/coderhelm …"). Only CoderHelm's own
    // account is CoderHelm: a person whose login contains the name is a
    // person, and their command counts.
    let from_coderhelm = is_coderhelm_user(&payload["comment"]["user"]);
    let ask = if from_coderhelm {
        None
    } else {
        parse_reviewer_ask(body)
    };

    // `@coderhelm keep open` on any PR: never closed as stale, from its
    // author or someone with write access.
    if payload["issue"]["pull_request"].is_object()
        && ask
            .as_ref()
            .and_then(|a| a.question.as_deref())
            .is_some_and(common::stale_prs::is_keep_open)
    {
        let repo = &payload["repository"];
        return super::stale_prs::on_keep_open_comment(
            state,
            team_id,
            installation_id,
            repo["owner"]["login"].as_str().unwrap_or(""),
            repo["name"].as_str().unwrap_or(""),
            &payload["issue"],
            commenter,
            payload["comment"]["id"].as_u64().unwrap_or(0),
        )
        .await;
    }

    // `@coderhelm keep this ready` / `@coderhelm stop` on any PR
    // (`common::pr_care`): only from someone with write access.
    if payload["issue"]["pull_request"].is_object() {
        let body = payload["comment"]["body"].as_str().unwrap_or("");
        let said = match &ask {
            Some(a) => a.question.as_deref(),
            // "stop" by itself needs no mention while CoderHelm is on it.
            None => body.trim().eq_ignore_ascii_case("stop").then_some(body),
        };
        if let Some(said) = said {
            if let Some(done) =
                super::pr_care::on_comment(state, team_id, installation_id, payload, said).await
            {
                return done;
            }
        }
    }

    // `@coderhelm stop auto-merge` / `@coderhelm resume auto-merge` on any PR
    // (people's and CoderHelm's own): only from someone with write access.
    if payload["issue"]["pull_request"].is_object() {
        if let Some(control) = ask
            .as_ref()
            .and_then(|a| a.question.as_deref())
            .and_then(merge_gate::parse_control)
        {
            let repo = &payload["repository"];
            return super::merge_control::on_comment(
                state,
                team_id,
                installation_id,
                repo["owner"]["login"].as_str().unwrap_or(""),
                repo["name"].as_str().unwrap_or(""),
                payload["issue"]["number"].as_u64().unwrap_or(0),
                commenter,
                control,
                super::merge_control::CommentRef::Issue(
                    payload["comment"]["id"].as_u64().unwrap_or(0),
                ),
            )
            .await;
        }
    }

    // Only a comment on CoderHelm's own PR, or one addressed to CoderHelm,
    // can start work (a run, a review, a fix pass). Such a comment counts
    // only from a person with standing in the repository or on the team.
    let on_bot_pr = payload["issue"]["pull_request"].is_object()
        && payload["issue"]["user"]["login"]
            .as_str()
            .unwrap_or("")
            .contains("coderhelm")
        && !from_coderhelm;
    let addressed = ask.is_some();
    if !on_bot_pr && !addressed {
        // A person writing on an issue a run is working on is talking to
        // that run, mention or not (an answer to its questions).
        if super::ticket_comments::on_github_issue_comment(state, payload, installation_id, team_id)
            .await
        {
            return Ok(StatusCode::OK);
        }
        // A person quoting CoderHelm's review in the PR conversation (GitHub's
        // "Quote reply") is answering it, mention or not.
        if action == "created"
            && is_quote_reply(body)
            && payload["issue"]["pull_request"].is_object()
        {
            return handle_quote_reply(state, payload, installation_id, team_id).await;
        }
        info!(
            commenter,
            issue = payload["issue"]["number"].as_u64().unwrap_or(0),
            reason = "not on CoderHelm's PR, not addressed to it and not quoting it",
            "Comment not handled"
        );
        return Ok(StatusCode::OK);
    }
    if !may_start_work(
        state,
        team_id,
        installation_id,
        payload,
        &payload["comment"],
        "comment",
    )
    .await
    {
        // A command from someone who may not ask is told why, once; other
        // conversation on CoderHelm's PR is left alone.
        if ask.is_some() {
            refuse_comment(
                state,
                team_id,
                installation_id,
                payload,
                common::review_ack::Refusal::NoStanding,
            )
            .await;
        }
        return Ok(StatusCode::OK);
    }

    // One it handed over with a question: the words are the answer.
    if payload["issue"]["pull_request"].is_object() {
        if let Some(said) = ask
            .as_ref()
            .filter(|a| !a.rereview && !a.bare)
            .and_then(|a| a.question.as_deref())
        {
            if super::pr_care::on_answer(state, team_id, installation_id, payload, said).await {
                see_comment(state, installation_id, payload).await;
                return Ok(StatusCode::OK);
            }
        }
    }

    // On a pull request CoderHelm keeps ready, what a person says to it is
    // work for the round that is on it (`pr_care::on_webhook` asks for the
    // next look), never answered a second time here.
    if payload["issue"]["pull_request"].is_object()
        && ask.as_ref().is_some_and(|a| !a.rereview)
        && super::pr_care::takes(state, team_id, payload, &payload["issue"]["number"]).await
    {
        see_comment(state, installation_id, payload).await;
        return Ok(StatusCode::OK);
    }

    // On a PR CoderHelm opened, every person's comment reaches it. One that
    // addresses CoderHelm (`@coderhelm …`) goes to the reviewer when review is
    // on for the repo: a model reads what it asks for there (another look,
    // the approval, a question, a fix) and a fix request continues to the fix
    // loop, which answers the person on the PR. Other conversation goes
    // straight to the fix loop, as before.
    if payload["issue"]["pull_request"].is_object() {
        let pr_user = payload["issue"]["user"]["login"].as_str().unwrap_or("");
        let bot_pr = pr_user.contains("coderhelm") && !from_coderhelm;
        // Work a round left held or unfinished on CoderHelm's own PR comes
        // first (common::held_work): a bare mention resumes it, and words
        // are read by the model told about it. Only an explicit review
        // command skips the lookup.
        let outstanding = match &ask {
            Some(a) if bot_pr && !(a.rereview && !a.bare) => {
                let repo = &payload["repository"];
                outstanding_work(
                    state,
                    team_id,
                    installation_id,
                    repo["owner"]["login"].as_str().unwrap_or(""),
                    repo["name"].as_str().unwrap_or(""),
                    payload["issue"]["number"].as_u64().unwrap_or(0),
                )
                .await
            }
            _ => None,
        };
        if let (true, Some(a)) = (bot_pr, &ask) {
            let route = common::held_work::mention_route(
                a.bare,
                a.rereview && !a.bare,
                outstanding.is_some(),
            );
            info!(
                issue = payload["issue"]["number"].as_u64().unwrap_or(0),
                commenter,
                route = ?route,
                outstanding = outstanding.is_some(),
                "Mention on CoderHelm's own PR classified"
            );
            if let (common::held_work::MentionRoute::ResumeWork, Some((run_id, work))) =
                (route, &outstanding)
            {
                see_comment(state, installation_id, payload).await;
                return resume_outstanding(state, payload, installation_id, team_id, run_id, work)
                    .await;
            }
        }
        let review_takes_ask = if bot_pr && ask.is_some() {
            let repo = &payload["repository"];
            let cfg = load_review_config(
                state,
                team_id,
                repo["owner"]["login"].as_str().unwrap_or(""),
                repo["name"].as_str().unwrap_or(""),
            )
            .await?;
            cfg.enabled && !cfg.killed
        } else {
            false
        };
        if bot_pr && !review_takes_ask {
            let repo = &payload["repository"];
            let owner = repo["owner"]["login"].as_str().unwrap_or("");
            let name = repo["name"].as_str().unwrap_or("");
            let pr_number = payload["issue"]["number"].as_u64().unwrap_or(0);

            // The answer to CoderHelm's one question on a PR closed without
            // a reason: it goes to the lessons, never to the fix loop.
            if payload["issue"]["state"].as_str() == Some("closed") {
                if let Some(item) =
                    lookup_run_item_by_pr(state, team_id, owner, name, pr_number).await
                {
                    if awaits_close_reason(&item) {
                        let lesson = WorkerMessage::Lesson(crate::models::LessonMessage {
                            team_id: team_id.to_string(),
                            installation_id,
                            run_id: common::paged::run_id_of(&item).unwrap_or_default(),
                            repo_owner: owner.to_string(),
                            repo_name: name.to_string(),
                            pr_number,
                            trigger: common::run_status::CLOSE_REASON_TRIGGER.to_string(),
                            ..Default::default()
                        });
                        if let Err(e) =
                            send_to_queue(state, &state.config.ticket_queue_url, &lesson).await
                        {
                            warn!(pr_number, status = ?e, "Could not queue the close reason's lesson");
                        }
                        return Ok(StatusCode::OK);
                    }
                }
            }

            let run_id = lookup_run_by_pr(state, team_id, owner, name, pr_number).await;
            if run_id.is_empty() {
                warn!(pr_number, "No run found for PR comment — skipping");
                return Ok(StatusCode::OK);
            }

            // Write event for resume flow
            write_run_event(
                state,
                team_id,
                &run_id,
                "pr_comment",
                &serde_json::json!({
                    "commenter": commenter,
                    "body": body,
                    "pr_number": pr_number,
                }),
            )
            .await;

            // The comment is part of the run's conversation too, beside
            // what people said on the run page, the CLI or their editor.
            let kept = if ask.is_some() {
                let user = &payload["comment"]["user"];
                super::run_messages::keep_pr_comment(state, team_id, &run_id, user, body).await
            } else {
                super::run_messages::keep_pr_request(
                    state,
                    (team_id, &run_id),
                    &payload["comment"]["user"],
                    body,
                    &format!("pr-comment-{}", payload["comment"]["id"]),
                    payload["comment"]["created_at"].as_str().unwrap_or(""),
                )
                .await
            };

            info!(pr_number, commenter, "PR comment: feedback queue");
            let message = WorkerMessage::Feedback(FeedbackMessage {
                team_id: team_id.to_string(),
                installation_id,
                run_id,
                repo_owner: owner.to_string(),
                repo_name: name.to_string(),
                pr_number,
                review_id: 0,
                review_body: body.to_string(),
                comments: vec![],
                // A person who addressed CoderHelm gets a reply on the PR;
                // other conversation is applied without a reply to each remark.
                trigger_author: if ask.is_some() {
                    commenter.to_string()
                } else {
                    String::new()
                },
                asked: kept.into_iter().collect(),
                ..Default::default()
            });
            // Budget gate — the review-feedback path checks this, but the comment
            // path didn't, letting over-limit teams keep spending via PR comments.
            if check_run_budget(state, team_id).await.is_some() {
                info!(team_id, "PR comment feedback skipped — token limit reached");
                return Ok(StatusCode::OK);
            }
            // A person's command is seen before its work is queued.
            if ask.is_some() {
                see_comment(state, installation_id, payload).await;
            }
            return send_to_queue(state, &state.config.feedback_queue_url, &message).await;
        }

        // Reviewer reply-handling: on a PR the reviewer covers, a human addressing
        // the bot ("@coderhelm re-review" or "@coderhelm <question>") re-runs the
        // review or answers the question — instead of opening a brand-new ticket.
        // Requires an explicit mention/command so unrelated PR chatter never fires.
        if let Some(ask) = ask {
            let repo = &payload["repository"];
            let owner = repo["owner"]["login"].as_str().unwrap_or("");
            let name = repo["name"].as_str().unwrap_or("");
            let pr_number = payload["issue"]["number"].as_u64().unwrap_or(0);
            let cfg = load_review_config(state, team_id, owner, name).await?;
            if cfg.enabled && !cfg.killed && pr_number != 0 {
                if let Some(reason) = check_run_budget(state, team_id).await {
                    post_limit_comment(state, installation_id, owner, name, pr_number, &reason)
                        .await;
                    return Ok(StatusCode::OK);
                }
                // Re-review → fresh verdict; anything else → a question the reviewer
                // answers. Empty head_sha makes the worker resolve the PR's current
                // head, so a reply always targets the latest code.
                let is_rereview = ask.rereview;
                let question = ask.question;
                info!(
                    owner,
                    name, pr_number, is_rereview, "Reviewer: reply: review job"
                );
                // Idempotency key = this comment's id. A webhook GitHub delivers
                // more than once (at-least-once) carries the SAME comment id, so
                // the worker runs the review exactly once; a genuinely new
                // `@coderhelm re-review` comment has a new id and re-runs, and
                // an edit that made the comment a command has its own key.
                let comment_id = payload["comment"]["id"].as_u64().unwrap_or(0);
                let dedup_key = common::address::ask_key(comment_id, edited_at(payload));
                if is_rereview {
                    record_rereview(state, team_id, owner, name, pr_number, &dedup_key).await;
                }
                let message = ReviewMessage {
                    team_id: team_id.to_string(),
                    installation_id,
                    repo_owner: owner.to_string(),
                    repo_name: name.to_string(),
                    pr_number,
                    head_sha: String::new(),
                    label: cfg.label,
                    question,
                    trigger: "reply".to_string(),
                    dedup_key,
                    reply_to_comment_id: None,
                    requested_by: commenter.to_string(),
                    by_person: common::standing::is_persons(&payload["comment"]["user"]),
                    outstanding_work: outstanding.as_ref().map(|(_, w)| w.note()),
                    // Seen (👀) before it is queued, answered (🚀) when the
                    // review posts.
                    ack: Some(common::review_ack::Ack::new(comment_id, false, is_rereview)),
                    ..Default::default()
                };
                return send_review_job(state, message, "", 0).await;
            } else {
                info!(
                    owner,
                    name,
                    pr_number,
                    "Reviewer: @coderhelm reply refused — review is off for this repo"
                );
                refuse_comment(
                    state,
                    team_id,
                    installation_id,
                    payload,
                    common::review_ack::Refusal::ReviewerOff,
                )
                .await;
            }
            return Ok(StatusCode::OK);
        }
    }

    // Trigger on a comment addressed to CoderHelm (issues or non-bot PRs).
    if ask.is_none() {
        return Ok(StatusCode::OK);
    }
    if super::ticket_comments::on_plan_that_waits(state, payload, installation_id, team_id).await {
        see_comment(state, installation_id, payload).await;
        return Ok(StatusCode::OK);
    }

    let issue = &payload["issue"];
    let repo = &payload["repository"];
    let sender = payload["sender"]["login"].as_str().unwrap_or("");
    let own_repo = format!(
        "{}/{}",
        repo["owner"]["login"].as_str().unwrap_or(""),
        repo["name"].as_str().unwrap_or("")
    );
    let ended_on_merge = super::trigger_gate::github_issue_ended_on_merge(
        state,
        team_id,
        &format!("GH-{}", issue["number"].as_u64().unwrap_or(0)),
        &own_repo,
    )
    .await;
    let (after_merge, person_direction) = command_after_merge(ended_on_merge, sender, body);
    // The comment's event carries the issue's assignees as they are now.
    let assignee_id = super::local_runs::member_of_github_issue(state, team_id, issue).await;

    let message = WorkerMessage::Ticket(TicketMessage {
        team_id: team_id.to_string(),
        installation_id,
        source: TicketSource::Github,
        route_from: Some(if assignee_id.is_some() {
            common::local_runs::assignee::Settled::Tracker
        } else {
            common::local_runs::assignee::Settled::Nobody
        }),
        assignee_id,
        ticket_id: format!("GH-{}", issue["number"].as_u64().unwrap_or(0)),
        title: issue["title"].as_str().unwrap_or("").to_string(),
        body: issue["body"].as_str().unwrap_or("").to_string(),
        repo_owner: repo["owner"]["login"].as_str().unwrap_or("").to_string(),
        repo_name: repo["name"].as_str().unwrap_or("").to_string(),
        issue_number: issue["number"].as_u64().unwrap_or(0),
        sender: payload["sender"]["login"]
            .as_str()
            .unwrap_or("")
            .to_string(),
        requester: common::requester::Requester::github(
            payload["sender"]["login"].as_str().unwrap_or(""),
        ),
        image_attachments: vec![],
        ticket_type: common::messages::ticket_type_of_github(issue),
        after_merge,
        person_direction,
        ..Default::default()
    });

    // At the token limit the issue still starts: the worker pauses its run
    // at the start, typed, and it goes on by itself when the month turns or
    // the limit is raised (`token_room`). An issue is never dropped.
    if check_run_budget(state, team_id).await.is_some() {
        info!(team_id, "Token limit reached: the run starts paused");
    }

    // Explicit human command: skip the content-hash check but still block
    // while a run is in flight — a repeated "/coderhelm" comment used to
    // enqueue a duplicate run with no dedup at all.
    let ticket_id_str = format!("GH-{}", issue["number"].as_u64().unwrap_or(0));
    if matches!(
        super::trigger_gate::gate_ticket_trigger(
            state,
            team_id,
            &ticket_id_str,
            None,
            true,
            false,
            Some(&own_repo),
            false,
        )
        .await,
        super::trigger_gate::TicketGate::SkipInFlight
            | super::trigger_gate::TicketGate::WithPerson(_)
    ) {
        // No second run: the run in flight gets the comment (kept,
        // acknowledged, read at its next step), and so does one its person
        // has.
        let kept = super::ticket_comments::on_github_issue_comment(
            state,
            payload,
            installation_id,
            team_id,
        )
        .await;
        info!(ticket_id = %ticket_id_str, kept, "Run already in flight — the comment goes to it, no second run");
        return Ok(StatusCode::OK);
    }

    // A person's command is seen before its run is queued.
    see_comment(state, installation_id, payload).await;
    send_to_queue(state, &state.config.ticket_queue_url, &message).await
}

/// When GitHub stamped an `edited` comment's edit (`None` for a new one).
fn edited_at(payload: &Value) -> Option<&str> {
    (payload["action"].as_str() == Some("edited"))
        .then(|| payload["comment"]["updated_at"].as_str())
        .flatten()
}

/// How long acknowledging a command may hold its webhook up.
const ACK_BUDGET_SECS: u64 = 4;

/// The installation's reaction calls; `None` without a token.
async fn reaction_calls(
    state: &AppState,
    installation_id: u64,
) -> Option<common::review_ack::TokenReactions<'_>> {
    match crate::auth::github_app::get_installation_token(state, installation_id).await {
        Ok(token) => Some(common::review_ack::TokenReactions {
            http: &state.http,
            token,
        }),
        Err(e) => {
            warn!(installation_id, error = %e, "No installation token to acknowledge a command");
            None
        }
    }
}

/// 👀 on a person's accepted command, before its work is queued; the ack
/// carries the reaction's id so the answer can swap it. Bounded, so a slow
/// GitHub never holds the webhook up, and never stops the work.
pub(crate) async fn acknowledge(
    state: &AppState,
    installation_id: u64,
    owner: &str,
    name: &str,
    ack: &mut common::review_ack::Ack,
) {
    if ack.comment_id == 0 || owner.is_empty() || name.is_empty() {
        return;
    }
    let Some(calls) = reaction_calls(state, installation_id).await else {
        return;
    };
    let seen = tokio::time::timeout(
        std::time::Duration::from_secs(ACK_BUDGET_SECS),
        common::review_ack::see(&calls, owner, name, ack),
    )
    .await;
    if seen.is_err() {
        warn!(
            owner,
            name,
            comment = ack.comment_id,
            "Acknowledging the command took too long; its work goes on"
        );
    }
}

/// 👀 on the conversation comment of `payload`: a command whose work is not
/// a review (a run, a fix round).
async fn see_comment(state: &AppState, installation_id: u64, payload: &Value) {
    let repo = &payload["repository"];
    let mut ack =
        common::review_ack::Ack::new(payload["comment"]["id"].as_u64().unwrap_or(0), false, false);
    acknowledge(
        state,
        installation_id,
        repo["owner"]["login"].as_str().unwrap_or(""),
        repo["name"].as_str().unwrap_or(""),
        &mut ack,
    )
    .await;
}

/// The one short reply to a refused command, said once per comment (a
/// repeat delivery or an edit doesn't say it again), in the pull request's
/// or issue's conversation.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn refuse(
    state: &AppState,
    team_id: &str,
    installation_id: u64,
    owner: &str,
    name: &str,
    number: u64,
    ack: &common::review_ack::Ack,
    why: common::review_ack::Refusal,
) {
    use common::review_ack as ra;
    if ack.comment_id == 0 || number == 0 || owner.is_empty() || name.is_empty() {
        return;
    }
    let once = common::claim::claim(
        &state.dynamo,
        &state.config.settings_table_name,
        team_id,
        &ra::refusal_sk(owner, name, ack),
        ra::REFUSAL_TTL_SECS,
    )
    .await;
    if once == common::claim::Claim::Held {
        return;
    }
    let token = match crate::auth::github_app::get_installation_token(state, installation_id).await
    {
        Ok(t) => t,
        Err(e) => {
            warn!(owner, name, number, error = %e, "No installation token to answer a refused command");
            return;
        }
    };
    let line = ra::refusal_line(why);
    info!(owner, name, number, comment = ack.comment_id, why = ?why, "Command refused: said why");
    // Through the conversation layer, as every reply to a person is.
    let facts = common::reply_compose::Facts::default()
        .github_pr(&format!("{owner}/{name}"), number, "", "open")
        .gate(format!(
            "A person's command to CoderHelm was refused: {line}"
        ));
    let say = common::conversation::Say::reply_all("command-refused", line.to_string());
    if let Err(e) = Box::pin(super::conversation::reply_github(
        state, team_id, &token, owner, name, number, say, &facts,
    ))
    .await
    {
        warn!(owner, name, number, error = %e, "Could not answer a refused command");
    }
}

/// [`refuse`] for the conversation comment of an `issue_comment` payload.
async fn refuse_comment(
    state: &AppState,
    team_id: &str,
    installation_id: u64,
    payload: &Value,
    why: common::review_ack::Refusal,
) {
    let repo = &payload["repository"];
    let ack =
        common::review_ack::Ack::new(payload["comment"]["id"].as_u64().unwrap_or(0), false, false);
    refuse(
        state,
        team_id,
        installation_id,
        repo["owner"]["login"].as_str().unwrap_or(""),
        repo["name"].as_str().unwrap_or(""),
        payload["issue"]["number"].as_u64().unwrap_or(0),
        &ack,
        why,
    )
    .await;
}

/// What an `@coderhelm` / `/coderhelm` command on a GitHub issue carries
/// when the issue's last run ended on a merge (it merged, or the
/// merged-ticket check ended it: `common::merged_ticket`): a person asking
/// for the work anyway
/// (`after_merge`), with their words as the run's direction
/// ("author: words"). Otherwise neither.
fn command_after_merge(
    ended_on_merge: bool,
    sender: &str,
    comment: &str,
) -> (bool, Option<String>) {
    if !ended_on_merge {
        return (false, None);
    }
    (true, Some(format!("{sender}: {}", comment.trim())))
}

/// The run's work on its own PR that a round left held or unfinished
/// (common::held_work): the unfinished round on the run record, else a WIP
/// branch ahead of the PR (a round held before the record kept held
/// rounds). Only for a run that finished with its PR open; while a run
/// works, its WIP branch is the round in progress.
async fn outstanding_work(
    state: &AppState,
    team_id: &str,
    installation_id: u64,
    owner: &str,
    name: &str,
    pr_number: u64,
) -> Option<(String, common::held_work::Outstanding)> {
    if owner.is_empty() || name.is_empty() || pr_number == 0 {
        return None;
    }
    let item = lookup_run_item_by_pr(state, team_id, owner, name, pr_number).await?;
    let status = item.get("status").and_then(|v| v.as_s().ok())?;
    if !common::run_round::may_resume(status, pr_number, true) {
        return None;
    }
    let run_id = common::paged::run_id_of(&item)?;
    if let Some(work) = common::run_round::Incomplete::from_item(&item)
        .as_ref()
        .and_then(common::held_work::Outstanding::from_incomplete)
    {
        return Some((run_id, work));
    }
    let branch = item.get("branch").and_then(|v| v.as_s().ok())?;
    if branch.is_empty() {
        return None;
    }
    let wip = common::run_round::wip_branch(branch);
    let token = match crate::auth::github_app::get_installation_token(state, installation_id).await
    {
        Ok(t) => t,
        Err(e) => {
            warn!(pr_number, "Could not read the PR's WIP branch: {e}");
            return None;
        }
    };
    let url = format!("https://api.github.com/repos/{owner}/{name}/compare/{branch}...{wip}");
    match super::merge_control::gh_get(state, &token, &url).await {
        Ok((200, compare)) => {
            common::held_work::Outstanding::from_wip_compare(&wip, &compare).map(|w| (run_id, w))
        }
        // No WIP branch: nothing held.
        Ok(_) => None,
        Err(e) => {
            warn!(pr_number, "Could not read the PR's WIP branch: {e}");
            None
        }
    }
}

/// A mention on CoderHelm's own PR while a round's work waits unlanded:
/// the fix loop resumes that round (checks again on its WIP, then lands it)
/// and tells the person what it is doing, through the channel the requester
/// allowed. Never a review.
async fn resume_outstanding(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
    run_id: &str,
    work: &common::held_work::Outstanding,
) -> Result<StatusCode, StatusCode> {
    let repo = &payload["repository"];
    let owner = repo["owner"]["login"].as_str().unwrap_or("");
    let name = repo["name"].as_str().unwrap_or("");
    let pr_number = payload["issue"]["number"].as_u64().unwrap_or(0);
    let commenter = payload["comment"]["user"]["login"].as_str().unwrap_or("");
    let body = payload["comment"]["body"].as_str().unwrap_or("");
    if check_run_budget(state, team_id).await.is_some() {
        info!(
            team_id,
            pr_number, "Held work not resumed — token limit reached"
        );
        return Ok(StatusCode::OK);
    }
    write_run_event(
        state,
        team_id,
        run_id,
        "pr_comment",
        &serde_json::json!({
            "commenter": commenter,
            "body": body,
            "pr_number": pr_number,
        }),
    )
    .await;
    info!(
        pr_number,
        run_id,
        commenter,
        held = work.held,
        wip_branch = %work.wip_branch,
        "Mention on CoderHelm's PR: resuming its outstanding round"
    );
    let message = WorkerMessage::Feedback(FeedbackMessage {
        team_id: team_id.to_string(),
        installation_id,
        run_id: run_id.to_string(),
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        pr_number,
        review_id: 0,
        review_body: body.to_string(),
        comments: vec![],
        trigger_author: commenter.to_string(),
        ..Default::default()
    });
    send_to_queue(state, &state.config.feedback_queue_url, &message).await
}

/// The job key for a press of GitHub's "Re-request review": GitHub's id for
/// this delivery (`X-GitHub-Delivery`, the same on a redelivery of the same
/// event and new on every press) and who was requested. A second press on
/// the same commit is a new ask with its own verdict; a redelivery is not.
/// Without a delivery id, the moment GitHub stamped on the pull request
/// for this request stands in for it.
pub(crate) fn rerequest_key(delivery_id: &str, payload: &Value) -> String {
    let reviewer = payload["requested_reviewer"]["id"]
        .as_u64()
        .map(|id| id.to_string())
        .or_else(|| {
            payload["requested_reviewer"]["login"]
                .as_str()
                .map(String::from)
        })
        .unwrap_or_default();
    let delivery = delivery_id.trim();
    if !delivery.is_empty() {
        return format!("rerequest#{delivery}#{reviewer}");
    }
    let pr = &payload["pull_request"];
    format!(
        "rerequest#{}#{}#{reviewer}",
        pr["head"]["sha"].as_str().unwrap_or(""),
        pr["updated_at"].as_str().unwrap_or("")
    )
}

/// Track PR merges for CoderHelm branches — updates run status to "merged".
/// The worker message that has a team's runs waiting on another change read
/// the pull request of `payload` again, for an event that moves it (a
/// close, merged or not, or a reopen). `None` for any other action.
pub fn change_wait_check(action: &str, payload: &Value, team_id: &str) -> Option<WorkerMessage> {
    if !common::change_wait::event_moves_change(action) {
        return None;
    }
    Some(WorkerMessage::ChangeWaitCheck(
        common::messages::ChangeWaitCheckMessage {
            team_id: team_id.to_string(),
            repo: payload["repository"]["full_name"]
                .as_str()
                .unwrap_or("")
                .to_string(),
            pr: payload["pull_request"]["number"].as_u64().unwrap_or(0),
        },
    ))
}

pub(super) async fn handle_pull_request(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
    delivery_id: &str,
) -> Result<StatusCode, StatusCode> {
    let action = payload["action"].as_str().unwrap_or("");

    // A public repository's pull request text changed (opened, edited, a
    // push): the customer details guard reads it again and sets its check.
    if guards_customer_details(payload) {
        queue_customer_guard(state, payload, installation_id, team_id).await;
    }

    // The simulator proof's label was added, or a pull request carrying it was
    // pushed to: it runs now, not at the next look.
    if action == "labeled" || action == "synchronize" {
        super::expo_proof::on_pull_request(state, payload, installation_id, team_id).await;
    }

    // A security fix's pull request closed or reopened (CoderHelm's, or a
    // bot's it adopted): its findings follow at once, before any return
    // below. The worker's sweep catches a delivery that never arrives.
    if action == "closed" || action == "reopened" {
        super::security::on_pull_request(state, payload, installation_id, team_id).await;
    }

    // Reviewer agent triggers (opt-in, off by default per repo):
    //  - people's PRs: the review label added, or a new commit on a labeled PR;
    //    with the repo's trigger set to every pull request, any PR opened,
    //    reopened, marked ready or pushed to (`pr_event_asks_review`).
    //  - CoderHelm's own PRs: the label its PR maker adds at creation (it
    //    can't self-approve, so review_pr posts a COMMENT review).
    // Native "Re-request review" button. GitHub fires `pull_request/review_requested`
    // with the reviewer being re-requested. Treat it like an explicit "@coderhelm
    // re-review": if CoderHelm is the requested reviewer and the repo is enabled,
    // enqueue a fresh review of the CURRENT head (empty head_sha → the worker
    // resolves it), bypassing the label/draft/dedup gates since it's a deliberate ask.
    if action == "review_requested" {
        let reviewer = payload["requested_reviewer"]["login"]
            .as_str()
            .unwrap_or("");
        if !reviewer.contains("coderhelm") {
            return Ok(StatusCode::OK);
        }
        let repo = &payload["repository"];
        let owner = repo["owner"]["login"].as_str().unwrap_or("");
        let name = repo["name"].as_str().unwrap_or("");
        let pr_number = payload["pull_request"]["number"].as_u64().unwrap_or(0);
        let cfg = load_review_config(state, team_id, owner, name).await?;
        if !cfg.enabled || cfg.killed || pr_number == 0 {
            return Ok(StatusCode::OK);
        }
        if let Some(reason) = check_run_budget(state, team_id).await {
            post_limit_comment(state, installation_id, owner, name, pr_number, &reason).await;
            return Ok(StatusCode::OK);
        }
        info!(
            owner,
            name, pr_number, "Reviewer: native re-request review: review job"
        );
        // Every press is its own ask and gets its own verdict; only a
        // redelivery of the same event is the same job.
        let key = rerequest_key(delivery_id, payload);
        record_rereview(state, team_id, owner, name, pr_number, &key).await;
        let message = ReviewMessage {
            team_id: team_id.to_string(),
            installation_id,
            repo_owner: owner.to_string(),
            repo_name: name.to_string(),
            pr_number,
            head_sha: String::new(),
            label: cfg.label,
            question: None,
            trigger: "rerequest".to_string(),
            dedup_key: key,
            reply_to_comment_id: None,
            requested_by: String::new(),
            ..Default::default()
        };
        let head = payload["pull_request"]["head"]["sha"]
            .as_str()
            .unwrap_or("");
        return send_review_job(state, message, head, 0).await;
    }

    // Navigator: a merge of any pull request is written down against the
    // tickets it finished, first, so the waiting runs read it below.
    if action == "closed" && payload["pull_request"]["merged"].as_bool() == Some(true) {
        super::course_hooks::on_merge(state, payload, team_id).await;
        super::auto_tasks::on_merge(state, team_id, payload).await;
    }

    // Runs waiting on this change read it again at once
    // (`common::change_wait`): a merge resumes them, a close stops them for
    // a person, and a reopen takes a run that close stopped back to waiting.
    // Before the returns below, since a reopen goes on to the review
    // triggers. The worker's 15-minute sweep is the backstop.
    if let Some(check) = change_wait_check(action, payload, team_id) {
        if let Err(e) = send_to_queue(state, &state.config.ticket_queue_url, &check).await {
            warn!(error = ?e, "Could not ask waiting runs to read their change again");
        }
    }

    // Anyone's pull request into the default branch, watched once it is in
    // production where the repository asks for it.
    super::after_deploy::on_pull_request(state, action, payload, installation_id, team_id).await;

    // The scorecard: one of CoderHelm's pull requests opened or reopened.
    if action == "opened" || action == "reopened" {
        super::scorecard::on_pull_request(state, team_id, payload, action, None).await;
    }
    if action == "reopened" {
        open_again(state, team_id, payload).await;
    }

    if action == "labeled"
        || action == "synchronize"
        || action == "opened"
        || action == "reopened"
        || action == "ready_for_review"
    {
        if action == "ready_for_review" {
            // A gate held only because the PR was a draft moves on now.
            let repo = &payload["repository"];
            let pr = &payload["pull_request"];
            rearm_gate(
                state,
                team_id,
                installation_id,
                repo["owner"]["login"].as_str().unwrap_or(""),
                repo["name"].as_str().unwrap_or(""),
                pr["number"].as_u64().unwrap_or(0),
                pr["head"]["sha"].as_str().unwrap_or(""),
                merge_gate::wakes_on_review,
                "marked ready for review",
            )
            .await?;
        }
        if let Some(reason) = tidy_reason("pull_request", action, false) {
            queue_review_tidy(state, payload, installation_id, team_id, reason, "").await;
        }
        return handle_review_trigger(state, payload, installation_id, team_id, action).await;
    }

    // An edit of the description alone never starts a review: the next
    // review a push or a person's ask starts reads the description as it is
    // then. Reviewing every edit paid for a full review of an unchanged
    // commit, most often for CoderHelm's own description rewrites.
    if action == "edited" {
        info!(
            pr = payload["pull_request"]["number"].as_u64().unwrap_or(0),
            "Pull request edited — a description edit is not a review trigger"
        );
        return Ok(StatusCode::OK);
    }

    let merged = payload["pull_request"]["merged"].as_bool().unwrap_or(false);
    if action != "closed" {
        return Ok(StatusCode::OK);
    }
    // CoderHelm's revert of a merged pull request merged
    // (`deploy_revert::branch`): a voyage item it undid reopens.
    if merged {
        if let Some(original) = reverted_pr(
            payload["pull_request"]["head"]["ref"]
                .as_str()
                .unwrap_or(""),
        ) {
            let repo = payload["repository"]["full_name"].as_str().unwrap_or("");
            crate::voyage_api::run::nudge(
                state,
                team_id,
                "reverted",
                "",
                &format!("pr:{repo}#{original}"),
            )
            .await;
        }
    }
    // A merge: the open pull requests based on its branch move to its base
    // (the worker reads the pull request and the repository's setting).
    if let Some(m) = stack_merged_message(payload, installation_id, team_id, merged) {
        if let Err(e) = send_to_queue(
            state,
            &state.config.ticket_queue_url,
            &WorkerMessage::StackMerged(m),
        )
        .await
        {
            warn!(error = ?e, "Could not ask to move the pull requests stacked on a merged one");
        }
    }
    // CoderHelm's review bodies on it become one line each, its resolved
    // threads hidden (any pull request it reviewed, not only its own).
    if let Some(reason) = tidy_reason("pull_request", action, merged) {
        queue_review_tidy(state, payload, installation_id, team_id, reason, "").await;
    }
    // A Tests setup pull request: record it and check the workflow again.
    super::tests_setup::on_pr_closed(state, payload, installation_id, team_id, merged).await;

    // The PR's merge gate, whatever it waited on, records the close here
    // (any PR, not only CoderHelm's). Only a gate polling CI reads the PR
    // again on its own; one waiting on approvals, a failing check, a stop
    // or a conflict has nothing left that wakes it once a person or the
    // merge queue merges, so it stayed "waiting" with auto-merge armed.
    {
        let repo = &payload["repository"];
        let pr_number = payload["pull_request"]["number"].as_u64().unwrap_or(0);
        if pr_number != 0 {
            if let Some((gate_merged, merged_by)) =
                merge_gate::closed_outcome(&payload["pull_request"])
            {
                if let Err(e) = merge_gate::finish_closed(
                    &state.dynamo,
                    &state.config.settings_table_name,
                    team_id,
                    repo["owner"]["login"].as_str().unwrap_or(""),
                    repo["name"].as_str().unwrap_or(""),
                    pr_number,
                    gate_merged,
                    &merged_by,
                )
                .await
                {
                    warn!(pr_number, error = %e, "Could not record the merge gate's PR as closed");
                }
            }
            // Merged with CoderHelm's request for changes on it: the flagged
            // lines left as they were, or fixed first (the outcome log),
            // read from what changed since each block's head.
            if merged {
                record_blocks_at_merge(state, payload, installation_id, team_id, pr_number).await;
            }
        }
    }

    // A merged revert of one of CoderHelm's pull requests (any author) is a
    // strong signal against that change.
    if merged {
        record_revert(state, payload, team_id, installation_id).await;
    }

    // The rest is for CoderHelm's own runs; every pull request's record
    // (people's too) was written in `dispatch` (`prs::on_webhook`).
    let pr_user = payload["pull_request"]["user"]["login"]
        .as_str()
        .unwrap_or("");
    let pr_number = payload["pull_request"]["number"].as_u64().unwrap_or(0);
    let repo = &payload["repository"];
    let owner = repo["owner"]["login"].as_str().unwrap_or("");
    let name = repo["name"].as_str().unwrap_or("");
    if !pr_user.contains("coderhelm") {
        // A person's PR CoderHelm reviewed: what became of each review
        // comment (a Nit or a Suggestion on an approval as much as a
        // blocker) is the reviewer's outcome.
        if pr_number != 0 {
            queue_review_outcome(state, team_id, installation_id, owner, name, pr_number).await;
        }
        return Ok(StatusCode::OK);
    }

    if pr_number == 0 {
        return Ok(StatusCode::OK);
    }

    // The repository's guide pull request (lessons CoderHelm proposed for
    // the guide file): the worker settles its lessons. It is not code work,
    // so it is neither scored nor counted on the scorecard.
    if common::guide::is_guide_branch(
        payload["pull_request"]["head"]["ref"]
            .as_str()
            .unwrap_or(""),
    ) {
        super::scorecard::queue_guide_closed(
            state,
            team_id,
            installation_id,
            owner,
            name,
            pr_number,
        )
        .await;
        return Ok(StatusCode::OK);
    }

    // Commits people pushed on top of CoderHelm's: none means it merged as
    // CoderHelm wrote it. Counted once here, for the scorecard and the run.
    let merged_human_commits = if merged {
        count_human_commits(state, installation_id, owner, name, pr_number).await
    } else {
        None
    };
    super::scorecard::on_pull_request(state, team_id, payload, "closed", merged_human_commits)
        .await;

    // The run that opened this PR: its own PR, or one of a multi-repo run's.
    let found = lookup_run_item_by_pr(state, team_id, owner, name, pr_number).await;
    if found.is_none() {
        // CoderHelm's PR with no run behind it (opened by hand from the
        // app, or its record expired): its review comments still count.
        queue_review_outcome(state, team_id, installation_id, owner, name, pr_number).await;
    }
    // A multi-repo run's other PR: its own outcome goes on its entry in
    // `prs`; the run's status and outcome follow the PR its record names.
    let is_primary = found
        .as_ref()
        .is_some_and(|i| common::run_prs::is_primary(i, &format!("{owner}/{name}"), pr_number));
    if let Some(item) = found.as_ref().filter(|_| !is_primary) {
        record_secondary_pr_outcome(state, team_id, item, owner, name, pr_number, merged).await;
    }
    if let Some(item) = found.as_ref() {
        // A fix PR from a log finding: its follow-up card.
        super::log_findings::on_fix_pr_closed(
            state,
            team_id,
            item,
            owner,
            name,
            pr_number,
            payload["pull_request"]["html_url"].as_str().unwrap_or(""),
            merged,
        )
        .await;
        let run_id = item
            .get("run_id")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default();

        if !run_id.is_empty() && is_primary {
            crate::routes::local_runs::handed::pull_closed(state, team_id, &run_id).await;
        }
        if !run_id.is_empty() && !merged {
            // Closed without merging: the run keeps its status; analytics
            // record the outcome so merge rate counts it honestly.
            let pr = &payload["pull_request"];
            if is_primary {
                let _ = state
                .dynamo
                .update_item()
                .table_name(&state.config.runs_table_name)
                .key("team_id", attr_s(team_id))
                .key("run_id", attr_s(&run_id))
                .update_expression("SET pr_outcome = :o, pr_closed_at = :c, pr_opened_at = :op REMOVE local_ended_round")
                .expression_attribute_values(":o", attr_s("closed"))
                .expression_attribute_values(":c", attr_s(pr["closed_at"].as_str().unwrap_or("")))
                .expression_attribute_values(":op", attr_s(pr["created_at"].as_str().unwrap_or("")))
                .send()
                .await
                .map_err(|e| error!(team_id, run_id, pr_number, error = %e, "Could not record the closed PR on the run"));
            }
            info!(
                team_id,
                run_id, pr_number, "PR closed without merging — outcome recorded"
            );
            // Learn from it: the worker reads the ticket, the plan's findings
            // and what people wrote, and records a lesson for the repository
            // when the fix belonged outside the code; when nobody said why,
            // it asks once. A PR CoderHelm closed itself (superseded, the fix
            // belonged elsewhere) already says why.
            let closed_by_us = is_own_actor(&payload["sender"]);
            let lesson = WorkerMessage::Lesson(crate::models::LessonMessage {
                team_id: team_id.to_string(),
                installation_id,
                run_id: run_id.clone(),
                repo_owner: owner.to_string(),
                repo_name: name.to_string(),
                pr_number,
                trigger: "pr_closed".to_string(),
                ..Default::default()
            });
            if closed_by_us {
                info!(
                    team_id,
                    run_id, pr_number, "CoderHelm closed its own PR — no lesson to ask for"
                );
            } else if let Err(e) =
                send_to_queue(state, &state.config.ticket_queue_url, &lesson).await
            {
                warn!(team_id, run_id, pr_number, status = ?e, "Could not queue the closed PR's lesson");
            }
            queue_reward_outcome(
                state,
                team_id,
                installation_id,
                &run_id,
                owner,
                name,
                pr_number,
            )
            .await;
            return Ok(StatusCode::OK);
        }
        if !run_id.is_empty() && !is_primary {
            // A multi-repo run's other PR merged: scored like any other; the
            // run's status follows the PR its record names.
            queue_reward_outcome(
                state,
                team_id,
                installation_id,
                &run_id,
                owner,
                name,
                pr_number,
            )
            .await;
        } else if !run_id.is_empty() {
            let now = chrono::Utc::now().to_rfc3339();
            let pr = &payload["pull_request"];
            let human_commits = merged_human_commits;
            let run_status = item
                .get("status")
                .and_then(|v| v.as_s().ok())
                .map(String::as_str)
                .unwrap_or("");
            let mut update = state
                .dynamo
                .update_item()
                .table_name(&state.config.runs_table_name)
                .key("team_id", attr_s(team_id))
                .key("run_id", attr_s(&run_id))
                .expression_attribute_values(":t", attr_s(&now))
                .expression_attribute_values(":o", attr_s("merged"))
                .expression_attribute_values(
                    ":ma",
                    attr_s(pr["merged_at"].as_str().unwrap_or(&now)),
                )
                .expression_attribute_values(":op", attr_s(pr["created_at"].as_str().unwrap_or("")))
                .expression_attribute_values(
                    ":mb",
                    attr_s(pr["merged_by"]["login"].as_str().unwrap_or("")),
                );
            let mut expr =
                "SET updated_at = :t, pr_outcome = :o, merged_at = :ma, pr_opened_at = :op, merged_by = :mb"
                    .to_string();
            // The merge commit, so an alert naming it can be tied to this run.
            if let Some(sha) = pr["merge_commit_sha"].as_str().filter(|s| !s.is_empty()) {
                expr.push_str(", merge_commit_sha = :mcs");
                update = update.expression_attribute_values(":mcs", attr_s(sha));
            }
            // A run a person closed stays closed; the merge is still recorded
            // (analytics count it as merged through `pr_outcome`).
            if merge_sets_status(run_status) {
                // Done: merged, with its pull request (`common::run_ending`).
                let ending = common::run_ending::gate(
                    &run_id,
                    &common::run_ending::delivered(
                        common::run_status::MERGED,
                        pr["number"].as_u64().unwrap_or(0),
                        pr["html_url"].as_str().unwrap_or(""),
                    ),
                );
                expr.push_str(", #status = :s, status_run_id = :sri, #run_ending = :run_ending");
                update = update
                    .expression_attribute_names("#status", "status")
                    .expression_attribute_names("#run_ending", common::run_ending::FIELD_ENDING)
                    .expression_attribute_values(":s", ending.status_attr())
                    .expression_attribute_values(
                        ":sri",
                        common::run_ending::Write::sri_attr(&ending),
                    )
                    .expression_attribute_values(
                        ":run_ending",
                        ending.ending().cloned().unwrap_or_else(|| attr_s("")),
                    );
            }
            if let Some(n) = human_commits {
                expr.push_str(", human_commits = :hc");
                update = update.expression_attribute_values(":hc", attr_n(n));
            }
            // A round its machine never took is over with the pull request.
            expr.push_str(" REMOVE local_ended_round");
            if let Err(e) = update.update_expression(expr).send().await {
                error!(team_id, run_id, pr_number, error = %e, "Could not record the merge on the run");
            } else {
                info!(team_id, run_id, pr_number, "PR merged — run status updated");
            }
            queue_reward_outcome(
                state,
                team_id,
                installation_id,
                &run_id,
                owner,
                name,
                pr_number,
            )
            .await;

            // ── Plan task dependency continuation ──
            // If this run's ticket came from a plan task, start the tasks
            // waiting on it.
            if let Err(e) = trigger_plan_dependents(state, team_id, item).await {
                warn!(
                    team_id,
                    run_id,
                    error = %e,
                    "Failed to check plan task dependents"
                );
            }
            // A voyage item merged: the voyage moves on.
            if !common::plan_dependents::MergedRun::from_item(item)
                .plan_id
                .is_empty()
            {
                crate::voyage_api::run::nudge(state, team_id, "", "", "").await;
            }
        }
    }

    Ok(StatusCode::OK)
}

/// Whether a webhook's sender is CoderHelm itself (its app or bot user).
fn is_own_actor(sender: &Value) -> bool {
    sender["login"]
        .as_str()
        .is_some_and(|l| l.to_ascii_lowercase().contains("coderhelm"))
}

/// Whether CoderHelm asked why this run's PR was closed and nobody has
/// answered yet.
fn awaits_close_reason(item: &common::paged::Item) -> bool {
    item.contains_key("close_asked_at") && !item.contains_key("close_answered_at")
}

/// A multi-repo run's PR that isn't the one its record names closed: its
/// entry in `prs` gets the outcome, and it is scored and learned from like
/// any other (with its own repository and number).
#[allow(clippy::too_many_arguments)]
async fn record_secondary_pr_outcome(
    state: &AppState,
    team_id: &str,
    item: &common::paged::Item,
    owner: &str,
    name: &str,
    pr_number: u64,
    merged: bool,
) {
    let Some(run_id) = common::paged::run_id_of(item) else {
        return;
    };
    let prs = common::run_prs::from_item(item);
    if let Some(i) = common::run_prs::position(&prs, &format!("{owner}/{name}"), pr_number) {
        if item.contains_key(common::run_prs::FIELD) {
            let outcome = if merged { "merged" } else { "closed" };
            if let Err(e) = state
                .dynamo
                .update_item()
                .table_name(&state.config.runs_table_name)
                .key("team_id", attr_s(team_id))
                .key("run_id", attr_s(&run_id))
                .update_expression(format!("SET prs[{i}].outcome = :o, updated_at = :t"))
                .expression_attribute_values(":o", attr_s(outcome))
                .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
                .send()
                .await
            {
                warn!(team_id, run_id, pr_number, error = %e, "Could not record the PR's outcome on its run");
            }
        }
    }
    info!(
        team_id,
        run_id, pr_number, merged, "A multi-repo run's other PR closed"
    );
}

/// Hands a closed CoderHelm pull request to the worker to score (merged as
/// written or edited, closed, time to merge, CI rounds, comments left open).
async fn queue_reward_outcome(
    state: &AppState,
    team_id: &str,
    installation_id: u64,
    run_id: &str,
    owner: &str,
    name: &str,
    pr_number: u64,
) {
    let msg = WorkerMessage::RewardOutcome(common::rewards::RewardOutcomeMessage {
        team_id: team_id.to_string(),
        installation_id,
        run_id: run_id.to_string(),
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        pr_number,
        ..Default::default()
    });
    if let Err(e) = send_to_queue(state, &state.config.ticket_queue_url, &msg).await {
        warn!(team_id, run_id, pr_number, status = ?e, "Could not queue the PR's reward outcome");
    }
}

/// Hands a closed PR CoderHelm reviewed (and didn't write, or has no run
/// for) to the worker, to record what became of each review comment. Only
/// PRs with a CoderHelm review record are queued.
async fn queue_review_outcome(
    state: &AppState,
    team_id: &str,
    installation_id: u64,
    owner: &str,
    name: &str,
    pr_number: u64,
) {
    if !super::review_lessons::reviewed_by_coderhelm(state, team_id, owner, name, pr_number).await {
        return;
    }
    let msg = WorkerMessage::RewardOutcome(common::rewards::RewardOutcomeMessage {
        team_id: team_id.to_string(),
        installation_id,
        run_id: String::new(),
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        pr_number,
        review_only: true,
        ..Default::default()
    });
    match send_to_queue(state, &state.config.ticket_queue_url, &msg).await {
        Ok(_) => info!(
            team_id,
            owner, name, pr_number, "Reviewed PR closed: review outcome queued"
        ),
        Err(e) => {
            warn!(team_id, pr_number, status = ?e, "Could not queue the reviewed PR's outcome")
        }
    }
}

/// A merged PR's open blocks in the outcome log: for each block's head, the
/// files changed between it and the merged head decide whether the flagged
/// lines were fixed or merged as they were. Without the compare every block
/// with a later commit read as fixed.
async fn record_blocks_at_merge(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
    pr_number: u64,
) {
    let repo = &payload["repository"];
    let owner = repo["owner"]["login"].as_str().unwrap_or("");
    let name = repo["name"].as_str().unwrap_or("");
    let full = format!("{owner}/{name}");
    let merge_head = payload["pull_request"]["head"]["sha"]
        .as_str()
        .unwrap_or("");
    let table = &state.config.settings_table_name;
    let heads =
        common::decision_log::open_block_heads(&state.dynamo, table, team_id, &full, pr_number)
            .await;
    if heads.is_empty() {
        return;
    }
    let mut changed: std::collections::HashMap<String, Vec<String>> = Default::default();
    for h in heads.iter().filter(|h| h.as_str() != merge_head).take(3) {
        if let Some(files) =
            changed_files_between(state, installation_id, owner, name, h, merge_head).await
        {
            changed.insert(h.clone(), files);
        }
    }
    let n = common::decision_log::on_merged_by_head(
        &state.dynamo,
        table,
        team_id,
        &full,
        pr_number,
        merge_head,
        &changed,
    )
    .await;
    info!(team_id, repo = %full, pr_number, blocks = n, "Merge outcome recorded on the PR's blocks");
}

/// The files changed between two commits, from GitHub's compare. `None`
/// when GitHub couldn't be asked.
async fn changed_files_between(
    state: &AppState,
    installation_id: u64,
    owner: &str,
    name: &str,
    base: &str,
    head: &str,
) -> Option<Vec<String>> {
    if base.is_empty() || head.is_empty() {
        return None;
    }
    let token = crate::auth::github_app::get_installation_token(state, installation_id)
        .await
        .ok()?;
    let url = format!("https://api.github.com/repos/{owner}/{name}/compare/{base}...{head}");
    let v: Value = state
        .http
        .get(&url)
        .header("Authorization", format!("Bearer {token}"))
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "Coderhelm-bot")
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?
        .json()
        .await
        .ok()?;
    Some(compare_files(&v))
}

/// The file names of a GitHub compare.
pub(crate) fn compare_files(v: &Value) -> Vec<String> {
    v["files"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|f| f["filename"].as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn reward_store(state: &AppState) -> common::rewards::store::Store {
    common::rewards::store::Store::new(&state.dynamo, &state.config.settings_table_name)
}

/// A re-review ask on a PR CoderHelm reviewed, as a reward signal (weight 0
/// by default: recorded and shown, scored only if the team chooses).
pub(crate) async fn record_rereview(
    state: &AppState,
    team_id: &str,
    owner: &str,
    name: &str,
    pr_number: u64,
    dedup: &str,
) {
    let ev = common::rewards::RewardEvent::new(
        team_id,
        common::rewards::RewardKind::RereviewRequested,
        common::rewards::event::AGENT_REVIEWER,
        &chrono::Utc::now().to_rfc3339(),
        &format!("rereview#{owner}/{name}#{dedup}"),
    )
    .with_repo(&format!("{owner}/{name}"), pr_number)
    .with_detail(&format!("Re-review asked on PR #{pr_number}"))
    .with_source("webhook:github");
    if let Err(e) = reward_store(state).record(&ev).await {
        warn!(error = %e, "Could not record the re-review ask");
    }
}

/// When a merged pull request is GitHub's revert of one of CoderHelm's,
/// records that change as reverted.
async fn record_revert(state: &AppState, payload: &Value, team_id: &str, installation_id: u64) {
    let pr = &payload["pull_request"];
    let repo = &payload["repository"];
    let owner = repo["owner"]["login"].as_str().unwrap_or("");
    let name = repo["name"].as_str().unwrap_or("");
    let full = format!("{owner}/{name}");
    let Some(target) = common::rewards::mapping::revert_target(
        pr["title"].as_str().unwrap_or(""),
        pr["body"].as_str().unwrap_or(""),
        &full,
    ) else {
        return;
    };
    let Some(run) = lookup_run_item_by_pr(state, team_id, owner, name, target).await else {
        return; // not one of CoderHelm's
    };
    let Some(run_id) = common::paged::run_id_of(&run) else {
        return;
    };
    let run_s = |k: &str| {
        run.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let at = pr["merged_at"]
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| chrono::Utc::now().to_rfc3339());
    let mut ev = common::rewards::RewardEvent::new(
        team_id,
        common::rewards::RewardKind::PrReverted,
        common::rewards::event::AGENT_CODER,
        &at,
        &format!("reverted#{full}#{target}"),
    )
    .with_repo(&full, target)
    .with_detail(&format!(
        "PR #{target} was reverted by #{}",
        pr["number"].as_u64().unwrap_or(0)
    ))
    .with_source("webhook:pull_request");
    ev.run_id = run_id.clone();
    // The area and the coder arm the reverted run's own outcome was scored
    // under: the revert counts for the area's lesson and against that arm.
    ev.area = run_s("reward_area");
    if bandit_arm_ok(&run_s("prompt_variant")) {
        ev.variant = run_s("prompt_variant");
    }
    ev.prompt_version = common::rewards::bandit::CODER_PROMPT_VERSION.to_string();
    // Why, in the words of whoever reverted it (the revert's description
    // without the lines GitHub writes itself); else the revert's title.
    let reason = common::scorecard::revert_reason(pr["body"].as_str().unwrap_or(""));
    let title = pr["title"].as_str().unwrap_or("").trim().to_string();
    if !reason.is_empty() {
        ev.notes = vec![reason.clone()];
    } else if !title.is_empty() {
        ev.notes = vec![common::truncate_str(&title, 200).to_string()];
    }
    let reverted = super::scorecard::Reverted {
        owner: owner.to_string(),
        name: name.to_string(),
        pr: target,
        at,
        by: format!("#{}", pr["number"].as_u64().unwrap_or(0)),
        reason,
    };
    note_reverted(state, team_id, installation_id, &run_id, &ev, &reverted).await;
}

/// Records one of CoderHelm's merged changes as reverted: the reward event
/// (once per reverted pull request), the scorecard, and the lesson.
async fn note_reverted(
    state: &AppState,
    team_id: &str,
    installation_id: u64,
    run_id: &str,
    ev: &common::rewards::RewardEvent,
    reverted: &super::scorecard::Reverted,
) {
    super::scorecard::on_revert_pr(state, team_id, reverted).await;
    match reward_store(state).record(ev).await {
        Err(e) => warn!(error = %e, "Could not record the revert"),
        // A redelivery, or the revert pull request and its merge commit
        // both naming it: learned from once.
        Ok(false) => {}
        Ok(true) => {
            info!(
                team_id,
                repo = %format!("{}/{}", reverted.owner, reverted.name),
                pr = reverted.pr,
                by = %reverted.by,
                "A CoderHelm change was reverted"
            );
            super::scorecard::queue_revert_lesson(
                state,
                team_id,
                installation_id,
                run_id,
                reverted,
            )
            .await;
        }
    }
}

/// A push with commits that revert the merge commit of CoderHelm's pull
/// requests (`git revert`, pushed or merged without GitHub's revert
/// button): each is recorded as reverted, with the reason in the message.
async fn record_revert_commits(
    state: &AppState,
    team_id: &str,
    installation_id: u64,
    reverted: &[super::scorecard::Reverted],
) {
    for r in reverted {
        let Some(run) = lookup_run_item_by_pr(state, team_id, &r.owner, &r.name, r.pr).await else {
            continue;
        };
        let Some(run_id) = common::paged::run_id_of(&run) else {
            continue;
        };
        let run_s = |k: &str| {
            run.get(k)
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default()
        };
        let full = format!("{}/{}", r.owner, r.name);
        let mut ev = common::rewards::RewardEvent::new(
            team_id,
            common::rewards::RewardKind::PrReverted,
            common::rewards::event::AGENT_CODER,
            &r.at,
            // The same signal as GitHub's revert pull request for it.
            &format!("reverted#{full}#{}", r.pr),
        )
        .with_repo(&full, r.pr)
        .with_detail(&format!("PR #{} was reverted by {}", r.pr, r.by))
        .with_source("webhook:push");
        ev.run_id = run_id.clone();
        ev.area = run_s("reward_area");
        if bandit_arm_ok(&run_s("prompt_variant")) {
            ev.variant = run_s("prompt_variant");
        }
        ev.prompt_version = common::rewards::bandit::CODER_PROMPT_VERSION.to_string();
        if !r.reason.is_empty() {
            ev.notes = vec![r.reason.clone()];
        }
        note_reverted(state, team_id, installation_id, &run_id, &ev, r).await;
    }
}

/// One of the coder's prompt variants.
fn bandit_arm_ok(arm: &str) -> bool {
    common::rewards::bandit::arm(common::rewards::event::AGENT_CODER, arm).is_some()
}

/// Counts people's commits on a merged pull request. `None` when GitHub
/// couldn't be asked, so analytics leave the run out rather than guess.
async fn count_human_commits(
    state: &AppState,
    installation_id: u64,
    owner: &str,
    name: &str,
    pr_number: u64,
) -> Option<u64> {
    let token = crate::auth::github_app::get_installation_token(state, installation_id)
        .await
        .ok()?;
    let url = format!(
        "https://api.github.com/repos/{owner}/{name}/pulls/{pr_number}/commits?per_page=100"
    );
    let commits: Vec<Value> = state
        .http
        .get(&url)
        .header("Authorization", format!("Bearer {token}"))
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "Coderhelm-bot")
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?
        .json()
        .await
        .ok()?;
    Some(human_commit_count(&commits))
}

async fn handle_pr_review(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Result<StatusCode, StatusCode> {
    let action = payload["action"].as_str().unwrap_or("");
    let repo = &payload["repository"];
    let owner = repo["owner"]["login"].as_str().unwrap_or("");
    let name = repo["name"].as_str().unwrap_or("");
    let pr = &payload["pull_request"];
    let pr_number = pr["number"].as_u64().unwrap_or(0);
    let pr_head = pr["head"]["sha"].as_str().unwrap_or("");

    // A dismissal — of CoderHelm's approval or of a person's — withdraws a
    // key. Re-evaluate the gate at once, so it never merges on a withdrawn
    // key and its status comment says so (fail closed).
    if action == "dismissed" {
        // A person dismissing CoderHelm's request for changes says the block
        // wasn't needed (the outcome log).
        let reviewer = &payload["review"]["user"];
        if reviewer["type"].as_str() == Some("Bot")
            && payload["sender"]["type"].as_str() != Some("Bot")
        {
            common::decision_log::on_review_dismissed(
                &state.dynamo,
                &state.config.settings_table_name,
                team_id,
                &format!("{owner}/{name}"),
                pr_number,
            )
            .await;
        }
        rearm_gate(
            state,
            team_id,
            installation_id,
            owner,
            name,
            pr_number,
            pr_head,
            merge_gate::wakes_on_review,
            "review dismissed",
        )
        .await?;
        return Ok(StatusCode::OK);
    }
    if action != "submitted" {
        return Ok(StatusCode::OK);
    }

    let review_state = payload["review"]["state"].as_str().unwrap_or("");

    // Ignore reviews submitted by the bot itself — its APPROVE verdict already
    // armed the gate at review time (review_pr → run_on_approve).
    let reviewer = payload["review"]["user"]["login"].as_str().unwrap_or("");
    if reviewer.contains("coderhelm") {
        return Ok(StatusCode::OK);
    }

    // The scorecard: a person's review of one of CoderHelm's pull requests
    // (a request for changes is a review round, an approval ends them).
    super::scorecard::on_review(state, team_id, payload).await;

    // A person's request for changes (or a comment) can withdraw the person
    // key: wake a gate already armed on this head so it re-reads the reviews.
    // Waiting on people never polls; these events are what move it.
    if review_state != "approved" {
        rearm_gate(
            state,
            team_id,
            installation_id,
            owner,
            name,
            pr_number,
            pr_head,
            merge_gate::wakes_on_review,
            "review submitted",
        )
        .await?;
    }

    // A human APPROVED review is the second key for armed auto-merge. Re-arm the
    // gate so an approval that arrives AFTER the bot review still triggers the
    // merge — the review-time arming only had the bot's own key. This applies to
    // human PRs too, not just bot PRs. The worker's await_merge gate remains the
    // sole authority on whether auto_merge is on, both keys are present, and every
    // CI check is green before it merges (it waits for pending checks like a
    // staging deploy and never merges on failing CI). Here we only gate on the
    // repo having review enabled, so approvals on non-review repos are ignored.
    if review_state == "approved" {
        let cfg = load_review_config(state, team_id, owner, name).await?;
        let head_sha = pr["head"]["sha"].as_str().unwrap_or("").to_string();
        let base_branch = pr["base"]["ref"].as_str().unwrap_or("").to_string();
        if cfg.enabled && !cfg.killed && pr_number != 0 && !head_sha.is_empty() {
            let self_authored = pr["user"]["login"]
                .as_str()
                .unwrap_or("")
                .contains("coderhelm");
            info!(
                owner,
                name, pr_number, "Human approval — arming auto-merge gate"
            );
            let message = WorkerMessage::AwaitMerge(AwaitMergeMessage {
                team_id: team_id.to_string(),
                installation_id,
                repo_owner: owner.to_string(),
                repo_name: name.to_string(),
                pr_number,
                head_sha,
                base_branch,
                self_authored,
                attempts: 0,
                chain_id: String::new(),
                error_retries: 0,
                wake: String::new(),
            });
            // A lost arming is a lost merge: a failed enqueue fails the
            // delivery so GitHub shows it and can redeliver.
            return send_to_queue(state, &state.config.ticket_queue_url, &message).await;
        }
        return Ok(StatusCode::OK);
    }

    // Feedback loop: act on "changes_requested" or "commented" reviews (covers
    // formal change-request reviews and standalone single-line comments / thread
    // replies). This path is bot-PR only.
    if review_state != "changes_requested" && review_state != "commented" {
        return Ok(StatusCode::OK);
    }
    let pr_user = pr["user"]["login"].as_str().unwrap_or("");
    if !pr_user.contains("coderhelm") {
        // A review body that addresses the reviewer on a person's PR is the
        // same ask as a comment: one command surface for every comment type.
        let body = payload["review"]["body"].as_str().unwrap_or("");
        let review_id = payload["review"]["id"].as_u64().unwrap_or(0);
        if let Some(ask) = parse_reviewer_ask(body) {
            if !may_start_work(
                state,
                team_id,
                installation_id,
                payload,
                &payload["review"],
                "review",
            )
            .await
            {
                return Ok(StatusCode::OK);
            }
            let cfg = load_review_config(state, team_id, owner, name).await?;
            if cfg.enabled && !cfg.killed && pr_number != 0 && review_id != 0 {
                if let Some(reason) = check_run_budget(state, team_id).await {
                    post_limit_comment(state, installation_id, owner, name, pr_number, &reason)
                        .await;
                    return Ok(StatusCode::OK);
                }
                info!(
                    owner,
                    name,
                    pr_number,
                    is_rereview = ask.rereview,
                    "Reviewer: review body: review job"
                );
                if ask.rereview {
                    record_rereview(
                        state,
                        team_id,
                        owner,
                        name,
                        pr_number,
                        &format!("review#{review_id}"),
                    )
                    .await;
                }
                let message = ReviewMessage {
                    team_id: team_id.to_string(),
                    installation_id,
                    repo_owner: owner.to_string(),
                    repo_name: name.to_string(),
                    pr_number,
                    head_sha: String::new(),
                    label: cfg.label,
                    question: ask.question,
                    trigger: "reply".to_string(),
                    dedup_key: format!("review#{review_id}"),
                    reply_to_comment_id: None,
                    requested_by: reviewer.to_string(),
                    by_person: common::standing::is_persons(&payload["review"]["user"]),
                    ..Default::default()
                };
                let head = payload["pull_request"]["head"]["sha"]
                    .as_str()
                    .unwrap_or("");
                return send_review_job(state, message, head, 0).await;
            }
        }
        return Ok(StatusCode::OK);
    }

    // A review on CoderHelm's own PR starts a fix pass.
    if !may_start_work(
        state,
        team_id,
        installation_id,
        payload,
        &payload["review"],
        "review",
    )
    .await
    {
        return Ok(StatusCode::OK);
    }
    if let Some(reason) = check_run_budget(state, team_id).await {
        info!(team_id, "PR review skipped — token limit reached");
        post_limit_comment(state, installation_id, owner, name, pr_number, &reason).await;
        return Ok(StatusCode::OK);
    }

    let run_id = lookup_run_by_pr(state, team_id, owner, name, pr_number).await;
    if run_id.is_empty() {
        warn!(pr_number, "No run found for PR — skipping feedback");
        return Ok(StatusCode::OK);
    }

    // Write event to events table for the resume flow
    let review_body = payload["review"]["body"].as_str().unwrap_or("").to_string();
    let review_id = payload["review"]["id"].as_u64().unwrap_or(0);
    write_run_event(
        state,
        team_id,
        &run_id,
        "pr_review",
        &serde_json::json!({
            "review_state": review_state,
            "reviewer": reviewer,
            "review_id": review_id,
            "review_body": review_body,
            "pr_number": pr_number,
        }),
    )
    .await;

    let kept = super::run_messages::keep_pr_request(
        state,
        (team_id, &run_id),
        &payload["review"]["user"],
        &review_body,
        &format!("review-{review_id}"),
        payload["review"]["submitted_at"].as_str().unwrap_or(""),
    )
    .await;

    // Also send to feedback queue for immediate processing
    let message = WorkerMessage::Feedback(FeedbackMessage {
        team_id: team_id.to_string(),
        installation_id,
        run_id,
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        pr_number,
        review_id,
        // A review with a written body is addressed to CoderHelm on its own
        // PR: the fix loop answers it on the PR when there is no inline
        // thread to answer in.
        trigger_author: if review_body.trim().is_empty() {
            String::new()
        } else {
            reviewer.to_string()
        },
        review_body,
        comments: vec![],
        asked: kept.into_iter().collect(),
        ..Default::default()
    });

    send_to_queue(state, &state.config.feedback_queue_url, &message).await
}

/// Re-arm an existing merge gate for this PR from its stored record, when the
/// record is bound to `head_sha` and its state passes `wake`. No record,
/// another head, or a state `wake` rejects: nothing to do. A failed read or
/// enqueue is returned as 500 so GitHub shows the failed delivery and can
/// redeliver it.
#[allow(clippy::too_many_arguments)]
async fn rearm_gate(
    state: &AppState,
    team_id: &str,
    installation_id: u64,
    owner: &str,
    name: &str,
    pr_number: u64,
    head_sha: &str,
    wake: fn(&str) -> bool,
    reason: &str,
) -> Result<(), StatusCode> {
    if pr_number == 0 || head_sha.is_empty() {
        return Ok(());
    }
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&merge_gate::record_sk(owner, name, pr_number)))
        .send()
        .await
        .map_err(|e| {
            error!(owner, name, pr_number, error = %e, "Could not read merge gate record");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .item()
        .cloned();
    let Some(item) = item else {
        return Ok(());
    };
    let get_s = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let gate_state = get_s("state");
    if get_s("head_sha") != head_sha || !wake(&gate_state) {
        return Ok(());
    }
    info!(owner, name, pr_number, gate_state = %gate_state, reason, "Re-arming merge gate");
    let message = WorkerMessage::AwaitMerge(AwaitMergeMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        pr_number,
        head_sha: head_sha.to_string(),
        base_branch: get_s("base_branch"),
        self_authored: item
            .get("self_authored")
            .and_then(|v| v.as_bool().ok())
            .copied()
            .unwrap_or(false),
        attempts: 0,
        chain_id: String::new(),
        error_retries: 0,
        wake: String::new(),
    });
    send_to_queue(state, &state.config.ticket_queue_url, &message)
        .await
        .map(|_| ())
}

async fn handle_check_run(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Result<StatusCode, StatusCode> {
    let action = payload["action"].as_str().unwrap_or("");
    if action != "completed" {
        return Ok(StatusCode::OK);
    }
    let run = &payload["check_run"];
    // Any app's check finishing on a PR's head (a code scanner that ends
    // long after CoderHelm approved, another app's checks) re-evaluates that
    // PR's merge gate.
    wake_gates_on_ci(
        state,
        team_id,
        installation_id,
        &payload["repository"],
        &run["pull_requests"],
        run["head_sha"].as_str().unwrap_or(""),
        "check run completed",
    )
    .await?;

    // Individual check_run failures are not acted on directly: the
    // workflow_run completion handles the aggregate CI result, and decides
    // there whether the branch is CoderHelm's.
    if run["conclusion"].as_str() == Some("failure") {
        debug!(
            team_id,
            branch = run["check_suite"]["head_branch"].as_str().unwrap_or(""),
            check_name = run["name"].as_str().unwrap_or("unknown"),
            "check_run failed — will be handled by workflow_run completion"
        );
    }
    Ok(StatusCode::OK)
}

/// CI finished on `head_sha` for these pull requests (the event's own
/// `pull_requests`, which GitHub fills with the open PRs whose head is that
/// commit): wake each one's merge gate when it allows
/// (`common::merge_gate::wake_on_ci`). Cheap: one record read per PR, the
/// verdict read only when the gate waits for it, one claim per head and
/// window. A failed read or enqueue is a 500 so GitHub shows the delivery
/// failed and it can be redelivered.
async fn wake_gates_on_ci(
    state: &AppState,
    team_id: &str,
    installation_id: u64,
    repo: &Value,
    prs: &Value,
    head_sha: &str,
    reason: &str,
) -> Result<(), StatusCode> {
    let owner = repo["owner"]["login"].as_str().unwrap_or("");
    let name = repo["name"].as_str().unwrap_or("");
    for pr in prs.as_array().map(|a| a.as_slice()).unwrap_or(&[]) {
        // A PR whose head moved since this run started is not woken for it.
        let pr_head = pr["head"]["sha"].as_str().unwrap_or(head_sha);
        if pr_head != head_sha {
            continue;
        }
        wake_gate_on_ci(
            state,
            team_id,
            installation_id,
            owner,
            name,
            pr["number"].as_u64().unwrap_or(0),
            head_sha,
            reason,
        )
        .await?;
    }
    Ok(())
}

/// One PR's gate: [`wake_gates_on_ci`].
#[allow(clippy::too_many_arguments)]
async fn wake_gate_on_ci(
    state: &AppState,
    team_id: &str,
    installation_id: u64,
    owner: &str,
    name: &str,
    pr_number: u64,
    head_sha: &str,
    reason: &str,
) -> Result<(), StatusCode> {
    if owner.is_empty() || name.is_empty() {
        return Ok(());
    }
    let table = &state.config.settings_table_name;
    let target = merge_gate::wake_on_ci(
        &state.dynamo,
        table,
        team_id,
        owner,
        name,
        pr_number,
        head_sha,
    )
    .await
    .map_err(|e| {
        error!(owner, name, pr_number, error = %e, "Could not read the merge gate for a CI wake");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    let Some(target) = target else {
        return Ok(());
    };
    info!(
        owner,
        name,
        pr_number,
        head = head_sha,
        reason,
        "CI finished — waking the merge gate"
    );
    let message = WorkerMessage::AwaitMerge(AwaitMergeMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        pr_number,
        head_sha: head_sha.to_string(),
        base_branch: target.base_branch,
        self_authored: target.self_authored,
        attempts: 0,
        chain_id: String::new(),
        error_retries: 0,
        wake: merge_gate::WAKE_CI.to_string(),
    });
    let sent = send_to_queue_after(
        state,
        &state.config.ticket_queue_url,
        &message,
        merge_gate::WAKE_DELAY_SECS,
    )
    .await;
    if sent.is_err() {
        // The window is free again, so a redelivery wakes it.
        common::claim::release(
            &state.dynamo,
            table,
            team_id,
            &merge_gate::wake_claim_sk(owner, name, pr_number, head_sha),
        )
        .await;
    }
    sent.map(|_| ())
}

/// A commit status finished (an external CI posting `success`, `failure`
/// or `error`). The event names no pull request, so the PRs are found from
/// the repo's open gate records: one bound to this commit is woken at once;
/// only when gates are open on the repo for other commits is GitHub asked
/// which open PRs have this commit as their head.
async fn handle_status(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Result<StatusCode, StatusCode> {
    let st = payload["state"].as_str().unwrap_or("");
    if st == "pending" {
        return Ok(StatusCode::OK);
    }
    let sha = payload["sha"].as_str().unwrap_or("");
    let repo = &payload["repository"];
    let owner = repo["owner"]["login"].as_str().unwrap_or("");
    let name = repo["name"].as_str().unwrap_or("");
    if sha.is_empty() || owner.is_empty() || name.is_empty() {
        return Ok(StatusCode::OK);
    }
    let open = open_gates(state, team_id, owner, name).await?;
    if open.is_empty() {
        return Ok(StatusCode::OK);
    }
    let mut prs: Vec<u64> = open
        .iter()
        .filter(|(_, head)| head == sha)
        .map(|(pr, _)| *pr)
        .collect();
    if prs.is_empty() {
        let token =
            match crate::auth::github_app::get_installation_token(state, installation_id).await {
                Ok(t) => t,
                Err(e) => {
                    warn!(owner, name, error = %e, "Commit status: no installation token");
                    return Err(StatusCode::INTERNAL_SERVER_ERROR);
                }
            };
        let (code, list) = super::merge_control::gh_get(
            state,
            &token,
            &format!("https://api.github.com/repos/{owner}/{name}/commits/{sha}/pulls"),
        )
        .await
        .map_err(|e| {
            warn!(owner, name, error = %e, "Commit status: could not read the commit's PRs");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
        if code >= 300 {
            warn!(
                owner,
                name, code, "Commit status: the commit's PRs were refused"
            );
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
        prs = prs_headed_at(&list, sha);
    }
    for pr in prs {
        wake_gate_on_ci(
            state,
            team_id,
            installation_id,
            owner,
            name,
            pr,
            sha,
            "commit status finished",
        )
        .await?;
    }
    Ok(StatusCode::OK)
}

/// Pure: the open pull requests in GitHub's list for a commit whose head is
/// that commit.
pub(crate) fn prs_headed_at(list: &Value, sha: &str) -> Vec<u64> {
    list.as_array()
        .map(|a| a.as_slice())
        .unwrap_or(&[])
        .iter()
        .filter(|p| p["state"].as_str() == Some("open") && p["head"]["sha"].as_str() == Some(sha))
        .filter_map(|p| p["number"].as_u64())
        .collect()
}

/// The repo's gate records that are still open (not merged, closed or
/// stopped), as (PR number, bound head).
async fn open_gates(
    state: &AppState,
    team_id: &str,
    owner: &str,
    name: &str,
) -> Result<Vec<(u64, String)>, StatusCode> {
    let prefix = format!("{}{owner}/{name}#", merge_gate::SK_PREFIX);
    let mut out = Vec::new();
    let mut start = None;
    loop {
        let page = state
            .dynamo
            .query()
            .table_name(&state.config.settings_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :sk)")
            .filter_expression("attribute_not_exists(stopped_by) AND NOT (#st IN (:m, :c, :s))")
            .expression_attribute_names("#st", "state")
            .expression_attribute_values(":pk", attr_s(team_id))
            .expression_attribute_values(":sk", attr_s(&prefix))
            .expression_attribute_values(":m", attr_s(merge_gate::STATE_MERGED))
            .expression_attribute_values(":c", attr_s(merge_gate::STATE_CLOSED))
            .expression_attribute_values(":s", attr_s(merge_gate::STATE_STOPPED))
            .projection_expression("sk, head_sha")
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| {
                error!(owner, name, error = %e, "Could not read the repo's merge gates");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
        for it in page.items() {
            let sk = it.get("sk").and_then(|v| v.as_s().ok());
            let head = it.get("head_sha").and_then(|v| v.as_s().ok());
            if let (Some((_, _, pr)), Some(head)) =
                (sk.and_then(|s| merge_gate::parse_record_sk(s)), head)
            {
                out.push((pr, head.clone()));
            }
        }
        match page.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    Ok(out)
}

async fn handle_installation(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
) -> Result<StatusCode, StatusCode> {
    let action = payload["action"].as_str().unwrap_or("");

    match action {
        "created" => {
            let org = payload["installation"]["account"]["login"]
                .as_str()
                .unwrap_or("unknown");
            info!(installation_id, org, "GitHub App installed");

            // Only a team that already holds this installation (a reinstall)
            // is synced here. A new one joined its installer's team before
            // this (`installation_link::link_for_sender`) or, when CoderHelm
            // can't tell which team is theirs, waits for an admin to connect
            // GitHub in the dashboard. An organization's name never decides.
            let team_id = resolve_team_by_installation(state, installation_id).await;
            if team_id.is_none() {
                info!(
                    installation_id,
                    org, "New installation not linked — waiting for an admin's GitHub sign-in"
                );
            }

            // Sync repos if we have a linked team
            if let Some(team_id) = team_id {
                let mut repos = extract_repos_from_installation(payload);
                if repos.is_empty() {
                    repos = fetch_installation_repos(state, installation_id).await;
                }

                let now = chrono::Utc::now().to_rfc3339();
                for repo in &repos {
                    let full = format!("{}/{}", repo.owner, repo.name);
                    let _ = state
                        .dynamo
                        .put_item()
                        .table_name(&state.config.repos_table_name)
                        .item("pk", attr_s(&team_id))
                        .item("sk", attr_s(&format!("REPO#{full}")))
                        .item("repo_name", attr_s(&full))
                        .item(
                            "enabled",
                            aws_sdk_dynamodb::types::AttributeValue::Bool(false),
                        )
                        .item("ticket_source", attr_s("github"))
                        .item("created_at", attr_s(&now))
                        .send()
                        .await;
                }

                if !repos.is_empty() {
                    let onboard = WorkerMessage::Onboard(OnboardMessage {
                        team_id,
                        installation_id,
                        repos,
                        ..Default::default()
                    });
                    let _ = send_to_queue(state, &state.config.ticket_queue_url, &onboard).await;
                }
            }

            Ok(StatusCode::CREATED)
        }
        "deleted" => {
            info!(
                installation_id,
                "GitHub App uninstalled — removing installation link"
            );

            // Find ALL teams linked to this installation and remove the link
            let team_ids = resolve_all_teams_by_installation(state, installation_id).await;
            let now = chrono::Utc::now().to_rfc3339();
            for team_id in &team_ids {
                // Remove from teams table
                let _ = state
                    .dynamo
                    .update_item()
                    .table_name(&state.config.teams_table_name)
                    .key("team_id", attr_s(team_id))
                    .key("sk", attr_s("META"))
                    .update_expression(
                        "REMOVE github_installation_id, github_org SET updated_at = :t",
                    )
                    .expression_attribute_values(":t", attr_s(&now))
                    .send()
                    .await;

                // Remove from main table
                let _ = state
                    .dynamo
                    .update_item()
                    .table_name(&state.config.table_name)
                    .key("pk", attr_s(team_id))
                    .key("sk", attr_s("META"))
                    .update_expression("REMOVE github_install_id, github_org SET updated_at = :t")
                    .expression_attribute_values(":t", attr_s(&now))
                    .send()
                    .await;

                info!(
                    team_id,
                    "GitHub installation unlinked from team (both tables)"
                );
            }
            if team_ids.is_empty() {
                info!(
                    installation_id,
                    "No teams found for uninstalled installation"
                );
            }

            Ok(StatusCode::OK)
        }
        _ => Ok(StatusCode::OK),
    }
}

async fn handle_installation_repos(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
) -> Result<StatusCode, StatusCode> {
    let action = payload["action"].as_str().unwrap_or("");

    let team_id = match resolve_team_by_installation(state, installation_id).await {
        Some(tid) => tid,
        None => {
            warn!(
                installation_id,
                "installation_repositories event but no team linked"
            );
            return Ok(StatusCode::OK);
        }
    };

    if action == "removed" {
        let removed: Vec<String> = payload["repositories_removed"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(|r| r["full_name"].as_str().map(|s| s.to_string()))
            .collect();

        for full_name in &removed {
            let _ = state
                .dynamo
                .delete_item()
                .table_name(&state.config.repos_table_name)
                .key("pk", attr_s(&team_id))
                .key("sk", attr_s(&format!("REPO#{full_name}")))
                .send()
                .await;
            info!(repo = %full_name, "Removed repo (access revoked)");
        }

        return Ok(StatusCode::OK);
    }

    if action != "added" {
        return Ok(StatusCode::OK);
    }

    let repos: Vec<OnboardRepo> = payload["repositories_added"]
        .as_array()
        .unwrap_or(&vec![])
        .iter()
        .filter_map(|r| {
            let full_name = r["full_name"].as_str()?;
            let parts: Vec<&str> = full_name.splitn(2, '/').collect();
            if parts.len() != 2 {
                return None;
            }
            Some(OnboardRepo {
                owner: parts[0].to_string(),
                name: parts[1].to_string(),
                default_branch: r["default_branch"].as_str().unwrap_or("main").to_string(),
            })
        })
        .collect();

    if repos.is_empty() {
        return Ok(StatusCode::OK);
    }

    // Write REPO# items so the dashboard can list them
    let now = chrono::Utc::now().to_rfc3339();
    for repo in &repos {
        let full = format!("{}/{}", repo.owner, repo.name);
        let _ = state
            .dynamo
            .put_item()
            .table_name(&state.config.repos_table_name)
            .item("pk", attr_s(&team_id))
            .item("sk", attr_s(&format!("REPO#{full}")))
            .item("repo_name", attr_s(&full))
            .item(
                "enabled",
                aws_sdk_dynamodb::types::AttributeValue::Bool(false),
            )
            .item("ticket_source", attr_s("github"))
            .item("created_at", attr_s(&now))
            .send()
            .await;
    }

    let onboard = WorkerMessage::Onboard(OnboardMessage {
        team_id,
        installation_id,
        repos,
        ..Default::default()
    });

    send_to_queue(state, &state.config.ticket_queue_url, &onboard).await
}

/// Handle check_suite events — delegated to workflow_run handler.
async fn handle_check_suite(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Result<StatusCode, StatusCode> {
    let action = payload["action"].as_str().unwrap_or("");
    if action != "completed" {
        return Ok(StatusCode::OK);
    }
    let suite = &payload["check_suite"];
    let branch = suite["head_branch"].as_str().unwrap_or("");
    let conclusion = suite["conclusion"].as_str().unwrap_or("");
    let head_sha = suite["head_sha"].as_str().unwrap_or("");

    // CI finished on a PR's head, from any app: wake that PR's merge gate
    // when it allows (`merge_gate::ci_wake`), on any branch. The gate re-reads
    // every check itself, so a flaky job re-run to green, or a check slower
    // than the gate's poll window, still merges.
    let repo = &payload["repository"];
    wake_gates_on_ci(
        state,
        team_id,
        installation_id,
        repo,
        &suite["pull_requests"],
        head_sha,
        "check suite completed",
    )
    .await?;
    for pr in suite["pull_requests"]
        .as_array()
        .map(|a| a.as_slice())
        .unwrap_or(&[])
    {
        // A thread of CoderHelm's about a failing check settles once the
        // head's checks pass.
        if let Some(reason) = tidy_reason("check_suite", action, false) {
            let one = serde_json::json!({
                "repository": repo,
                "pull_request": {"number": pr["number"]},
            });
            queue_review_tidy(state, &one, installation_id, team_id, reason, head_sha).await;
        }
    }

    // CI result handling for CoderHelm's own runs is done by the
    // workflow_run handler; this is for observability.
    debug!(
        branch,
        conclusion, "check_suite completed — workflow_run handler will process"
    );
    Ok(StatusCode::OK)
}

/// A workflow conclusion that means a check failed (as opposed to skipped,
/// cancelled or neutral, which are ignored before this).
fn is_failed_conclusion(conclusion: &str) -> bool {
    matches!(conclusion, "failure" | "timed_out" | "startup_failure")
}

/// Only a run that finished as completed is reopened: a cancelled or failed
/// run stays as a person or the run left it.
fn reopens_for_ci(run_status: &str) -> bool {
    run_status == "completed"
}

/// Send a CI failure on CoderHelm's own PR to the run that opened it, when
/// that run already finished. Best effort: no run, a run that didn't complete,
/// or a spent token budget is a logged no-op.
async fn reopen_finished_run_for_ci(
    state: &AppState,
    team_id: &str,
    installation_id: u64,
    owner: &str,
    name: &str,
    pr_number: u64,
    workflow_name: &str,
) {
    let run_id = lookup_run_by_pr(state, team_id, owner, name, pr_number).await;
    if run_id.is_empty() {
        info!(
            pr_number,
            workflow_name, "CI failed on own PR but no run found — not fixing"
        );
        return;
    }
    let status = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(&run_id))
        .projection_expression("#s")
        .expression_attribute_names("#s", "status")
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| i.get("status").and_then(|v| v.as_s().ok()).cloned())
        .unwrap_or_default();
    if !reopens_for_ci(&status) {
        info!(
            pr_number,
            run_id, status, workflow_name, "CI failed on own PR; run not completed — not reopening"
        );
        return;
    }
    if check_run_budget(state, team_id).await.is_some() {
        info!(
            pr_number,
            run_id, "CI failed on own PR; token limit reached — not fixing"
        );
        return;
    }
    info!(
        pr_number,
        run_id,
        workflow_name,
        "CI failed on own PR after its run finished — sending to the fix loop"
    );
    let message = WorkerMessage::Feedback(FeedbackMessage {
        team_id: team_id.to_string(),
        installation_id,
        run_id,
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        pr_number,
        // 0: feedback reads the PR's failing checks itself.
        review_id: 0,
        review_body: String::new(),
        comments: vec![],
        trigger_author: String::new(),
        ..Default::default()
    });
    let _ = send_to_queue(state, &state.config.feedback_queue_url, &message).await;
}

/// Handle workflow_run events — write CI events and trigger resume for coderhelm branches.
async fn handle_workflow_run(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Result<StatusCode, StatusCode> {
    let action = payload["action"].as_str().unwrap_or("");
    if action != "completed" {
        return Ok(StatusCode::OK);
    }

    // E2E results are read for every branch when the team turned them on.
    super::tests::enqueue_ingest(state, payload, installation_id, team_id).await;
    // A deploy CoderHelm started runs on any branch, its own or not.
    super::analytics::queue_deploy_run(state, payload, team_id).await;
    // Any deploy workflow's success (a person's too): Navigator's deploy facts.
    super::course_hooks::on_deploy(state, payload, team_id, "workflow_run").await;

    let wf = &payload["workflow_run"];
    let branch = wf["head_branch"].as_str().unwrap_or("");
    let repo = &payload["repository"];
    // A workflow finishing on any PR's head, CoderHelm's branch or not,
    // re-evaluates that PR's merge gate.
    wake_gates_on_ci(
        state,
        team_id,
        installation_id,
        repo,
        &wf["pull_requests"],
        wf["head_sha"].as_str().unwrap_or(""),
        "workflow run completed",
    )
    .await?;
    let repo_owner = repo["owner"]["login"].as_str().unwrap_or("");
    let repo_name = repo["name"].as_str().unwrap_or("");
    if !is_own_branch(state, team_id, repo_owner, repo_name, branch).await {
        return Ok(StatusCode::OK);
    }

    let conclusion = wf["conclusion"].as_str().unwrap_or("");
    let workflow_name = wf["name"].as_str().unwrap_or("unknown");

    // Skip "skipped" workflows — they're not failures, just conditional workflows
    // that didn't apply (e.g., deploy only runs on main). Writing them as ci_failed
    // pollutes the events and confuses the CI fix loop.
    if conclusion == "skipped"
        || conclusion == "cancelled"
        || conclusion == "neutral"
        || conclusion == "stale"
    {
        info!(
            branch,
            conclusion, workflow_name, "Ignoring non-actionable workflow conclusion"
        );
        return Ok(StatusCode::OK);
    }

    // Find the run_id for this branch
    let run_id = match find_run_by_branch(state, team_id, repo_owner, repo_name, branch).await {
        Some(id) => id,
        None => {
            // No run is waiting on CI. A failure on CoderHelm's own PR after its
            // run finished (a check that started after the run completed, like
            // E2E a label kicked off) goes to the run's fix loop: feedback reads
            // the failing checks and fixes them, within the run's fix budget.
            if is_failed_conclusion(conclusion) {
                for pr in wf["pull_requests"]
                    .as_array()
                    .map(|a| a.as_slice())
                    .unwrap_or(&[])
                {
                    let pr_number = pr["number"].as_u64().unwrap_or(0);
                    if pr_number == 0 {
                        continue;
                    }
                    reopen_finished_run_for_ci(
                        state,
                        team_id,
                        installation_id,
                        repo_owner,
                        repo_name,
                        pr_number,
                        workflow_name,
                    )
                    .await;
                }
                return Ok(StatusCode::OK);
            }
            // Fallback: still handle success via MarkReady for backward compat
            if conclusion == "success" {
                let prs = wf["pull_requests"].as_array().cloned().unwrap_or_default();
                for pr in &prs {
                    let pr_number = pr["number"].as_u64().unwrap_or(0);
                    if pr_number == 0 {
                        continue;
                    }
                    info!(
                        branch,
                        pr_number, "CI passed (no run found) — marking PR ready directly"
                    );
                    let message = WorkerMessage::MarkReady(MarkReadyMessage {
                        team_id: team_id.to_string(),
                        installation_id,
                        repo_owner: repo_owner.to_string(),
                        repo_name: repo_name.to_string(),
                        pr_number,
                        ..Default::default()
                    });
                    let _ = send_to_queue(state, &state.config.ticket_queue_url, &message).await;
                }
            }
            return Ok(StatusCode::OK);
        }
    };

    let now = chrono::Utc::now();
    let event_type = if conclusion == "success" {
        "ci_passed"
    } else {
        "ci_failed"
    };

    // Write event to events table
    let event_sk = format!("EVENT#{}#{}", now.format("%Y%m%dT%H%M%S%.3fZ"), event_type,);

    let mut logs_url = String::new();
    if let Some(url) = wf.get("logs_url").and_then(|v| v.as_str()) {
        logs_url = url.to_string();
    }

    let event_payload = serde_json::json!({
        "conclusion": conclusion,
        "workflow_name": workflow_name,
        "branch": branch,
        "repo_owner": repo_owner,
        "repo_name": repo_name,
        "logs_url": logs_url,
        "workflow_run_id": wf["id"].as_u64().unwrap_or(0),
        // The commit this result is for. The CI fixer ignores a failure whose
        // head_sha is no longer the branch head (stale: a newer push exists).
        "head_sha": wf["head_sha"].as_str().unwrap_or(""),
    });

    if let Err(e) = common::run_events::put(
        &state.dynamo,
        &state.config.events_table_name,
        team_id,
        &run_id,
        &event_sk,
    )
    .item("event_type", attr_s(event_type))
    .item("payload", attr_s(&event_payload.to_string()))
    .item(
        "processed",
        aws_sdk_dynamodb::types::AttributeValue::Bool(false),
    )
    .item("created_at", attr_s(&now.to_rfc3339()))
    .item("expires_at", attr_n(now.timestamp() as u64 + 30 * 86400))
    .send()
    .await
    {
        error!("Failed to write CI event: {e}");
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }

    info!(
        run_id,
        branch, event_type, workflow_name, "CI event recorded — sending Resume"
    );

    // Send Resume message with a delay — CI repos often have multiple workflows
    // (lint, test, build, deploy) that finish within seconds of each other.
    // The 60s delay lets them all land as events before the worker picks up.
    let message = WorkerMessage::Resume(ResumeMessage {
        team_id: team_id.to_string(),
        run_id: run_id.clone(),
        installation_id,
        ..Default::default()
    });
    let body = serde_json::to_string(&message).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    // The self-healing CI loop hinges on THIS one message — a discarded send
    // strands the run in awaiting_ci with no re-drive. Surface the failure so
    // GitHub retries the webhook (and the awaiting_ci reaper is the backstop).
    if let Err(e) = state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(&body)
        .delay_seconds(60)
        .send()
        .await
    {
        error!(run_id, error = %e, "Failed to enqueue CI resume — returning 500 so GitHub retries");
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }

    Ok(StatusCode::OK)
}

/// Look up a run by branch name. Queries repo-index GSI and filters for matching branch
/// with status "awaiting_ci" or "running".
/// Whether `branch` is one CoderHelm made for a run. The default pattern's
/// prefix is the fast path (every branch before teams could choose one); for
/// a team with its own branch pattern, the run records are the marker: a
/// branch is CoderHelm's when a run of this team was on it. A person's branch
/// that happens to match the team's pattern is never taken for one.
async fn is_own_branch(
    state: &AppState,
    team_id: &str,
    owner: &str,
    name: &str,
    branch: &str,
) -> bool {
    use common::git_conventions as gc;
    if branch.is_empty() {
        return false;
    }
    if branch.starts_with(gc::DEFAULT_BRANCH_PREFIX) {
        return true;
    }
    let custom = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(gc::SETTINGS_SK))
        .send()
        .await
        .ok()
        .and_then(|o| o.item.map(|i| gc::GitConventions::from_item(&i)))
        .is_some_and(|c| c.branch.is_some());
    custom && run_on_branch_exists(state, team_id, owner, name, branch).await
}

/// Whether any run of this team (any status) worked on `branch` in
/// `owner/name`: its primary branch, or one of a multi-repo run's branches.
async fn run_on_branch_exists(
    state: &AppState,
    team_id: &str,
    owner: &str,
    name: &str,
    branch: &str,
) -> bool {
    let team_repo = format!("{team_id}#{owner}/{name}");
    let primary = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .index_name("repo-index")
        .key_condition_expression("team_repo = :tr")
        .filter_expression(format!("branch = :b AND {}", common::pr_care::NOT_KEPT))
        .expression_attribute_values(":tr", attr_s(&team_repo))
        .expression_attribute_values(":b", attr_s(branch))
        .scan_index_forward(false)
        .limit(200)
        .send()
        .await
        .map(|r| !r.items().is_empty())
        .unwrap_or(false);
    if primary {
        return true;
    }
    state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .key_condition_expression("team_id = :tid")
        .filter_expression("contains(branches, :b)")
        .expression_attribute_values(":tid", attr_s(team_id))
        .expression_attribute_values(":b", attr_s(branch))
        .scan_index_forward(false)
        .limit(200)
        .send()
        .await
        .map(|r| !r.items().is_empty())
        .unwrap_or(false)
}

async fn find_run_by_branch(
    state: &AppState,
    team_id: &str,
    repo_owner: &str,
    repo_name: &str,
    branch: &str,
) -> Option<String> {
    // Fast path: query repo-index GSI (works for primary repo)
    let team_repo = format!("{team_id}#{repo_owner}/{repo_name}");
    let result = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .index_name("repo-index")
        .key_condition_expression("team_repo = :tr")
        .filter_expression(format!(
            "branch = :b AND (#s = :s1 OR #s = :s2) AND {}",
            common::pr_care::NOT_KEPT
        ))
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":tr", attr_s(&team_repo))
        .expression_attribute_values(":b", attr_s(branch))
        .expression_attribute_values(":s1", attr_s("awaiting_ci"))
        .expression_attribute_values(":s2", attr_s("running"))
        .scan_index_forward(false)
        .limit(50)
        .send()
        .await
        .ok()?;

    if let Some(run_id) = result
        .items()
        .first()
        .and_then(|item| item.get("run_id"))
        .and_then(|v| v.as_s().ok())
        .cloned()
    {
        return Some(run_id);
    }

    // Fallback: a multi-repo run's other branches, by repository and branch
    // (`branch_keys`); records from before them by branch name alone.
    let fallback = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .key_condition_expression("team_id = :tid")
        .filter_expression(
            "(contains(branch_keys, :bk) OR (attribute_not_exists(branch_keys) AND contains(branches, :b))) \
             AND (#s = :s1 OR #s = :s2)",
        )
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":tid", attr_s(team_id))
        .expression_attribute_values(
            ":bk",
            attr_s(&common::run_prs::branch_key(
                &format!("{repo_owner}/{repo_name}"),
                branch,
            )),
        )
        .expression_attribute_values(":b", attr_s(branch))
        .expression_attribute_values(":s1", attr_s("awaiting_ci"))
        .expression_attribute_values(":s2", attr_s("running"))
        .scan_index_forward(false)
        .limit(5)
        .send()
        .await
        .ok()?;

    fallback
        .items()
        .first()
        .and_then(|item| item.get("run_id"))
        .and_then(|v| v.as_s().ok())
        .cloned()
}

/// Handle repository events — track renames, deletions, visibility changes.
async fn handle_repository_event(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Result<StatusCode, StatusCode> {
    let action = payload["action"].as_str().unwrap_or("");
    let repo = &payload["repository"];
    let repo_name = repo["full_name"].as_str().unwrap_or("unknown");

    match action {
        "deleted" | "archived" => {
            info!(
                action,
                repo_name, installation_id, "Repository removed — deactivating repo record"
            );
            let parts: Vec<&str> = repo_name.splitn(2, '/').collect();
            if parts.len() == 2 {
                let _ = state
                    .dynamo
                    .update_item()
                    .table_name(&state.config.repos_table_name)
                    .key("pk", attr_s(team_id))
                    .key("sk", attr_s(&format!("REPO#{}", repo_name)))
                    .update_expression("SET #status = :s, updated_at = :t")
                    .expression_attribute_names("#status", "status")
                    .expression_attribute_values(":s", attr_s("inactive"))
                    .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
                    .send()
                    .await;
            }
            Ok(StatusCode::OK)
        }
        "renamed" => {
            info!(
                action,
                repo_name, installation_id, "Repository renamed — logged"
            );
            Ok(StatusCode::OK)
        }
        "unarchived" => {
            info!(
                action,
                repo_name, installation_id, "Repository unarchived — logged"
            );
            Ok(StatusCode::OK)
        }
        _ => {
            info!(action, repo_name, "Repository event — no action needed");
            Ok(StatusCode::OK)
        }
    }
}

/// Fetch repos for an installation via GitHub API (used when "All repositories" is selected
/// and the webhook payload doesn't include the repo list). None when it can't be read.
pub async fn fetch_installation_repos(state: &AppState, installation_id: u64) -> Vec<OnboardRepo> {
    read_installation_repos(state, installation_id)
        .await
        .unwrap_or_else(|e| {
            error!(installation_id, error = %e, "GitHub's list of the installation's repositories not read");
            Vec::new()
        })
}

/// Every repository the installation can reach, as GitHub lists them; an
/// error when any page of it can't be read.
pub async fn read_installation_repos(
    state: &AppState,
    installation_id: u64,
) -> Result<Vec<OnboardRepo>, String> {
    let token = crate::auth::github_app::get_installation_token(state, installation_id)
        .await
        .map_err(|e| format!("no installation token: {e}"))?;
    let mut repos = Vec::new();
    let mut page = 1u32;
    loop {
        let body: Value = state
            .http
            .get(format!(
                "https://api.github.com/installation/repositories?per_page=100&page={page}"
            ))
            .header("Authorization", format!("Bearer {token}"))
            .header("Accept", "application/vnd.github+json")
            .header("User-Agent", "Coderhelm-bot")
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| e.to_string())?
            .json()
            .await
            .map_err(|e| e.to_string())?;
        let listed = body["repositories"]
            .as_array()
            .ok_or("an answer without repositories")?;
        repos.extend(listed.iter().filter_map(|r| {
            let (owner, name) = r["full_name"].as_str()?.split_once('/')?;
            Some(OnboardRepo {
                owner: owner.to_string(),
                name: name.to_string(),
                default_branch: r["default_branch"].as_str().unwrap_or("main").to_string(),
            })
        }));
        if listed.len() < 100 {
            break;
        }
        page += 1;
    }
    info!(count = repos.len(), "Fetched repos from GitHub API");
    Ok(repos)
}

fn extract_repos_from_installation(payload: &Value) -> Vec<OnboardRepo> {
    payload["repositories"]
        .as_array()
        .unwrap_or(&vec![])
        .iter()
        .filter_map(|r| {
            let full_name = r["full_name"].as_str()?;
            let parts: Vec<&str> = full_name.splitn(2, '/').collect();
            if parts.len() != 2 {
                return None;
            }
            Some(OnboardRepo {
                owner: parts[0].to_string(),
                name: parts[1].to_string(),
                default_branch: r["default_branch"].as_str().unwrap_or("main").to_string(),
            })
        })
        .collect()
}

/// Per-repo reviewer-agent config. OFF by default — the bulletproof default so
/// the reviewer never touches a repo until a human explicitly opts it in.
pub(crate) struct ReviewConfig {
    pub(crate) enabled: bool,
    /// PR label that triggers a review.
    pub(crate) label: String,
    /// Reviews by the label only, or every person's pull request
    /// (`common::review_config::Trigger`).
    pub(crate) trigger: common::review_config::Trigger,
    /// Hard kill switch — blocks ALL reviewer action regardless of `enabled`.
    pub(crate) killed: bool,
    /// Merge on its own once the gate's conditions hold (`await_merge`).
    pub(crate) auto_merge: bool,
}

impl Default for ReviewConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            label: "ch-review".to_string(),
            trigger: common::review_config::Trigger::Label,
            killed: false,
            // CoderHelm's default for a repo nobody configured.
            auto_merge: common::review_config::auto_merge(None),
        }
    }
}

/// The repo's reviewer config. A failed read is an error (the webhook
/// fails and GitHub shows it for redelivery), never "review off": that used
/// to drop reviews silently on a DynamoDB blip.
pub(crate) async fn load_review_config(
    state: &AppState,
    team_id: &str,
    owner: &str,
    name: &str,
) -> Result<ReviewConfig, StatusCode> {
    let sk = format!("REVIEW_CONFIG#REPO#{owner}/{name}");
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&sk))
        .send()
        .await
        .map_err(|e| {
            error!(owner, name, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Reviewer config read failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .item()
        .cloned();
    let Some(item) = item else {
        return Ok(ReviewConfig::default());
    };
    let d = ReviewConfig::default();
    Ok(ReviewConfig {
        enabled: item
            .get("enabled")
            .and_then(|v| v.as_bool().ok())
            .copied()
            .unwrap_or(d.enabled),
        label: item
            .get("label")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .filter(|s| !s.is_empty())
            .unwrap_or(d.label),
        trigger: common::review_config::Trigger::of(&item),
        killed: item
            .get("killed")
            .and_then(|v| v.as_bool().ok())
            .copied()
            .unwrap_or(d.killed),
        auto_merge: common::review_config::auto_merge(Some(&item)),
    })
}

/// Push to a branch: if the repo's code graph is enabled and the push is to the
/// DEFAULT branch, enqueue an INCREMENTAL graph index for exactly the files the
/// push touched (added/modified/removed across its commits). This is what keeps
/// the graph permanently fresh without scheduled rebuilds.
/// A tag pushed by a person or by CI (`refs/tags/…` push, `created`). When the
/// repo has release notes on, queue the same release-notes job CoderHelm runs
/// after cutting its own tag. Tags CoderHelm cuts itself are skipped here (the
/// tag cut already queued them; the worker's per-tag record would no-op anyway).
/// The worker checks the tag is on the repo's release branch before writing,
/// and reads who publishes the tag's GitHub Release before touching it: a
/// repository whose own workflow publishes it (a tag pushed by that CI, say)
/// gets the notes added to its release, never a release of CoderHelm's.
#[allow(clippy::too_many_arguments)]
async fn handle_tag_push(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
    owner: &str,
    name: &str,
    tag: &str,
) -> Result<StatusCode, StatusCode> {
    let Some(notes) = tag_push_notes(payload, installation_id, team_id, owner, name, tag) else {
        return Ok(StatusCode::OK);
    };
    let sk = format!("REVIEW_CONFIG#REPO#{owner}/{name}");
    let enabled = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&sk))
        .send()
        .await
        .ok()
        .and_then(|o| o.item().cloned())
        .map(|it| {
            let b = |k: &str| {
                it.get(k)
                    .and_then(|v| v.as_bool().ok())
                    .copied()
                    .unwrap_or(false)
            };
            b("release_notes") && !b("killed")
        })
        .unwrap_or(false);
    if !enabled {
        return Ok(StatusCode::OK);
    }
    let sender = payload["sender"]["login"].as_str().unwrap_or("");
    info!(
        owner,
        name, tag, sender, "Release notes: tag pushed outside CoderHelm: release notes job"
    );
    let message = WorkerMessage::ReleaseNotes(notes);
    send_to_queue(state, &state.config.ticket_queue_url, &message).await
}

/// The release-notes job a new tag pushed outside CoderHelm asks for. None
/// for a deleted tag, one that isn't new, or one CoderHelm cut itself.
fn tag_push_notes(
    payload: &Value,
    installation_id: u64,
    team_id: &str,
    owner: &str,
    name: &str,
    tag: &str,
) -> Option<ReleaseNotesMessage> {
    let created = payload["created"].as_bool().unwrap_or(false);
    let deleted = payload["deleted"].as_bool().unwrap_or(false);
    if !created || deleted || tag.is_empty() {
        return None;
    }
    let sender = payload["sender"]["login"].as_str().unwrap_or("");
    let pusher = payload["pusher"]["name"].as_str().unwrap_or("");
    if is_coderhelm_actor(sender) || is_coderhelm_actor(pusher) {
        return None;
    }
    Some(ReleaseNotesMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        tag: tag.to_string(),
        // The tag resolves as a ref everywhere the worker needs a commit
        // (its workflow files are read at it).
        sha: tag.to_string(),
        resend: String::new(),
        check_branch: true,
        ..Default::default()
    })
}

#[cfg(test)]
mod tag_push_notes_tests {
    use super::*;

    #[test]
    fn a_tag_pushed_by_the_repos_ci_queues_the_notes_job_and_nothing_else() {
        let push = serde_json::json!({
            "ref": "refs/tags/v1.2.3-beta.1",
            "created": true,
            "deleted": false,
            "sender": {"login": "github-actions[bot]"},
            "pusher": {"name": "github-actions[bot]"},
        });
        let m = tag_push_notes(&push, 7, "T", "acme", "app", "v1.2.3-beta.1").unwrap();
        // The gateway only queues the job: no release is made here, and the
        // worker reads the tag at the tag itself.
        assert_eq!(
            (m.tag.as_str(), m.sha.as_str()),
            ("v1.2.3-beta.1", "v1.2.3-beta.1")
        );
        assert!(m.check_branch && m.resend.is_empty() && m.attempt == 0);
        let src = include_str!("github_webhook.rs");
        let gateway = &src[src.find("async fn handle_tag_push(").unwrap()
            ..src.find("mod tag_push_notes_tests").unwrap()];
        assert!(
            !gateway.contains("/releases"),
            "the gateway never touches releases"
        );

        let mut cut = push.clone();
        cut["sender"]["login"] = "coderhelm[bot]".into();
        assert!(tag_push_notes(&cut, 7, "T", "acme", "app", "v1").is_none());
        let mut gone = push.clone();
        gone["deleted"] = true.into();
        assert!(tag_push_notes(&gone, 7, "T", "acme", "app", "v1").is_none());
        let mut moved = push;
        moved["created"] = false.into();
        assert!(tag_push_notes(&moved, 7, "T", "acme", "app", "v1").is_none());
    }
}

/// The CoderHelm app's own GitHub identity (`coderhelm[bot]`, any case).
fn is_coderhelm_actor(login: &str) -> bool {
    login.to_ascii_lowercase().starts_with("coderhelm")
}

/// Tool definition files a push added or changed, at most 50.
fn tool_definition_paths(payload: &Value) -> Vec<String> {
    let mut paths: Vec<String> = payload["commits"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|c| {
            ["added", "modified"]
                .into_iter()
                .flat_map(move |k| c[k].as_array().cloned().unwrap_or_default())
        })
        .filter_map(|p| p.as_str().map(String::from))
        .filter(|p| {
            p.starts_with(".coderhelm/tools/")
                && (p.ends_with(".yaml") || p.ends_with(".yml") || p.ends_with(".json"))
                && !p.contains("..")
        })
        .collect();
    paths.sort();
    paths.dedup();
    paths.truncate(50);
    paths
}

/// The rebuild a push asks for: a force push (not a deletion or a new
/// branch) to a branch other than the default one.
fn restack_message(
    payload: &Value,
    installation_id: u64,
    team_id: &str,
    owner: &str,
    name: &str,
) -> Option<crate::models::RestackMessage> {
    let flag = |k: &str| payload[k].as_bool().unwrap_or(false);
    if !flag("forced") || flag("deleted") || flag("created") {
        return None;
    }
    let branch = payload["ref"].as_str()?.strip_prefix("refs/heads/")?;
    let default_branch = payload["repository"]["default_branch"]
        .as_str()
        .unwrap_or("main");
    let before = payload["before"].as_str().unwrap_or("");
    if branch == default_branch || before.is_empty() || before.chars().all(|c| c == '0') {
        return None;
    }
    Some(crate::models::RestackMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        branch: branch.to_string(),
        before: before.to_string(),
        after: payload["after"].as_str().unwrap_or("").to_string(),
    })
}

/// The release a push to the default branch joins: its head commit, for
/// the worker to fold into the repository's waiting release window. None for
/// a deleted branch or a push that moved nothing.
fn release_on_push(
    payload: &Value,
    installation_id: u64,
    team_id: &str,
    owner: &str,
    name: &str,
) -> Option<crate::models::TagSweepMessage> {
    let after = payload["after"].as_str().unwrap_or("");
    if payload["deleted"].as_bool().unwrap_or(false)
        || after.is_empty()
        || after.bytes().all(|b| b == b'0')
        || payload["before"].as_str() == Some(after)
    {
        return None;
    }
    let branch = payload["ref"]
        .as_str()
        .and_then(|r| r.strip_prefix("refs/heads/"))
        .unwrap_or("");
    Some(crate::models::TagSweepMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        base_branch: branch.to_string(),
        merged_sha: after.to_string(),
        ..Default::default()
    })
}

/// The worker's message for a merged pull request from this repository's
/// own branch (a fork's branch has nothing stacked on it here).
pub(crate) fn stack_merged_message(
    payload: &Value,
    installation_id: u64,
    team_id: &str,
    merged: bool,
) -> Option<common::messages::StackMergedMessage> {
    let pr = &payload["pull_request"];
    let repo = &payload["repository"];
    let same = pr["head"]["repo"]["full_name"].as_str().is_some()
        && pr["head"]["repo"]["full_name"] == pr["base"]["repo"]["full_name"];
    let n = pr["number"].as_u64().unwrap_or(0);
    let owner = repo["owner"]["login"].as_str().unwrap_or("");
    let name = repo["name"].as_str().unwrap_or("");
    (merged && same && n != 0 && !owner.is_empty() && !name.is_empty()).then(|| {
        common::messages::StackMergedMessage {
            team_id: team_id.to_string(),
            installation_id,
            repo_owner: owner.to_string(),
            repo_name: name.to_string(),
            pr_number: n,
        }
    })
}

async fn handle_push(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Result<StatusCode, StatusCode> {
    let repo = &payload["repository"];
    let owner = repo["owner"]["login"]
        .as_str()
        .or_else(|| repo["owner"]["name"].as_str())
        .unwrap_or("");
    let name = repo["name"].as_str().unwrap_or("");
    let default_branch = repo["default_branch"].as_str().unwrap_or("main");
    let git_ref = payload["ref"].as_str().unwrap_or("");
    if owner.is_empty() || name.is_empty() {
        return Ok(StatusCode::OK);
    }
    // Plugin sources on the team's installation: any push (a branch or a
    // tag a plugin may track) syncs them; wording applies at once, widened
    // versions wait for an admin. The worker reads only what moved.
    super::plugin_pkgs::on_push(state, team_id, installation_id, &format!("{owner}/{name}")).await;
    // A new tag → release notes (for tags CoderHelm didn't cut itself).
    if let Some(tag) = git_ref.strip_prefix("refs/tags/") {
        return handle_tag_push(state, payload, installation_id, team_id, owner, name, tag).await;
    }
    // A force push (a rebase) to a branch other pull requests may stack on:
    // CoderHelm's stacked pull requests get rebuilt on its new head.
    if let Some(m) = restack_message(payload, installation_id, team_id, owner, name) {
        let _ = send_to_queue(
            state,
            &state.config.ticket_queue_url,
            &WorkerMessage::Restack(m),
        )
        .await;
    }
    // The scorecard: a person's commits on the branch of one of CoderHelm's
    // open pull requests, and commits that revert one of its merged ones.
    let reverted = super::scorecard::on_push(state, team_id, payload).await;
    record_revert_commits(state, team_id, installation_id, &reverted).await;
    // Only the branch the graph tracks.
    if git_ref != format!("refs/heads/{default_branch}") {
        return Ok(StatusCode::OK);
    }
    // Commits merged into the default branch, by CoderHelm or by people:
    // the repository's release (its batched tag) covers them. The worker
    // reads the team's release settings and does nothing when they are off.
    if let Some(m) = release_on_push(payload, installation_id, team_id, owner, name) {
        let _ = send_to_queue(
            state,
            &state.config.ticket_queue_url,
            &WorkerMessage::TagSweep(m),
        )
        .await;
    }
    // Knowledge sources reading this repository's docs sync now.
    super::knowledge_sources::on_push(state, team_id, &format!("{owner}/{name}")).await;
    // The repository's agent file: a push that changed a file it is written
    // from marks it stale; the worker's sweep writes it again once the
    // pushes settle (`common::agent_file`).
    match common::agent_file::on_push(
        &state.dynamo,
        &state.config.settings_table_name,
        team_id,
        &format!("{owner}/{name}"),
        &common::agent_file::PushPaths::from_payload(payload),
        chrono::Utc::now(),
    )
    .await
    {
        Ok(c) if !c.is_empty() => {
            info!(owner, name, changed = ?c.labels, "Agent file marked stale");
        }
        Ok(_) => {}
        Err(e) => warn!(owner, name, error = %e, "Could not mark the agent file stale"),
    }
    // Security fixes: a changed dependency file re-reads the dependencies.
    super::security::on_default_branch_push(
        state,
        payload,
        installation_id,
        team_id,
        &format!("{owner}/{name}"),
    )
    .await;
    // Team tool definitions in `.coderhelm/tools/` become proposals waiting
    // for an admin's approval. A merge never turns a tool on by itself.
    let tool_paths = tool_definition_paths(payload);
    if !tool_paths.is_empty() {
        let sha = payload["after"].as_str().unwrap_or("").to_string();
        let message = WorkerMessage::ToolProposals(crate::models::ToolProposalsMessage {
            team_id: team_id.to_string(),
            installation_id,
            repo_owner: owner.to_string(),
            repo_name: name.to_string(),
            sha,
            paths: tool_paths,
        });
        let _ = send_to_queue(state, &state.config.ticket_queue_url, &message).await;
    }
    // A connected skill repository: its default branch moved, so the team's
    // skills are read again (the merged code only).
    let full = format!("{owner}/{name}");
    let skill_repo = common::skills::SkillStore {
        dynamo: &state.dynamo,
        table: &state.config.settings_table_name,
        team: team_id,
    }
    .repo(&full)
    .await;
    if let Ok(Some(_)) = skill_repo {
        let message = WorkerMessage::SkillSync(common::skills::SkillSyncMessage {
            team_id: team_id.to_string(),
            repo: full,
            ..Default::default()
        });
        let _ = send_to_queue(state, &state.config.ticket_queue_url, &message).await;
    }
    // The code graph is on for every repo unless turned off for it. A push
    // updates a graph that exists; a repo without one gets its first build
    // when work starts on it (or when it is turned on), never from a push to
    // a repo nobody uses.
    let full_repo = format!("{owner}/{name}");
    let table = &state.config.settings_table_name;
    if !common::code_graph::is_enabled(&state.dynamo, table, team_id, &full_repo).await
        || !common::code_graph::has_graph(&state.dynamo, table, team_id, &full_repo).await
    {
        return Ok(StatusCode::OK);
    }
    // Every file any commit in this push touched (deduped, bounded — a huge
    // push falls back to a FULL index rather than a 1000-file incremental).
    let mut files: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for c in payload["commits"]
        .as_array()
        .map(|a| a.as_slice())
        .unwrap_or(&[])
    {
        for key in ["added", "modified", "removed"] {
            for f in c[key].as_array().map(|a| a.as_slice()).unwrap_or(&[]) {
                if let Some(p) = f.as_str() {
                    if seen.insert(p.to_string()) {
                        files.push(p.to_string());
                    }
                }
            }
        }
    }
    if files.is_empty() {
        return Ok(StatusCode::OK);
    }
    let changed_files = if files.len() > 300 { None } else { Some(files) };
    info!(
        owner,
        name,
        full = changed_files.is_none(),
        "Push on default branch: code-graph index"
    );
    let message = WorkerMessage::GraphIndex(GraphIndexMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        branch: default_branch.to_string(),
        changed_files,
        contracts_only: false,
    });
    send_to_queue(state, &state.config.ticket_queue_url, &message).await
}

/// Reviewer trigger: enqueue a code-review job when the repo's review label is
/// added to an open PR, or a new commit lands on an already-labeled PR.
/// Idempotency (one review per head SHA) is enforced worker-side by the review
/// run claim, so a re-label or duplicate webhook is harmless.
async fn handle_review_trigger(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
    action: &str,
) -> Result<StatusCode, StatusCode> {
    let pr = &payload["pull_request"];
    let pr_number = pr["number"].as_u64().unwrap_or(0);
    let head_sha = pr["head"]["sha"].as_str().unwrap_or("").to_string();
    if pr_number == 0 || head_sha.is_empty() || pr["state"].as_str() != Some("open") {
        return Ok(StatusCode::OK);
    }
    let repo = &payload["repository"];
    let owner = repo["owner"]["login"].as_str().unwrap_or("");
    let name = repo["name"].as_str().unwrap_or("");

    let cfg = load_review_config(state, team_id, owner, name).await?;
    if !cfg.enabled || cfg.killed {
        return Ok(StatusCode::OK);
    }

    // The repository's guide pull request (lessons CoderHelm proposed for
    // the guide file) is for the team to review: CoderHelm queues no review
    // of its own lessons, labelled or not.
    if pr["user"]["login"]
        .as_str()
        .unwrap_or("")
        .contains("coderhelm")
        && common::guide::is_guide_branch(pr["head"]["ref"].as_str().unwrap_or(""))
    {
        info!(
            owner,
            name, pr_number, "Reviewer skipped — a guide pull request is the team's to review"
        );
        return Ok(StatusCode::OK);
    }

    // What asks for a review (`pr_event_asks_review`): the review label, or,
    // when the repo reviews every pull request, any person's or bot's pull
    // request opened, reopened, marked ready or pushed to. CoderHelm's own
    // pull requests follow the label its PR maker adds, in either mode.
    // Draft PRs are NEVER reviewed here (see the draft gate below): CoderHelm opens
    // its own PRs as draft and self-labels them at once, and a human may label a
    // draft to queue it. Either way the review waits for the PR to actually be
    // ready — GitHub re-fires this path as `ready_for_review` (draft=false) once the
    // author clicks "Ready for review" or the pipeline marks it ready.
    let is_bot_pr = pr["user"]["login"]
        .as_str()
        .unwrap_or("")
        .contains("coderhelm");
    let triggered = pr_event_asks_review(&cfg, action, payload);
    if !triggered {
        if action == "synchronize" {
            info!(
                owner,
                name,
                pr_number,
                label = %cfg.label,
                trigger = cfg.trigger.as_str(),
                "Reviewer skipped — new commit on a PR without the review label"
            );
        }
        return Ok(StatusCode::OK);
    }

    // Draft gate — never review a PR that is still a draft. This is the difference
    // between "reviewed the instant CoderHelm self-labeled its own half-built draft"
    // and "reviewed once the PR is genuinely ready". A draft carrying the label is a
    // queued request, not a live one: when it flips to ready GitHub fires
    // `ready_for_review` (draft=false) and we land back here with the label present.
    // An explicit `@coderhelm review` comment still works on a draft — that path is
    // separate (handle_issue_comment) — for a human who deliberately wants an early
    // look.
    if pr["draft"].as_bool().unwrap_or(false) {
        info!(
            owner,
            name,
            pr_number,
            action,
            "Reviewer skipped — PR is a draft; will review on ready_for_review"
        );
        return Ok(StatusCode::OK);
    }

    // Same-head dedup — collapse a burst of events for ONE commit into ONE review.
    // GitHub fires several `pull_request` events (opened, labeled, synchronize,
    // ready_for_review) for the same head within a second — CoderHelm's own
    // self-label on PR creation is a frequent trigger. Each event used to enqueue
    // its own review, so one commit was reviewed N times (observed: 4 identical
    // reviews of the same head in 1.3s). The claim is per (repo, pr, head): only the
    // first event through wins. A genuinely NEW commit has a different head → a
    // different key → reviews normally; an explicit `@coderhelm review` comment
    // bypasses this path entirely (handle_issue_comment).
    if !claim_review_slot(state, team_id, owner, name, pr_number, &head_sha).await {
        info!(
            owner,
            name,
            pr_number,
            action,
            "Reviewer skipped — this head was already claimed by a sibling event (dedup)"
        );
        return Ok(StatusCode::OK);
    }

    // Budget gate — same as every other enqueue path, so an over-limit team
    // can't keep spending tokens via label-triggered reviews.
    if let Some(reason) = check_run_budget(state, team_id).await {
        info!(team_id, pr_number, "Reviewer skipped — token limit reached");
        post_limit_comment(state, installation_id, owner, name, pr_number, &reason).await;
        return Ok(StatusCode::OK);
    }

    info!(
        owner,
        name, pr_number, is_bot_pr, action, "Reviewer: trigger matched — enqueuing review job"
    );
    let message = ReviewMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        pr_number,
        head_sha: head_sha.clone(),
        label: cfg.label,
        question: None,
        trigger: action.to_string(),
        dedup_key: format!("head#{head_sha}"),
        reply_to_comment_id: None,
        requested_by: String::new(),
        ..Default::default()
    };
    send_review_job(state, message, &head_sha, review_delay_secs(action)).await
}

/// Pure: whether this `pull_request` event asks for a review under the repo's
/// trigger (`common::review_config::asks_review`).
pub(crate) fn pr_event_asks_review(cfg: &ReviewConfig, action: &str, payload: &Value) -> bool {
    let pr = &payload["pull_request"];
    let carries_label = pr["labels"]
        .as_array()
        .map(|ls| {
            ls.iter()
                .any(|l| l["name"].as_str() == Some(cfg.label.as_str()))
        })
        .unwrap_or(false);
    let label_added = payload["label"]["name"].as_str() == Some(cfg.label.as_str());
    let own_pr = pr["user"]["login"]
        .as_str()
        .unwrap_or("")
        .contains("coderhelm");
    common::review_config::asks_review(cfg.trigger, action, label_added, carries_label, own_pr)
}

/// The ONE way a review job leaves the gateway: the job is sent and the commit
/// shows it, together, so no trigger can start work the owner can't see. A
/// source test fails if anything else sends a review job.
///
/// `head` is the commit the event names, when it names one; otherwise the PR's
/// head is read. The job's own `head_sha` is left as the trigger set it (empty
/// means the worker resolves the head when it starts). A reply that may not be
/// for CoderHelm shows nothing here: see `review_check::shows_when_sent`.
///
/// A person's command (`message.ack`) is seen first: 👀 on their comment
/// before anything else, and the ask recorded as waiting on the commit, so
/// the review that answers it (this one, or an identical one already
/// running) swaps it for 🚀 (`common::review_ack`).
pub(crate) async fn send_review_job(
    state: &AppState,
    mut message: ReviewMessage,
    head: &str,
    delay_secs: i32,
) -> Result<StatusCode, StatusCode> {
    // The hosted Free plan decides first, before anything shows on the
    // commit (always "go" on a self-hosted install and until billing is
    // enforced).
    if super::plan_gate::review_skipped(state, &message, head).await {
        return Ok(StatusCode::OK);
    }
    if let Some(mut ack) = message.ack.take() {
        acknowledge(
            state,
            message.installation_id,
            &message.repo_owner,
            &message.repo_name,
            &mut ack,
        )
        .await;
        message.ack = Some(ack);
    }
    let mut shown: Option<(common::review_check::TokenCalls<'_>, String)> = None;
    if common::review_check::shows_when_sent(&message.trigger, message.mentioned) {
        if let Some(calls) = review_check_calls(state, message.installation_id).await {
            let head = if head.is_empty() {
                pr_head(state, &calls.token, &message).await
            } else {
                head.to_string()
            };
            // Never holds the job up: the worker opens the check if this
            // didn't get through.
            let spot = ReviewCheckSpot::of(&message, &head);
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(REVIEW_CHECK_BUDGET_SECS),
                spot.show(&calls, &message, i64::from(delay_secs)),
            )
            .await;
            shown = Some((calls, head));
        }
    }
    if let Some((_, head)) = &shown {
        message.check_head = head.clone();
    }
    if let Some(ack) = &message.ack {
        let asked_on = if message.check_head.is_empty() {
            head
        } else {
            &message.check_head
        };
        common::review_ack::register(
            &state.dynamo,
            &state.config.settings_table_name,
            &message.team_id,
            &message.repo_owner,
            &message.repo_name,
            message.pr_number,
            ack,
            asked_on,
        )
        .await;
    }
    let sent = send_to_queue_after(
        state,
        &state.config.ticket_queue_url,
        &WorkerMessage::Review(message.clone()),
        delay_secs,
    )
    .await;
    if sent.is_err() {
        if let Some((calls, head)) = &shown {
            ReviewCheckSpot::of(&message, head).not_queued(calls).await;
        }
    }
    sent
}

/// How long showing a job's check may hold its webhook up.
const REVIEW_CHECK_BUDGET_SECS: u64 = 6;

/// The head of the job's PR; empty when it can't be read (no check then, the
/// worker opens one when it has the head).
pub(crate) async fn pr_head(state: &AppState, token: &str, m: &ReviewMessage) -> String {
    let url = format!(
        "https://api.github.com/repos/{}/{}/pulls/{}",
        m.repo_owner, m.repo_name, m.pr_number
    );
    match super::merge_control::gh_get(state, token, &url).await {
        Ok((code, body)) if code < 300 => body["head"]["sha"].as_str().unwrap_or("").to_string(),
        Ok((code, _)) => {
            warn!(
                pr = m.pr_number,
                code, "Could not read the PR's head for its check"
            );
            String::new()
        }
        Err(e) => {
            warn!(pr = m.pr_number, error = %e, "Could not read the PR's head for its check");
            String::new()
        }
    }
}

/// Where a scheduled review's queued check goes, and the job it waits for.
struct ReviewCheckSpot<'a> {
    installation_id: u64,
    owner: &'a str,
    name: &'a str,
    pr_number: u64,
    head_sha: &'a str,
    key: &'a str,
}

impl<'a> ReviewCheckSpot<'a> {
    fn of(m: &'a ReviewMessage, head: &'a str) -> Self {
        ReviewCheckSpot {
            installation_id: m.installation_id,
            owner: &m.repo_owner,
            name: &m.repo_name,
            pr_number: m.pr_number,
            head_sha: head,
            key: &m.dedup_key,
        }
    }

    /// Put job `m`, due in `delay_secs`, on the commit in plain words. A
    /// refusal (no checks:write) is logged once and changes nothing.
    async fn show<C: common::review_check::CheckCalls + ?Sized>(
        &self,
        calls: &C,
        m: &ReviewMessage,
        delay_secs: i64,
    ) -> common::review_check::Queued {
        let work = common::review_check::Work::of(&m.trigger, m.question.is_some());
        let due = chrono::Utc::now().timestamp() + delay_secs;
        common::review_check::queue_work(
            calls,
            &self.target(),
            work,
            self.key,
            due,
            &self.details_url(),
        )
        .await
    }

    fn target(&self) -> common::review_check::Target<'_> {
        common::review_check::Target {
            installation: self.installation_id,
            owner: self.owner,
            repo: self.name,
            pr: self.pr_number,
            head: self.head_sha,
        }
    }

    fn details_url(&self) -> String {
        common::review_check::pr_page(
            common::public_urls::app_url_from_env(),
            self.owner,
            self.name,
            self.pr_number,
        )
    }

    /// The review job couldn't be sent: the check says so instead of waiting.
    async fn not_queued<C: common::review_check::CheckCalls + ?Sized>(&self, calls: &C) {
        let close = common::review_check::Close {
            conclusion: "neutral",
            title: "Review didn't start: it couldn't be queued".into(),
            summary: "CoderHelm couldn't queue the review of this commit, so there is no new \
                      verdict; any earlier verdict stands. Push again, or comment \
                      **@coderhelm re-review** to run it."
                .into(),
            details_url: None,
        };
        common::review_check::close_waiting(calls, &self.target(), self.key, &close).await;
    }
}

/// The check-run calls with the installation's token (a hybrid install's
/// comes from CoderHelm's broker, as every other GitHub call's does). `None`
/// when no token could be had: the review goes on without its check.
pub(crate) async fn review_check_calls(
    state: &AppState,
    installation_id: u64,
) -> Option<common::review_check::TokenCalls<'_>> {
    match crate::auth::github_app::get_installation_token(state, installation_id).await {
        Ok(token) => Some(common::review_check::TokenCalls {
            http: &state.http,
            token,
        }),
        Err(e) => {
            warn!(installation_id, error = %e, "No installation token for the CoderHelm review check");
            None
        }
    }
}

/// How long a review started by a pull_request event waits in the queue. A push
/// (`synchronize`) waits [`REVIEW_PUSH_SETTLE_SECS`] so a burst of commits settles
/// first: by the time the worker reads the PR, GitHub lists the real latest
/// head, every superseded commit's review is skipped before it starts, and only
/// the last commit is reviewed. Undelayed, two commits pushed 2s apart were both
/// reviewed and the older one's verdict posted last. Other
/// events (label added, opened, ready for review) are single, deliberate steps
/// and start at once.
fn review_delay_secs(action: &str) -> i32 {
    if action == "synchronize" {
        REVIEW_PUSH_SETTLE_SECS
    } else {
        0
    }
}

/// Three minutes: a push is reviewed only after its PR has been quiet that
/// long (every later push's review supersedes it). At one minute, a person or
/// a fix loop pushing a few commits in a row still paid for a review of each
/// (226 re-reviews in 17 days came within 30 minutes of the previous one).
const REVIEW_PUSH_SETTLE_SECS: i32 = 180;

/// How long a review claim blocks re-review of the SAME head. Sized to comfortably
/// outlast the burst of webhook events GitHub fires for one commit (seconds), while
/// still self-expiring so a stuck/failed review can be re-driven later (push a new
/// commit, or `@coderhelm review`). The claim is keyed by head_sha, so a new commit
/// is never blocked regardless of this window.
const REVIEW_DEDUP_TTL_SECS: u64 = 600;

/// Atomically claim the review slot for (team, repo, pr, head). Returns `true` if
/// THIS caller won the claim (should proceed to enqueue), `false` if a sibling
/// event already claimed this exact head (skip — it is already being reviewed).
/// Uses a conditional write so concurrent webhook deliveries race safely: exactly
/// one wins. Fails OPEN on any non-conditional error so a transient DynamoDB blip
/// never silently drops a legitimate review.
async fn claim_review_slot(
    state: &AppState,
    team_id: &str,
    owner: &str,
    name: &str,
    pr_number: u64,
    head_sha: &str,
) -> bool {
    let sk = common::claim::review_head_sk(owner, name, pr_number, head_sha);
    // An expired claim is taken over (common::claim compares `ttl` itself;
    // DynamoDB's sweeper deletes expired items hours late).
    let c = common::claim::claim(
        &state.dynamo,
        &state.config.settings_table_name,
        team_id,
        &sk,
        REVIEW_DEDUP_TTL_SECS,
    )
    .await;
    if let common::claim::Claim::Failed(e) = &c {
        warn!(owner, name, pr_number, error = %e, "Review dedup claim errored — allowing review (fail-open)");
    }
    c.won_or_failed_open()
}

/// Which events tidy CoderHelm's reviews on a pull request
/// (`worker::passes::review_tidy`), and the reason they carry.
fn tidy_reason(event: &str, action: &str, merged: bool) -> Option<&'static str> {
    match (event, action) {
        ("pull_request", "synchronize") => Some("push"),
        ("pull_request", "closed") if merged => Some("merged"),
        ("pull_request", "closed") => Some("closed"),
        ("check_suite", "completed") => Some("checks"),
        _ => None,
    }
}

/// How long a tidy waits after its event: a push lets GitHub mark the moved
/// lines outdated first, and several check suites finishing together fold
/// into one tidy ([`TIDY_COALESCE_SECS`]).
fn tidy_delay_secs(reason: &str) -> i32 {
    match reason {
        "push" | "checks" => 60,
        _ => 15,
    }
}

/// Check suites finishing on the same head within this window send one tidy.
const TIDY_COALESCE_SECS: u64 = 60;

/// Queues a tidy of CoderHelm's reviews on the event's pull request. Best
/// effort: a tidy not sent is caught by the review sweep.
async fn queue_review_tidy(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
    reason: &'static str,
    head_sha: &str,
) {
    let repo = &payload["repository"];
    let owner = repo["owner"]["login"].as_str().unwrap_or("");
    let name = repo["name"].as_str().unwrap_or("");
    let pr_number = payload["pull_request"]["number"].as_u64().unwrap_or(0);
    if owner.is_empty() || name.is_empty() || pr_number == 0 {
        return;
    }
    if reason == "checks" {
        let sk = format!("REVIEWTIDY#{owner}/{name}#{pr_number:0>6}#{head_sha}#checks");
        let c = common::claim::claim(
            &state.dynamo,
            &state.config.settings_table_name,
            team_id,
            &sk,
            TIDY_COALESCE_SECS,
        )
        .await;
        if !c.won_or_failed_open() {
            return;
        }
    }
    let msg = WorkerMessage::ReviewTidy(common::messages::ReviewTidyMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        pr_number,
        reason: reason.to_string(),
    });
    if send_to_queue_after(
        state,
        &state.config.ticket_queue_url,
        &msg,
        tidy_delay_secs(reason),
    )
    .await
    .is_err()
    {
        warn!(
            owner,
            name,
            pr_number,
            reason,
            "Could not queue a tidy of CoderHelm's reviews; the review sweep catches it"
        );
    }
}

/// Pure: does this pull request event start the customer details guard:
/// its text or head changed, on a repository GitHub says is public.
fn guards_customer_details(payload: &Value) -> bool {
    let action = payload["action"].as_str().unwrap_or("");
    matches!(action, "opened" | "edited" | "synchronize" | "reopened")
        && payload["repository"]["private"].as_bool() == Some(false)
        && payload["pull_request"]["number"].as_u64().is_some()
}

/// Queues the customer details guard for one pull request. The message
/// carries no text: the worker reads the pull request fresh.
async fn queue_customer_guard(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) {
    let repo = &payload["repository"];
    let msg = WorkerMessage::CustomerGuard(common::messages::CustomerGuardMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo_owner: repo["owner"]["login"].as_str().unwrap_or("").to_string(),
        repo_name: repo["name"].as_str().unwrap_or("").to_string(),
        pr_number: payload["pull_request"]["number"].as_u64().unwrap_or(0),
        attempt: 0,
    });
    if send_to_queue(state, &state.config.ticket_queue_url, &msg)
        .await
        .is_err()
    {
        warn!("Could not queue the customer details guard; the pull request stays unmerged until its next event");
    }
}

pub(crate) async fn send_to_queue(
    state: &AppState,
    queue_url: &str,
    message: &WorkerMessage,
) -> Result<StatusCode, StatusCode> {
    send_to_queue_after(state, queue_url, message, 0).await
}

/// [`send_to_queue`], delivered to the worker after `delay_secs` (SQS allows up
/// to 900).
pub(crate) async fn send_to_queue_after(
    state: &AppState,
    queue_url: &str,
    message: &WorkerMessage,
    delay_secs: i32,
) -> Result<StatusCode, StatusCode> {
    let body = serde_json::to_string(message).map_err(|e| {
        error!("Failed to serialize message: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    state
        .sqs
        .send_message()
        .queue_url(queue_url)
        .message_body(&body)
        .delay_seconds(delay_secs)
        .send()
        .await
        .map_err(|e| {
            error!("Failed to send SQS message: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    info!("Dispatched to SQS");
    // Every review job the gateway sends shows as queued on the dashboard
    // until the worker picks it up.
    if let WorkerMessage::Review(r) = message {
        common::review_live::mark_queued(
            &state.dynamo,
            &state.config.settings_table_name,
            &r.team_id,
            &r.repo_owner,
            &r.repo_name,
            r.pr_number,
            &r.trigger,
            r.question.as_deref().is_some_and(|q| !q.trim().is_empty()),
            i64::from(delay_secs),
        )
        .await;
    }
    Ok(StatusCode::ACCEPTED)
}

/// Write a run event to the events table for the resume flow.
async fn write_run_event(
    state: &AppState,
    team_id: &str,
    run_id: &str,
    event_type: &str,
    payload: &serde_json::Value,
) {
    if state.config.events_table_name.is_empty() {
        return;
    }
    let now = chrono::Utc::now();
    let event_sk = format!("EVENT#{}#{}", now.format("%Y%m%dT%H%M%S%.3fZ"), event_type);

    if let Err(e) = common::run_events::put(
        &state.dynamo,
        &state.config.events_table_name,
        team_id,
        run_id,
        &event_sk,
    )
    .item("event_type", attr_s(event_type))
    .item("payload", attr_s(&payload.to_string()))
    .item(
        "processed",
        aws_sdk_dynamodb::types::AttributeValue::Bool(false),
    )
    .item("created_at", attr_s(&now.to_rfc3339()))
    .item("expires_at", attr_n(now.timestamp() as u64 + 30 * 86400))
    .send()
    .await
    {
        error!("Failed to write run event: {e}");
    }
}

/// The pull request a CoderHelm revert branch undoes
/// (`coderhelm/revert-<pr>-<sha>`).
pub(crate) fn reverted_pr(branch: &str) -> Option<u64> {
    branch
        .strip_prefix("coderhelm/revert-")?
        .split('-')
        .next()?
        .parse()
        .ok()
        .filter(|n| *n > 0)
}

/// After a PR merges, start the plan tasks waiting on the merged run's task,
/// found through its ticket's plan link, or without one through the task row
/// that records the ticket (see `common::plan_dependents`).
async fn trigger_plan_dependents(
    state: &AppState,
    team_id: &str,
    run: &common::paged::Item,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use common::plan_dependents::{dependents_to_release, DynamoPlans, MergedRun};

    let store = DynamoPlans {
        dynamo: state.dynamo.clone(),
        settings_table: state.config.settings_table_name.clone(),
        plans_table: state.config.plans_table_name.clone(),
    };
    let Some(release) = dependents_to_release(&store, team_id, &MergedRun::from_item(run)).await?
    else {
        return Ok(()); // Not a plan task, or nothing waits on it
    };

    info!(
        team_id,
        plan_id = %release.plan_id,
        task_id = %release.task_id,
        tasks = release.tasks.len(),
        "Merged PR belongs to plan task — triggering waiting plan tasks"
    );

    let message = WorkerMessage::PlanTaskContinue(PlanTaskContinueMessage {
        team_id: team_id.to_string(),
        plan_id: release.plan_id,
        tasks: release.tasks,
    });

    let body = serde_json::to_string(&message)?;
    state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(&body)
        .send()
        .await?;

    Ok(())
}

/// A pull request opened again isn't over: its run no longer says that it was
/// closed, so what waits on it can go on.
pub(super) async fn open_again(state: &AppState, team_id: &str, payload: &Value) {
    let (repo, pr) = (&payload["repository"], &payload["pull_request"]);
    let owner = repo["owner"]["login"].as_str().unwrap_or("");
    let name = repo["name"].as_str().unwrap_or("");
    let number = pr["number"].as_u64().unwrap_or(0);
    let ours = pr["user"]["login"].as_str().unwrap_or("");
    if number == 0 || !ours.contains("coderhelm") {
        return;
    }
    let Some(item) = lookup_run_item_by_pr(state, team_id, owner, name, number).await else {
        return;
    };
    if !common::run_prs::is_primary(&item, &format!("{owner}/{name}"), number) {
        return;
    }
    let run_id = item.get("run_id").and_then(|v| v.as_s().ok());
    let Some(run_id) = run_id else { return };
    let done = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("REMOVE pr_outcome, pr_closed_at")
        .condition_expression("pr_outcome = :closed")
        .expression_attribute_values(":closed", attr_s("closed"))
        .send()
        .await;
    if let Err(e) = done {
        if !common::run_fail::is_condition_failed(&e) {
            error!(team_id, run_id, number, error = %e, "Could not record on the run that its pull request is open again");
        }
    }
}

/// Look up run_id from the runs table by PR number using the repo-index GSI.
pub(super) async fn lookup_run_by_pr(
    state: &AppState,
    team_id: &str,
    owner: &str,
    name: &str,
    pr_number: u64,
) -> String {
    lookup_run_item_by_pr(state, team_id, owner, name, pr_number)
        .await
        .as_ref()
        .and_then(common::paged::run_id_of)
        .unwrap_or_default()
}

/// The run that opened `owner/name#pr_number`: its record's own PR (the
/// repo-index GSI), else one of a multi-repo run's PRs, matched by
/// repository AND number (`pr_keys`). A number alone matched a PR of the
/// same number in an unrelated repository.
pub(super) async fn lookup_run_item_by_pr(
    state: &AppState,
    team_id: &str,
    owner: &str,
    name: &str,
    pr_number: u64,
) -> Option<common::paged::Item> {
    let team_repo = format!("{team_id}#{owner}/{name}");
    // Limit applies BEFORE the filter, so a single page only examined the
    // repo's newest 50 runs and dropped events for older PRs. Follow
    // LastEvaluatedKey until a match or the end.
    let primary = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .index_name("repo-index")
        .key_condition_expression("team_repo = :tr")
        .filter_expression(format!("pr_number = :pn AND {}", common::pr_care::NOT_KEPT))
        .expression_attribute_values(":tr", attr_s(&team_repo))
        .expression_attribute_values(":pn", attr_n(pr_number))
        .scan_index_forward(false)
        .limit(50);
    match common::paged::query_first_match(primary, |i| Some(i.clone())).await {
        Ok(Some(item)) => return Some(item),
        Ok(None) => {}
        Err(e) => error!("Failed to query run by PR number: {e}"),
    }

    // Fallback: a multi-repo run's other PRs, by repository and number.
    // Records from before `pr_keys` are matched by the PR's URL.
    let repo = format!("{owner}/{name}");
    let fallback = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .key_condition_expression("team_id = :tid")
        .filter_expression(
            "contains(pr_keys, :k) OR (attribute_not_exists(pr_keys) AND contains(pr_urls, :u))",
        )
        .expression_attribute_values(":tid", attr_s(team_id))
        .expression_attribute_values(":k", attr_s(&common::run_prs::pr_key(&repo, pr_number)))
        .expression_attribute_values(
            ":u",
            attr_s(&format!("https://github.com/{repo}/pull/{pr_number}")),
        )
        .scan_index_forward(false)
        .limit(100);
    match common::paged::query_first_match(fallback, |i| Some(i.clone())).await {
        Ok(found) => found,
        Err(e) => {
            error!("Failed to query run by PR number (fallback): {e}");
            None
        }
    }
}

// DynamoDB attribute helpers
fn attr_s(val: &str) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::S(val.to_string())
}

fn attr_n(val: impl std::fmt::Display) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::N(val.to_string())
}

/// Why a reached limit stops new work, naming the limit. The old single
/// limit keeps its old wording.
pub fn limit_reason(hit: &common::token_limits::LimitUse) -> String {
    use common::token_limits::{short_tokens, LimitKind};
    let settings = format!(
        "[Token limits]({}/settings/budget)",
        common::public_urls::app_url_from_env()
    );
    match hit.kind {
        LimitKind::Legacy { .. } => {
            let limit_label = if hit.max >= 1_000_000 {
                format!("{}M", hit.max / 1_000_000)
            } else {
                format!("{}K", hit.max / 1_000)
            };
            format!(
                "You've used all **{limit_label}** tokens this month. \
                 Increase your token limit in {settings} to continue.",
            )
        }
        kind => format!(
            "You've reached this month's **{}** limit ({} of {}). \
             Raise or clear that limit in {settings} to continue.",
            kind.label(),
            short_tokens(hit.used),
            short_tokens(hit.max),
        ),
    }
}

/// Check whether this team has budget remaining. Returns Some(reason) if
/// blocked: each set limit (new tokens, cache read, cache write, or the old
/// single limit) is checked on its own, and the reason names the one reached.
pub async fn check_run_budget(state: &AppState, team_id: &str) -> Option<String> {
    let limits =
        common::token_limits::load(&state.dynamo, &state.config.settings_table_name, team_id)
            .await
            .ok()?;
    if limits.is_empty() {
        return None;
    }
    let month = chrono::Utc::now().format("%Y-%m").to_string();
    let totals = common::token_limits::load_month_usage(
        &state.dynamo,
        &state.config.analytics_table_name,
        team_id,
        &month,
    )
    .await
    .ok()?;
    limits.reached(&totals).map(|hit| limit_reason(&hit))
}

#[cfg(test)]
mod release_on_push_tests {
    use super::release_on_push;
    use serde_json::json;

    #[test]
    fn a_merge_into_the_default_branch_joins_the_release() {
        let p = json!({
            "ref": "refs/heads/main",
            "before": "1111111111111111111111111111111111111111",
            "after": "2222222222222222222222222222222222222222",
        });
        let m = release_on_push(&p, 7, "TEAM#t", "o", "r").unwrap();
        assert_eq!(m.merged_sha, "2222222222222222222222222222222222222222");
        assert_eq!(m.base_branch, "main");
        assert_eq!((m.repo_owner.as_str(), m.repo_name.as_str()), ("o", "r"));
        assert!(!m.manual && m.sweep_id.is_empty() && m.delay_remaining_secs == 0);
    }

    #[test]
    fn a_deleted_or_unmoved_branch_releases_nothing() {
        let deleted = json!({"ref": "refs/heads/main", "deleted": true, "after": "0000000000000000000000000000000000000000"});
        assert!(release_on_push(&deleted, 7, "T", "o", "r").is_none());
        let same = json!({"ref": "refs/heads/main", "before": "abc", "after": "abc"});
        assert!(release_on_push(&same, 7, "T", "o", "r").is_none());
    }
}

#[cfg(test)]
mod limit_reason_tests {
    use super::limit_reason;
    use common::token_limits::{LimitKind, LimitUse};

    #[test]
    fn the_skip_comment_names_the_limit_reached() {
        let r = limit_reason(&LimitUse {
            kind: LimitKind::CacheRead,
            max: 50_000_000,
            used: 51_200_000,
        });
        assert!(
            r.starts_with(
                "You've reached this month's **cache read tokens** limit (51.2M of 50M)."
            ),
            "{r}"
        );
        // The old single limit keeps its old wording.
        let r = limit_reason(&LimitUse {
            kind: LimitKind::Legacy { counts_cache: true },
            max: 200_000_000,
            used: 200_000_001,
        });
        assert!(
            r.starts_with("You've used all **200M** tokens this month. Increase your token limit"),
            "{r}"
        );
    }
}

/// Post a comment on a GitHub issue explaining why the run was skipped.
pub(crate) async fn post_limit_comment(
    state: &AppState,
    installation_id: u64,
    owner: &str,
    repo: &str,
    issue_number: u64,
    reason: &str,
) {
    if owner.is_empty() || repo.is_empty() || issue_number == 0 {
        return;
    }

    // Get installation access token
    let token = match crate::auth::github_app::get_installation_token(state, installation_id).await
    {
        Ok(t) => t,
        Err(e) => {
            warn!("Failed to get installation token for limit comment: {e}");
            return;
        }
    };

    let say = common::conversation::Say::status(
        "run",
        format!("**CoderHelm skipped this run.** {reason}"),
    );
    if let Err(e) = super::conversation::github(state, &token, owner, repo, issue_number, say).await
    {
        warn!("Failed to post limit comment: {e}");
    }
}

#[cfg(test)]
mod review_delay_tests {

    #[test]
    fn only_peoples_commits_count_as_edits() {
        let commits = vec![
            serde_json::json!({"author": {"login": "coderhelm[bot]", "type": "Bot"}}),
            serde_json::json!({"author": {"login": "dependabot[bot]", "type": "Bot"}}),
            serde_json::json!({"author": {"login": "a-person", "type": "User"}}),
            serde_json::json!({"author": null, "committer": {"login": "another-person"}}),
            serde_json::json!({"author": null, "committer": null}),
        ];
        assert_eq!(super::human_commit_count(&commits), 2);
        assert_eq!(super::human_commit_count(&[]), 0);
    }

    use super::{review_delay_secs, REVIEW_PUSH_SETTLE_SECS};

    #[test]
    fn only_push_reviews_wait_for_the_burst_to_settle() {
        assert_eq!(review_delay_secs("synchronize"), REVIEW_PUSH_SETTLE_SECS);
        for action in ["labeled", "opened", "reopened", "ready_for_review"] {
            assert_eq!(review_delay_secs(action), 0, "{action}");
        }
        // Within SQS's 900s per-message cap.
        assert!((1..=900).contains(&REVIEW_PUSH_SETTLE_SECS));
    }

    fn spot(installation_id: u64) -> super::ReviewCheckSpot<'static> {
        super::ReviewCheckSpot {
            installation_id,
            owner: "acme",
            name: "web",
            pr_number: 7,
            head_sha: "9fceb02d0ae598e95dc970b74767f19372d61af8",
            key: "head#9fceb02d0ae598e95dc970b74767f19372d61af8",
        }
    }

    #[tokio::test]
    async fn a_push_puts_a_queued_check_on_its_commit_at_once() {
        use common::review_check::{fake::FakeChecks, Queued};
        let gh = FakeChecks::default();
        let s = spot(1);
        let m = job("synchronize", s.key, None, false);
        let q = s
            .show(&gh, &m, i64::from(review_delay_secs("synchronize")))
            .await;
        assert_eq!(q, Queued::Created(1));
        let run = gh.run(1);
        assert_eq!(run["status"], "queued");
        assert_eq!(run["name"], "CoderHelm review");
        assert_eq!(run["head_sha"], s.head_sha);
        assert!(run["output"]["title"]
            .as_str()
            .unwrap()
            .starts_with("Waiting for more pushes, then reviewing 9fceb02 at "));
        assert!(run["details_url"]
            .as_str()
            .unwrap()
            .ends_with("/reviewer/pr?repo=acme/web&pr=7"));
        let (_, key) =
            common::review_check::parse_external_id(run["external_id"].as_str().unwrap()).unwrap();
        assert_eq!(key, s.key);
        // A sibling event for the same commit adds no second check.
        assert_eq!(s.show(&gh, &m, 0).await, Queued::Exists(1));
        assert_eq!(gh.count(), 1);
        // A job that couldn't be sent leaves no check waiting.
        s.not_queued(&gh).await;
        assert_eq!(gh.run(1)["status"], "completed");
        assert_eq!(gh.run(1)["conclusion"], "neutral");
        assert_eq!(
            gh.run(1)["output"]["title"],
            "Review didn't start: it couldn't be queued"
        );
    }

    fn job(
        trigger: &str,
        key: &str,
        question: Option<&str>,
        mentioned: bool,
    ) -> crate::models::ReviewMessage {
        crate::models::ReviewMessage {
            installation_id: 1,
            repo_owner: "acme".into(),
            repo_name: "web".into(),
            pr_number: 7,
            trigger: trigger.into(),
            dedup_key: key.into(),
            question: question.map(String::from),
            mentioned,
            ..Default::default()
        }
    }

    const HEAD: &str = "9fceb02d0ae598e95dc970b74767f19372d61af8";

    /// Each trigger as the handlers build it, and what the commit shows as
    /// soon as the job is sent.
    #[tokio::test]
    async fn every_trigger_shows_on_the_commit_with_a_plain_title() {
        use common::review_check::fake::FakeChecks;
        for (m, title) in [
            (
                job("thread_reply", "thread#1", Some("why?"), true),
                "Reading your reply on 9fceb02",
            ),
            (
                job("reply", "reply#2", Some("why?"), true),
                "Reading your reply on 9fceb02",
            ),
            (job("reply", "reply#3", None, true), "Re-reviewing 9fceb02"),
            (
                job("reply", "review#4", None, false),
                "Re-reviewing 9fceb02",
            ),
            (
                job("rerequest", "rereq#5", None, false),
                "Re-reviewing 9fceb02",
            ),
            (
                job("rerequest", "dashboard#pr7#6", None, false),
                "Re-reviewing 9fceb02",
            ),
            (
                job("rerequest", "rearm#h", None, false),
                "Re-reviewing 9fceb02",
            ),
            (
                job("description", "desc#h#x", None, false),
                "Re-reviewing 9fceb02 with the edited description",
            ),
            (
                job("labeled", "head#h", None, false),
                "Reviewing 9fceb02 shortly",
            ),
        ] {
            assert!(common::review_check::shows_when_sent(
                &m.trigger,
                m.mentioned
            ));
            let gh = FakeChecks::default();
            super::ReviewCheckSpot::of(&m, HEAD).show(&gh, &m, 0).await;
            let run = gh.shown(HEAD);
            assert_eq!(run["status"], "queued");
            assert_eq!(run["output"]["title"], title);
            assert!(run["details_url"]
                .as_str()
                .unwrap()
                .contains("/reviewer/pr?repo=acme/web&pr=7"));
            let (_, key) =
                common::review_check::parse_external_id(run["external_id"].as_str().unwrap())
                    .unwrap();
            assert_eq!(key, m.dedup_key);
        }
    }

    /// A reply that may not be for CoderHelm isn't shown when it is sent: only
    /// the worker can tell, and it leaves the check alone when it isn't.
    #[test]
    fn a_reply_that_may_not_be_for_coderhelm_shows_nothing_when_sent() {
        assert!(!common::review_check::shows_when_sent(
            "thread_reply",
            false
        ));
        assert!(!common::review_check::shows_when_sent("quote_reply", false));
    }

    #[tokio::test]
    async fn a_job_that_cannot_be_sent_gives_the_commit_its_verdict_back() {
        use common::review_check::{close, fake::FakeChecks, take_over_or_open, Close};
        let gh = FakeChecks::default();
        let m = job("reply", "reply#2", Some("why?"), true);
        let spot = super::ReviewCheckSpot::of(&m, HEAD);
        let id = take_over_or_open(&gh, &spot.target(), "head#h", "Reading", "s")
            .await
            .unwrap();
        close(
            &gh,
            &spot.target(),
            id,
            &Close {
                conclusion: "neutral",
                title: "Changes requested: 1 finding".into(),
                summary: "s".into(),
                details_url: None,
            },
        )
        .await;
        spot.show(&gh, &m, 0).await;
        spot.not_queued(&gh).await;
        assert_eq!(
            gh.shown(HEAD)["output"]["title"],
            "Changes requested: 1 finding"
        );
    }

    /// Whole-class guard: nothing in the gateway sends a review job except
    /// `send_review_job`, so a new trigger can't forget the check.
    #[test]
    fn nothing_sends_a_review_job_around_the_helper() {
        let mut offenders = Vec::new();
        let root = concat!(env!("CARGO_MANIFEST_DIR"), "/src");
        let mut stack = vec![std::path::PathBuf::from(root)];
        while let Some(dir) = stack.pop() {
            for e in std::fs::read_dir(&dir).unwrap() {
                let path = e.unwrap().path();
                if path.is_dir() {
                    stack.push(path);
                    continue;
                }
                if path.extension().and_then(|x| x.to_str()) != Some("rs") {
                    continue;
                }
                let src = std::fs::read_to_string(&path).unwrap();
                // The whole file: a module may have code after its tests.
                let helper = src.find("pub(crate) async fn send_review_job");
                let needle = concat!("WorkerMessage::", "Review(");
                for (at, _) in src.match_indices(needle) {
                    let in_helper =
                        helper.is_some_and(|h| at > h && src[h..at].find("\n}\n").is_none());
                    // `send_to_queue_after` reads the message to show it as
                    // queued on the dashboard; it doesn't build one.
                    let reads = src[at..].starts_with(concat!("WorkerMessage::", "Review(r)"));
                    if !in_helper && !reads {
                        offenders.push(path.display().to_string());
                    }
                }
            }
        }
        assert!(
            offenders.is_empty(),
            "review jobs sent around send_review_job: {offenders:?}"
        );
    }

    #[tokio::test]
    async fn an_install_without_checks_write_is_left_alone() {
        use common::review_check::{fake::FakeChecks, Queued};
        let gh = FakeChecks::refusing();
        let m = job("synchronize", "head#x", None, false);
        assert_eq!(spot(88_001).show(&gh, &m, 180).await, Queued::Nothing);
        spot(88_001).not_queued(&gh).await;
        assert!(gh.calls.lock().unwrap().iter().all(|c| c == "list"));
        assert_eq!(gh.count(), 0);
    }
}

#[cfg(test)]
mod bot_comment_tests {
    use super::is_bot_comment;
    use serde_json::json;

    #[test]
    fn bot_accounts_are_detected_by_user_type() {
        let ci = json!({"comment": {"user": {"login": "github-actions[bot]", "type": "Bot"}}});
        assert!(is_bot_comment(&ci));
        let person = json!({"comment": {"user": {"login": "some-dev", "type": "User"}}});
        assert!(!is_bot_comment(&person));
        // A person whose login merely ends in "bot" is still a person.
        let named = json!({"comment": {"user": {"login": "robot-fan", "type": "User"}}});
        assert!(!is_bot_comment(&named));
        assert!(!is_bot_comment(&json!({})));
    }
}

#[cfg(test)]
mod reviewer_ask_tests {
    use super::{parse_reviewer_ask, ReviewerAsk};

    fn rereview() -> Option<ReviewerAsk> {
        Some(ReviewerAsk {
            rereview: true,
            bare: false,
            question: None,
        })
    }

    fn bare() -> Option<ReviewerAsk> {
        Some(ReviewerAsk {
            rereview: true,
            bare: true,
            question: None,
        })
    }

    fn ask(q: &str) -> Option<ReviewerAsk> {
        Some(ReviewerAsk {
            rereview: false,
            bare: false,
            question: Some(q.into()),
        })
    }

    #[test]
    fn mention_is_case_insensitive() {
        assert_eq!(parse_reviewer_ask("@CoderHelm re-review"), rereview());
        assert_eq!(parse_reviewer_ask("@CODERHELM rereview"), rereview());
        assert_eq!(parse_reviewer_ask("@coderhelm review again"), rereview());
        assert_eq!(parse_reviewer_ask("@coderhelm re review!"), rereview());
        assert_eq!(parse_reviewer_ask("@coderhelm[bot] re-review"), rereview());
        assert_eq!(parse_reviewer_ask("@CoderHelm"), bare());
    }

    /// The mention alone is told apart from the review command: on
    /// CoderHelm's own PR with held work it resumes that work.
    #[test]
    fn a_bare_mention_is_not_the_review_command() {
        assert_eq!(parse_reviewer_ask("@coderhelm"), bare());
        assert_eq!(parse_reviewer_ask("  @CoderHelm !  "), bare());
        assert_eq!(parse_reviewer_ask("/coderhelm"), bare());
        assert_eq!(parse_reviewer_ask("@coderhelm review"), rereview());
        // Words are passed on to be read for what they mean.
        assert_eq!(parse_reviewer_ask("@coderhelm do it"), ask("do it"));
        assert_eq!(
            parse_reviewer_ask("@coderhelm please redo the held changes"),
            ask("please redo the held changes")
        );
    }

    /// Only the exact command is a fast path; what any other ask means is
    /// for the worker's model to read, so it is passed on as written.
    #[test]
    fn every_other_ask_goes_to_the_model() {
        assert_eq!(
            parse_reviewer_ask("@coderhelm can you approve?"),
            ask("can you approve?")
        );
        assert_eq!(
            parse_reviewer_ask("@coderhelm all addressed, please take another look"),
            ask("all addressed, please take another look")
        );
        assert_eq!(
            parse_reviewer_ask("@CODERHELM rereview please"),
            ask("rereview please")
        );
    }

    #[test]
    fn quoted_text_and_code_are_not_addressed_to_the_reviewer() {
        assert_eq!(parse_reviewer_ask("> @coderhelm re-review\nthanks!"), None);
        assert_eq!(
            parse_reviewer_ask("run `@coderhelm re-review` to retry"),
            None
        );
        assert_eq!(
            parse_reviewer_ask("```\n@coderhelm re-review\n```\nok"),
            None
        );
        assert_eq!(
            parse_reviewer_ask("> old text\n@coderhelm re-review"),
            rereview()
        );
    }

    #[test]
    fn an_edit_runs_a_command_only_when_it_adds_one() {
        use super::ask_added_by_edit;
        assert_eq!(
            ask_added_by_edit("looks good", "@coderhelm re-review"),
            rereview()
        );
        assert!(
            ask_added_by_edit("looks good", "looks good, @coderhelm can you approve?").is_some()
        );
        assert_eq!(
            ask_added_by_edit("@coderhelm re-review", "@coderhelm re-review (typo fixed)"),
            None
        );
        assert_eq!(ask_added_by_edit("a", "b"), None);
    }

    #[test]
    fn slash_command() {
        assert_eq!(parse_reviewer_ask("/coderhelm review"), rereview());
        assert_eq!(parse_reviewer_ask("  /CoderHelm re-review"), rereview());
    }

    #[test]
    fn question_keeps_original_text() {
        assert_eq!(
            parse_reviewer_ask("@CoderHelm why is `refund` unsafe here?"),
            Some(ReviewerAsk {
                rereview: false,
                bare: false,
                question: Some("why is `refund` unsafe here?".into()),
            })
        );
    }

    #[test]
    fn unaddressed_comments_are_ignored() {
        assert_eq!(parse_reviewer_ask("lgtm, merging"), None);
        assert_eq!(parse_reviewer_ask("see coderhelm docs"), None);
    }

    #[test]
    fn non_ascii_body_is_safe() {
        assert_eq!(
            parse_reviewer_ask("@CoderHelm ¿por qué? 🚀"),
            Some(ReviewerAsk {
                rereview: false,
                bare: false,
                question: Some("¿por qué? 🚀".into()),
            })
        );
    }
}

#[cfg(test)]
mod merge_control_command_tests {
    use super::*;

    #[test]
    fn only_safe_repo_names_reach_the_permission_path() {
        for ok in ["web", "fernway_infra", "my.repo", "a-b"] {
            assert!(valid_repo_name(ok), "{ok}");
        }
        let long = "x".repeat(101);
        for bad in ["", ".", "..", "a/b", "a b", "a?x=1", long.as_str()] {
            assert!(!valid_repo_name(bad), "{bad}");
        }
    }
    use common::merge_gate::{parse_control, Control};

    fn control(body: &str) -> Option<Control> {
        parse_reviewer_ask(body)?
            .question
            .as_deref()
            .and_then(parse_control)
    }

    #[test]
    fn stop_and_resume_comments_with_their_aliases() {
        assert_eq!(control("@coderhelm stop auto-merge"), Some(Control::Stop));
        assert_eq!(control("@CoderHelm pause auto-merge"), Some(Control::Stop));
        assert_eq!(
            control("@coderhelm[bot] cancel automerge"),
            Some(Control::Stop)
        );
        assert_eq!(control("/coderhelm stop auto-merge"), Some(Control::Stop));
        assert_eq!(
            control("@coderhelm resume auto-merge"),
            Some(Control::Rearm)
        );
        assert_eq!(
            control("@coderhelm re-arm auto-merge"),
            Some(Control::Rearm)
        );
        assert_eq!(control("@coderhelm arm auto merge"), Some(Control::Rearm));
        // Reviews and questions are not commands, and a quoted or pasted
        // command is not addressed to CoderHelm.
        assert_eq!(control("@coderhelm re-review"), None);
        assert_eq!(control("@coderhelm why did auto-merge stop?"), None);
        assert_eq!(control("> @coderhelm stop auto-merge\nAgreed"), None);
        assert_eq!(
            control("Comment `@coderhelm stop auto-merge` to stop it"),
            None
        );
        assert_eq!(control("stop auto-merge"), None);
    }
}

#[cfg(test)]
mod tool_paths_tests {
    use super::tool_definition_paths;
    use serde_json::json;

    #[test]
    fn only_tool_files_in_the_tools_folder_are_proposals() {
        let p = json!({"commits": [
            {"added": [".coderhelm/tools/find-order.yaml", "src/app.ts"], "modified": [".coderhelm/tools/x.json"]},
            {"added": [".coderhelm/tools/../secrets.yaml", ".coderhelm/tools/notes.md", ".coderhelm/other.yaml"], "modified": [".coderhelm/tools/find-order.yaml"]}
        ]});
        assert_eq!(
            tool_definition_paths(&p),
            vec![
                ".coderhelm/tools/find-order.yaml",
                ".coderhelm/tools/x.json"
            ]
        );
        assert!(tool_definition_paths(&json!({})).is_empty());
    }
}

#[cfg(test)]
mod installation_owner_tests {
    use super::*;

    fn c(id: &str, linked: Option<&str>, created: &str, members: i32) -> InstallationCandidate {
        InstallationCandidate {
            team_id: id.into(),
            linked_at: linked.map(String::from),
            created_at: created.into(),
            members,
        }
    }

    #[test]
    fn first_linked_team_owns_the_installation() {
        let v = vec![
            c("TEAM#b", Some("2026-09-02T00:00:00Z"), "2026-01-01", 9),
            c("TEAM#a", Some("2026-09-01T00:00:00Z"), "2026-08-01", 1),
            c("TEAM#c", None, "2025-01-01", 20),
        ];
        assert_eq!(pick_installation_owner(&v).as_deref(), Some("TEAM#a"));
    }

    #[test]
    fn older_records_keep_member_count_routing() {
        let v = vec![
            c("TEAM#orphan", None, "2026-10-01", 1),
            c("TEAM#real", None, "2026-03-01", 6),
        ];
        assert_eq!(pick_installation_owner(&v).as_deref(), Some("TEAM#real"));
    }

    #[test]
    fn ties_break_by_oldest_then_id_whatever_the_order() {
        let a = c("TEAM#x", None, "2026-05-01", 2);
        let b = c("TEAM#y", None, "2026-04-01", 2);
        let d = c("TEAM#z", None, "", 2);
        let one = pick_installation_owner(&[a.clone(), b.clone(), d.clone()]);
        let two = pick_installation_owner(&[d, b, a]);
        assert_eq!(one.as_deref(), Some("TEAM#y"));
        assert_eq!(one, two);
        let same = vec![
            c("TEAM#2", None, "2026-01-01", 1),
            c("TEAM#1", None, "2026-01-01", 1),
        ];
        assert_eq!(pick_installation_owner(&same).as_deref(), Some("TEAM#1"));
    }

    #[test]
    fn shared_installation_is_logged_once() {
        assert!(first_time_seen_shared(987_654_321));
        assert!(!first_time_seen_shared(987_654_321));
    }
}

/// Whether a merged PR moves its run to `merged`. A run a person closed keeps
/// its status.
fn merge_sets_status(run_status: &str) -> bool {
    run_status != common::run_status::CLOSED
}

#[cfg(test)]
mod merge_status_tests {
    use super::merge_sets_status;

    #[test]
    fn a_merge_keeps_a_closed_run_closed() {
        assert!(!merge_sets_status("closed"));
        let others = common::run_status::ALL
            .iter()
            .filter(|s| **s != common::run_status::CLOSED);
        for s in others {
            assert!(merge_sets_status(s), "{s}");
        }
    }
}

#[cfg(test)]
mod own_pr_ci_after_run_tests {
    use super::{is_failed_conclusion, reopens_for_ci};

    #[test]
    fn only_real_failures_reopen_a_finished_run() {
        for c in ["failure", "timed_out", "startup_failure"] {
            assert!(is_failed_conclusion(c), "{c}");
        }
        for c in [
            "success",
            "skipped",
            "cancelled",
            "neutral",
            "stale",
            "action_required",
            "",
        ] {
            assert!(!is_failed_conclusion(c), "{c}");
        }
    }

    #[test]
    fn only_a_completed_run_is_reopened() {
        assert!(reopens_for_ci("completed"));
        for s in [
            "cancelled",
            "closed",
            "failed",
            "awaiting_ci",
            "running",
            "needs_outside_change",
            "",
        ] {
            assert!(!reopens_for_ci(s), "{s}");
        }
    }
}

#[cfg(test)]
mod thread_reply_tests {
    use super::{
        is_coderhelm_user, is_quote_reply, reply_fingerprint, route_review_comment,
        thread_reply_key, ReviewCommentRoute,
    };
    use serde_json::{json, Value};

    fn fixture(name: &str) -> Value {
        let text = match name {
            "no_mention" => include_str!("testdata/review_reply_no_mention.json"),
            "edited" => include_str!("testdata/review_reply_edited.json"),
            "bot" => include_str!("testdata/review_reply_bot.json"),
            _ => unreachable!(),
        };
        serde_json::from_str(text).unwrap()
    }

    fn key_of(r: &ReviewCommentRoute) -> String {
        match r {
            ReviewCommentRoute::ThreadReply {
                comment_id,
                fingerprint,
                ..
            } => thread_reply_key(*comment_id, fingerprint),
            other => panic!("not a thread reply: {other:?}"),
        }
    }

    #[test]
    fn a_reply_without_a_mention_in_a_thread_is_handled() {
        let r = route_review_comment(&fixture("no_mention"));
        match &r {
            ReviewCommentRoute::ThreadReply {
                comment_id,
                root,
                ask,
                ..
            } => {
                assert_eq!(*comment_id, 2001);
                assert_eq!(*root, 1999);
                assert!(ask.is_none(), "no mention, still handled");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_reply_with_a_mention_keeps_working() {
        let mut p = fixture("no_mention");
        p["comment"]["body"] = json!("@CoderHelm yes, it's our own KMS key.");
        match route_review_comment(&p) {
            ReviewCommentRoute::ThreadReply { ask: Some(a), .. } => {
                assert_eq!(a.question.as_deref(), Some("yes, it's our own KMS key."));
            }
            other => panic!("{other:?}"),
        }
        // A new top-level inline comment needs the mention.
        let mut top = fixture("no_mention");
        top["comment"]["in_reply_to_id"] = Value::Null;
        assert!(matches!(
            route_review_comment(&top),
            ReviewCommentRoute::Ignore(_)
        ));
        top["comment"]["body"] = json!("@coderhelm re-review");
        assert!(matches!(
            route_review_comment(&top),
            ReviewCommentRoute::Ask { .. }
        ));
    }

    #[test]
    fn an_edit_that_adds_the_answer_is_handled_once_per_version() {
        let p = fixture("edited");
        let r = route_review_comment(&p);
        let edited_key = key_of(&r);
        // The created version had other words: a different job.
        let mut created = p.clone();
        created["action"] = json!("created");
        created["comment"]["body"] = json!("Checking, one sec.");
        assert_ne!(key_of(&route_review_comment(&created)), edited_key);
        // An edit that only fixes spacing or punctuation is not handled.
        let mut typo = p.clone();
        typo["changes"]["body"]["from"] = p["comment"]["body"].clone();
        typo["comment"]["body"] = json!(format!("{}!!  ", p["comment"]["body"].as_str().unwrap()));
        assert!(matches!(
            route_review_comment(&typo),
            ReviewCommentRoute::Ignore(_)
        ));
        // An edit that only adds the mention to an answered reply is routed,
        // but with the same key as the version already answered.
        let mut mention = p.clone();
        mention["changes"]["body"]["from"] = p["comment"]["body"].clone();
        mention["comment"]["body"] = json!(format!(
            "@coderhelm {}",
            p["comment"]["body"].as_str().unwrap()
        ));
        assert_eq!(key_of(&route_review_comment(&mention)), edited_key);
        // An edit event without the old text changed nothing we can see.
        let mut no_from = p.clone();
        no_from["changes"] = json!({});
        assert!(matches!(
            route_review_comment(&no_from),
            ReviewCommentRoute::Ignore(_)
        ));
    }

    #[test]
    fn a_reply_from_a_bot_or_from_coderhelm_is_ignored() {
        assert_eq!(
            route_review_comment(&fixture("bot")),
            ReviewCommentRoute::Ignore("written by a bot account")
        );
        let mut own = fixture("no_mention");
        own["comment"]["user"] = json!({"login": "coderhelm[bot]", "type": "Bot"});
        assert_eq!(
            route_review_comment(&own),
            ReviewCommentRoute::Ignore("CoderHelm's own comment")
        );
        // A person whose login contains the name is still a person.
        let mut named = fixture("no_mention");
        named["comment"]["user"] = json!({"login": "coderhelm-fan", "type": "User"});
        assert!(matches!(
            route_review_comment(&named),
            ReviewCommentRoute::ThreadReply { .. }
        ));
        assert!(!is_coderhelm_user(
            &json!({"login": "coderhelm-fan", "type": "User"})
        ));
        assert!(is_coderhelm_user(
            &json!({"login": "CoderHelm[bot]", "type": "Bot"})
        ));
    }

    #[test]
    fn a_duplicate_delivery_gives_the_same_job_key() {
        let a = route_review_comment(&fixture("no_mention"));
        let b = route_review_comment(&fixture("no_mention"));
        assert_eq!(a, b);
        assert_eq!(key_of(&a), key_of(&b));
        assert!(key_of(&a).starts_with("thread#2001#"));
    }

    #[test]
    fn every_other_action_is_ignored_with_a_reason() {
        let mut p = fixture("no_mention");
        p["action"] = json!("deleted");
        assert_eq!(
            route_review_comment(&p),
            ReviewCommentRoute::Ignore("not a new or edited comment")
        );
        p["action"] = json!("created");
        p["comment"]["body"] = json!("   ");
        assert_eq!(
            route_review_comment(&p),
            ReviewCommentRoute::Ignore("empty comment")
        );
    }

    #[test]
    fn the_fingerprint_ignores_mentions_quotes_and_punctuation() {
        assert_eq!(
            reply_fingerprint("@CoderHelm Yes, it is."),
            reply_fingerprint("yes it is")
        );
        assert_eq!(
            reply_fingerprint("> Is it encrypted?\n\nYes it is"),
            reply_fingerprint("Yes, it is!")
        );
        assert_ne!(reply_fingerprint("yes"), reply_fingerprint("no"));
    }

    #[test]
    fn a_quote_reply_quotes_and_adds_words() {
        assert!(is_quote_reply(
            "> Is the source bucket encrypted with a customer-managed key?\n\nYes."
        ));
        assert!(!is_quote_reply("> Is the source bucket encrypted?"));
        assert!(!is_quote_reply("No quote, just words."));
        assert!(!is_quote_reply("> ok\n\nYes."));
    }
}

#[cfg(test)]
mod rerequest_tests {
    use super::rerequest_key;
    use serde_json::json;

    fn press(updated_at: &str) -> serde_json::Value {
        json!({
            "action": "review_requested",
            "requested_reviewer": {"login": "coderhelm[bot]", "id": 4242, "type": "Bot"},
            "sender": {"login": "pr-author", "id": 501},
            "pull_request": {"number": 42, "head": {"sha": "abc123"}, "updated_at": updated_at},
        })
    }

    #[test]
    fn two_presses_on_the_same_commit_are_two_asks() {
        let first = rerequest_key(
            "6f1c0e00-0000-11f0-8000-000000000001",
            &press("2026-10-27T10:00:00Z"),
        );
        let second = rerequest_key(
            "6f1c0e00-0000-11f0-8000-000000000002",
            &press("2026-10-27T10:05:00Z"),
        );
        assert_ne!(first, second, "a second press must reach the worker");
        assert!(first.starts_with("rerequest#6f1c0e00-0000-11f0-8000-000000000001#4242"));
    }

    #[test]
    fn a_redelivery_of_the_same_event_is_the_same_job() {
        let p = press("2026-10-27T10:00:00Z");
        let d = "6f1c0e00-0000-11f0-8000-000000000001";
        assert_eq!(rerequest_key(d, &p), rerequest_key(d, &p.clone()));
        // Surrounding whitespace in the header doesn't make a new job.
        assert_eq!(rerequest_key(d, &p), rerequest_key(&format!(" {d} "), &p));
    }

    #[test]
    fn without_a_delivery_id_each_request_still_has_its_own_key() {
        let a = rerequest_key("", &press("2026-10-27T10:00:00Z"));
        let b = rerequest_key("", &press("2026-10-27T10:05:00Z"));
        assert_ne!(a, b);
        assert_eq!(a, rerequest_key("", &press("2026-10-27T10:00:00Z")));
        assert!(a.contains("abc123"));
    }
}

#[cfg(test)]
mod close_reason_tests {
    use super::*;
    use aws_sdk_dynamodb::types::AttributeValue;

    /// A comment on a closed PR is the answer only while CoderHelm's one
    /// question is open; after that it is ordinary conversation.
    #[test]
    fn only_an_open_question_takes_the_answer() {
        let mut item: common::paged::Item = std::collections::HashMap::new();
        assert!(!awaits_close_reason(&item));
        item.insert("close_asked_at".into(), AttributeValue::S("t".into()));
        assert!(awaits_close_reason(&item));
        item.insert("close_answered_at".into(), AttributeValue::S("t".into()));
        assert!(!awaits_close_reason(&item));
    }

    #[test]
    fn coderhelm_closing_its_own_pr_is_not_asked_about() {
        assert!(is_own_actor(
            &serde_json::json!({"login": "coderhelm[bot]"})
        ));
        assert!(!is_own_actor(&serde_json::json!({"login": "pat"})));
        assert!(!is_own_actor(&serde_json::json!({})));
    }
}

#[cfg(test)]
mod restack_tests {
    use super::*;

    #[test]
    fn only_a_force_push_to_another_branch_rebuilds_its_stack() {
        let push = |forced: bool, r: &str, before: &str| {
            serde_json::json!({
                "ref": r,
                "forced": forced,
                "before": before,
                "after": "b2",
                "repository": {"default_branch": "main"},
            })
        };
        let m = restack_message(
            &push(true, "refs/heads/coderhelm/feature-a", "a1"),
            7,
            "t1",
            "acme",
            "web",
        )
        .unwrap();
        assert_eq!(
            (m.branch.as_str(), m.before.as_str(), m.after.as_str()),
            ("coderhelm/feature-a", "a1", "b2")
        );
        assert_eq!((m.installation_id, m.repo_owner.as_str()), (7, "acme"));
        // A plain push, the default branch, a tag, a new branch: nothing.
        for p in [
            push(false, "refs/heads/coderhelm/feature-a", "a1"),
            push(true, "refs/heads/main", "a1"),
            push(true, "refs/tags/v1", "a1"),
            push(
                true,
                "refs/heads/x",
                "0000000000000000000000000000000000000000",
            ),
        ] {
            assert!(restack_message(&p, 7, "t1", "acme", "web").is_none());
        }
    }
}

#[cfg(test)]
mod review_tidy_tests {
    use super::{tidy_delay_secs, tidy_reason};

    /// A push, checks finishing, a merge and a close each tidy CoderHelm's
    /// reviews; other events do not.
    #[test]
    fn the_events_that_tidy_reviews() {
        assert_eq!(
            tidy_reason("pull_request", "synchronize", false),
            Some("push")
        );
        assert_eq!(tidy_reason("pull_request", "closed", true), Some("merged"));
        assert_eq!(tidy_reason("pull_request", "closed", false), Some("closed"));
        assert_eq!(
            tidy_reason("check_suite", "completed", false),
            Some("checks")
        );
        for (event, action) in [
            ("pull_request", "opened"),
            ("pull_request", "labeled"),
            ("check_suite", "requested"),
            ("check_run", "completed"),
        ] {
            assert_eq!(tidy_reason(event, action, false), None, "{event}/{action}");
        }
        // A push waits for GitHub to mark moved lines outdated.
        assert!(tidy_delay_secs("push") >= 30);
    }

    /// Every trigger is wired where its event is handled.
    #[test]
    fn each_handler_queues_its_tidy() {
        let src = include_str!("github_webhook.rs");
        let body = |name: &str| {
            let start = src.find(&format!("async fn {name}(")).unwrap();
            let end = src[start + 10..]
                .find("\nasync fn ")
                .map(|e| start + 10 + e)
                .unwrap_or(src.len());
            &src[start..end]
        };
        assert!(
            body("handle_pull_request")
                .matches("queue_review_tidy(")
                .count()
                >= 2
        );
        assert!(body("handle_check_suite").contains("queue_review_tidy("));
    }
}

#[cfg(test)]
mod command_after_merge_tests {
    use super::command_after_merge;

    /// A command on an issue whose last run ended on a merge asks for the
    /// work anyway, with the person's words as the run's direction; on any
    /// other issue it carries neither, so the merged-ticket check still
    /// applies.
    #[test]
    fn a_command_after_the_merge_stop_asks_for_the_work_anyway() {
        assert_eq!(
            command_after_merge(
                true,
                "pat",
                "  @coderhelm the date picker on Android still crashes\n"
            ),
            (
                true,
                Some("pat: @coderhelm the date picker on Android still crashes".to_string())
            )
        );
        assert_eq!(
            command_after_merge(false, "pat", "/coderhelm go"),
            (false, None)
        );
    }
}

#[cfg(test)]
mod customer_guard_tests {
    use super::guards_customer_details;
    use serde_json::json;

    fn event(action: &str, private: bool) -> serde_json::Value {
        json!({
            "action": action,
            "repository": {"private": private, "name": "tool", "owner": {"login": "example-oss"}},
            "pull_request": {"number": 7},
        })
    }

    #[test]
    fn a_public_pull_requests_text_changes_start_the_guard() {
        for a in ["opened", "edited", "synchronize", "reopened"] {
            assert!(guards_customer_details(&event(a, false)), "{a}");
            assert!(
                !guards_customer_details(&event(a, true)),
                "{a} on a private repo"
            );
        }
        for a in ["closed", "labeled", "review_requested"] {
            assert!(!guards_customer_details(&event(a, false)), "{a}");
        }
        // No `private` field: not known to be public, so nothing is published.
        let mut e = event("opened", false);
        e["repository"].as_object_mut().unwrap().remove("private");
        assert!(!guards_customer_details(&e));
    }

    /// The guard is queued before any other pull request handling can
    /// return early, and the message carries no text.
    #[test]
    fn the_guard_is_queued_first_and_without_text() {
        let src = include_str!("github_webhook.rs");
        let handler = src.split("async fn handle_pull_request(").nth(1).unwrap();
        let first_return = handler.find("return ").unwrap();
        let guard = handler.find("queue_customer_guard(").unwrap();
        assert!(guard < first_return);
        let queue = src.split("async fn queue_customer_guard(").nth(1).unwrap();
        let queue = &queue[..queue.find("\n}\n").unwrap()];
        for field in ["\"title\"", "\"body\""] {
            assert!(!queue.contains(field), "{field}");
        }
    }
}

#[cfg(test)]
mod every_pr_trigger_tests {
    use super::{pr_event_asks_review, ReviewConfig};
    use common::review_config::Trigger;
    use serde_json::{json, Value};

    fn cfg(trigger: Trigger) -> ReviewConfig {
        ReviewConfig {
            enabled: true,
            trigger,
            ..Default::default()
        }
    }

    /// A `pull_request` delivery as GitHub sends it.
    fn event(action: &str, author: &str, draft: bool, labels: &[&str]) -> Value {
        json!({
            "action": action,
            "repository": {"name": "web", "owner": {"login": "acme"}},
            "pull_request": {
                "number": 7, "state": "open", "draft": draft,
                "head": {"sha": "9fceb02d0ae598e95dc970b74767f19372d61af8", "ref": "feature/x"},
                "user": {"login": author},
                "labels": labels.iter().map(|l| json!({"name": l})).collect::<Vec<_>>(),
            }
        })
    }

    #[test]
    fn every_pr_reviews_a_person_s_pull_request_opened_readied_or_pushed() {
        let every = cfg(Trigger::EveryPr);
        let by_label = cfg(Trigger::Label);
        for action in ["opened", "reopened", "ready_for_review", "synchronize"] {
            let e = event(action, "a-person", false, &[]);
            assert!(pr_event_asks_review(&every, action, &e), "{action}");
            // Unchanged by label: nothing without it.
            assert!(!pr_event_asks_review(&by_label, action, &e), "{action}");
            let labelled = event(action, "a-person", false, &["ch-review"]);
            assert!(
                pr_event_asks_review(&by_label, action, &labelled),
                "{action}"
            );
        }
    }

    #[test]
    fn a_dependency_bot_s_pull_request_is_reviewed_like_a_person_s() {
        let every = cfg(Trigger::EveryPr);
        for bot in ["dependabot[bot]", "renovate[bot]"] {
            let e = event("opened", bot, false, &[]);
            assert!(pr_event_asks_review(&every, "opened", &e), "{bot}");
        }
    }

    #[test]
    fn coderhelm_s_own_pull_request_follows_its_label_only() {
        let every = cfg(Trigger::EveryPr);
        for action in ["opened", "ready_for_review", "synchronize"] {
            // Its PR maker labels it: reviewed once, through the label.
            let own = event(action, "coderhelm[bot]", false, &["ch-review"]);
            assert!(pr_event_asks_review(&every, action, &own), "{action}");
            // Without the label, every_pr adds no second review of its own.
            let bare = event(action, "coderhelm[bot]", false, &[]);
            assert!(!pr_event_asks_review(&every, action, &bare), "{action}");
        }
    }

    #[test]
    fn a_draft_is_asked_for_but_held_until_ready() {
        // The event asks; the draft gate after it holds the review until
        // `ready_for_review`, exactly as the label flow does.
        let every = cfg(Trigger::EveryPr);
        let e = event("opened", "a-person", true, &[]);
        assert!(pr_event_asks_review(&every, "opened", &e));
        let file = include_str!("github_webhook.rs");
        let start = file.find("async fn handle_review_trigger(").unwrap();
        let src = &file[start..start + file[start..].find("\n}\n").unwrap()];
        let asks = src.find("pr_event_asks_review(").unwrap();
        let draft = src.find("pr[\"draft\"].as_bool()").unwrap();
        let claim = src.find("claim_review_slot(").unwrap();
        let budget = src.find("check_run_budget(").unwrap();
        let send = src.find("send_review_job(").unwrap();
        assert!(asks < draft && draft < claim && claim < budget && budget < send);
    }

    #[test]
    fn the_label_stays_a_manual_ask_when_every_pr_is_on() {
        let every = cfg(Trigger::EveryPr);
        let mut e = event("labeled", "a-person", false, &["ch-review"]);
        e["label"] = json!({"name": "ch-review"});
        assert!(pr_event_asks_review(&every, "labeled", &e));
        // Another label added is not an ask (the PR was reviewed on open).
        e["label"] = json!({"name": "CI:E2E"});
        assert!(!pr_event_asks_review(&every, "labeled", &e));
        for action in ["edited", "closed", "converted_to_draft", "unlabeled"] {
            let e = event(action, "a-person", false, &[]);
            assert!(!pr_event_asks_review(&every, action, &e), "{action}");
        }
    }
}

#[cfg(test)]
mod ci_wake_tests {
    use super::prs_headed_at;
    use serde_json::json;

    /// A commit status names no PR: only the open PRs whose head is that
    /// commit are woken, never a merged one or one that moved past it.
    #[test]
    fn a_status_wakes_only_open_prs_headed_at_its_commit() {
        let list = json!([
            {"number": 7, "state": "open", "head": {"sha": "c0ffee1"}},
            {"number": 8, "state": "closed", "head": {"sha": "c0ffee1"}},
            {"number": 9, "state": "open", "head": {"sha": "beef222"}},
        ]);
        assert_eq!(prs_headed_at(&list, "c0ffee1"), vec![7]);
        assert!(prs_headed_at(&json!({"message": "Not Found"}), "c0ffee1").is_empty());
    }
}

#[cfg(test)]
mod change_wait_check_tests {
    use super::{change_wait_check, WorkerMessage};
    use serde_json::json;

    fn event(action: &str) -> serde_json::Value {
        json!({
            "action": action,
            "repository": {"full_name": "acme/bookstore-web", "name": "bookstore-web",
                           "owner": {"login": "acme"}},
            "pull_request": {"number": 12, "merged": false},
        })
    }

    /// A reopened change reaches the runs waiting on it as GitHub reports
    /// it, not at the next sweep; a close (merged or not) does too.
    #[test]
    fn a_reopen_or_close_asks_the_waiting_runs_at_once() {
        for action in ["reopened", "closed"] {
            match change_wait_check(action, &event(action), "T1") {
                Some(WorkerMessage::ChangeWaitCheck(m)) => {
                    assert_eq!(m.team_id, "T1");
                    assert_eq!(m.repo, "acme/bookstore-web");
                    assert_eq!(m.pr, 12);
                }
                other => panic!("{action}: {other:?}"),
            }
        }
        for action in ["opened", "synchronize", "labeled", "edited"] {
            assert!(change_wait_check(action, &event(action), "T1").is_none());
        }
    }

    /// The check is sent before the reopen goes on to the review triggers
    /// (which return), so no early return skips it.
    #[test]
    fn the_check_is_sent_before_any_return_a_reopen_reaches() {
        let src = include_str!("github_webhook.rs");
        let handler = src.split("async fn handle_pull_request(").nth(1).unwrap();
        let check = handler
            .find("change_wait_check(action, payload, team_id)")
            .unwrap();
        let review = handler.find("return handle_review_trigger(").unwrap();
        assert!(check < review);
    }
}
