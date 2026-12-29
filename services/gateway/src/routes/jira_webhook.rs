use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
};
use common::deliveries::Clock;
use hmac::{Hmac, Mac};
use serde_json::Value;
use sha2::Sha256;
use std::sync::Arc;
use subtle::ConstantTimeEq;
use tracing::{error, info, warn};

use crate::models::{ImageAttachment, TicketMessage, TicketSource, WorkerMessage};
use crate::AppState;

fn attr_s(val: &str) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::S(val.to_string())
}

/// Takes the ticket lock before a run is queued, so one ticket never has
/// two runs starting at once. Fails closed: a DynamoDB error is tried
/// again, and one that stays is [`common::ticket_lock::Lock::Unavailable`]
/// (the event is answered 503 so it is sent again), never a pass.
async fn acquire_ticket_lock(
    state: &AppState,
    team_id: &str,
    ticket_id: &str,
) -> common::ticket_lock::Lock {
    let lock = common::ticket_lock::acquire_in_dynamo(
        &state.dynamo,
        &state.config.teams_table_name,
        team_id,
        ticket_id,
        "gateway",
    )
    .await;
    if lock == common::ticket_lock::Lock::Held {
        info!(
            team_id,
            ticket_id, "Ticket lock held — skipping duplicate enqueue"
        );
    }
    lock
}

/// The body of a Jira webhook, as Jira sends it. Only the fields CoderHelm
/// reads are listed; the rest are accepted and ignored.
#[derive(utoipa::ToSchema)]
#[schema(example = json!({
    "webhookEvent": "jira:issue_updated",
    "issue": { "key": "WEB-42", "fields": { "summary": "Add rate limiting to the login form", "labels": ["coderhelm"] } },
    "coderhelm": { "repo_owner": "acme", "repo_name": "web" }
}))]
#[allow(dead_code)]
pub struct JiraWebhookBody {
    /// The event, such as `jira:issue_created`, `jira:issue_updated` or
    /// `comment_created`. An event whose name contains `comment` retries a
    /// failed run or sends feedback to an open pull request; other issue
    /// events can start a run.
    #[schema(rename = "webhookEvent", example = "jira:issue_updated")]
    webhook_event: String,
    /// The issue. A run starts when it has the label `coderhelm` (or one
    /// starting `coderhelm:`), or is assigned to a user whose name contains
    /// "CoderHelm", in a project the team switched on.
    issue: JiraIssue,
    /// For comment events: the comment.
    comment: Option<JiraComment>,
    /// Optional: pin the ticket to a repository, from an automation.
    coderhelm: Option<JiraRepoPin>,
}

/// The issue in a Jira event (the fields CoderHelm reads).
#[derive(utoipa::ToSchema)]
#[allow(dead_code)]
pub struct JiraIssue {
    /// The issue key.
    #[schema(example = "WEB-42")]
    key: String,
    fields: JiraIssueFields,
}

/// The issue fields CoderHelm reads.
#[derive(utoipa::ToSchema)]
#[allow(dead_code)]
pub struct JiraIssueFields {
    /// The title. It becomes the run's title.
    #[schema(example = "Add rate limiting to the login form")]
    summary: String,
    /// The body. The coder reads it as the ticket.
    #[schema(
        example = "Brute-force attempts are showing up in the auth logs. Limit attempts per IP."
    )]
    description: Option<String>,
    /// Labels. `coderhelm`, or one starting `coderhelm:`, starts a run.
    #[schema(example = json!(["coderhelm"]))]
    labels: Vec<String>,
    /// Who the issue is assigned to.
    assignee: Option<JiraUser>,
    /// The project. It must be switched on for the team.
    project: JiraProject,
}

/// A Jira user.
#[derive(utoipa::ToSchema)]
#[allow(dead_code)]
pub struct JiraUser {
    /// The user's name. An issue assigned to a user whose name contains
    /// "CoderHelm" starts a run.
    #[schema(rename = "displayName", example = "Dana Developer")]
    display_name: String,
}

/// A Jira project.
#[derive(utoipa::ToSchema)]
#[allow(dead_code)]
pub struct JiraProject {
    /// The project key.
    #[schema(example = "WEB")]
    key: String,
}

/// The comment in a Jira comment event.
#[derive(utoipa::ToSchema)]
#[allow(dead_code)]
pub struct JiraComment {
    /// What the comment says. It is sent to the run as feedback.
    #[schema(example = "Please cover the signup form too.")]
    body: String,
    author: JiraUser,
}

/// Which repository a Jira ticket goes to. May also be sent at the top level.
#[derive(utoipa::ToSchema)]
#[allow(dead_code)]
pub struct JiraRepoPin {
    /// The repository's owner.
    #[schema(example = "acme")]
    repo_owner: String,
    /// The repository's name.
    #[schema(example = "web")]
    repo_name: String,
}

/// Jira webhook handler — `/webhooks/jira/:token`
///
/// The token is an opaque random string that maps to a team (stored in the jira-tokens table).
/// Additionally, if the team has a webhook_secret configured, we verify the `X-Hub-Signature`
/// header (HMAC-SHA256) for defense-in-depth.
#[utoipa::path(
    post,
    path = "/webhooks/jira/{token}",
    tag = "Webhooks",
    operation_id = "receiveJiraWebhook",
    summary = "Jira webhook",
    description = "For a plain Jira webhook, when the CoderHelm Jira app can't be installed. The \
        URL holds a token generated for your team on the Jira page of the dashboard. If you also \
        generated a secret there, every request must carry `X-Hub-Signature`: `sha256=` and the hex \
        HMAC-SHA256 of the raw body, keyed with that secret. Jira Cloud signs webhooks this way \
        when you set the secret on the webhook; a Jira automation can send the header itself.",
    params(("token" = String, Path, description = "The webhook token from the Jira page of the dashboard.")),
    request_body(content = JiraWebhookBody, description = "The Jira event.", content_type = "application/json"),
    responses(
        (status = 200, description = "Accepted (whether or not it started anything)."),
        (status = 400, description = "The body is not JSON."),
        (status = 401, description = "Unknown token, or the signature is missing or wrong."),
    ),
    security(("jira_signature" = []), ()),
)]
pub async fn handle(
    State(state): State<Arc<AppState>>,
    axum::extract::Path(token): axum::extract::Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, StatusCode> {
    // A refusal is timed from here; a handled event from when its handling
    // starts (process_jira_payload), as GitHub's are.
    let received = Clock::start();
    // Look up team by webhook token from jira-tokens table
    let token_item = state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_tokens_table_name)
        .key("token", attr_s(&token))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to look up Jira webhook token: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .item
        .ok_or_else(|| {
            warn!("Jira webhook: invalid token");
            StatusCode::UNAUTHORIZED
        })?;

    let team_id = token_item
        .get("team_id")
        .and_then(|v| v.as_s().ok())
        .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?
        .to_string();

    let installation_id = token_item
        .get("installation_id")
        .and_then(|v| v.as_n().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

    // Verify HMAC signature if webhook_secret is configured
    let webhook_secret = token_item
        .get("webhook_secret")
        .and_then(|v| v.as_s().ok())
        .filter(|s| !s.is_empty());

    if let Some(secret) = webhook_secret {
        let sig_header = headers
            .get("x-hub-signature")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");

        let expected_sig = {
            let mut mac =
                Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC key length");
            mac.update(&body);
            let result = mac.finalize().into_bytes();
            format!("sha256={}", hex::encode(result))
        };

        if sig_header.len() != expected_sig.len()
            || sig_header
                .as_bytes()
                .ct_eq(expected_sig.as_bytes())
                .unwrap_u8()
                != 1
        {
            warn!(team_id, "Jira webhook: invalid HMAC signature");
            log_jira_event(
                &state,
                received,
                &team_id,
                "signature_rejected",
                "",
                "",
                "rejected",
                None,
            )
            .await;
            return Err(StatusCode::UNAUTHORIZED);
        }
    }

    // Parse payload
    let payload: Value = serde_json::from_slice(&body).map_err(|e| {
        error!("Failed to parse Jira webhook body: {e}");
        StatusCode::BAD_REQUEST
    })?;

    // Hosted side of hybrid: the team linked its Jira site to a self-hosted
    // install, so the (checked) event goes there and is not handled here.
    if let Some(code) =
        super::hybrid_jira::relay_team(&state, &team_id, "site_webhook", &body).await
    {
        return Ok(code);
    }

    // The team's sprint is read again behind this event, for Navigator and
    // For you (they never read Jira on a person's request).
    read_team_sprint_again(&state, &team_id);
    process_jira_payload(&state, &team_id, installation_id, &payload).await
}

/// A Jira webhook CoderHelm's relay forwarded to this install for the
/// hosted site it linked (its signature was checked on the hosted side, and
/// the relay's own signature here). Handled for `team_id`, the install's
/// own team, under that team's own GitHub installation.
pub async fn process_relayed(
    state: &AppState,
    team_id: &str,
    payload: &Value,
) -> Result<StatusCode, StatusCode> {
    let installation_id = state
        .dynamo
        .get_item()
        .table_name(&state.config.teams_table_name)
        .key("team_id", attr_s(team_id))
        .key("sk", attr_s("META"))
        .send()
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .item()
        .and_then(|item| {
            item.get("github_installation_id")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse::<u64>().ok())
        })
        .unwrap_or(0);
    // The hosted app's version, kept for this install's own record of the site.
    Box::pin(super::jira_app_status::record(
        state, team_id, None, payload,
    ))
    .await;
    process_jira_payload(state, team_id, installation_id, payload).await
}

/// The labels on a Jira issue (plain strings, or objects with a `name`).
fn labels_of(issue: &Value) -> Vec<String> {
    issue
        .get("fields")
        .and_then(|f| f.get("labels"))
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| {
                    v.as_str().map(|s| s.to_string()).or_else(|| {
                        v.get("name")
                            .and_then(|n| n.as_str())
                            .map(|s| s.to_string())
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The Jira account a Jira issue is assigned to.
/// How an event's issue settles its run's assignee: the tracker said who,
/// or that nobody is.
fn tracker_said(account: &str) -> common::local_runs::assignee::Settled {
    use common::local_runs::assignee::Settled;
    if account.trim().is_empty() {
        Settled::Nobody
    } else {
        Settled::Tracker
    }
}

fn assignee_account_of(issue: &Value) -> &str {
    issue
        .get("fields")
        .and_then(|f| f.get("assignee"))
        .and_then(|a| a.get("accountId"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
}

/// Who a Jira issue is assigned to, as the site shows them.
fn assignee_of(issue: &Value) -> &str {
    issue
        .get("fields")
        .and_then(|f| f.get("assignee"))
        .and_then(|a| {
            a.get("displayName")
                .and_then(|v| v.as_str())
                .or_else(|| a.get("name").and_then(|v| v.as_str()))
        })
        .unwrap_or("")
}

/// Whether a Jira issue is CoderHelm's to work: (it carries the team's
/// trigger label, or one that starts with `<label>:`; it is assigned to
/// CoderHelm). Either one starts a run, and either one is what lets a
/// comment written before the run be kept for it.
pub(crate) fn ticket_triggers(issue: &Value, trigger_label: &str) -> (bool, bool) {
    let has_label = labels_of(issue)
        .iter()
        .any(|l| super::trigger_gate::is_trigger_label(l, trigger_label));
    let is_assigned = assignee_of(issue)
        .to_ascii_lowercase()
        .contains("coderhelm");
    (has_label, is_assigned)
}

/// The team's trigger label, for For you's Give to CoderHelm.
pub(crate) async fn trigger_label_of(state: &AppState, team_id: &str) -> String {
    team_trigger_label(state, team_id).await
}

/// The team's trigger label (`coderhelm` unless it set another).
async fn team_trigger_label(state: &AppState, team_id: &str) -> String {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s("JIRA#config"))
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|item| {
            item.get("trigger_label")
                .and_then(|v| v.as_s().ok())
                .cloned()
        })
        .filter(|l| !l.is_empty())
        .unwrap_or_else(|| "coderhelm".to_string())
}

/// The source CoderHelm's own record names for a follow-up it filed
/// (`FOLLOWUP_OF#<key>`), `None` when the key is no follow-up's.
pub(crate) async fn followup_record_source(
    state: &AppState,
    team_id: &str,
    key: &str,
) -> Option<String> {
    let item = followup_record(state, team_id, key).await?;
    Some(
        item.get("source")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default(),
    )
}

/// CoderHelm's record of a follow-up it filed, by the follow-up's key.
pub(crate) async fn followup_record(
    state: &AppState,
    team_id: &str,
    key: &str,
) -> Option<std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&common::followup_tickets::of_record_sk(key)))
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
}

/// A follow-up ticket an event would have started a run on.
struct HeldFollowup<'a> {
    key: &'a str,
    source: &'a str,
    title: &'a str,
    body: &'a str,
    repo: &'a str,
    ticket_type: Option<String>,
}

/// Keeps what the event said of a held follow-up on CoderHelm's record of
/// it (so a person's Start a run reads the ticket from there), and comments
/// on the ticket the first time only.
async fn hold_followup(
    state: &AppState,
    team_id: &str,
    jira_config: Option<
        &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
    >,
    h: &HeldFollowup<'_>,
) {
    let now = chrono::Utc::now().to_rfc3339();
    let first = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&common::followup_tickets::of_record_sk(h.key)))
        .update_expression(
            "SET #k = :k, #src = if_not_exists(#src, :src), #repo = if_not_exists(#repo, :repo), \
             held_title = :t, held_body = :b, held_type = :ty, held_at = :now, \
             noticed_at = if_not_exists(noticed_at, :now)",
        )
        .expression_attribute_names("#k", "key")
        .expression_attribute_names("#src", "source")
        .expression_attribute_names("#repo", "repo")
        .expression_attribute_values(":k", attr_s(h.key))
        .expression_attribute_values(":src", attr_s(h.source))
        .expression_attribute_values(":repo", attr_s(h.repo))
        .expression_attribute_values(":t", attr_s(h.title))
        .expression_attribute_values(":b", attr_s(h.body))
        .expression_attribute_values(":ty", attr_s(h.ticket_type.as_deref().unwrap_or("")))
        .expression_attribute_values(":now", attr_s(&now))
        .return_values(aws_sdk_dynamodb::types::ReturnValue::UpdatedOld)
        .send()
        .await;
    let first = match first {
        Ok(out) => out
            .attributes()
            .is_none_or(|old| !old.contains_key("noticed_at")),
        Err(e) => {
            warn!(team_id, key = h.key, error = %e, "Held follow-up not recorded");
            return;
        }
    };
    if !first {
        return;
    }
    let url = jira_config
        .and_then(|c| c.get("add_comment_url"))
        .and_then(|v| v.as_s().ok())
        .filter(|u| !u.is_empty());
    let Some(url) = url else { return };
    let say = common::conversation::Say::note(
        "followup_held",
        common::followup_tickets::held_comment(h.source),
    );
    if let Err(e) =
        super::conversation::jira_at(state, team_id, url, h.key, say, "note", "A follow-up").await
    {
        warn!(team_id, key = h.key, error = %e, "Held follow-up comment not posted: the next event tries again");
        let _ = state
            .dynamo
            .update_item()
            .table_name(&state.config.settings_table_name)
            .key("pk", attr_s(team_id))
            .key("sk", attr_s(&common::followup_tickets::of_record_sk(h.key)))
            .update_expression("REMOVE noticed_at")
            .send()
            .await;
    }
}

/// Starts the team's sprint read behind the webhook's answer, inside its
/// request (`behind`).
fn read_team_sprint_again(state: &Arc<AppState>, team_id: &str) {
    let (state, team) = (state.clone(), team_id.to_string());
    crate::behind::start(async move { super::team_jira::refresh_after_event(&state, &team).await });
}

/// Shared payload processing for both token-based and Forge webhook paths.
async fn process_jira_payload(
    state: &AppState,
    team_id: &str,
    installation_id: u64,
    payload: &Value,
) -> Result<StatusCode, StatusCode> {
    // The delivery's time: from here (the event checked and understood, on
    // every path in: Jira, Forge, CoderHelm's relay) to its log line.
    let started = Clock::start();
    let event_type = payload
        .get("webhookEvent")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");

    let issue = payload.get("issue").ok_or(StatusCode::BAD_REQUEST)?;

    // A ticket moved: what For you kept of Jira and of Navigator is read
    // again on the next load.
    super::foryou_cache::on_jira_event(state, team_id).await;

    // ── Handle comment events ────────────────────────────────────────────────
    if event_type.contains("comment") {
        return handle_jira_comment(state, started, team_id, installation_id, payload, issue).await;
    }

    // A voyage's ticket: edits, deletions and an early trigger label are the
    // voyage's (two-way sync); a released item's trigger goes on below.
    if crate::voyage_api::tickets::on_jira_event(state, team_id, payload).await
        == crate::voyage_api::tickets::Hook::Stop
    {
        log_jira_event(
            state,
            started,
            team_id,
            event_type,
            issue.get("key").and_then(|v| v.as_str()).unwrap_or("?"),
            "",
            "voyage",
            None,
        )
        .await;
        return Ok(StatusCode::OK);
    }

    // Repo mapping — now optional. When absent, triage will auto-pick the repo.
    let repo_owner = payload
        .get("repo_owner")
        .and_then(|v| v.as_str())
        .or_else(|| {
            payload
                .get("coderhelm")
                .and_then(|d| d.get("repo_owner"))
                .and_then(|v| v.as_str())
        })
        .unwrap_or("")
        .to_string();

    let repo_name = payload
        .get("repo_name")
        .and_then(|v| v.as_str())
        .or_else(|| {
            payload
                .get("coderhelm")
                .and_then(|d| d.get("repo_name"))
                .and_then(|v| v.as_str())
        })
        .unwrap_or("")
        .to_string();

    // ── Project + label filtering ────────────────────────────────────────────
    let jira_config = state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key(
            "pk",
            aws_sdk_dynamodb::types::AttributeValue::S(team_id.to_string()),
        )
        .key(
            "sk",
            aws_sdk_dynamodb::types::AttributeValue::S("JIRA#config".to_string()),
        )
        .send()
        .await
        .ok()
        .and_then(|r| r.item);

    // Check trigger label
    let trigger_label = jira_config
        .as_ref()
        .and_then(|item| item.get("trigger_label").and_then(|v| v.as_s().ok()))
        .map(|s| s.to_string())
        .unwrap_or_else(|| "coderhelm".to_string());

    // The trigger: the team's label on the ticket, or the ticket assigned
    // to CoderHelm.
    let (issue_labels, assignee_name) = (labels_of(issue), assignee_of(issue));
    let (has_label, is_assigned) = ticket_triggers(issue, &trigger_label);

    info!(
        labels = ?issue_labels,
        raw_labels = ?issue.get("fields").and_then(|f| f.get("labels")),
        assignee = %assignee_name,
        trigger_label = %trigger_label,
        has_label,
        is_assigned,
        "Jira trigger check"
    );

    if !has_label && !is_assigned {
        let tk = issue.get("key").and_then(|v| v.as_str()).unwrap_or("?");
        info!(ticket_key = %tk, label = %trigger_label, "Skipping — no trigger label or assignee match");
        log_jira_event(
            state, started, team_id, event_type, tk, "", "filtered", None,
        )
        .await;
        return Ok(StatusCode::OK);
    }

    // Check project is enabled (if any projects are configured)
    let project_key = issue
        .get("fields")
        .and_then(|f| f.get("project"))
        .and_then(|p| p.get("key"))
        .and_then(|v| v.as_str())
        .unwrap_or("");

    if !project_key.is_empty() {
        let project_item = state
            .dynamo
            .get_item()
            .table_name(&state.config.jira_config_table_name)
            .key(
                "pk",
                aws_sdk_dynamodb::types::AttributeValue::S(team_id.to_string()),
            )
            .key(
                "sk",
                aws_sdk_dynamodb::types::AttributeValue::S(format!("JIRA#PROJECT#{project_key}")),
            )
            .send()
            .await
            .ok()
            .and_then(|r| r.item);

        // If the project item exists and is disabled, skip
        if let Some(ref item) = project_item {
            let enabled = item
                .get("enabled")
                .and_then(|v| v.as_bool().ok())
                .copied()
                .unwrap_or(false);
            if !enabled {
                info!(project_key, "Skipping — Jira project not enabled");
                let tk = issue.get("key").and_then(|v| v.as_str()).unwrap_or("?");
                log_jira_event(
                    state, started, team_id, event_type, tk, "", "filtered", None,
                )
                .await;
                return Ok(StatusCode::OK);
            }
        }
        // If no project item exists at all, allow (no project filtering configured)
    }

    let title = issue
        .get("fields")
        .and_then(|f| f.get("summary"))
        .and_then(|v| v.as_str())
        .or_else(|| issue.get("title").and_then(|v| v.as_str()))
        .unwrap_or("")
        .to_string();

    let raw_description = issue
        .get("fields")
        .and_then(|f| f.get("description"))
        .or_else(|| issue.get("description"));

    let desc_type = match raw_description {
        Some(Value::String(_)) => "string",
        Some(Value::Object(_)) => "object(ADF)",
        Some(Value::Null) => "null",
        Some(_) => "other",
        None => "none",
    };

    info!(
        team_id,
        ticket_key = issue.get("key").and_then(|v| v.as_str()).unwrap_or("?"),
        has_fields = issue.get("fields").is_some(),
        has_description = raw_description.is_some(),
        description_type = desc_type,
        "Jira ticket description debug"
    );

    let body_text = match raw_description {
        Some(Value::String(s)) => s.clone(),
        Some(other) => common::jira_text::adf_text(other),
        None => String::new(),
    };

    info!(
        team_id,
        body_len = body_text.len(),
        body_preview = common::truncate_str(&body_text, 200),
        "Jira ticket body extracted"
    );

    let ticket_key = issue
        .get("key")
        .and_then(|v| v.as_str())
        .or_else(|| issue.get("id").and_then(|v| v.as_str()))
        .unwrap_or("JIRA-UNKNOWN");

    let sender = payload
        .get("user")
        .and_then(|u| u.get("displayName"))
        .and_then(|v| v.as_str())
        .or_else(|| {
            payload
                .get("user")
                .and_then(|u| u.get("name"))
                .and_then(|v| v.as_str())
        })
        .unwrap_or("jira")
        .to_string();
    // A ticket given from For you: the label came from the Jira app, so the
    // event names the app; the person who gave it is the owner.
    let requester = match super::foryou_give::owner_for_event(state, team_id, ticket_key).await {
        Some(owner) => Some(owner),
        None => payload
            .get("user")
            .and_then(common::requester::Requester::jira_user),
    };
    remember_jira_users(state, team_id, payload).await;

    info!(
        team_id,
        installation_id, ticket_key, repo_owner, repo_name, "Jira webhook received"
    );

    // A follow-up CoderHelm filed never starts a run from its label or
    // assignee, even when a person added the trigger label by hand: one
    // comment says so and how a person starts it (Start a run in
    // CoderHelm). Follow-ups never cascade.
    let followup_of = match common::followup_tickets::source_of_labels(&issue_labels) {
        Some(src) => Some(src),
        None => followup_record_source(state, team_id, ticket_key)
            .await
            .or_else(|| common::followup_tickets::source_of_body(&body_text)),
    };
    if let Some(of) = followup_of {
        info!(team_id, ticket_key, of = %of, "Jira follow-up: no run starts from its label or assignee");
        let held = HeldFollowup {
            key: ticket_key,
            source: &of,
            title: &title,
            body: &body_text,
            repo: &if repo_owner.is_empty() {
                String::new()
            } else {
                format!("{repo_owner}/{repo_name}")
            },
            ticket_type: common::messages::ticket_type_of_jira(issue),
        };
        hold_followup(state, team_id, jira_config.as_ref(), &held).await;
        log_jira_event(
            state,
            started,
            team_id,
            event_type,
            ticket_key,
            &title,
            "followup_held",
            None,
        )
        .await;
        return Ok(StatusCode::OK);
    }

    // Trigger gate: block while a run is in flight; on a completed latest
    // run, only re-trigger when the ticket content actually changed. The
    // hash must match what the worker stores on the run record, so it is
    // computed from the same title/body/attachment-keys the TicketMessage
    // will carry.
    let expected_keys = super::trigger_gate::expected_attachment_keys(team_id, ticket_key, payload);
    let context_hash = common::ticket_context_hash(&title, &body_text, &expected_keys);
    match super::trigger_gate::gate_ticket_trigger(
        state,
        team_id,
        ticket_key,
        Some(&context_hash),
        false,
        super::trigger_gate::jira_reopened(payload),
        None,
        super::trigger_gate::jira_retry_gesture(payload, &trigger_label),
    )
    .await
    {
        super::trigger_gate::TicketGate::OpenPr(pr) => {
            // The ticket's PR is open: the edit is feedback on it, read by
            // the worker first (like a comment), never a second run.
            let note = super::trigger_gate::edit_note(&pr, &title, &body_text);
            let message = WorkerMessage::JiraComment(crate::models::JiraCommentMessage {
                team_id: team_id.to_string(),
                installation_id,
                ticket_id: ticket_key.to_string(),
                title: title.clone(),
                run_id: pr.run_id.clone(),
                run_status: pr.run_status.clone(),
                pr_number: pr.pr_number,
                repo_owner: pr.repo_owner.clone(),
                repo_name: pr.repo_name.clone(),
                author: sender.clone(),
                comment: note.clone(),
                context_hash: context_hash.clone(),
                action: Some(Box::new(WorkerMessage::Feedback(
                    crate::models::FeedbackMessage {
                        team_id: team_id.to_string(),
                        installation_id,
                        run_id: pr.run_id.clone(),
                        repo_owner: pr.repo_owner.clone(),
                        repo_name: pr.repo_name.clone(),
                        pr_number: pr.pr_number,
                        review_id: 0,
                        review_body: format!("Jira ticket edited by {sender}: {note}"),
                        said: persons_edit(&payload["user"], &sender, &note),
                        comments: vec![],
                        trigger_author: String::new(),
                        ..Default::default()
                    },
                ))),
                ..Default::default()
            });
            let result = send_to_queue(state, &state.config.ticket_queue_url, &message).await;
            let repo_display = format!("{}/{}", pr.repo_owner, pr.repo_name);
            log_jira_event(
                state,
                started,
                team_id,
                event_type,
                ticket_key,
                &title,
                if result.is_ok() {
                    "sent_to_pr"
                } else {
                    "error"
                },
                Some(&repo_display),
            )
            .await;
            return result;
        }
        super::trigger_gate::TicketGate::SkipInFlight
        | super::trigger_gate::TicketGate::WithPerson(_) => {
            log_jira_event(
                state,
                started,
                team_id,
                event_type,
                ticket_key,
                &title,
                "duplicate",
                None,
            )
            .await;
            return Ok(StatusCode::OK);
        }
        super::trigger_gate::TicketGate::SkipUnchanged => {
            log_jira_event(
                state,
                started,
                team_id,
                event_type,
                ticket_key,
                &title,
                "unchanged",
                None,
            )
            .await;
            return Ok(StatusCode::OK);
        }
        super::trigger_gate::TicketGate::Enqueue => {}
    }

    // At the token limit the ticket still starts: the worker pauses its run
    // at the start, typed, and it goes on by itself when the month turns or
    // the limit is raised (`token_room`). A ticket is never dropped.
    if super::github_webhook::check_run_budget(state, team_id)
        .await
        .is_some()
    {
        info!(
            team_id,
            ticket_key, "Token limit reached: the run starts paused"
        );
    }

    // Atomic dedup: write a short-lived lock to prevent duplicate SQS sends
    // when Forge fires the same event twice in quick succession.
    let dedup_key = format!("DEDUP#jira#{ticket_key}");
    let dedup_ttl = (chrono::Utc::now() + chrono::Duration::minutes(5))
        .timestamp()
        .to_string();
    let dedup_result = state
        .dynamo
        .put_item()
        .table_name(&state.config.jira_events_table_name)
        .item("team_id", attr_s(team_id))
        .item("event_id", attr_s(&dedup_key))
        .item(
            "expires_at",
            aws_sdk_dynamodb::types::AttributeValue::N(dedup_ttl),
        )
        .condition_expression("attribute_not_exists(team_id)")
        .send()
        .await;

    if dedup_result.is_err() {
        info!(
            ticket_key,
            "Skipping — duplicate Forge event (dedup lock exists)"
        );
        log_jira_event(
            state,
            started,
            team_id,
            event_type,
            ticket_key,
            &title,
            "duplicate",
            None,
        )
        .await;
        return Ok(StatusCode::OK);
    }

    // Upload image attachments to S3 (sent by Forge as base64)
    let image_attachments = upload_image_attachments(state, team_id, ticket_key, payload).await;

    // Acquire ticket lock to prevent duplicate concurrent runs
    match acquire_ticket_lock(state, team_id, ticket_key).await {
        common::ticket_lock::Lock::Acquired => {}
        common::ticket_lock::Lock::Held => {
            log_jira_event(
                state,
                started,
                team_id,
                event_type,
                ticket_key,
                &title,
                "lock_held",
                None,
            )
            .await;
            return Ok(StatusCode::OK);
        }
        // The lock couldn't be read: no run starts, and the event's dedup
        // mark goes so the event sent again is taken.
        common::ticket_lock::Lock::Unavailable(_) => {
            let _ = state
                .dynamo
                .delete_item()
                .table_name(&state.config.jira_events_table_name)
                .key("team_id", attr_s(team_id))
                .key("event_id", attr_s(&dedup_key))
                .send()
                .await;
            log_jira_event(
                state,
                started,
                team_id,
                event_type,
                ticket_key,
                &title,
                "lock_unavailable",
                None,
            )
            .await;
            return Ok(StatusCode::SERVICE_UNAVAILABLE);
        }
    }

    // What people already wrote on the ticket (the app sends its comments
    // with the event) is kept, so the run reads it before it plans.
    super::ticket_comments::keep_jira_existing(state, team_id, ticket_key, payload).await;

    // Who it's assigned to decides where it runs (local runs); a give may
    // choose once. Assigning alone never reaches here: only the label or a
    // give starts a run.
    let (assignee, route_override, plan_on) =
        super::local_runs::ticket_route(state, team_id, ticket_key, assignee_account_of(issue))
            .await;
    let message = WorkerMessage::Ticket(TicketMessage {
        team_id: team_id.to_string(),
        installation_id,
        source: TicketSource::Jira,
        ticket_id: ticket_key.to_string(),
        title: title.clone(),
        body: body_text,
        assignee_id: assignee.member().map(str::to_string),
        assignee_link: assignee.problem().map(str::to_string),
        assignee_account: Some(assignee_account_of(issue).to_string()).filter(|a| !a.is_empty()),
        // The event carries the issue as Jira has it now: settled by the
        // tracker (`common::local_runs::assignee`).
        route_from: Some(tracker_said(assignee_account_of(issue))),
        route_override,
        plan_on,
        repo_owner: repo_owner.clone(),
        repo_name: repo_name.clone(),
        issue_number: 0,
        sender,
        requester,
        image_attachments,
        ticket_type: common::messages::ticket_type_of_jira(issue),
        // The tickets linked to this one: their criteria are part of the
        // change (`related_tickets`).
        related: common::related_tickets::from_payload(payload),
        ..Default::default()
    });

    let result = send_to_queue(state, &state.config.ticket_queue_url, &message).await;

    let status_str = if result.is_ok() { "processed" } else { "error" };
    let repo_display = if repo_owner.is_empty() && repo_name.is_empty() {
        String::new()
    } else {
        format!("{repo_owner}/{repo_name}")
    };
    log_jira_event(
        state,
        started,
        team_id,
        event_type,
        ticket_key,
        &title,
        status_str,
        Some(&repo_display),
    )
    .await;

    result
}

/// Forge app handler — `/webhooks/jira` (no token).
///
/// Authenticates with `coderhelm.forge_secret` in the JSON body, checked
/// against the team's stored secret. `coderhelm.team_id` (or, for older Forge
/// installs, `coderhelm.installation_id`) only names the team to check.
pub async fn handle_forge(
    State(state): State<Arc<AppState>>,
    body: Bytes,
) -> Result<StatusCode, StatusCode> {
    let payload: Value = serde_json::from_slice(&body).map_err(|e| {
        error!("Failed to parse Forge Jira webhook body: {e}");
        StatusCode::BAD_REQUEST
    })?;

    // The installation in the payload only helps find the team when the Forge
    // app sends no team_id. It never chooses which installation the work runs
    // under: that is always the one stored for the team (below).
    let payload_installation_id = payload
        .pointer("/coderhelm/installation_id")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);

    // team_id is now the primary identifier, set by the Forge app
    let team_id = payload
        .pointer("/coderhelm/team_id")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());

    // Hosted side of hybrid: the Forge app was set up with a self-hosted
    // install's id, so the event goes to that install through the relay.
    if let Some(tid) = team_id
        .as_deref()
        .filter(|t| common::hybrid::sign::is_install_id(t))
    {
        if let Some(code) = super::hybrid::relay_jira(&state, tid, "event", &body).await {
            return Ok(code);
        }
    }

    let team_id = match team_id {
        Some(tid) if !tid.is_empty() => {
            if tid.starts_with("TEAM#") {
                tid
            } else {
                format!("TEAM#{tid}")
            }
        }
        _ => {
            // Fallback: resolve team via GitHub installation GSI
            if payload_installation_id == 0 {
                warn!("Forge Jira webhook: missing both team_id and installation_id");
                return Err(StatusCode::BAD_REQUEST);
            }
            match super::github_webhook::resolve_team_by_installation(
                &state,
                payload_installation_id,
            )
            .await
            {
                Some(tid) => tid,
                None => {
                    warn!(
                        installation_id = payload_installation_id,
                        "Forge Jira webhook: no team linked to installation"
                    );
                    return Err(StatusCode::UNAUTHORIZED);
                }
            }
        }
    };

    // Verify this team actually exists by checking jira config
    let config_item = state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", attr_s(&team_id))
        .key("sk", attr_s("JIRA#config"))
        .send()
        .await
        .ok()
        .and_then(|r| r.item);

    if config_item.is_none() {
        warn!(team_id, "Forge Jira webhook: team not configured");
        return Err(StatusCode::UNAUTHORIZED);
    }

    // Verify forge_secret from the payload matches stored secret
    let request_secret = payload
        .pointer("/coderhelm/forge_secret")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let stored_secret = config_item
        .as_ref()
        .and_then(|item| item.get("forge_secret"))
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("");
    if !forge_secret_matches(stored_secret, request_secret) {
        warn!(
            team_id,
            "Forge Jira webhook: invalid or missing forge_secret"
        );
        return Err(StatusCode::FORBIDDEN);
    }

    // The app's version (none from builds before it reported one), so the
    // team sees when its site runs an older app.
    Box::pin(super::jira_app_status::record(
        &state,
        &team_id,
        config_item.as_ref(),
        &payload,
    ))
    .await;

    // The app runs another version than last seen, or the record lacks a
    // link the app always registers (a trigger it gained after it
    // registered): the app is asked to register again, here, before anyone
    // reads a missing link.
    let event_version = payload
        .pointer("/coderhelm/app_version")
        .and_then(|v| v.as_str());
    if super::jira_heal::wants_heal(config_item.as_ref(), event_version) {
        Box::pin(super::jira_heal::heal(
            &state,
            &team_id,
            config_item.as_ref(),
        ))
        .await;
    }

    // Hosted side of hybrid: the team linked its Jira site to a self-hosted
    // install. The event passed the team's own check; it goes there, and is
    // not handled here as well.
    if let Some(code) = super::hybrid_jira::relay_team(&state, &team_id, "site", &body).await {
        return Ok(code);
    }

    // The team's own GitHub installation, always from its record.
    let installation_id = state
        .dynamo
        .get_item()
        .table_name(&state.config.teams_table_name)
        .key("team_id", attr_s(&team_id))
        .key("sk", attr_s("META"))
        .send()
        .await
        .map_err(|e| {
            error!(
                team_id,
                "Forge Jira webhook: could not read team record: {e}"
            );
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .item()
        .and_then(|item| {
            item.get("github_installation_id")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse::<u64>().ok())
        })
        .unwrap_or(0);
    if payload_installation_id != 0 && payload_installation_id != installation_id {
        warn!(
            team_id,
            payload_installation_id,
            installation_id,
            "Forge Jira webhook: payload installation differs from the team's — using the team's"
        );
    }

    info!(team_id, installation_id, "Forge Jira webhook received");

    // The team's sprint is read again behind this event, for Navigator and
    // For you (they never read Jira on a person's request).
    read_team_sprint_again(&state, &team_id);
    process_jira_payload(&state, &team_id, installation_id, &payload).await
}

/// The Forge secret check, in constant time so the comparison doesn't leak
/// how much of a guess was right. An unset stored secret never matches.
pub(crate) fn forge_secret_matches(stored: &str, given: &str) -> bool {
    !stored.is_empty() && bool::from(stored.as_bytes().ct_eq(given.as_bytes()))
}

/// Handle a Jira comment event — retry failed runs or send feedback for completed runs with PRs.
async fn handle_jira_comment(
    state: &AppState,
    started: Clock,
    team_id: &str,
    installation_id: u64,
    payload: &Value,
    issue: &Value,
) -> Result<StatusCode, StatusCode> {
    let ticket_key = issue.get("key").and_then(|v| v.as_str()).unwrap_or("");

    if ticket_key.is_empty() {
        return Ok(StatusCode::OK);
    }

    // Jira sends the body as a document (JSON, or JSON in a string); keep
    // its words only.
    let comment_body = payload
        .get("comment")
        .and_then(|c| c.get("body"))
        .map(common::jira_text::body_text)
        .unwrap_or_default();
    let comment_body = comment_body.as_str();

    let comment_author = payload
        .get("comment")
        .and_then(|c| c.get("author"))
        .and_then(|a| a.get("displayName"))
        .and_then(|v| v.as_str())
        .unwrap_or("");

    // CoderHelm's own comments (its acknowledgement included) and other
    // apps' are never read: one of them must never start anything.
    let author_kind = payload
        .pointer("/comment/author/accountType")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if !common::ticket_comments::is_person(
        common::ticket_comments::Source::Jira,
        comment_author,
        author_kind,
        comment_body,
    ) {
        info!(ticket_key, "Skipping own comment");
        return Ok(StatusCode::OK);
    }
    let comment_id = match payload.pointer("/comment/id") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        _ => String::new(),
    };
    // The comment it replies to, when it is a reply in a Jira thread.
    let comment_parent = payload
        .get("comment")
        .map(super::ticket_comments::jira_parent_id)
        .unwrap_or_default();

    info!(team_id, ticket_key, comment_author, "Jira comment received");
    let requester = payload
        .pointer("/comment/author")
        .and_then(common::requester::Requester::jira_user);
    remember_jira_users(state, team_id, payload).await;

    // Upload image attachments from the Forge payload (if any)
    let fresh_images = upload_image_attachments(state, team_id, ticket_key, payload).await;

    // Find the most recent run for this ticket.
    // Paginate because DynamoDB limit applies before filter_expression.
    let mut run_item_found: Option<
        std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
    > = None;
    let mut exclusive_start_key: Option<
        std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
    > = None;
    for _ in 0..10 {
        let mut q = state
            .dynamo
            .query()
            .table_name(&state.config.runs_table_name)
            .key_condition_expression("team_id = :tid")
            .filter_expression("ticket_id = :ticket")
            .expression_attribute_values(":tid", attr_s(team_id))
            .expression_attribute_values(":ticket", attr_s(ticket_key))
            .scan_index_forward(false)
            .limit(100);
        if let Some(ref start) = exclusive_start_key {
            for (k, v) in start {
                q = q.exclusive_start_key(k.clone(), v.clone());
            }
        }
        let result = q.send().await.map_err(|e| {
            error!("Failed to query runs for Jira comment: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
        if let Some(item) = result.items().first() {
            run_item_found = Some(item.clone());
            break;
        }
        match result.last_evaluated_key() {
            Some(lek) => exclusive_start_key = Some(lek.clone()),
            None => break,
        }
    }

    let Some(run_item) = run_item_found.as_ref() else {
        // No run yet. The comment is stored only when the ticket is
        // CoderHelm's to work (its trigger label, or assigned to it): the
        // run that starts reads it before it plans. A comment on any other
        // ticket is not stored; if a run starts there later, the event
        // that starts it brings the ticket's comments.
        let trigger_label = team_trigger_label(state, team_id).await;
        let (has_label, is_assigned) = ticket_triggers(issue, &trigger_label);
        if !common::ticket_comments::stores_before_run(false, has_label, is_assigned) {
            info!(
                ticket_key,
                "No runs found for Jira comment and the ticket isn't CoderHelm's — not stored"
            );
            return Ok(StatusCode::OK);
        }
        info!(
            ticket_key,
            has_label,
            is_assigned,
            "No runs found for Jira comment — kept for the run that starts on the ticket"
        );
        super::ticket_comments::keep(
            state,
            &super::ticket_comments::Incoming {
                team_id,
                installation_id,
                source: common::ticket_comments::Source::Jira,
                ticket_id: ticket_key,
                comment_id: &comment_id,
                author: comment_author,
                author_kind,
                author_id: payload
                    .pointer("/comment/author/accountId")
                    .and_then(|v| v.as_str())
                    .unwrap_or(""),
                parent_id: &comment_parent,
                text: comment_body,
                ..Default::default()
            },
        )
        .await;
        return Ok(StatusCode::OK);
    };

    let run_status = run_item
        .get("status")
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("");

    let run_id = run_item
        .get("run_id")
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("");

    let pr_number = run_item
        .get("pr_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);

    let repo = run_item
        .get("repo")
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("");

    let parts: Vec<&str> = repo.splitn(2, '/').collect();
    let (repo_owner, repo_name) = if parts.len() == 2 {
        (parts[0], parts[1])
    } else {
        ("", "")
    };

    let title = run_item
        .get("title")
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("");

    let pr_outcome = run_item
        .get("pr_outcome")
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("");

    // A run is working on the ticket: the comment is kept for it,
    // acknowledged on the ticket, and read at the run's next step (an
    // answer to its questions, an instruction, or a request to stop). It
    // used to be dropped here.
    if common::ticket_comments::run_working(run_status) {
        let received = super::ticket_comments::receive(
            state,
            &super::ticket_comments::Incoming {
                team_id,
                installation_id,
                source: common::ticket_comments::Source::Jira,
                ticket_id: ticket_key,
                comment_id: &comment_id,
                author: comment_author,
                author_kind,
                author_id: payload
                    .pointer("/comment/author/accountId")
                    .and_then(|v| v.as_str())
                    .unwrap_or(""),
                parent_id: &comment_parent,
                text: comment_body,
                title,
                run_id,
                run_status,
                pr_number,
                repo_owner,
                repo_name,
            },
        )
        .await?;
        info!(
            ticket_key,
            run_status, run_id, "Jira comment kept for the run in progress"
        );
        log_jira_event(
            state,
            started,
            team_id,
            "comment_kept",
            ticket_key,
            title,
            match received {
                super::ticket_comments::Received::Kept(..) => "queued",
                _ => "duplicate",
            },
            None,
        )
        .await;
        return Ok(StatusCode::OK);
    }

    // The ticket's current text (re-fetched by Forge) rather than the stale
    // body from the previous run.
    let raw_description = issue
        .get("fields")
        .and_then(|f| f.get("description"))
        .or_else(|| issue.get("description"));
    let fresh_body = match raw_description {
        Some(Value::String(s)) => s.clone(),
        Some(other) => common::jira_text::adf_text(other),
        None => run_item
            .get("body")
            .and_then(|v| v.as_s().ok())
            .map(|s| s.to_string())
            .unwrap_or_default(),
    };
    let fresh_title = issue
        .get("fields")
        .and_then(|f| f.get("summary"))
        .and_then(|v| v.as_str())
        .filter(|t| !t.is_empty())
        .unwrap_or(title)
        .to_string();
    let expected_keys = super::trigger_gate::expected_attachment_keys(team_id, ticket_key, payload);
    let context_hash = common::ticket_context_hash(&fresh_title, &fresh_body, &expected_keys);

    // A run that waits on a person: this comment is the answer, and the run
    // it starts takes up the waiting run's plan and branch, as Retry does
    // (`run_wake`).
    let (resumes, waiting_for) = super::run_wake::comment_wakes(run_item);
    // What the comment would start if it asks for work: feedback on the
    // run's PR while that PR is open, otherwise a run with the comment as
    // added context. The worker reads the comment first and decides.
    let pr_open = pr_number > 0
        && matches!(run_status, "completed" | "success")
        && !matches!(pr_outcome, "closed" | "merged");
    let action = if pr_open {
        WorkerMessage::Feedback(crate::models::FeedbackMessage {
            team_id: team_id.to_string(),
            installation_id,
            run_id: run_id.to_string(),
            repo_owner: repo_owner.to_string(),
            repo_name: repo_name.to_string(),
            pr_number,
            review_id: 0,
            review_body: format!("Jira comment by {comment_author}: {comment_body}"),
            said: vec![common::messages::Said::comment(
                comment_author,
                comment_body,
            )],
            comments: vec![],
            // Not a GitHub comment: nobody to address on the PR.
            trigger_author: String::new(),
            ..Default::default()
        })
    } else {
        let extended_body = if comment_body.is_empty() {
            fresh_body.clone()
        } else {
            format!("{fresh_body}\n\n---\n\n**Additional context (from Jira comment by {comment_author}):**\n\n{comment_body}")
        };
        let assignee =
            crate::identity::assignee_of_jira_account(state, team_id, assignee_account_of(issue))
                .await;
        WorkerMessage::Ticket(TicketMessage {
            team_id: team_id.to_string(),
            installation_id,
            source: TicketSource::Jira,
            ticket_id: ticket_key.to_string(),
            title: title.to_string(),
            body: extended_body,
            repo_owner: String::new(), // let worker auto-detect via select_repo
            repo_name: String::new(),
            issue_number: 0,
            sender: comment_author.to_string(),
            requester,
            image_attachments: if !fresh_images.is_empty() {
                fresh_images.clone()
            } else {
                run_item
                    .get("image_attachments")
                    .and_then(|v| v.as_s().ok())
                    .and_then(|s| serde_json::from_str(s).ok())
                    .unwrap_or_default()
            },
            ticket_type: common::messages::ticket_type_of_jira(issue),
            assignee_id: assignee.member().map(str::to_string),
            assignee_link: assignee.problem().map(str::to_string),
            // The give's one-off route, as the run it follows started.
            route_override: run_item
                .get(common::local_runs::route::FIELD_OVERRIDE)
                .and_then(|v| v.as_s().ok())
                .cloned()
                .filter(|r| !r.is_empty()),
            assignee_account: Some(assignee_account_of(issue).to_string())
                .filter(|a| !a.is_empty()),
            route_from: Some(tracker_said(assignee_account_of(issue))),
            resume_from: if resumes {
                super::run_wake::resumed_from(run_item)
            } else {
                None
            },
            ..Default::default()
        })
    };

    let message = WorkerMessage::JiraComment(crate::models::JiraCommentMessage {
        team_id: team_id.to_string(),
        installation_id,
        ticket_id: ticket_key.to_string(),
        title: fresh_title,
        run_id: run_id.to_string(),
        run_status: run_status.to_string(),
        pr_number,
        repo_owner: repo_owner.to_string(),
        repo_name: repo_name.to_string(),
        author: comment_author.to_string(),
        comment: comment_body.to_string(),
        comment_id,
        context_hash,
        action: Some(Box::new(action)),
        resumes: Some(resumes),
        waiting_for,
        model_retries: 0,
    });
    info!(
        team_id,
        ticket_key, run_id, run_status, "Jira comment sent to the worker to read"
    );
    let result = send_to_queue(state, &state.config.ticket_queue_url, &message).await;
    let repo_display = format!("{repo_owner}/{repo_name}");
    log_jira_event(
        state,
        started,
        team_id,
        "comment_read",
        ticket_key,
        title,
        if result.is_ok() { "queued" } else { "error" },
        Some(&repo_display),
    )
    .await;
    result
}

async fn send_to_queue(
    state: &AppState,
    queue_url: &str,
    message: &WorkerMessage,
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
        .send()
        .await
        .map_err(|e| {
            error!("Failed to send Jira message to SQS: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    Ok(StatusCode::ACCEPTED)
}

/// The Jira users a payload names with both an account id and a name (who
/// acted, the comment's author, the ticket's reporter, creator and assignee).
fn named_jira_users(payload: &Value) -> Vec<common::requester::Requester> {
    let mut out: Vec<common::requester::Requester> = Vec::new();
    for at in [
        "/user",
        "/comment/author",
        "/issue/fields/reporter",
        "/issue/fields/creator",
        "/issue/fields/assignee",
    ] {
        let Some(r) = payload
            .pointer(at)
            .and_then(common::requester::Requester::jira_user)
        else {
            continue;
        };
        if r.jira_id().is_some() && !r.name.is_empty() && !out.iter().any(|o| o.key == r.key) {
            out.push(r);
        }
    }
    out
}

/// Keeps the name and email of every Jira user a payload names, by account
/// id, so runs that recorded only the account id can show the person's name.
/// An update, never a put: the row also holds who linked the account
/// (kept by `crate::identity`), which an event must not erase. The
/// email kept here is only ever a suggestion on For you, never a link.
async fn remember_jira_users(state: &AppState, team_id: &str, payload: &Value) {
    let now = chrono::Utc::now().to_rfc3339();
    for r in named_jira_users(payload) {
        let Some(id) = r.jira_id() else { continue };
        let mut update = state
            .dynamo
            .update_item()
            .table_name(&state.config.settings_table_name)
            .key("pk", attr_s(team_id))
            .key("sk", attr_s(&common::requester::jira_user_sk(id)))
            .expression_attribute_names("#n", "name")
            .expression_attribute_values(":n", attr_s(&r.name))
            .expression_attribute_values(":t", attr_s(&now));
        update = if r.email.is_empty() {
            update.update_expression("SET #n = :n, seen_at = :t")
        } else {
            update
                .update_expression("SET #n = :n, seen_at = :t, email = :e")
                .expression_attribute_values(":e", attr_s(&r.email))
        };
        if let Err(e) = update.send().await {
            warn!(team_id, error = %e, "Could not keep a Jira user's name");
        }
        // Where this account was seen, for For you's "Is this you?": a few
        // ticket keys, never more (a full set or one already there is left).
        let Some(key) = payload
            .pointer("/issue/key")
            .and_then(Value::as_str)
            .filter(|k| common::foryou::is_ticket_key(k))
        else {
            continue;
        };
        let seen = state
            .dynamo
            .update_item()
            .table_name(&state.config.settings_table_name)
            .key("pk", attr_s(team_id))
            .key("sk", attr_s(&common::requester::jira_user_sk(id)))
            .update_expression("ADD seen_on :k")
            .condition_expression(
                "attribute_exists(pk) AND (attribute_not_exists(seen_on) OR size(seen_on) < :max)",
            )
            .expression_attribute_values(
                ":k",
                aws_sdk_dynamodb::types::AttributeValue::Ss(vec![key.to_string()]),
            )
            .expression_attribute_values(
                ":max",
                aws_sdk_dynamodb::types::AttributeValue::N(
                    common::foryou::SEEN_ON_KEEP.to_string(),
                ),
            )
            .send()
            .await;
        if let Err(e) = seen {
            let full = e
                .as_service_error()
                .is_some_and(|s| s.is_conditional_check_failed_exception());
            if !full {
                warn!(team_id, error = %e, "Could not keep where a Jira user was seen");
            }
        }
    }
}

/// Log a Jira webhook event to the jira-events table, with how long it took
/// since `clock` started (the Deliveries page's time for it).
#[allow(clippy::too_many_arguments)]
async fn log_jira_event(
    state: &AppState,
    clock: Clock,
    team_id: &str,
    event_type: &str,
    ticket_key: &str,
    title: &str,
    status: &str,
    repo: Option<&str>,
) {
    let event_id = ulid::Ulid::new().to_string();
    let now = chrono::Utc::now().to_rfc3339();
    // TTL: 1 day
    let expires_at = (chrono::Utc::now() + chrono::Duration::days(1))
        .timestamp()
        .to_string();

    let mut put = state
        .dynamo
        .put_item()
        .table_name(&state.config.jira_events_table_name)
        .item("team_id", attr_s(team_id))
        .item("event_id", attr_s(&event_id))
        .item("event_type", attr_s(event_type))
        .item("ticket_key", attr_s(ticket_key))
        .item("title", attr_s(title))
        .item("status", attr_s(status))
        .item("created_at", attr_s(&now))
        .item(
            "expires_at",
            aws_sdk_dynamodb::types::AttributeValue::N(expires_at),
        );

    if let Some(r) = repo {
        put = put.item("repo", attr_s(r));
    }
    let duration_ms = clock.ms();
    if let Some(ms) = duration_ms {
        put = put.item(
            "duration_ms",
            aws_sdk_dynamodb::types::AttributeValue::N(ms.to_string()),
        );
    }
    // Counted by the Deliveries overview as it is written.
    put = put.item(
        common::deliveries_rollup::ROLLED,
        aws_sdk_dynamodb::types::AttributeValue::N("1".into()),
    );

    if let Err(e) = put.send().await {
        error!("Failed to log Jira event: {e}");
        return;
    }
    let logged = serde_json::json!({
        "event_id": event_id,
        "event_type": event_type,
        "ticket_key": ticket_key,
        "status": status,
        "created_at": now,
        "repo": repo.unwrap_or(""),
        "duration_ms": duration_ms,
    });
    if let Some(d) = super::deliveries::jira_to_delivery(&logged) {
        let store = common::deliveries_rollup::Dynamo {
            client: &state.dynamo,
            table: &state.config.settings_table_name,
        };
        common::deliveries_rollup::apply(&store, team_id, None, &d).await;
    }
}

/// Query Jira events for a team (used by the Events tab API).
pub async fn list_jira_events(
    state: &AppState,
    team_id: &str,
    limit: i32,
) -> Result<Vec<serde_json::Value>, StatusCode> {
    let result = state
        .dynamo
        .query()
        .table_name(&state.config.jira_events_table_name)
        .key_condition_expression("team_id = :tid")
        .expression_attribute_values(":tid", attr_s(team_id))
        .scan_index_forward(false)
        .limit(limit)
        .send()
        .await
        .map_err(|e| {
            error!("Failed to query Jira events: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let events: Vec<serde_json::Value> = result
        .items()
        .iter()
        .filter(|item| {
            // Skip dedup lock records (DEDUP#jira#...)
            let eid = item
                .get("event_id")
                .and_then(|v| v.as_s().ok())
                .map(|s| s.as_str())
                .unwrap_or("");
            !eid.starts_with("DEDUP#")
        })
        .map(|item| {
            let s = |key: &str| -> &str {
                item.get(key)
                    .and_then(|v| v.as_s().ok())
                    .map(|s| s.as_str())
                    .unwrap_or("")
            };
            serde_json::json!({
                "event_id": s("event_id"),
                "event_type": s("event_type"),
                "ticket_key": s("ticket_key"),
                "title": s("title"),
                "status": s("status"),
                "repo": s("repo"),
                "created_at": s("created_at"),
                "duration_ms": item
                    .get("duration_ms")
                    .and_then(|v| v.as_n().ok())
                    .and_then(|n| n.parse::<u64>().ok()),
            })
        })
        .collect();

    Ok(events)
}

/// Upload base64-encoded image attachments from the Forge payload to S3.
/// Returns a Vec of ImageAttachment with S3 keys for inclusion in TicketMessage.
async fn upload_image_attachments(
    state: &AppState,
    team_id: &str,
    ticket_key: &str,
    payload: &Value,
) -> Vec<ImageAttachment> {
    let attachments = match payload.get("image_attachments").and_then(|v| v.as_array()) {
        Some(arr) if !arr.is_empty() => arr,
        _ => return vec![],
    };

    let mut results = Vec::new();
    for att in attachments {
        let filename = att["filename"].as_str().unwrap_or("image.png");
        let media_type = att["media_type"].as_str().unwrap_or("image/png");
        let data_b64 = match att["data_base64"].as_str() {
            Some(d) => d,
            None => continue,
        };

        let data = match base64_decode(data_b64) {
            Some(d) => d,
            None => {
                warn!(
                    team_id,
                    ticket_key, filename, "Failed to decode base64 image attachment"
                );
                continue;
            }
        };

        let safe_team = team_id.replace('#', "_");
        let s3_key = format!("attachments/{safe_team}/{ticket_key}/{filename}");

        match state
            .s3
            .put_object()
            .bucket(&state.config.bucket_name)
            .key(&s3_key)
            .body(aws_sdk_s3::primitives::ByteStream::from(data))
            .content_type(media_type)
            .send()
            .await
        {
            Ok(_) => {
                info!(team_id, ticket_key, filename, s3_key = %s3_key, "Uploaded image attachment to S3");
                results.push(ImageAttachment {
                    s3_key: s3_key.clone(),
                    media_type: media_type.to_string(),
                    filename: filename.to_string(),
                });
            }
            Err(e) => {
                warn!(team_id, ticket_key, filename, error = %e, "Failed to upload image attachment to S3");
            }
        }
    }
    results
}

fn base64_decode(input: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.decode(input).ok()
}

/// An edit of the ticket, for the run's later rounds too when a person made
/// it. Without a known type (`accountType`) it is this round's alone, like an
/// app's.
fn persons_edit(user: &Value, sender: &str, note: &str) -> Vec<common::messages::Said> {
    let kind = user["accountType"].as_str().unwrap_or("");
    let person = matches!(kind, "atlassian" | "customer")
        && common::ticket_comments::is_person(
            common::ticket_comments::Source::Jira,
            sender,
            kind,
            "",
        );
    let said = person.then(|| common::messages::Said::now(sender, note));
    said.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Only a person's edit is something later rounds were asked for.
    #[test]
    fn an_edit_is_kept_only_when_a_person_is_known_to_have_made_it() {
        let kept = |user: Value| persons_edit(&user, "Priya Raman", "Make it red").len();
        assert_eq!(kept(json!({"displayName": "Priya Raman"})), 0);
        assert_eq!(kept(json!({"accountType": "app"})), 0);
        assert_eq!(kept(json!({"accountType": "something new"})), 0);
        assert_eq!(kept(json!({"accountType": "atlassian"})), 1);
        assert_eq!(kept(json!({"accountType": "customer"})), 1);
        let own = json!({"accountType": "atlassian"});
        assert!(persons_edit(&own, "CoderHelm for Jira", "Make it red").is_empty());
    }

    #[test]
    fn a_ticket_is_coderhelms_by_its_label_or_its_assignee() {
        let issue = |labels: Value, assignee: Value| json!({"fields": {"labels": labels, "assignee": assignee}});
        // Neither: a ticket CoderHelm has nothing to do with.
        assert_eq!(
            ticket_triggers(
                &issue(json!(["backend"]), json!({"displayName": "Pat Doe"})),
                "coderhelm"
            ),
            (false, false)
        );
        assert_eq!(ticket_triggers(&json!({}), "coderhelm"), (false, false));
        // The label, as a string or an object, in any case, or with a repository.
        assert!(ticket_triggers(&issue(json!(["CoderHelm"]), Value::Null), "coderhelm").0);
        assert!(
            ticket_triggers(
                &issue(json!([{"name": "coderhelm:acme/web"}]), Value::Null),
                "coderhelm"
            )
            .0
        );
        // A team's own label.
        assert!(ticket_triggers(&issue(json!(["ai-fix"]), Value::Null), "AI-Fix").0);
        assert!(!ticket_triggers(&issue(json!(["coderhelm"]), Value::Null), "ai-fix").0);
        // Assigned to CoderHelm.
        assert_eq!(
            ticket_triggers(
                &issue(json!([]), json!({"displayName": "Coderhelm for Jira"})),
                "coderhelm"
            ),
            (false, true)
        );
    }

    #[test]
    fn forge_secret_must_match_exactly() {
        assert!(forge_secret_matches("s3cret-value", "s3cret-value"));
        assert!(!forge_secret_matches("s3cret-value", "s3cret-valuX"));
        assert!(!forge_secret_matches("s3cret-value", "s3cret"));
        assert!(!forge_secret_matches(
            "s3cret-value",
            "s3cret-value-and-more"
        ));
        assert!(!forge_secret_matches("s3cret-value", ""));
        // A team with no secret stored is never authenticated, even by an
        // empty secret in the payload.
        assert!(!forge_secret_matches("", ""));
        assert!(!forge_secret_matches("", "anything"));
    }

    #[test]
    fn every_named_jira_user_in_a_payload_is_kept_once() {
        let ada = json!({"accountId": "557058:0a1b2c3d-4e5f-6789-abcd-ef0123456789",
                         "displayName": "Ada Lovelace", "emailAddress": "ada@example.com"});
        let payload = json!({
            "user": ada,
            "comment": {"author": {"displayName": "Grace Hopper"}},
            "issue": {"fields": {
                "reporter": ada,
                "creator": {"accountId": "5b10ac8d82e05b22cc7d4ef5", "displayName": "Grace Hopper"},
                "assignee": {"accountId": "5b10ac8d82e05b22cc7d4ef6"},
            }},
        });
        let kept: Vec<(String, String)> = named_jira_users(&payload)
            .into_iter()
            .map(|r| (r.key, r.name))
            .collect();
        assert_eq!(
            kept,
            vec![
                (
                    "jira:557058:0a1b2c3d-4e5f-6789-abcd-ef0123456789".to_string(),
                    "Ada Lovelace".to_string()
                ),
                (
                    "jira:5b10ac8d82e05b22cc7d4ef5".to_string(),
                    "Grace Hopper".to_string()
                ),
            ]
        );
    }
}

#[cfg(test)]
mod voyage_compat_tests {
    use serde_json::json;

    /// The new app forwards a deleted issue with no fields. A gateway from
    /// before plan tickets reads it like any event without the trigger: it
    /// is filtered, nothing starts.
    #[test]
    fn a_deleted_issue_from_the_new_app_starts_nothing() {
        let p = json!({
            "webhookEvent": "jira:issue_deleted",
            "issue": { "key": "ACME-512", "id": "20001", "fields": {} },
            "coderhelm": { "team_id": "acme" },
        });
        assert_eq!(
            super::ticket_triggers(&p["issue"], "coderhelm"),
            (false, false)
        );
    }
}
