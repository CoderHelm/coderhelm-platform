//! Infrastructure vulnerabilities on the Security and Insights pages
//! (`common::infra_vuln` has the model, `worker::passes::infra_feeds` reads
//! the feeds and `worker::passes::infra_inventory` the team's accounts).
//!
//! - `GET /api/security/infrastructure/sources` — the public feeds: when
//!   each was last read, how many items, and its last error. Any team
//!   member.
//! - `GET /api/security/infrastructure/resources` — what runs in the team's
//!   connected accounts, one row per fix group, each account's last read
//!   and the permissions it was refused, and the accounts where the option
//!   is on but the role lacks the reads. Any team member.
//! - `GET /api/security/infrastructure` — the findings, one per fix, the
//!   counts and each account's state. Any team member. When the latest read
//!   is older than [`REFRESH_AFTER_SECS`], it also starts a refresh of the
//!   team's accounts in the background (at most one per team in that
//!   time), and says so (`refreshing`) with when it last read (`read_at`).
//! - `GET /api/security/infrastructure/insights` — Analytics' counts.
//! - `POST /api/security/infrastructure/check` — read every switched-on
//!   account again now. Admin.
//! - `POST /api/security/infrastructure/findings/{id}/fix` — open the fix
//!   PR now, within the day's limits. Admin.
//! - `POST /api/security/infrastructure/findings/{id}/apply` — approve a
//!   pending action CoderHelm applies in AWS (`{"when": "next-maintenance"}`
//!   or `"immediate"`). Admin.
//! - `GET`/`PUT /api/security/infrastructure/config` — the opt-in switches
//!   (Amazon Inspector, AWS Health), with what each costs or needs. Saving
//!   is Admin.
//! - `GET /api/security/infrastructure/health-template` — the EventBridge
//!   rule template that forwards an account's Health events, for accounts
//!   without the Health API.

use std::collections::HashMap;
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, State};
use axum::{http::StatusCode, Extension, Json};
use common::infra_vuln::inventory::{Resource, RESOURCE_PREFIX};
use common::infra_vuln::records::{self, Record};
use common::infra_vuln::store;
use common::live::aws_account;
use common::security_fixes as sec;
use serde_json::{json, Value};
use tracing::warn;

use crate::models::{Claims, SecurityEventMessage, WorkerMessage};
use crate::AppState;

type Item = HashMap<String, AttributeValue>;

/// Rows read per team.
const MAX_ROWS: usize = 2_000;
/// The summary row of an account's last read (the worker writes it).
const READ_PREFIX: &str = "RES_READ#";
/// A read older than this starts a refresh when someone opens the page.
pub const REFRESH_AFTER_SECS: i64 = 5 * 60;
/// One refresh per team in this time, however often the page opens.
const REFRESH_CLAIM_SECS: u64 = 5 * 60;
const REFRESH_CLAIM_SK: &str = "INFRA_REFRESH";

/// GET /api/security/infrastructure/sources
pub async fn sources(
    State(state): State<Arc<AppState>>,
    Extension(_claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let st = store::statuses(&state.dynamo, &state.config.settings_table_name).await;
    Ok(Json(store::sources_view(&st, chrono::Utc::now())))
}

async fn rows(state: &AppState, team_id: &str, prefix: &str) -> Result<Vec<Item>, StatusCode> {
    rows_in(
        state,
        &state.config.aws_insights_table_name,
        team_id,
        prefix,
    )
    .await
}

async fn rows_in(
    state: &AppState,
    table: &str,
    team_id: &str,
    prefix: &str,
) -> Result<Vec<Item>, StatusCode> {
    let mut out = Vec::new();
    let mut start: Option<Item> = None;
    loop {
        let r = state
            .dynamo
            .query()
            .table_name(table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", AttributeValue::S(team_id.into()))
            .expression_attribute_values(":p", AttributeValue::S(prefix.into()))
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| {
                warn!(error = %e, "infrastructure: rows could not be read");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
        out.extend(r.items().iter().cloned());
        match r.last_evaluated_key() {
            Some(k) if out.len() < MAX_ROWS => start = Some(k.clone()),
            _ => break,
        }
    }
    Ok(out)
}

fn json_of(i: &Item) -> &str {
    i.get("json")
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
        .unwrap_or("")
}

/// What the page shows, from the stored rows (pure, for tests).
pub fn resources_view(
    resources: Vec<Resource>,
    reads: Vec<Value>,
    accounts: &[aws_account::AwsAccount],
) -> Value {
    resources_view_with(resources, reads, accounts, &[])
}

/// [`resources_view`], each resource with its open findings' ids.
pub fn resources_view_with(
    resources: Vec<Resource>,
    reads: Vec<Value>,
    accounts: &[aws_account::AwsAccount],
    found: &[Record],
) -> Value {
    let mut resources = resources;
    resources.sort_by(|a, b| {
        (a.account.as_str(), a.kind, a.name.as_str()).cmp(&(
            b.account.as_str(),
            b.kind,
            b.name.as_str(),
        ))
    });
    let accounts: Vec<Value> = accounts
        .iter()
        .map(|a| {
            json!({
                "account": a.account,
                "region": a.region,
                "on": a.infra_on(),
                "available": a.infra_available(),
                "missing": a.infra_missing(),
                "read": reads.iter().find(|r| r["account"] == a.account.as_str()),
            })
        })
        .collect();
    let rows: Vec<Value> = resources
        .iter()
        .map(|r| {
            let mut v = serde_json::to_value(r).unwrap_or(Value::Null);
            let ids: Vec<&str> = found
                .iter()
                .filter(|f| {
                    f.status.is_open()
                        && f.finding.account == r.account
                        && f.finding.resources.contains(&r.id)
                })
                .map(|f| f.finding.id.as_str())
                .collect();
            v["findings"] = json!(ids);
            v
        })
        .collect();
    json!({
        "accounts": accounts,
        "count": rows.len(),
        "resources": rows,
    })
}

/// The CloudFormation template that forwards an account's AWS Health events
/// to a queue the read-only role may read.
pub const HEALTH_TEMPLATE: &str =
    include_str!("../../../../infra/cfn/coderhelm-health-events.yaml");

async fn load_infra_config(state: &AppState, team_id: &str) -> records::InfraConfig {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team_id.into()))
        .key("sk", AttributeValue::S(records::CONFIG_SK.into()))
        .send()
        .await
        .ok()
        .and_then(|o| o.item().map(|i| json_of(i).to_string()))
        .and_then(|j| serde_json::from_str(&j).ok())
        .unwrap_or_default()
}

fn config_view(cfg: &records::InfraConfig) -> Value {
    json!({
        "config": cfg,
        "inspector_cost": records::INSPECTOR_COST,
        "health_plan": records::HEALTH_PLAN,
    })
}

/// GET /api/security/infrastructure/config
pub async fn get_config(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    Ok(Json(config_view(
        &load_infra_config(&state, &claims.team_id).await,
    )))
}

/// PUT /api/security/infrastructure/config
pub async fn put_config(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<records::InfraConfig>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    let text = serde_json::to_string(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", AttributeValue::S(claims.team_id.clone()))
        .item("sk", AttributeValue::S(records::CONFIG_SK.into()))
        .item("json", AttributeValue::S(text))
        .send()
        .await
        .map_err(|e| {
            warn!(error = %e, "infrastructure: settings could not be saved");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    tracing::info!(team = %claims.team_id, by = %claims.email, inspector = body.inspector, health = ?body.health, "Infrastructure settings saved");
    Ok(Json(config_view(&body)))
}

/// GET /api/security/infrastructure/health-template
pub async fn health_template(
    Extension(_claims): Extension<Claims>,
) -> impl axum::response::IntoResponse {
    (
        [
            (axum::http::header::CONTENT_TYPE, "text/yaml; charset=utf-8"),
            (
                axum::http::header::CONTENT_DISPOSITION,
                "attachment; filename=\"coderhelm-health-events.yaml\"",
            ),
        ],
        HEALTH_TEMPLATE,
    )
}

/// Each account's state ([`account_states_with`]), also saying whether its role may apply
/// approved maintenance, and its update link asking for that when an
/// approved action there was refused for the permission.
pub fn account_states_for(
    accounts: &[aws_account::AwsAccount],
    reads: &[Value],
    found: &[Record],
) -> Vec<Value> {
    let cfg = records::InfraConfig::default();
    accounts
        .iter()
        .zip(account_states_with(accounts, reads, &cfg))
        .map(|(a, mut v)| {
            let may = a
                .permissions
                .as_ref()
                .and_then(|p| p.optional_ability("maintenance"));
            let refused = found.iter().any(|r| {
                r.finding.account == a.account
                    && r.status.is_open()
                    && r.apply
                        .as_ref()
                        .is_some_and(|x| !x.missing_permission.is_empty())
            });
            v["apply_maintenance"] = json!(may);
            if refused && may != Some(true) {
                // The one step that lets the role apply what was approved:
                // the account's update stack with ApplyMaintenance already
                // on, which an AWS admin of the account creates.
                let url = super::connectors::update_stack_url(
                    &a.region,
                    &a.chosen().with_maintenance(true),
                );
                v["update_url"] = json!(url);
                v["apply_access_url"] = json!(url);
            }
            v
        })
        .collect()
}

/// Each account's state; the update link also asks for Inspector's and
/// Health's reads when the team turned them on.
fn account_states_with(
    accounts: &[aws_account::AwsAccount],
    reads: &[Value],
    cfg: &records::InfraConfig,
) -> Vec<Value> {
    accounts
        .iter()
        .map(|a| {
            let missing = a.infra_missing();
            json!({
                "account": a.account,
                "region": a.region,
                "on": a.infra_on(),
                "available": a.infra_available(),
                "missing": missing,
                "update_url": (!missing.is_empty() || optin_missing(a, cfg))
                    .then(|| super::connectors::update_stack_url(&a.region, &a.chosen().with_optin(cfg.inspector, cfg.health == records::HealthMode::Api)))
                    .flatten(),
                "read": reads.iter().find(|r| r["account"] == a.account.as_str()),
            })
        })
        .collect()
}

/// The team turned Inspector or the Health API on, and the role can't read it yet.
fn optin_missing(a: &aws_account::AwsAccount, cfg: &records::InfraConfig) -> bool {
    let lacks = |k: &str| a.permissions.as_ref().and_then(|p| p.optional_ability(k)) == Some(false);
    a.infra_on()
        && ((cfg.inspector && lacks("inspector"))
            || (cfg.health == records::HealthMode::Api && lacks("health")))
}

/// The Infrastructure tab (pure, for tests).
pub fn findings_view(
    found: &[Record],
    accounts: Vec<Value>,
    cfg: &sec::SecurityConfig,
    reads: &[Value],
    now: chrono::DateTime<chrono::Utc>,
) -> Value {
    // A merged duplicate is never shown (its finding carries both
    // reasons); a fixed or removed one for 30 days, under its own filter.
    let mut shown: Vec<&Record> = found
        .iter()
        .filter(|r| r.status != records::Status::Merged)
        .filter(|r| {
            !r.status.is_closed()
                || r.fixed_at
                    .as_deref()
                    .is_some_and(|t| t > (now - chrono::Duration::days(30)).to_rfc3339().as_str())
        })
        .collect();
    shown.sort_by(|a, b| {
        let k = |r: &Record| {
            (
                r.status.is_closed(),
                r.finding.fix.kind == Some(common::infra_vuln::matching::FixKind::Aws),
                r.tier().is_none(),
                r.tier(),
                r.finding.fix.kind,
            )
        };
        k(a).cmp(&k(b))
    });
    let read_at = reads.iter().filter_map(|r| r["read_at"].as_str()).max();
    // The oldest of the accounts' latest reads: what "checked N min ago"
    // is honest about.
    let oldest_read_at = reads.iter().filter_map(|r| r["read_at"].as_str()).min();
    json!({
        "enabled": cfg.enabled,
        "dry_run": cfg.dry_run,
        "counts": records::counts(found, now),
        "accounts": accounts,
        "findings": shown.iter().map(|r| r.view()).collect::<Vec<_>>(),
        "read_at": read_at,
        "oldest_read_at": oldest_read_at,
        "refresh_after_secs": REFRESH_AFTER_SECS,
    })
}

/// The latest read is old enough that opening the page refreshes it: some
/// account with the option on has never been read, or its last read is
/// older than [`REFRESH_AFTER_SECS`]. Pure.
pub fn stale(
    accounts: &[aws_account::AwsAccount],
    reads: &[Value],
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    accounts.iter().filter(|a| a.infra_on()).any(|a| {
        let at = reads
            .iter()
            .filter(|r| r["account"] == a.account.as_str())
            .filter_map(|r| r["read_at"].as_str())
            .filter_map(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
            .max();
        at.is_none_or(|t| (now - t.with_timezone(&chrono::Utc)).num_seconds() > REFRESH_AFTER_SECS)
    })
}

/// Starts a background refresh when the reads are stale: one per team per
/// [`REFRESH_CLAIM_SECS`]. Returns whether one is under way.
async fn refresh_if_stale(
    state: &AppState,
    claims: &Claims,
    accounts: &[aws_account::AwsAccount],
    reads: &[Value],
) -> bool {
    if !stale(accounts, reads, chrono::Utc::now()) {
        return false;
    }
    match common::claim::claim(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        REFRESH_CLAIM_SK,
        REFRESH_CLAIM_SECS,
    )
    .await
    {
        common::claim::Claim::Won => {
            if queue(state, claims, "infrastructure_refresh", "")
                .await
                .is_err()
            {
                common::claim::release(
                    &state.dynamo,
                    &state.config.settings_table_name,
                    &claims.team_id,
                    REFRESH_CLAIM_SK,
                )
                .await;
                return false;
            }
            true
        }
        // Another open of the page started it a moment ago.
        common::claim::Claim::Held => true,
        common::claim::Claim::Failed(_) => false,
    }
}

pub(crate) async fn load_records(
    state: &AppState,
    team_id: &str,
) -> Result<Vec<Record>, StatusCode> {
    Ok(rows_in(
        state,
        &state.config.settings_table_name,
        team_id,
        records::FINDING_PREFIX,
    )
    .await?
    .iter()
    .filter_map(|i| serde_json::from_str(json_of(i)).ok())
    .collect())
}

async fn reads(state: &AppState, team_id: &str) -> Result<Vec<Value>, StatusCode> {
    Ok(rows(state, team_id, READ_PREFIX)
        .await?
        .iter()
        .filter_map(|i| serde_json::from_str(json_of(i)).ok())
        .collect())
}

/// GET /api/security/infrastructure
pub async fn findings(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let found = load_records(&state, &claims.team_id).await?;
    let r = reads(&state, &claims.team_id).await?;
    let accounts = aws_account::list(
        &state.dynamo,
        &state.config.aws_insights_table_name,
        &claims.team_id,
    )
    .await
    .unwrap_or_default();
    let cfg = super::security::load_config(&state, &claims.team_id)
        .await?
        .unwrap_or_default();
    let refreshing = refresh_if_stale(&state, &claims, &accounts, &r).await;
    let mut v = findings_view(
        &found,
        account_states_for(&accounts, &r, &found),
        &cfg,
        &r,
        chrono::Utc::now(),
    );
    v["refreshing"] = json!(refreshing);
    Ok(Json(v))
}

/// GET /api/security/infrastructure/insights
pub async fn insights(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let found = load_records(&state, &claims.team_id).await?;
    Ok(Json(records::insights(&found, chrono::Utc::now())))
}

async fn queue(state: &AppState, claims: &Claims, kind: &str, id: &str) -> Result<(), StatusCode> {
    let msg = WorkerMessage::SecurityEvent(SecurityEventMessage {
        team_id: claims.team_id.clone(),
        installation_id: 0,
        kind: kind.into(),
        repo: id.into(),
        ..Default::default()
    });
    super::github_webhook::send_to_queue(state, &state.config.ticket_queue_url, &msg)
        .await
        .map(|_| ())
}

/// POST /api/security/infrastructure/check
pub async fn check(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<(StatusCode, Json<Value>), StatusCode> {
    claims.require_role(3)?;
    queue(&state, &claims, "infrastructure_check", "").await?;
    tracing::info!(team = %claims.team_id, by = %claims.email, "Infrastructure check queued");
    Ok((StatusCode::ACCEPTED, Json(json!({ "status": "queued" }))))
}

/// `POST /api/security/infrastructure/findings/{id}/fix` body: "Run on".
#[derive(Debug, serde::Deserialize, Default)]
pub struct FixBody {
    /// `cloud`, or `machine:<device id>` (an admin's pick, or the
    /// machine's owner's, where its owner allows AWS vulnerability fixes).
    /// Left out: the team's "Where work runs".
    #[serde(default, rename = "where")]
    pub run_where: Option<String>,
}

/// POST /api/security/infrastructure/findings/{id}/fix
pub async fn fix(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    body: Option<Json<FixBody>>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let code = |c: StatusCode| (c, Json(json!({ "error": c.canonical_reason() })));
    claims.require_role(3).map_err(code)?;
    let run_where = body.and_then(|b| b.0.run_where);
    if id.len() > 64 || !id.chars().all(|c| c.is_ascii_alphanumeric()) {
        return Err(code(StatusCode::BAD_REQUEST));
    }
    let found = load_records(&state, &claims.team_id).await.map_err(code)?;
    let Some(r) = found.iter().find(|r| r.finding.id == id) else {
        return Err(code(StatusCode::NOT_FOUND));
    };
    let chosen = super::local_runs::route_of_where(
        &state,
        &claims,
        run_where.as_deref(),
        runner_api::team_work::WorkKind::AwsVulnerability,
    )
    .await
    .map_err(|e| super::security::refused_where(&e))?;
    let skip = match (
        r.finding.fix.kind,
        r.status,
        r.finding.fix.location.is_some(),
    ) {
        (Some(common::infra_vuln::matching::FixKind::Pr), records::Status::Open, true) => None,
        (Some(common::infra_vuln::matching::FixKind::Pr), records::Status::Open, false) => {
            Some("No file in your repositories defines this resource yet.")
        }
        (Some(common::infra_vuln::matching::FixKind::Pr), _, _) => {
            Some("A fix is already open or done.")
        }
        (Some(common::infra_vuln::matching::FixKind::Apply), _, _) => {
            Some("This update is applied in AWS, not in code: approve it and CoderHelm applies it.")
        }
        _ => Some("This fix happens in AWS or is AWS-managed: there is no PR to open."),
    };
    if let Some(reason) = skip {
        return Ok(Json(json!({ "status": "skipped", "reason": reason })));
    }
    let msg = WorkerMessage::SecurityEvent(SecurityEventMessage {
        team_id: claims.team_id.clone(),
        kind: "infrastructure_fix".into(),
        repo: id.clone(),
        requested_by: claims.email.clone(),
        route_override: chosen.as_ref().map(|c| c.route.clone()),
        ..Default::default()
    });
    super::github_webhook::send_to_queue(&state, &state.config.ticket_queue_url, &msg)
        .await
        .map_err(code)?;
    tracing::info!(team = %claims.team_id, finding = %id, by = %claims.email, "Infrastructure fix requested");
    Ok(Json(json!({
        "status": "queued",
        "reason": null,
        "runs_on": chosen.as_ref().map(|c| c.label.clone()),
    })))
}

#[derive(Debug, serde::Deserialize, Default)]
pub struct ApplyBody {
    /// `next-maintenance` (the default) or `immediate`.
    #[serde(default)]
    pub when: String,
}

/// Why a finding cannot be approved for CoderHelm to apply, or `None`.
/// Pure.
pub fn apply_refusal(r: &Record) -> Option<&'static str> {
    use common::infra_vuln::matching::FixKind;
    if !r.status.is_open() {
        return Some("This finding is closed: nothing to apply.");
    }
    if r.finding.fix.kind != Some(FixKind::Apply) || r.finding.fix.apply.is_none() {
        return Some("This finding has no action CoderHelm applies in AWS.");
    }
    if r.apply.as_ref().is_some_and(|a| a.sent()) {
        return Some("AWS already accepted it: it closes when the next read no longer lists it.");
    }
    None
}

/// POST /api/security/infrastructure/findings/{id}/apply
pub async fn apply(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    body: Option<Json<ApplyBody>>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    if id.len() > 64 || !id.chars().all(|c| c.is_ascii_alphanumeric()) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let when = body.map(|b| b.0.when).unwrap_or_default();
    let when = match when.as_str() {
        "" | "next-maintenance" => "next-maintenance",
        "immediate" => "immediate",
        _ => return Err(StatusCode::BAD_REQUEST),
    };
    let found = load_records(&state, &claims.team_id).await?;
    let Some(r) = found.iter().find(|r| r.finding.id == id) else {
        return Err(StatusCode::NOT_FOUND);
    };
    if let Some(reason) = apply_refusal(r) {
        return Ok(Json(json!({ "status": "skipped", "reason": reason })));
    }
    let msg = WorkerMessage::SecurityEvent(SecurityEventMessage {
        team_id: claims.team_id.clone(),
        kind: "infrastructure_apply".into(),
        repo: id.clone(),
        action: when.into(),
        requested_by: claims.email.clone(),
        ..Default::default()
    });
    super::github_webhook::send_to_queue(&state, &state.config.ticket_queue_url, &msg).await?;
    tracing::info!(team = %claims.team_id, finding = %id, by = %claims.email, when, "Infrastructure update approved");
    Ok(Json(json!({ "status": "queued", "when": when })))
}

/// Pure: what a person's Retry of an infrastructure fix run does. When
/// the run's pull request is gone (closed unmerged, or the run ended
/// without one) and the finding still has a pull request to open, the
/// retry is a new request for the finding as it stands now: the event the
/// "Open fix PR" button queues, so the worker checks the record against
/// GitHub, plans from today's finding and opens a new pull request, never
/// the closed one. `None` (the earlier run is taken up as before) while
/// the record has an open pull request, a draft the replacement guard
/// holds, or a run working.
pub fn retry_of(
    unit: &common::security_fixes::FixUnit,
    found: &[Record],
    team_id: &str,
    by: &str,
) -> Option<SecurityEventMessage> {
    use common::infra_vuln::matching::FixKind;
    let id = unit.finding_ids.first()?;
    let r = found.iter().find(|r| &r.finding.id == id)?;
    let gone =
        r.pr.as_ref()
            .is_none_or(|p| p.state == "closed" && !r.drafted);
    let can = r.finding.fix.kind == Some(FixKind::Pr)
        && r.finding.fix.location.is_some()
        && r.status == records::Status::Open;
    (gone && can).then(|| SecurityEventMessage {
        team_id: team_id.to_string(),
        kind: "infrastructure_fix".into(),
        repo: id.clone(),
        requested_by: by.to_string(),
        ..Default::default()
    })
}

/// GET /api/security/infrastructure/resources
pub async fn resources(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let res: Vec<Resource> = rows(&state, &claims.team_id, RESOURCE_PREFIX)
        .await?
        .iter()
        .filter_map(|i| serde_json::from_str(json_of(i)).ok())
        .collect();
    let reads: Vec<Value> = rows(&state, &claims.team_id, READ_PREFIX)
        .await?
        .iter()
        .filter_map(|i| serde_json::from_str(json_of(i)).ok())
        .collect();
    let accounts = aws_account::list(
        &state.dynamo,
        &state.config.aws_insights_table_name,
        &claims.team_id,
    )
    .await
    .unwrap_or_default();
    Ok(Json(resources_view(res, reads, &accounts)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::infra_vuln::inventory::Kind;

    #[test]
    fn retry_after_a_closed_pull_request_asks_for_the_finding_again() {
        use common::infra_vuln::inventory::Location;
        use common::infra_vuln::matching::{Fix, FixKind, InfraFinding};
        let rec = |status: records::Status, pr_state: Option<&str>| {
            let mut r = Record::new(
                InfraFinding {
                    id: "abc".into(),
                    fix: Fix {
                        kind: Some(FixKind::Pr),
                        location: Some(Location {
                            repo: "acme/infra".into(),
                            file: "db/main.tf".into(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                "t",
            );
            r.status = status;
            r.pr = pr_state.map(|st| records::PrRef {
                number: 7,
                url: "u".into(),
                state: st.into(),
                ..Default::default()
            });
            r
        };
        let unit = common::security_fixes::FixUnit {
            repo: "acme/infra".into(),
            ecosystem: records::UNIT_ECOSYSTEM.into(),
            finding_ids: vec!["abc".into()],
            ..Default::default()
        };
        let ask = |r: Record| retry_of(&unit, &[r], "TEAM#a", "dev@example.com");
        // Closed unmerged and released, or a run that ended with none.
        for r in [
            rec(records::Status::Open, Some("closed")),
            rec(records::Status::Open, None),
        ] {
            let m = ask(r).unwrap();
            assert_eq!(
                (m.kind.as_str(), m.repo.as_str(), m.requested_by.as_str()),
                ("infrastructure_fix", "abc", "dev@example.com")
            );
        }
        // Still open, merged and waiting for AWS, a run working, a draft
        // the guard holds: the earlier run is taken up as before.
        assert!(ask(rec(records::Status::PrOpen, Some("open"))).is_none());
        assert!(ask(rec(records::Status::PrOpen, Some("merged"))).is_none());
        assert!(ask(rec(records::Status::Fixing, None)).is_none());
        assert!(ask(rec(records::Status::Open, Some("draft"))).is_none());
        let mut held = rec(records::Status::Open, Some("closed"));
        held.drafted = true;
        assert!(ask(held).is_none());
        // A runbook has no pull request to ask for.
        let mut runbook = rec(records::Status::Open, None);
        runbook.finding.fix.kind = Some(FixKind::Runbook);
        assert!(ask(runbook).is_none());
        assert!(retry_of(&unit, &[], "TEAM#a", "dev@example.com").is_none());
    }

    #[test]
    fn the_view_lists_resources_and_names_what_an_account_lacks() {
        let r = Resource {
            id: "web-asg".into(),
            kind: Kind::AutoScalingGroup,
            name: "web-asg".into(),
            account: "111122223333".into(),
            ..Default::default()
        };
        let mut a = aws_account::AwsAccount {
            account: "111122223333".into(),
            role_arn: "arn:aws:iam::111122223333:role/CoderHelmLogReader".into(),
            region: "us-east-1".into(),
            ..Default::default()
        };
        a.abilities.infra_on = true;
        let read = json!({ "account": "111122223333", "errors": [{ "call": "DescribeInstances", "permission": "ec2:DescribeInstances" }] });
        let v = resources_view(vec![r], vec![read], &[a]);
        assert_eq!(v["count"], 1);
        assert_eq!(v["resources"][0]["kind"], "auto_scaling_group");
        assert_eq!(v["accounts"][0]["on"], true);
        assert_eq!(
            v["accounts"][0]["read"]["errors"][0]["permission"],
            "ec2:DescribeInstances"
        );
        assert!(!v.to_string().contains("external_id"));
    }

    #[test]
    fn the_tab_lists_open_fixes_first_and_aws_rows_last() {
        use common::infra_vuln::matching::{Fix, FixKind, InfraFinding};
        let f = |id: &str, kind: FixKind, tier: Option<sec::Tier>| InfraFinding {
            id: id.into(),
            account: "111122223333".into(),
            resources: vec![format!("r-{id}")],
            tier,
            fix: Fix {
                kind: Some(kind),
                ..Default::default()
            },
            ..Default::default()
        };
        let now = chrono::Utc::now();
        let recs = records::reconcile(
            &[],
            vec![
                f("aws", FixKind::Aws, None),
                f("pr", FixKind::Pr, Some(sec::Tier::P2)),
                f("run", FixKind::Runbook, Some(sec::Tier::P1)),
            ],
            now,
        );
        let v = findings_view(&recs, vec![], &sec::SecurityConfig::default(), &[], now);
        let ids: Vec<&str> = v["findings"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| x["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec!["run", "pr", "aws"]);
        assert_eq!(v["counts"]["open"], 2);
        assert_eq!(v["findings"][2]["status"], "aws_managed");
        assert_eq!(v["findings"][0]["fix"]["kind"], "runbook");
        let r = Resource {
            id: "r-pr".into(),
            account: "111122223333".into(),
            ..Default::default()
        };
        let rv = resources_view_with(vec![r], vec![], &[], &recs);
        assert_eq!(rv["resources"][0]["findings"][0], "pr");
    }

    /// What the page reads for a database update: why it is a pull
    /// request or a runbook, where the code is and how sure, the whole
    /// runbook, and a refusal.
    #[test]
    fn a_finding_carries_its_decision_location_and_runbook_to_the_page() {
        use common::infra_vuln::inventory::{Confidence, Location};
        use common::infra_vuln::matching::{Fix, FixKind, InfraFinding};
        use common::infra_vuln::runbook::{Runbook, Step};
        let now = chrono::Utc::now();
        let f = InfraFinding {
            id: "db".into(),
            account: "111122223333".into(),
            environment: "production".into(),
            tier: Some(sec::Tier::P2),
            fix: Fix {
                kind: Some(FixKind::Runbook),
                decision: "This cannot be expressed in code.".into(),
                meaning: Some(common::infra_vuln::actions::Meaning::OsUpdate),
                advisory_note: "AWS publishes no CVE list for this action.".into(),
                order: vec!["2 of 2 pending on this database.".into()],
                location: Some(Location {
                    repo: "acme/infra".into(),
                    file: "db/main.tf".into(),
                    how: "terraform_generated_name".into(),
                    tool: "terraform".into(),
                    confidence: Confidence::Low,
                    evidence: vec!["2 other places fit about as well".into()],
                    candidates: vec!["acme/infra:db/main.tf aws_db_instance.b".into()],
                    ..Default::default()
                }),
                runbook: Some(Runbook {
                    scope: vec!["AWS account 111122223333, Region us-east-1.".into()],
                    steps: vec![Step {
                        text: "Schedule it.".into(),
                        cli: "aws rds apply-pending-maintenance-action".into(),
                    }],
                    apply_by: "2026-12-01".into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            ..Default::default()
        };
        let mut recs = records::reconcile(&[], vec![f], now);
        recs[0].refused = vec!["db/main.tf: `aws_db_instance.a` changes `identifier`".into()];
        let v = findings_view(&recs, vec![], &sec::SecurityConfig::default(), &[], now);
        let x = &v["findings"][0];
        assert_eq!(x["environment"], "production");
        assert_eq!(x["fix"]["decision"], "This cannot be expressed in code.");
        assert_eq!(x["fix"]["meaning"], "os_update");
        assert_eq!(x["fix"]["location"]["confidence"], "low");
        assert_eq!(x["fix"]["location"]["how"], "terraform_generated_name");
        assert_eq!(
            x["fix"]["location"]["candidates"][0],
            "acme/infra:db/main.tf aws_db_instance.b"
        );
        assert_eq!(
            x["fix"]["runbook"]["steps"][0]["cli"],
            "aws rds apply-pending-maintenance-action"
        );
        assert_eq!(x["fix"]["runbook"]["apply_by"], "2026-12-01");
        assert_eq!(x["fix"]["order"][0], "2 of 2 pending on this database.");
        assert_eq!(x["drafted"], false);
        assert!(x["refused"][0]
            .as_str()
            .unwrap()
            .contains("changes `identifier`"));
        assert!(
            x["fix"].get("notes").is_none(),
            "nothing is sent that is not there"
        );
    }

    #[test]
    fn the_switches_say_what_they_cost_and_the_template_only_receives() {
        let v = config_view(&records::InfraConfig::default());
        assert_eq!(v["config"]["inspector"], false);
        assert_eq!(v["config"]["health"], "off");
        assert!(v["inspector_cost"]
            .as_str()
            .unwrap()
            .contains("$1.25 per instance"));
        assert!(v["inspector_cost"].as_str().unwrap().contains("$0.09"));
        assert!(v["inspector_cost"].as_str().unwrap().contains("$0.30"));
        assert!(v["health_plan"]
            .as_str()
            .unwrap()
            .contains("Business Support"));
        assert!(HEALTH_TEMPLATE.contains("source:\n          - aws.health"));
        assert!(HEALTH_TEMPLATE.contains("\"sqs:ReceiveMessage\""));
        for no in [
            "sqs:DeleteMessage",
            "sqs:SendMessage\"\n            Resource: \"*\"",
            "sqs:*",
        ] {
            assert!(!HEALTH_TEMPLATE.contains(no), "{no}");
        }
        let c: records::InfraConfig =
            serde_json::from_str(r#"{"inspector":true,"health":"eventbridge"}"#).unwrap();
        assert!(c.inspector && c.health == records::HealthMode::Eventbridge);
    }
}
