use axum::extract::Query;
use axum::response::{IntoResponse, Response};
use axum::{extract::State, http::StatusCode, Extension, Json};
use common::run_ending::EndWrite;
use serde_json::{json, Value};
use std::sync::Arc;
use tracing::{error, info, warn};

use super::run_search;
use super::run_trigger;
use crate::auth::jwt;
use crate::middleware::auth::SESSION_TTL_SECS;
use crate::models::{
    Claims, FeedbackMessage, InfraAnalyzeMessage, NotificationPrefs, OnboardMessage, OnboardRepo,
    TicketMessage, TicketSource, WorkerMessage,
};
use crate::AppState;
use aws_sdk_dynamodb::types::AttributeValue;

/// Who is calling: a person signed in to the dashboard, or a team API key.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct Me {
    /// The caller's id: `USER#...` for a person, `APIKEY#<id>` for an API key.
    #[schema(example = "APIKEY#01jb8x6f4m2c9qz3t7v5w1k0ha")]
    pub user_id: String,
    /// The team every request acts on.
    #[schema(example = "TEAM#4817263")]
    pub team_id: String,
    /// The person's GitHub login. For an API key, its maker's.
    #[schema(example = "octocat")]
    pub github_login: Option<String>,
    /// The person's email. For an API key, its maker's.
    #[schema(example = "dev@example.com")]
    pub email: String,
    /// The person's picture. Always null for an API key.
    #[schema(example = "https://avatars.githubusercontent.com/u/583231")]
    pub avatar_url: Option<String>,
    /// The person's name, as their sign-in gave it (Google, Microsoft, Okta
    /// or GitHub). Null when it gave none, and for an API key.
    #[schema(example = "Dana Ortiz")]
    pub name: Option<String>,
    /// The built-in role requests run as: `viewer`, `member`, `admin` or
    /// `owner`. For a custom role or an API key, the highest built-in role
    /// whose capabilities are all held; `capabilities` says exactly what is.
    #[schema(example = "viewer")]
    pub role: String,
    /// The person's custom role, when they have one. Null for an API key.
    pub custom_role: Option<crate::permissions::CustomRoleRef>,
    /// The capability keys held. For an API key, its scopes as they stand on
    /// this request: never more than its maker holds now.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(example = json!(["view", "runs"]))]
    pub capabilities: Option<Vec<String>>,
    /// The team's account status: `active` or `suspended`.
    #[schema(example = "active")]
    pub status: String,
    /// How the caller signed in: `email`, `google`, `github`, or `api_key`.
    #[schema(example = "api_key")]
    pub auth_provider: String,
    /// Whether the person turned on two-factor sign-in.
    #[schema(example = false)]
    pub mfa_enabled: bool,
    /// Whether the caller administers the whole CoderHelm install (its
    /// operators, set in the install's configuration). Always false for an
    /// API key.
    #[schema(example = false)]
    pub platform_admin: bool,
    /// Set only in a support view (dashboard only).
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(ignore)]
    pub support_view: Option<Value>,
    /// Set only when the caller is an API key.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_key: Option<MeApiKey>,
    /// The team's feature flags (the dashboard reads them on every page).
    pub flags: MeFlags,
}

/// A team's feature flags.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct MeFlags {
    /// Plugins are turned on for the team.
    #[schema(example = false)]
    pub plugins: bool,
}

async fn me_flags(state: &AppState, team_id: &str) -> MeFlags {
    let kv = common::plugins::kv::Dynamo {
        client: state.dynamo.clone(),
        table: state.config.settings_table_name.clone(),
    };
    MeFlags {
        plugins: common::plugins::flag::enabled(&kv, team_id).await,
    }
}

/// The API key a request was made with.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct MeApiKey {
    /// The key's id, the part after `chk_` and before the next `_`.
    #[schema(example = "01jb8x6f4m2c9qz3t7v5w1k0ha")]
    pub id: String,
    /// The name the admin gave it.
    #[schema(example = "Deploy pipeline")]
    pub name: String,
    /// Who made it. The key acts within that person's access.
    #[schema(example = "dev@example.com")]
    pub created_by: String,
    /// When it stops working (RFC 3339), or null if it doesn't expire.
    #[schema(example = "2027-01-01T00:00:00Z")]
    pub expires_at: Option<String>,
    /// Requests the key may make in a minute.
    #[schema(example = 600)]
    pub rate_limit_per_minute: u32,
}

/// The team's account status (`active` unless suspended).
async fn team_status(state: &AppState, team_id: &str) -> String {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s("META"))
        .projection_expression("#s")
        .expression_attribute_names("#s", "status")
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|i| i.get("status").and_then(|v| v.as_s().ok()).cloned())
        .unwrap_or_else(|| "active".to_string())
}

/// GET /api/me — who is calling.
#[utoipa::path(
    get,
    path = "/api/me",
    tag = "Account",
    operation_id = "getMe",
    summary = "Get the caller",
    description = "Returns who the request is authenticated as. With an API key this is the key \
        itself: its name, who made it, when it expires, its rate limit, and in `capabilities` the \
        scopes it holds right now (cut down to what its maker holds). Call it first to check a key works.",
    responses(
        (status = 200, description = "The caller.", body = Me),
    ),
    security(("api_key" = [])),
)]
pub async fn me(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Me>, StatusCode> {
    // An API key is no person: answer for the key and its maker.
    if let Some(key) = &claims.api_key {
        return Ok(Json(Me {
            user_id: claims.sub.clone(),
            team_id: claims.team_id.clone(),
            github_login: claims.github_login.clone(),
            email: claims.email.clone(),
            avatar_url: None,
            name: None,
            role: claims.holder().floor().to_string(),
            custom_role: None,
            capabilities: Some(key.scopes.clone()),
            status: team_status(&state, &claims.team_id).await,
            auth_provider: "api_key".into(),
            mfa_enabled: false,
            platform_admin: false,
            support_view: None,
            api_key: Some(MeApiKey {
                id: key.id.clone(),
                name: key.name.clone(),
                created_by: key.created_by.clone(),
                expires_at: key.expires_at.clone(),
                rate_limit_per_minute: key.rate_limit_per_minute,
            }),
            flags: me_flags(&state, &claims.team_id).await,
        }));
    }
    // A support-view session is no person on the team: answer for the view
    // itself instead of looking up a member record.
    if let Some(sv) = &claims.support_view {
        return Ok(Json(Me {
            user_id: claims.sub.clone(),
            team_id: claims.team_id.clone(),
            github_login: None,
            email: sv.admin_email.clone(),
            avatar_url: None,
            name: None,
            role: claims.role.clone(),
            custom_role: None,
            capabilities: None,
            status: "active".into(),
            auth_provider: "support".into(),
            mfa_enabled: false,
            platform_admin: false,
            support_view: Some(json!({ "team_id": sv.team_id, "until": sv.until })),
            api_key: None,
            flags: me_flags(&state, &claims.team_id).await,
        }));
    }
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.users_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(&claims.sub))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch user: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let item = result.item().ok_or(StatusCode::NOT_FOUND)?;

    let team_status = team_status(&state, &claims.team_id).await;

    // Derive auth provider from user record
    let auth_provider = if item
        .get("github_login")
        .and_then(|v| v.as_s().ok())
        .is_some()
    {
        "github"
    } else if claims.sub.starts_with("USER#Google_") {
        "google"
    } else if claims.sub.starts_with("USER#microsoft_") {
        "microsoft"
    } else if claims.sub.starts_with("USER#okta_") {
        "okta"
    } else {
        "email"
    };

    // Check MFA status from Cognito (only for email users)
    let mfa_enabled = if auth_provider == "email" {
        state
            .cognito
            .admin_get_user()
            .user_pool_id(&state.config.cognito_user_pool_id)
            .username(&claims.email)
            .send()
            .await
            .ok()
            .and_then(|u| u.user_mfa_setting_list)
            .map(|list| list.iter().any(|s| s == "SOFTWARE_TOKEN_MFA"))
            .unwrap_or(false)
    } else {
        false
    };

    Ok(Json(Me {
        user_id: claims.sub.clone(),
        team_id: claims.team_id.clone(),
        github_login: claims.github_login.clone(),
        email: claims.email.clone(),
        avatar_url: item.get("avatar_url").and_then(|v| v.as_s().ok()).cloned(),
        name: item
            .get("name")
            .and_then(|v| v.as_s().ok())
            .map(|n| n.trim().to_string())
            .filter(|n| !n.is_empty()),
        // For a custom role, `role` is the built-in role the member's requests
        // run as outside their role's capabilities (pages check it), and
        // `custom_role` and `capabilities` say what they hold.
        role: match &claims.custom {
            Some(h) => h.floor().to_string(),
            None => item
                .get("role")
                .and_then(|v| v.as_s().ok())
                .map_or(claims.role.clone(), |r| r.clone()),
        },
        custom_role: claims.custom.as_ref().and_then(|h| h.custom.clone()),
        capabilities: Some(
            crate::permissions::CAPABILITIES
                .iter()
                .filter(|c| claims.holder().holds(c.key))
                .map(|c| c.key.to_string())
                .collect(),
        ),
        status: team_status,
        auth_provider: auth_provider.into(),
        mfa_enabled,
        // Admin of the whole install (PLATFORM_ADMIN_EMAILS): the dashboard shows
        // the admin pages; every admin route checks again.
        platform_admin: is_platform_admin(&claims),
        support_view: None,
        api_key: None,
        flags: me_flags(&state, &claims.team_id).await,
    }))
}

/// GET /api/teams — list all teams the current user has access to.
pub async fn list_teams(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    // A hosted session from a team's Okta speaks for that team only: it
    // lists no other team and accepts no invite to one.
    if super::oidc_signin::team_only(&claims) {
        return Ok(Json(json!({ "teams": [{
            "team_id": claims.team_id,
            "org": claims.email,
            "status": "active",
            "current": true,
        }] })));
    }
    let github_id = claims
        .sub
        .strip_prefix("USER#")
        .ok_or(StatusCode::BAD_REQUEST)?;

    // Try GSI1 (GitHub users) first, then fall back to GSI2 (email users)
    let gsi1_result = state
        .dynamo
        .query()
        .table_name(&state.config.users_table_name)
        .index_name("gsi1")
        .key_condition_expression("gsi1pk = :gk")
        .expression_attribute_values(":gk", attr_s(&format!("GHUSER#{github_id}")))
        .send()
        .await
        .ok();

    let (team_ids, _gsi2_items) = if let Some(ref result) = gsi1_result {
        let ids: Vec<String> = result
            .items()
            .iter()
            .filter_map(|item| item.get("gsi1sk").and_then(|v| v.as_s().ok()).cloned())
            .collect();
        if !ids.is_empty() {
            (ids, vec![])
        } else {
            // Fall back to GSI2 (email)
            let all_items = state
                .dynamo
                .query()
                .table_name(&state.config.users_table_name)
                .index_name("gsi2")
                .key_condition_expression("gsi2pk = :pk")
                .expression_attribute_values(":pk", attr_s(&format!("EMAIL#{}", claims.email)))
                .send()
                .await
                .map(|r| r.items().to_vec())
                .unwrap_or_default();

            // Process any pending invites — convert them to real user records.
            // A team that requires Okta sign-in accepts its invites only
            // through its Okta (routes::require_okta).
            let gated = super::require_sso::gated_teams(
                &state,
                &all_items,
                &crate::auth::jwt::SignInProof::default(),
            )
            .await
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
            let real_user_sk = format!("USER#{github_id}");
            let now = chrono::Utc::now().to_rfc3339();
            for item in &all_items {
                let is_invite = item
                    .get("status")
                    .and_then(|v| v.as_s().ok())
                    .map(|s| s == "invited")
                    .unwrap_or(false);
                if !is_invite {
                    continue;
                }
                let invite_tid = match item.get("pk").and_then(|v| v.as_s().ok()) {
                    Some(t) => t.to_string(),
                    None => continue,
                };
                if gated.contains(&invite_tid) {
                    continue;
                }
                let invite_role = item
                    .get("role")
                    .and_then(|v| v.as_s().ok())
                    .cloned()
                    .unwrap_or_else(|| "member".to_string());

                // Create real user record in the inviting team
                let _ = state
                    .dynamo
                    .put_item()
                    .table_name(&state.config.users_table_name)
                    .item("pk", attr_s(&invite_tid))
                    .item("sk", attr_s(&real_user_sk))
                    .item("email", attr_s(&claims.email))
                    .item("role", attr_s(&invite_role))
                    .item("avatar_url", attr_s(""))
                    .item("updated_at", attr_s(&now))
                    .item("gsi2pk", attr_s(&format!("EMAIL#{}", claims.email)))
                    .item("gsi2sk", attr_s(&invite_tid))
                    .item("status", attr_s("active"))
                    // Never overwrite an existing member record.
                    .condition_expression("attribute_not_exists(pk)")
                    .send()
                    .await;

                // Delete the invite placeholder
                if let Some(invite_sk) = item.get("sk").and_then(|v| v.as_s().ok()) {
                    let _ = state
                        .dynamo
                        .delete_item()
                        .table_name(&state.config.users_table_name)
                        .key("pk", attr_s(&invite_tid))
                        .key("sk", attr_s(invite_sk))
                        .send()
                        .await;
                    info!(
                        email = %claims.email,
                        team_id = %invite_tid,
                        role = %invite_role,
                        "Processed pending invite on list_teams"
                    );
                }
            }

            let ids: Vec<String> = all_items
                .iter()
                .filter_map(|item| item.get("pk").and_then(|v| v.as_s().ok()).cloned())
                .collect();
            // Deduplicate (invite + real record may both point to same team)
            let mut unique_ids: Vec<String> = Vec::new();
            for id in ids {
                if !unique_ids.contains(&id) {
                    unique_ids.push(id);
                }
            }
            (unique_ids, all_items)
        }
    } else {
        (vec![], vec![])
    };

    // A team they made with another GitHub login is found by their email.
    let mut team_ids = team_ids;
    let email = super::auth::normalize_email(&claims.email);
    if email.contains('@') {
        let theirs = format!("EMAIL#{email}");
        for i in super::auth::query_all(&state, "gsi2", "gsi2pk", &theirs).await {
            let field = |k: &str| i.get(k).and_then(|v| v.as_s().ok()).map_or("", |v| v);
            let team = field("pk").to_string();
            let active = matches!(field("status"), "" | "active");
            if active && field("sk") == claims.sub && !team_ids.contains(&team) {
                team_ids.push(team);
            }
        }
    }
    // The team this session is on is always listed: the index above can lag a
    // team made a moment ago.
    if !team_ids.contains(&claims.team_id) {
        team_ids.push(claims.team_id.clone());
    }

    // Load org name + status for each team
    let mut teams: Vec<Value> = Vec::new();
    for tid in &team_ids {
        let meta = state
            .dynamo
            .get_item()
            .table_name(&state.config.table_name)
            .key("pk", attr_s(tid))
            .key("sk", attr_s("META"))
            .send()
            .await
            .ok()
            .and_then(|r| r.item);

        let org = meta
            .as_ref()
            .and_then(|item| item.get("github_org"))
            .and_then(|v| v.as_s().ok())
            .filter(|s| !s.is_empty())
            .cloned()
            .unwrap_or_else(|| claims.email.clone());

        let status = meta
            .as_ref()
            .and_then(|item| item.get("status"))
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_else(|| "active".to_string());

        teams.push(json!({
            "team_id": tid,
            "org": org,
            "status": status,
            "current": *tid == claims.team_id,
        }));
    }

    Ok(Json(json!({ "teams": teams })))
}

/// POST /api/teams/switch — switch to a different team.
pub async fn switch_team(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    proof: Option<Extension<jwt::SignInProof>>,
    Json(body): Json<Value>,
) -> Result<axum::response::Response, StatusCode> {
    let target_team = body["team_id"].as_str().ok_or(StatusCode::BAD_REQUEST)?;
    // A hosted session from a team's Okta never moves to another team: that
    // Okta organization vouches for its own team only.
    if target_team != claims.team_id && super::oidc_signin::team_only(&claims) {
        return Err(StatusCode::FORBIDDEN);
    }
    // Verify user exists in target team and get their role there
    let target_item = state
        .dynamo
        .get_item()
        .table_name(&state.config.users_table_name)
        .key("pk", attr_s(target_team))
        .key("sk", attr_s(&claims.sub))
        // A team made a moment ago is there to switch to.
        .consistent_read(true)
        .send()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .item
        .filter(|i| {
            i.get("status")
                .and_then(|v| v.as_s().ok())
                .map(String::as_str)
                != Some("invited")
        })
        .ok_or(StatusCode::FORBIDDEN)?;

    // A team that requires Okta sign-in is reached only by signing in with
    // its Okta, never by switching from another team's session. Asked only
    // once they are on it: a non-member learns nothing about a team's rules.
    if target_team != claims.team_id
        && super::sign_in::team_rule(&state, target_team)
            .await
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
            .require_sso
            .is_some()
    {
        let refused = super::require_sso::refused_for(&state, target_team).await;
        return Ok(super::require_sso::refused_json(&refused).into_response());
    }

    let target_role = target_item
        .get("role")
        .and_then(|v| v.as_s().ok())
        .map_or("member", |v| v);

    // Re-issue JWT with new team_id and correct role, keeping how the
    // session signed in.
    let token = jwt::create_session_token(
        &claims.sub,
        target_team,
        &claims.email,
        target_role,
        claims.github_login.as_deref(),
        &proof.map(|p| p.0).unwrap_or_default(),
        &state.secrets.jwt_secret,
        SESSION_TTL_SECS,
    )
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let cookie = format!(
        "__Host-coderhelm_session={token}; HttpOnly; Secure; SameSite=Strict; Path=/; Max-Age={SESSION_TTL_SECS}"
    );

    Ok((
        [(axum::http::header::SET_COOKIE, cookie)],
        Json(json!({ "team_id": target_team })),
    )
        .into_response())
}

/// PUT /api/teams/rename — rename the current team (owner only).
pub async fn rename_team(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
    if claims.role != "owner" {
        return Err(StatusCode::FORBIDDEN);
    }

    let new_name = body["name"]
        .as_str()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty() && s.len() <= 100)
        .ok_or(StatusCode::BAD_REQUEST)?;

    state
        .dynamo
        .update_item()
        .table_name(&state.config.table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s("META"))
        .update_expression("SET github_org = :name")
        .expression_attribute_values(":name", attr_s(new_name))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to rename team: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    info!(team = %claims.team_id, new_name = %new_name, "Team renamed");
    Ok(Json(json!({ "status": "renamed", "name": new_name })))
}

/// The signup allowlist and the teams overview are platform-wide, so only the
/// platform admin may read or change them. A team owner role is not enough:
/// anyone who signs up owns their own team. The session's email must be on
/// the list AND have been verified by CoderHelm itself (Google or an email
/// code): a GitHub-only identity carries whatever email its profile shows,
/// so it never counts.
pub(crate) fn is_platform_admin(claims: &Claims) -> bool {
    let admins = std::env::var("PLATFORM_ADMIN_EMAILS")
        .unwrap_or_else(|_| common::public_urls::default_platform_admins().to_string());
    // A support-view session is the team's read-only view, never the admin's
    // own powers: the admin routes refuse it.
    // A team's Okta can assert any email it likes: never a platform admin.
    claims.support_view.is_none()
        && !claims.held
        && !claims.via_okta
        // Nor can a team's own Microsoft tenant.
        && claims.entra.is_none()
        && !claims.sub.starts_with("USER#okta_")
        && verified_identity(&claims.sub)
        && platform_admin_listed(&admins, &claims.email)
}

/// Whether a session's user id is one whose email CoderHelm verified: not a
/// GitHub-only identity (`USER#<github numeric id>`).
fn verified_identity(sub: &str) -> bool {
    let id = sub.strip_prefix("USER#").unwrap_or(sub);
    !id.is_empty() && !id.chars().all(|c| c.is_ascii_digit())
}

fn platform_admin_listed(admins: &str, email: &str) -> bool {
    let email = email.trim();
    !email.is_empty()
        && admins
            .split(',')
            .map(str::trim)
            .any(|a| !a.is_empty() && a.eq_ignore_ascii_case(email))
}

/// GET /api/allowlist — list allowed emails (platform admin only).
pub async fn list_allowlist(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    if !is_platform_admin(&claims) {
        return Err(StatusCode::FORBIDDEN);
    }

    let result = state
        .dynamo
        .query()
        .table_name(&state.config.settings_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :prefix)")
        .expression_attribute_values(":pk", attr_s("ALLOWLIST"))
        .expression_attribute_values(":prefix", attr_s("EMAIL#"))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to list allowlist: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let emails: Vec<String> = result
        .items()
        .iter()
        .filter_map(|item| item.get("email").and_then(|v| v.as_s().ok()).cloned())
        .collect();

    Ok(Json(json!({ "emails": emails })))
}

/// POST /api/allowlist — add an email to the allowlist (platform admin only).
pub async fn add_to_allowlist(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
    if !is_platform_admin(&claims) {
        return Err(StatusCode::FORBIDDEN);
    }

    let email = body["email"]
        .as_str()
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty() && (s.contains('@') || s.starts_with("*@")))
        .ok_or(StatusCode::BAD_REQUEST)?;

    let now = chrono::Utc::now().to_rfc3339();

    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", attr_s("ALLOWLIST"))
        .item("sk", attr_s(&format!("EMAIL#{email}")))
        .item("email", attr_s(&email))
        .item("added_by", attr_s(&claims.email))
        .item("created_at", attr_s(&now))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to add to allowlist: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    info!(email = %email, added_by = %claims.email, "Added to allowlist");
    Ok(Json(json!({ "status": "added", "email": email })))
}

/// DELETE /api/allowlist — remove an email from the allowlist (platform admin only).
pub async fn remove_from_allowlist(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
    if !is_platform_admin(&claims) {
        return Err(StatusCode::FORBIDDEN);
    }

    let email = body["email"]
        .as_str()
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty())
        .ok_or(StatusCode::BAD_REQUEST)?;

    state
        .dynamo
        .delete_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s("ALLOWLIST"))
        .key("sk", attr_s(&format!("EMAIL#{email}")))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to remove from allowlist: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    info!(email = %email, removed_by = %claims.email, "Removed from allowlist");
    Ok(Json(json!({ "status": "removed", "email": email })))
}

#[derive(serde::Deserialize, utoipa::IntoParams, Default)]
#[into_params(parameter_in = Query)]
pub struct RunsQuery {
    /// Only runs from this source, such as `github`, `jira` or `alert`.
    #[param(example = "jira")]
    source: Option<String>,
    /// Runs per page, 1 to 100. Default 50.
    #[param(minimum = 1, maximum = 100, example = 20)]
    limit: Option<i32>,
    /// `next` from the previous page (the last run id it covered).
    cursor: Option<String>,
    /// Search words: ticket key or number, title, repo, PR number, status.
    #[param(example = "WEB-42")]
    q: Option<String>,
    /// Comma-separated exact statuses, e.g. `failed,cancelled`.
    #[param(example = "failed,cancelled")]
    status: Option<String>,
    /// One repo, `owner/name` (exact, case-insensitive).
    #[param(example = "acme/web")]
    repo: Option<String>,
    /// Comma-separated ways the run was started (`trigger.kind`): `jira`,
    /// `github`, `coderhelm`, `alert`, `plan`, `dashboard`, `chat`.
    #[param(example = "coderhelm,alert")]
    started_by: Option<String>,
    /// Where the run runs: `local` (people's machines) or `cloud`, as each
    /// run's `place` says it.
    #[param(rename = "where", example = "local")]
    #[serde(rename = "where")]
    place: Option<String>,
}

/// One run in a list.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunSummary {
    /// The run's id, a ULID. Newer runs sort after older ones.
    #[schema(example = "01JB8X6F4M2C9QZ3T7V5W1K0HA")]
    pub run_id: Option<String>,
    /// Where the run is: `pending`, `running`, `awaiting_ci`, `completed`,
    /// `failed`, `needs_input`, `needs_outside_change`, `covered_by_pr`, `no_change`,
    /// `cancelled`, `retried` or `closed`. Treat a value you don't know as in progress.
    #[schema(example = "completed")]
    pub status: Option<String>,
    /// What started it, such as `github`, `jira` or `alert`.
    #[schema(example = "jira")]
    pub ticket_source: Option<String>,
    /// The ticket's key or issue number in its source.
    #[schema(example = "WEB-42")]
    pub ticket_id: Option<String>,
    /// The ticket's title.
    #[schema(example = "Add rate limiting to the login form")]
    pub title: Option<String>,
    /// The repository, `owner/name`.
    #[schema(example = "acme/web")]
    pub repo: Option<String>,
    /// The pull request the run opened.
    #[schema(example = "https://github.com/acme/web/pull/318")]
    pub pr_url: Option<String>,
    /// That pull request's number.
    #[schema(example = 318)]
    pub pr_number: Option<u64>,
    /// What the run cost in model usage, in US dollars, as recorded.
    #[schema(example = 1.42)]
    pub cost_usd: Option<f64>,
    /// Input tokens used.
    #[schema(example = 182340)]
    pub tokens_in: Option<u64>,
    /// Output tokens used.
    #[schema(example = 20511)]
    pub tokens_out: Option<u64>,
    /// How long the run took, in seconds.
    #[schema(example = 734)]
    pub duration_s: Option<u64>,
    /// The step the run is on or ended on, such as `triage`, `plan`,
    /// `implement`, `review` or `pr`.
    #[schema(example = "pr")]
    pub current_pass: Option<String>,
    /// When the run started (RFC 3339).
    #[schema(example = "2026-10-22T14:03:11Z")]
    pub created_at: Option<String>,
    /// How the run was started and by whom, worked out from the fields
    /// above and what started it. Show this instead of an internal
    /// `ticket_id` such as `E2E-FIX-…`.
    pub trigger: run_trigger::RunTrigger,
    /// A `needs_input` run paused on the team's monthly token limit: it
    /// resumes by itself (`resumes_at`), so show it as paused, never as
    /// waiting for an answer. Null for every other run.
    pub pause: Option<RunPause>,
    /// Where it runs: a person's machine or CoderHelm's cloud. Null while
    /// that isn't decided, and for an old run it isn't known of.
    pub place: Option<runner_api::machines::RunPlace>,
}

/// A page of runs.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunsPage {
    /// Runs that match, newest first. Can be short, or empty, while `next`
    /// is set: older runs are still unread.
    pub runs: Vec<RunSummary>,
    /// Pass as `cursor` to read on; null when there are no older runs.
    #[schema(example = "01JB8W2Q7N4D6R8S0T2V4X6Z8A")]
    pub next: Option<String>,
    /// How many runs were read to fill this page (searches and filters skip some).
    #[schema(example = 50)]
    pub scanned: usize,
    /// What the team has at work now, by where it runs, whatever the search
    /// and filters. On the first page only, and null when it couldn't be read.
    pub running: Option<common::local_runs::place::RunningNow>,
}

/// GET /api/runs — list runs for the team (from runs table).
///
/// Reads the team's runs newest first and keeps the ones that pass the search
/// and filters (see `run_search`), until the page is full or `SCAN_BUDGET`
/// runs are read. A page can be short or empty while `next` is set: older
/// runs are still unread.
#[utoipa::path(
    get,
    path = "/api/runs",
    tag = "Runs",
    operation_id = "listRuns",
    summary = "List runs",
    description = "Lists the team's runs, newest first, one page at a time. Search with `q` and \
        filter by `status`, `source` and `repo`. Each page reads at most a few hundred runs, so a \
        page can come back short, or empty, with `next` set: keep reading until `next` is null.",
    params(RunsQuery),
    responses(
        (status = 200, description = "A page of runs.", body = RunsPage),
    ),
    security(("api_key" = ["view"])),
)]
pub async fn list_runs(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(params): Query<RunsQuery>,
) -> Result<Json<RunsPage>, StatusCode> {
    let want = params.limit.unwrap_or(50).clamp(1, 100) as usize;
    let filter = run_search::RunFilter::new(
        params.q.as_deref(),
        params.status.as_deref(),
        params.source.as_deref(),
    )
    .with_repo(params.repo.as_deref())
    .with_started_by(params.started_by.as_deref())
    .with_place(params.place.as_deref());
    let who = super::run_places::Who::of(&claims);
    // Read beside the list, not after it: the machines, and on the first
    // page what is at work now.
    let first = params.cursor.is_none();
    let beside = async {
        tokio::join!(who.devices(&state), async {
            if first {
                super::run_places::at_work(&state, &claims.team_id).await
            } else {
                None
            }
        })
    };
    let ((devices, at_work), page) = tokio::join!(
        beside,
        matching_runs(&state, &claims.team_id, &params, &filter, want)
    );
    let (matched, read, next) = page?;

    let str_of =
        |item: &run_search::Item, k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
    let num_of = |item: &run_search::Item, k: &str| {
        item.get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<u64>().ok())
    };
    let lookups = run_trigger::load_lookups(&state, &claims.team_id, matched.iter()).await;
    let runs: Vec<RunSummary> = matched
        .iter()
        .map(|item| RunSummary {
            trigger: run_trigger::trigger(item, &lookups),
            run_id: str_of(item, "run_id"),
            status: str_of(item, "status"),
            ticket_source: str_of(item, "ticket_source"),
            ticket_id: str_of(item, "ticket_id"),
            title: str_of(item, "title"),
            repo: str_of(item, "repo"),
            pr_url: str_of(item, "pr_url"),
            pr_number: num_of(item, "pr_number"),
            cost_usd: item
                .get("cost_usd")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse::<f64>().ok()),
            tokens_in: num_of(item, "tokens_in"),
            tokens_out: num_of(item, "tokens_out"),
            duration_s: num_of(item, "duration_s"),
            current_pass: str_of(item, "current_pass"),
            created_at: str_of(item, "created_at"),
            pause: pause_of(item),
            place: common::local_runs::place::Placed::of_item(item).map(|p| who.sees(&p, &devices)),
        })
        .collect();

    Ok(Json(RunsPage {
        runs,
        next,
        scanned: read,
        running: at_work.map(|p| who.running(&p, &devices)),
    }))
}

/// The team's runs that pass `filter`, newest first, up to `want`: with how
/// many were read, and where to read on.
async fn matching_runs(
    state: &AppState,
    team_id: &str,
    params: &RunsQuery,
    filter: &run_search::RunFilter,
    want: usize,
) -> Result<(Vec<run_search::Item>, usize, Option<String>), StatusCode> {
    let mut start = params.cursor.as_deref().filter(|c| c.len() <= 64).map(|c| {
        std::collections::HashMap::from([
            ("team_id".to_string(), attr_s(team_id)),
            ("run_id".to_string(), attr_s(c)),
        ])
    });
    let mut matched: Vec<run_search::Item> = Vec::new();
    let mut read = 0;
    let mut next: Option<String> = None;
    let p = common::dynamo_projection::Projection::of(run_search::LIST_ATTRS.iter().copied());
    loop {
        let budget = run_search::SCAN_BUDGET - read;
        let result = state
            .dynamo
            .query()
            .table_name(&state.config.runs_table_name)
            .key_condition_expression("team_id = :tid")
            .expression_attribute_values(":tid", attr_s(team_id))
            .projection_expression(&p.expression)
            .set_expression_attribute_names(Some(p.names.clone()))
            .scan_index_forward(false) // newest first (ULID sorts lexicographically)
            .limit(budget.min(200) as i32)
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| {
                error!("Failed to query runs: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
        let items = result.items();
        let (found, n) = run_search::take_matches(items, filter, want - matched.len(), budget);
        read += n;
        matched.extend(found.into_iter().cloned());
        let last_read = n.checked_sub(1).and_then(|i| item_s(&items[i], "run_id"));
        if n < items.len() {
            // Stopped inside this page: carry on after the last run read.
            next = last_read.map(str::to_string);
            break;
        }
        match result.last_evaluated_key().filter(|k| !k.is_empty()) {
            Some(key) if matched.len() < want && read < run_search::SCAN_BUDGET => {
                start = Some(key.clone())
            }
            Some(_) => {
                next = last_read.map(str::to_string);
                break;
            }
            None => break,
        }
    }
    Ok((matched, read, next))
}

/// One step a run went through.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunPass {
    /// The step, such as `triage`, `plan`, `implement`, `test`, `security`,
    /// `pr`, `review`, `feedback` or `ci_fix`.
    #[schema(example = "implement")]
    pub pass: Option<String>,
    /// When it started (RFC 3339).
    #[schema(example = "2026-10-22T14:05:40Z")]
    pub started_at: Option<String>,
}

/// A note the run wrote while it worked.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunNote {
    /// What it said.
    #[schema(example = "Tests pass; opening the pull request.")]
    pub message: Option<String>,
    /// When (RFC 3339).
    #[schema(example = "2026-10-22T14:15:02Z")]
    pub timestamp: Option<String>,
}

/// What a run waiting on a person (`needs_input`) is waiting for: the
/// questions to answer, or one named action.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunWaitingOn {
    /// What to do, in plain words.
    #[schema(example = "Review pull request #318")]
    pub action: String,
    /// Why, or what is still open. May be empty.
    #[schema(
        example = "Open on the pull request: the link check couldn't reach /pricing. Push a fix or comment on it, and CoderHelm picks it up from there."
    )]
    pub detail: String,
    /// Where to do it (the pull request, the ticket), when known.
    #[schema(example = "https://github.com/acme/web/pull/318")]
    pub url: Option<String>,
    /// When the wait started (RFC 3339).
    #[schema(example = "2026-10-22T14:15:25Z")]
    pub since: Option<String>,
    /// The run waits on the team's monthly token limit and resumes by
    /// itself: shown as paused, never as a person's step. Null for every
    /// other wait.
    pub pause: Option<RunPause>,
}

/// A run paused on the team's monthly token limit. It resumes by itself
/// when the month turns (`resumes_at`) or as soon as an admin raises the
/// limit.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunPause {
    /// `token_limit`: a model call was refused, the run keeps its work and
    /// goes on from where it stopped. `token_room`: a new run waits because
    /// what is left is less than a run like it takes.
    #[schema(example = "token_limit")]
    pub kind: String,
    /// The limit's name.
    #[schema(example = "new tokens")]
    pub limit: String,
    /// This month's count of that limit.
    #[schema(example = 40300000)]
    pub used: u64,
    /// The limit.
    #[schema(example = 40000000)]
    pub max: u64,
    /// For `token_room`: what is left for new runs.
    #[schema(example = 0)]
    pub room: u64,
    /// For `token_room`: what a run like this takes.
    #[schema(example = 0)]
    pub need: u64,
    /// When the month turns and it resumes by itself (RFC 3339, UTC).
    #[schema(example = "2026-12-01T00:00:00+00:00")]
    pub resumes_at: String,
    /// The one line, with the time in UTC.
    #[schema(
        example = "Paused: this month's token limit is used up (40.3M of 40M). Resumes by itself on Dec 1, 00:00 UTC when the month turns, or as soon as an admin raises the limit."
    )]
    pub line: String,
    /// Where an admin raises the limit.
    #[schema(example = "/settings/budget")]
    pub settings_path: String,
}

/// Why a finished run's pull request is still a draft, with what to do
/// about each reason. A finished run never leaves its pull request a draft
/// without one of these.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunDraftHold {
    /// `held` (a person must deal with a reason; the run is `needs_input`),
    /// `waiting` (CoderHelm waits for something that settles by itself and
    /// checks again), or `failed` (CoderHelm decided it was ready but GitHub
    /// refused every try to mark it).
    #[schema(example = "held")]
    pub kind: String,
    /// The run page's line, ready to show.
    #[schema(
        example = "Finished, but pull request #318 stays a draft: Security items are open under Open items. Fix them on this branch, then delete each security line once a person has checked it."
    )]
    pub summary: String,
    /// Each reason, with what to do about it.
    pub reasons: Vec<RunDraftHoldReason>,
    /// The pull request.
    #[schema(example = 318)]
    pub pr_number: u64,
    /// When it was first held for these reasons (RFC 3339).
    #[schema(example = "2026-11-06T22:17:25Z")]
    pub since: Option<String>,
    /// A person must act: a reason only a person has (a typed hand-off).
    /// False for every hold CoderHelm settles itself.
    #[schema(example = true)]
    pub needs_person: bool,
    /// What the wait is until, as one sentence: when CoderHelm looks again
    /// and what happens then. Null for a hold written before holds had a
    /// deadline.
    #[schema(
        example = "CoderHelm looks again by 2026-11-06T23:17:25Z; then it acts again on the pull request."
    )]
    pub until: Option<String>,
}

/// One reason a pull request stays a draft.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunDraftHoldReason {
    /// What holds it.
    #[schema(example = "Security items are open under Open items")]
    pub what: String,
    /// What to do about it.
    #[schema(
        example = "Fix them on this branch, then delete each security line once a person has checked it."
    )]
    pub todo: String,
}

pub(crate) fn draft_hold_of(item: &run_search::Item) -> Option<RunDraftHold> {
    let h = common::draft_hold::DraftHold::of_item(item)?;
    Some(RunDraftHold {
        kind: match h.kind {
            common::draft_hold::Kind::Held => "held",
            common::draft_hold::Kind::Waiting => "waiting",
            common::draft_hold::Kind::Failed => "failed",
        }
        .to_string(),
        summary: h.summary(),
        reasons: h
            .reasons
            .iter()
            .map(|r| RunDraftHoldReason {
                what: r.what.clone(),
                todo: r.todo.clone(),
            })
            .collect(),
        pr_number: h.pr_number,
        needs_person: h.needs_person(),
        until: common::wait_model::until_words(&h),
        since: Some(h.since).filter(|s| !s.is_empty()),
    })
}

/// Where a run's pull request stands on its way to merge.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunMergeStanding {
    /// Stable code: `merged`, `closed`, `reviewing`, `fixing_review`,
    /// `review_changes_requested`, `checks_running`, `checks_failing`,
    /// `checks_wait_outside` (a failing check that only something outside
    /// the code turns green: `text` names it, `next` says what to do),
    /// `conflict`, `conflict_refused`, `draft`, `auto_merge_off`, `needs_person_approval`,
    /// `repo_requires_person_review`, `building_plan`, `plan_needs_access`
    /// or `merging`.
    #[schema(example = "auto_merge_off")]
    pub code: String,
    /// What is true now, one sentence.
    #[schema(
        example = "Auto-merge is off for this repo, so CoderHelm leaves the merge to your team."
    )]
    pub text: String,
    /// What happens next, one sentence.
    #[schema(
        example = "Merge it, or turn auto-merge on and CoderHelm merges approved pull requests itself."
    )]
    pub next: String,
    /// A person has to act for the merge to happen.
    #[schema(example = true)]
    pub needs_person: bool,
    /// Where the rule is set, when a setting decides it: a dashboard path
    /// or a GitHub URL. Null otherwise.
    #[schema(example = "/reviewer/config")]
    pub link: Option<String>,
    /// Approving reviews from people the repository's rule requires
    /// (`needs_person_approval`, `repo_requires_person_review`). Null when
    /// not known.
    #[schema(example = 1)]
    pub approvals: Option<u32>,
    /// CoderHelm's own work on what holds the pull request has ended: a
    /// failing check with `ended` true gets no further fix round on this
    /// commit. False while CoderHelm still works on it.
    #[schema(example = false, required = false)]
    pub ended: bool,
    /// What a failing check waits on outside the code
    /// (`checks_wait_outside`). Null for every other code.
    #[schema(required = false)]
    pub outside: Option<RunOutsideCause>,
}

/// What outside the code a failing check waits on.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunOutsideCause {
    /// `permission` (a GitHub permission CoderHelm's app lacks) or
    /// `outside` (any other change made outside the repository).
    #[schema(example = "outside")]
    pub class: String,
    /// What must change, or the permission.
    #[schema(example = "keep `panel` in the CDN cache key")]
    pub what: String,
    /// Where the change is made, or what the permission is for.
    #[schema(example = "the acme-infra repository")]
    pub place: String,
    /// CoderHelm runs the check again by itself. False when it can't start
    /// it, or when running it again could deploy to production: `next` then
    /// says who runs it.
    #[schema(example = true)]
    pub starts_again: bool,
}

/// One preview or end-to-end check on the head of the run's pull request.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunPreviewCheck {
    /// The check's name, as GitHub shows it.
    #[schema(example = "E2E on preview")]
    pub name: String,
    /// `passed`, `failed`, `running`, `waiting` (for a person to approve
    /// its environment) or `skipped`.
    #[schema(example = "passed")]
    pub outcome: String,
    /// The check's page on GitHub; empty when it has none.
    #[schema(example = "https://github.com/acme/web/actions/runs/1/job/2")]
    pub url: String,
}

/// One page captured on the preview.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunPreviewShot {
    /// The page's path on the preview.
    #[schema(example = "/signup")]
    pub page: String,
    /// `desktop` or `phone`.
    #[schema(example = "desktop")]
    pub width: String,
    /// The image's address.
    #[schema(
        example = "https://github.com/acme/web/blob/abc/pr-1/abc/signup-desktop.png?raw=true"
    )]
    pub src: String,
}

/// Where the preview of the run's pull request head stands
/// (`common::preview`).
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunPreview {
    /// `not_needed`, `triggered`, `deploying`, `ready`, `checked`,
    /// `failed`, `approval` (a check waits for a person to approve its
    /// environment) or `blocked`.
    #[schema(example = "checked")]
    pub stage: String,
    /// The preview's address; empty when it isn't known.
    #[schema(example = "https://pr-1.preview-web.example.com")]
    pub url: String,
    /// Labels CoderHelm added to start the preview and its end-to-end checks.
    #[schema(example = json!(["E2E:signup"]))]
    pub labels_added: Vec<String>,
    /// The preview and end-to-end checks that cover the change, on the head.
    #[schema(example = json!([{"name": "E2E on preview", "outcome": "passed", "url": "https://github.com/acme/web/actions/runs/1/job/2"}]))]
    pub checks: Vec<RunPreviewCheck>,
    /// The changed pages captured on the preview, at desktop and phone width.
    #[schema(example = json!([{"page": "/signup", "width": "desktop", "src": "https://github.com/acme/web/blob/abc/pr-1/abc/signup-desktop.png?raw=true"}]))]
    pub shots: Vec<RunPreviewShot>,
    /// Why there is no preview or no capture, one line; empty otherwise.
    #[schema(example = "")]
    pub why: String,
    /// The change alters what a person sees in a repository with an
    /// end-to-end suite, so it needs an end-to-end spec.
    #[schema(example = true)]
    pub e2e_required: bool,
    /// The change adds or updates an end-to-end spec.
    #[schema(example = true)]
    pub e2e_covered: bool,
}

pub(crate) fn preview_of(item: &run_search::Item) -> Option<RunPreview> {
    let st = item
        .get(common::preview::FIELD)
        .and_then(|v| v.as_s().ok())
        .and_then(|s| common::preview::State::from_json(s))?;
    let word = |v: serde_json::Value| v.as_str().unwrap_or("").to_string();
    Some(RunPreview {
        stage: word(serde_json::to_value(st.stage).unwrap_or_default()),
        url: st.url,
        labels_added: st.labels_added,
        checks: st
            .checks
            .into_iter()
            .map(|c| RunPreviewCheck {
                name: c.name,
                outcome: word(serde_json::to_value(c.outcome).unwrap_or_default()),
                url: c.url,
            })
            .collect(),
        shots: st
            .shots
            .into_iter()
            .map(|s| RunPreviewShot {
                page: s.page,
                width: s.width,
                src: s.src,
            })
            .collect(),
        why: st.why,
        e2e_required: st.e2e_required,
        e2e_covered: st.e2e_covered,
    })
}

/// What the run's pull request waits on, in one line, from what the run
/// records (`common::waiting_line`). None before it has a pull request.
pub(crate) fn waiting_line_of(item: &run_search::Item) -> Option<String> {
    let s = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
    let pr = item
        .get("pr_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .filter(|n| *n > 0)?;
    let standing = s(common::merge_standing::FIELD)
        .and_then(|j| common::merge_standing::Standing::from_json(&j));
    let hold = common::draft_hold::DraftHold::of_item(item);
    let preview = s(common::preview::FIELD).and_then(|j| common::preview::State::from_json(&j));
    let line = common::waiting_line::line(&common::waiting_line::Inputs {
        pr,
        standing: standing.as_ref(),
        hold: hold.as_ref(),
        preview: preview.as_ref(),
        checks_passed: s("ci_last").as_deref() == Some("passed"),
    });
    (!line.is_empty()).then_some(line)
}

pub(crate) fn merge_standing_of(item: &run_search::Item) -> Option<RunMergeStanding> {
    let s = item
        .get(common::merge_standing::FIELD)
        .and_then(|v| v.as_s().ok())
        .and_then(|s| common::merge_standing::Standing::from_json(s))?;
    Some(RunMergeStanding {
        code: s.code,
        text: s.text,
        next: s.next,
        needs_person: s.needs_person,
        link: Some(s.link).filter(|l| !l.is_empty()),
        approvals: Some(s.approvals).filter(|n| *n > 0),
        ended: s.ended,
        outside: s.outside.map(|c| RunOutsideCause {
            class: c.class.as_str().into(),
            what: c.what,
            place: c.place,
            starts_again: c.starts_again,
        }),
    })
}

/// The pause of a run waiting on the token limit, for the run page and the
/// list: only while the run still waits.
pub(crate) fn pause_of(item: &run_search::Item) -> Option<RunPause> {
    let waiting = item
        .get("status")
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
        == Some(common::run_status::NEEDS_INPUT);
    waiting
        .then(|| common::run_wait::WaitingOn::of_item(item))
        .flatten()
        .and_then(|w| w.pause)
        .map(run_pause)
}

fn run_pause(p: common::token_room::Pause) -> RunPause {
    RunPause {
        kind: match p.kind {
            common::token_room::PauseKind::TokenLimit => "token_limit",
            common::token_room::PauseKind::TokenRoom => "token_room",
            common::token_room::PauseKind::DailyLimit => "daily_limit",
            common::token_room::PauseKind::PlanLimit => "plan_limit",
            common::token_room::PauseKind::NoModelKey => "no_model_key",
            common::token_room::PauseKind::ProviderRefused => "provider_refused",
            common::token_room::PauseKind::ProviderBusy => "provider_busy",
        }
        .to_string(),
        limit: p.limit,
        used: p.used,
        max: p.max,
        room: p.room,
        need: p.need,
        resumes_at: p.resumes_at,
        line: p.line,
        settings_path: p.settings_path,
    }
}

pub(crate) fn waiting_on_of(item: &run_search::Item) -> Option<RunWaitingOn> {
    let w = common::run_wait::WaitingOn::of_item(item)?;
    Some(RunWaitingOn {
        action: w.action,
        detail: w.detail,
        url: Some(w.url).filter(|u| !u.is_empty()),
        since: Some(w.since).filter(|s| !s.is_empty()),
        pause: w.pause.map(run_pause),
    })
}

/// The run stopped before its pull request because a code generator needed
/// public values the repository's codegen environment doesn't set.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct CodegenEnvMissing {
    /// The repository, `owner/name`.
    #[schema(example = "acme/web")]
    pub repo: String,
    /// The generator that failed.
    #[schema(example = "npm run gen:types")]
    pub command: String,
    /// The public variable names it needs that aren't set. Set them in the
    /// dashboard under Settings, Repositories, the repository's Codegen
    /// environment (public values only, never secrets), then retry the run.
    #[schema(example = json!(["CATALOG_API_URL", "CATALOG_REGION"]))]
    pub vars: Vec<String>,
}

/// A checkpoint commit a fix round saved on its WIP branch before it stopped.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct PushedCommit {
    /// The commit's SHA.
    #[schema(example = "4f2a9c1e7b3d5a6c8e0f1a2b3c4d5e6f7a8b9c0d")]
    pub sha: String,
    /// Its subject line.
    #[schema(example = "WEB-42: Add the wishlist button")]
    pub message: String,
}

/// The last fix round on the run's open pull request didn't finish. The
/// run's status stays `completed` (the pull request is open); this says
/// which round stopped, why, and what it pushed.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RoundIncomplete {
    /// The round: `ci_fix` (CI failed and CoderHelm was fixing it),
    /// `review_fix` (CoderHelm's reviewer asked for changes) or `feedback`
    /// (a person's review or comments).
    #[schema(example = "review_fix")]
    pub kind: Option<String>,
    /// Which fix of the run it was (1 for the first; 0 when not numbered).
    #[schema(example = 3)]
    pub number: u32,
    /// Why it stopped, in plain words.
    #[schema(
        example = "the review fix round stopped at a dead end: its last 2 steps saved no new work (6 steps in all)"
    )]
    pub reason: String,
    /// The run's status as a person reads it.
    #[schema(
        example = "Pull request open; the last fix round didn't finish: the review fix round stopped at a dead end: its last 2 steps saved no new work (6 steps in all)."
    )]
    pub summary: String,
    /// The commits the round left: on the pull request when its finished
    /// work landed (`wip_branch` empty), else its checkpoints on
    /// `wip_branch`, oldest first.
    pub pushed: Vec<PushedCommit>,
    /// The files those commits changed.
    #[schema(example = json!(["src/components/wishlist/button.tsx"]))]
    pub files: Vec<String>,
    /// The branch holding work the landing checks refused, with why in
    /// `reason`; empty when the round's finished work is on the pull
    /// request.
    #[schema(example = "coderhelm-wip/web-42-wishlist")]
    pub wip_branch: String,
    /// When it stopped (RFC 3339).
    #[schema(example = "2026-10-22T15:40:02Z")]
    pub at: String,
    /// Whether `POST /api/runs/{run_id}/retry` resumes the round on the same
    /// pull request.
    #[schema(example = true)]
    pub can_resume: bool,
}

/// One run, in full.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct Run {
    /// The run's id, a ULID: the same id as in the path.
    #[schema(example = "01JB8X6F4M2C9QZ3T7V5W1K0HA")]
    pub run_id: String,
    /// Where the run is: `pending`, `running`, `awaiting_ci`, `completed`,
    /// `failed`, `needs_input`, `needs_outside_change`, `covered_by_pr`, `no_change`,
    /// `cancelled`, `retried` or `closed`. Treat a value you don't know as in progress.
    #[schema(example = "completed")]
    pub status: Option<String>,
    /// What started it, such as `github`, `jira` or `alert`.
    #[schema(example = "jira")]
    pub ticket_source: Option<String>,
    /// The ticket's key or issue number in its source.
    #[schema(example = "WEB-42")]
    pub ticket_id: Option<String>,
    /// The ticket's title.
    #[schema(example = "Add rate limiting to the login form")]
    pub title: Option<String>,
    /// The repository, `owner/name`.
    #[schema(example = "acme/web")]
    pub repo: Option<String>,
    /// The branch the run pushed.
    #[schema(example = "coderhelm/web-42-login-rate-limit")]
    pub branch: Option<String>,
    /// The pull request the run opened.
    #[schema(example = "https://github.com/acme/web/pull/318")]
    pub pr_url: Option<String>,
    /// That pull request's number.
    #[schema(example = 318)]
    pub pr_number: Option<u64>,
    /// Every pull request, when the work spans several repositories.
    #[schema(example = json!(["https://github.com/acme/web/pull/318"]))]
    pub pr_urls: Option<Vec<String>>,
    /// Their numbers, in the same order.
    #[schema(example = json!([318]))]
    pub pr_numbers: Option<Vec<u64>>,
    /// Their branches, in the same order.
    #[schema(example = json!(["coderhelm/web-42-login-rate-limit"]))]
    pub branches: Option<Vec<String>>,
    /// Every pull request the run opened, each with its own repository
    /// (`repo`, `pr_number`, `branch`, `url`, and `outcome` once it ended).
    /// Build links and labels from these: in a run across several
    /// repositories, `repo` and `pr_numbers` don't pair up.
    #[schema(value_type = Vec<Object>, example = json!([{"repo": "acme/web", "pr_number": 318, "branch": "coderhelm/web-42-login-rate-limit", "url": "https://github.com/acme/web/pull/318"}]))]
    pub prs: Vec<common::run_prs::RunPr>,
    /// The step the run is on or ended on.
    #[schema(example = "pr")]
    pub current_pass: Option<String>,
    /// Input tokens, not counting cache reads and writes.
    #[schema(example = 182340)]
    pub tokens_in: u64,
    /// Output tokens.
    #[schema(example = 20511)]
    pub tokens_out: u64,
    /// Tokens read from the prompt cache.
    #[schema(example = 905112)]
    pub cache_read_tokens: u64,
    /// Tokens written to the prompt cache.
    #[schema(example = 64002)]
    pub cache_write_tokens: u64,
    /// What the run cost in model usage, in US dollars, as recorded.
    #[schema(example = 1.42)]
    pub cost_usd: f64,
    /// The files the run changed.
    #[schema(example = json!(["src/auth/login.ts", "src/auth/login.test.ts"]))]
    pub files_modified: Option<Vec<String>>,
    /// The MCP servers the run used.
    #[schema(example = json!([]))]
    pub mcp_servers: Option<Vec<String>>,
    /// The team standards the run was given in full ("always apply").
    #[schema(example = json!(["api-error-format"]))]
    pub applied_standards: Vec<String>,
    /// How long the run took, in seconds.
    #[schema(example = 734)]
    pub duration_s: Option<u64>,
    /// Why the run failed, when it did.
    #[schema(example = json!(null))]
    pub error: Option<String>,
    /// Why an agent loop stopped: agents were paused, or an approval nobody
    /// answered in time.
    #[schema(example = json!(null))]
    pub policy_note: Option<String>,
    /// While the run waits for GitHub (its hourly limit, or a moment GitHub
    /// failed to answer): when it goes on, in plain words. The run continues
    /// by itself; nothing is needed from anyone.
    #[schema(example = "Waiting for GitHub's hourly limit; continues by itself at 14:05 UTC")]
    pub github_wait: Option<String>,
    /// The approval card that timed out, when one did.
    #[schema(example = json!(null))]
    pub policy_approval: Option<String>,
    /// Sign-in prompts the run raised: connections it could have used that
    /// its person hadn't made (or the team hadn't set up).
    #[schema(value_type = Vec<Object>, example = json!([]))]
    pub sign_in_prompts: Vec<Value>,
    /// Where the fix belongs: `code`, or somewhere outside the code.
    #[schema(example = "code")]
    pub fix_location: Option<String>,
    /// The report written when (part of) the fix is a change outside the code.
    #[schema(example = json!(null))]
    pub outside_change_report: Option<String>,
    /// Why the run stopped, when it was its own environment rather than a
    /// question: `tooling` (a command the run ran failed for want of a
    /// dependency or tool; see `tooling_failure`), or `already_merged` (a
    /// pull request for the ticket had already merged: the run ended
    /// `covered_by_pr` because it already did all of what the ticket asks,
    /// or waits because CoderHelm couldn't tell whether it does; Retry runs
    /// the ticket again anyway).
    #[schema(example = json!(null))]
    pub stop_kind: Option<String>,
    /// For a tooling failure: the exact command, the error it printed and
    /// what the run tried first.
    pub tooling_failure: Option<RunToolingFailure>,
    /// For a `covered_by_pr` run: the open pull request that already does the
    /// work, and why.
    pub covered_by: Option<RunCoveredBy>,
    /// For a `no_change` run: why the plan found the code already does what
    /// was asked, what it checked, and what it decided about an open pull
    /// request it was continuing.
    pub no_change: Option<RunNoChange>,
    /// Each acceptance criterion of the ticket (or of the plan's criteria
    /// map) traced to the files and definitions changed for it, the tests
    /// that cover it, and what proves it on the pull request's head. A row
    /// whose proof isn't `proven`, or with no code or no tests, is an open
    /// gap. Absent until the run's pull request has a description built for
    /// its head.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub traceability: Option<RunTrace>,
    /// What the run explored: the repository's code map brought to the base
    /// before planning, and the build's tool calls before its first write.
    /// Absent for a run that neither planned nor built.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exploration: Option<RunExploration>,
    /// A lesson recorded for the repository when the fix was elsewhere.
    #[schema(example = json!(null))]
    pub lesson: Option<String>,
    /// Who closed the run on purpose.
    #[schema(example = json!(null))]
    pub closed_by: Option<String>,
    /// When it was closed (RFC 3339).
    #[schema(example = json!(null))]
    pub closed_at: Option<String>,
    /// Why it was closed.
    #[schema(example = json!(null))]
    pub close_reason: Option<String>,
    /// The status it had when it was closed.
    #[schema(example = json!(null))]
    pub closed_from: Option<String>,
    /// For a run a person cancelled or closed: `cancelling` while its work
    /// is still stopping, `cancelled` once it has stopped (at most two
    /// minutes after the ask, even if the worker died).
    pub cancel_state: Option<common::run_stop::CancelState>,
    /// When the run started (RFC 3339).
    #[schema(example = "2026-10-22T14:03:11Z")]
    pub created_at: Option<String>,
    /// When it last changed (RFC 3339).
    #[schema(example = "2026-10-22T14:15:25Z")]
    pub updated_at: Option<String>,
    /// The steps it went through, in order.
    #[schema(example = json!([{"pass": "triage", "started_at": "2026-10-22T14:03:11Z"}, {"pass": "implement", "started_at": "2026-10-22T14:05:40Z"}, {"pass": "pr", "started_at": "2026-10-22T14:14:50Z"}]))]
    pub pass_history: Option<Vec<RunPass>>,
    /// Notes it wrote while working, in order.
    #[schema(example = json!([{"message": "Tests pass; opening the pull request.", "timestamp": "2026-10-22T14:15:02Z"}]))]
    pub progress_notes: Option<Vec<RunNote>>,
    /// What the run asked when it stopped as `needs_input`, one question
    /// each. Answer them with `POST /api/runs/{run_id}/answer`. Empty when
    /// it asked nothing it can take answers for here.
    pub questions: Vec<RunQuestion>,
    /// Why its questions can't be answered now: somebody took the run over.
    #[schema(example = json!(null))]
    pub questions_closed: Option<String>,
    /// The comment with the questions on the ticket or issue, when known.
    #[schema(example = "https://github.com/acme/web/issues/42#issuecomment-2210")]
    pub questions_url: Option<String>,
    /// Answers people gave to its questions in CoderHelm.
    pub answers: Vec<RunAnswer>,
    /// The reply with those answers on the ticket or issue, when known.
    #[schema(example = json!(null))]
    pub answers_url: Option<String>,
    /// The run that picked the answers up and continued the work.
    #[schema(example = json!(null))]
    pub continued_run_id: Option<String>,
    /// How the run was started and by whom (as in the runs list).
    pub trigger: run_trigger::RunTrigger,
    /// Set when the run's pull request is open but the last fix round on it
    /// (a CI fix, a review fix or a feedback round) didn't finish. Null
    /// otherwise. Resume it with `POST /api/runs/{run_id}/retry`.
    #[schema(example = json!(null))]
    pub round_incomplete: Option<RoundIncomplete>,
    /// Set when the run stopped before its pull request because a code
    /// generator needed public values the repository doesn't set. Null
    /// otherwise.
    #[schema(example = json!(null))]
    pub codegen_env_missing: Option<CodegenEnvMissing>,
    /// Set while the run is `needs_input`: what it waits for from a person
    /// (its questions, or a named action such as reviewing its pull
    /// request). A run never waits on a person for nothing.
    #[schema(example = json!(null))]
    pub waiting_on: Option<RunWaitingOn>,
    /// Set when the run finished and its pull request is still a draft: why,
    /// and what to do about each reason. A held run is also `needs_input`,
    /// with `waiting_on` naming the pull request. Null once the pull request
    /// is ready or closed.
    #[schema(example = json!(null))]
    pub draft_hold: Option<RunDraftHold>,
    /// Where the run's pull request stands on its way to merge, in the one
    /// reason that is true now (`common::merge_standing`): what holds it,
    /// what happens next, whether a person has to act and, when a setting
    /// decides it, where that setting is. Null until the worker has looked
    /// at the pull request.
    #[schema(example = json!(null))]
    pub merge_standing: Option<RunMergeStanding>,
    /// CoderHelm's own review of the pull request: how many findings are
    /// open, after how many fix rounds, and each one. While one is open its
    /// review asks for changes and auto-merge holds. Null before it
    /// reviewed.
    #[schema(example = json!(null))]
    pub own_review: Option<super::run_facts::RunOwnReview>,
    /// What the run's pull request waits on, in one plain line, and
    /// whether it is ready for review: "Needs 1 approval from a person
    /// (repo rule) on #12. Ready for review: checks passed, preview
    /// checked." Built from
    /// `merge_standing`, `draft_hold` and `preview`. Null before the run
    /// has a pull request.
    #[schema(example = json!(null))]
    pub waiting_line: Option<String>,
    /// Where the preview of the pull request's head stands: its checks,
    /// address and captured pages. Null when nothing was recorded.
    #[schema(example = json!(null))]
    pub preview: Option<RunPreview>,
    /// The UI proof of the pull request's head: each criterion's scenario
    /// on the head and the base, its frames, video and trace, and
    /// what wasn't verified and why. Null before one ran.
    #[schema(example = json!(null))]
    pub ui_proof: Option<super::run_ui_proof::RunUiProof>,
    /// The CI checks on the head of the run's open pull request, read from
    /// GitHub (reused for up to a minute). Null when the run has no open
    /// pull request or GitHub can't be read.
    #[schema(example = json!(null))]
    pub checks: Option<super::run_checks::RunChecks>,
    /// CoderHelm's latest review verdict on the run's pull request. Null
    /// before any.
    #[schema(example = json!(null))]
    pub pr_review: Option<super::run_checks::RunPrReview>,
    /// Open review comments and requested changes from people on the run's
    /// open pull request (read from GitHub, reused for up to a minute): above
    /// zero, people asked for changes. Null when the run has no open pull
    /// request or GitHub can't be read.
    #[schema(example = 2)]
    pub pr_review_comments: Option<u32>,
    /// Which models planned and coded the run.
    pub models: super::local_runs::plan_on::RunModels,
    /// Where the run's plan is written (CoderHelm's cloud or the
    /// assignee's own machine), and why.
    pub plan_where: super::local_runs::plan_on::PlanWhere,
    /// What the run does now: whether it works, since when, with which model,
    /// and what you may do with it. What isn't known is left out. Null where
    /// a run is read without asking for it.
    pub now: Option<runner_api::run_now::RunNow>,
}

/// The public values a run's code generator was missing, as the API shows them.
pub(crate) fn codegen_env_missing_of(item: &run_search::Item) -> Option<CodegenEnvMissing> {
    let m = item.get("codegen_env_missing")?.as_m().ok()?;
    let s = |k: &str| {
        m.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let vars: Vec<String> = m
        .get("vars")
        .and_then(|v| v.as_l().ok())
        .map(|l| l.iter().filter_map(|v| v.as_s().ok().cloned()).collect())
        .unwrap_or_default();
    (!vars.is_empty()).then(|| CodegenEnvMissing {
        repo: s("repo"),
        command: s("command"),
        vars,
    })
}

/// The run's unfinished fix round, as the API shows it.
pub(crate) fn round_incomplete_of(item: &run_search::Item) -> Option<RoundIncomplete> {
    let inc = common::run_round::Incomplete::from_item(item)?;
    let status = item
        .get("status")
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
        .unwrap_or("");
    let pr_number = item
        .get("pr_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    let can_resume = common::run_round::may_resume_kept(status, pr_number, &inc);
    Some(RoundIncomplete {
        kind: inc.kind.map(|k| k.as_str().to_string()),
        number: inc.number,
        summary: inc.status_line(),
        reason: inc.reason,
        pushed: inc
            .pushed
            .into_iter()
            .map(|p| PushedCommit {
                sha: p.sha,
                message: p.message,
            })
            .collect(),
        files: inc.files,
        wip_branch: inc.wip_branch,
        at: inc.at,
        can_resume,
    })
}

/// A command the run itself ran that failed for want of a dependency or a
/// tool: the run's own environment, never a question for the ticket.
#[derive(serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
pub struct RunToolingFailure {
    /// The exact command.
    #[schema(example = "cd 'checkout-tests' && npx tsc --noEmit")]
    pub command: String,
    /// The error it printed.
    #[schema(example = "tsc: command not found")]
    pub error: String,
    /// What the run tried first (installing the package's dependencies with
    /// its own manager, then the command again), with how each ended.
    #[serde(default)]
    #[schema(example = json!(["`cd 'checkout-tests' && npm ci` failed (exit 1)"]))]
    pub tried: Vec<String>,
}

/// Each acceptance criterion traced to the code, tests and proof of one
/// head (`common::trace`).
#[derive(serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
pub struct RunTrace {
    /// The pull request's head the trace is of.
    #[schema(example = "c0ffee1234567890c0ffee1234567890c0ffee12")]
    pub head: String,
    /// One row per criterion.
    pub rows: Vec<RunTraceRow>,
}

/// One criterion's row of the trace.
#[derive(serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
pub struct RunTraceRow {
    /// The criterion, as written.
    #[schema(example = "The cart total includes the gift card discount")]
    pub criterion: String,
    /// Where it was written: `ticket` or `plan` (the plan's criteria map).
    #[schema(example = "ticket")]
    pub source: String,
    /// The site path it is about, when it names one.
    #[serde(default)]
    #[schema(example = "/cart")]
    pub page: String,
    /// The changed files traced to it, each with the definitions it adds
    /// or changes there.
    #[serde(default)]
    pub code: Vec<RunTraceCode>,
    /// The tests that cover it (`file` or `file › title`).
    #[serde(default)]
    #[schema(example = json!(["tests/cart.spec.ts › applies a gift card"]))]
    pub tests: Vec<String>,
    /// What proves it on the head.
    pub proof: RunTraceProof,
}

/// A changed file traced to a criterion.
#[derive(serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
pub struct RunTraceCode {
    /// The file's path in the repository.
    #[schema(example = "src/lib/cart-total.ts")]
    pub path: String,
    /// Functions, types and constants it adds or changes.
    #[serde(default)]
    #[schema(example = json!(["applyGiftCard"]))]
    pub symbols: Vec<String>,
}

/// What proves a criterion on the head.
#[derive(serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
pub struct RunTraceProof {
    /// `proven`, `not_the_ticket` (passes without the change), `failing`,
    /// `missing` (no test), `unverified` (a side couldn't run) or `not_run`.
    #[schema(example = "proven")]
    pub state: String,
    /// What ran: `end to end on staging and the preview` or `tests with and
    /// without the change`; empty when nothing did.
    #[serde(default)]
    #[schema(example = "end to end on staging and the preview")]
    pub by: String,
    /// What the run showed.
    #[serde(default)]
    #[schema(example = "fails on staging (1 failed) and passes on the preview (1 passed)")]
    pub detail: String,
}

/// What a run explored, and what it started from.
#[derive(serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
pub struct RunExploration {
    /// The repository's code map, brought to the run's base before
    /// planning; absent when the run didn't plan.
    pub code_map: Option<RunCodeMapRefresh>,
    /// The build's exploration; absent before it built.
    pub coder: Option<RunCoderExploration>,
}

/// What bringing the code map to the base did (`common::code_map`).
#[derive(serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
pub struct RunCodeMapRefresh {
    /// The commit the map describes now.
    #[schema(example = "c0ffee1234567890c0ffee1234567890c0ffee12")]
    pub commit: String,
    /// `new`, `current`, `changed` or `unknown changes`.
    #[schema(example = "changed")]
    pub why: String,
    /// Sections kept as they were.
    #[serde(default)]
    #[schema(example = json!(["architecture", "stack", "area:apps"]))]
    pub reused: Vec<String>,
    /// Sections written again from the base.
    #[serde(default)]
    #[schema(example = json!(["build"]))]
    pub rebuilt: Vec<String>,
    /// Sections to rebuild that the model left out: the next run rebuilds
    /// them.
    #[serde(default)]
    #[schema(example = json!([]))]
    pub missed: Vec<String>,
}

/// The build's tool calls before its first write, and the map it had.
#[derive(serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
pub struct RunCoderExploration {
    /// Tool calls before the first file was written; absent when it wrote
    /// none.
    #[schema(example = 4)]
    pub calls_before_first_write: Option<u32>,
    /// All the build's tool calls.
    #[serde(default)]
    #[schema(example = 31)]
    pub tool_calls: u32,
    /// The code map's commit the build started from; absent when it had
    /// none.
    #[serde(default)]
    #[schema(example = "c0ffee1234567890c0ffee1234567890c0ffee12")]
    pub map_commit: Option<String>,
}

/// Why a run changed nothing: the plan found the code already does what was
/// asked.
#[derive(serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
pub struct RunNoChange {
    /// The plan's reason, in full, with its evidence.
    #[serde(default)]
    #[schema(example = "The rate limit is already 100 requests a minute in config/limits.yml.")]
    pub reason: String,
    /// What the plan checked to reach it, one line each.
    #[serde(default)]
    #[schema(example = json!(["config/limits.yml: export limit is 100 a minute"]))]
    pub checks: Vec<String>,
    /// The ticket's open pull request (CoderHelm's own, from an earlier run)
    /// this run was continuing, and what the run decided about it.
    #[serde(default)]
    pub open_pr: Option<RunNoChangePr>,
}

/// What a no-change run decided about the open pull request it was
/// continuing.
#[derive(serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
pub struct RunNoChangePr {
    /// Its repository, `owner/name`.
    #[schema(example = "acme/web")]
    pub repo: String,
    /// Its number.
    #[schema(example = 41)]
    pub number: u64,
    /// Its address on GitHub.
    #[serde(default)]
    #[schema(example = "https://github.com/acme/web/pull/41")]
    pub url: String,
    /// Its title.
    #[serde(default)]
    #[schema(example = "Raise the export rate limit")]
    pub title: String,
    /// `keep` (still needed: it stays open) or `not_needed`.
    #[schema(example = "keep")]
    pub verdict: String,
    /// Why, in one or two sentences.
    #[serde(default)]
    #[schema(example = "Its change is not in the code yet and the ticket still needs it.")]
    pub why: String,
    /// CoderHelm closed it (only when not needed; its branch is kept).
    #[serde(default)]
    #[schema(example = false)]
    pub closed: bool,
    /// The decision in one plain sentence, as the run page and the pull
    /// request say it.
    #[serde(default)]
    #[schema(example = "Pull request #41 stays open: its change is not in the code yet.")]
    pub line: String,
}

/// The open pull request that already does a run's work.
#[derive(serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
pub struct RunCoveredBy {
    /// Its repository, `owner/name`.
    #[schema(example = "acme/web")]
    pub repo: String,
    /// Its number.
    #[schema(example = 41)]
    pub number: u64,
    /// Its address on GitHub.
    #[serde(default)]
    #[schema(example = "https://github.com/acme/web/pull/41")]
    pub url: String,
    /// Its title.
    #[serde(default)]
    #[schema(example = "Fix the order history spec")]
    pub title: String,
    /// Who opened it.
    #[serde(default)]
    #[schema(example = "octocat")]
    pub author: String,
    /// Why it does the run's work, in one sentence.
    #[serde(default)]
    #[schema(example = "It finds the order by its number, which is the ticket's fix.")]
    pub reason: String,
    /// It is CoderHelm's own pull request (opened by its app, on a branch in
    /// the repository, recorded by one of the team's runs). Only then does a
    /// run continue in it or mark and close the ticket's earlier one; a
    /// person's pull request is never changed.
    #[serde(default)]
    #[schema(example = true)]
    pub own: bool,
    /// What the run did about it: `continued` (it carried its work over and
    /// ended linked to it), `complete` (it already had everything), `person`
    /// (a person's pull request: untouched), `busy` (its run was working on
    /// it: nothing written) or `not_carried` (the work couldn't be carried
    /// over and stays on the run's branch). Empty on older runs.
    #[serde(default)]
    #[schema(example = "continued")]
    pub outcome: String,
    /// What the run put on its branch, when it continued in it.
    #[serde(default)]
    pub carried: Option<RunCoveredCarried>,
    /// What is still open for this ticket in it.
    #[serde(default)]
    #[schema(example = json!(["Register the two helper files"]))]
    pub open_items: Vec<String>,
    /// The ticket's earlier pull request CoderHelm opened, now redundant.
    #[serde(default)]
    pub superseded: Option<RunSupersededPr>,
    /// What the run page says, in one paragraph.
    #[serde(default)]
    #[schema(
        example = "Continued in #52, CoderHelm's own open pull request that already covered this ticket."
    )]
    pub note: String,
}

/// What a covered run carried over to CoderHelm's own covering pull request.
#[derive(serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
pub struct RunCoveredCarried {
    /// The branch it went onto (the covering pull request's).
    #[schema(example = "coderhelm/abc-2")]
    pub branch: String,
    /// The branch's head after.
    #[serde(default)]
    #[schema(example = "9f2c1e0")]
    pub head: String,
    /// The run's commits it brought.
    #[serde(default)]
    #[schema(example = 3)]
    pub commits: u64,
    /// The files they change.
    #[serde(default)]
    #[schema(example = json!(["src/register.ts"]))]
    pub files: Vec<String>,
    /// The two branches had diverged: the run's change was rebuilt on it.
    #[serde(default)]
    #[schema(example = false)]
    pub rebuilt: bool,
}

/// The ticket's earlier pull request CoderHelm opened, superseded by the
/// covering one.
#[derive(serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
pub struct RunSupersededPr {
    /// Its repository, `owner/name`.
    #[schema(example = "acme/web")]
    pub repo: String,
    /// Its number.
    #[schema(example = 41)]
    pub number: u64,
    /// Its address on GitHub.
    #[serde(default)]
    #[schema(example = "https://github.com/acme/web/pull/41")]
    pub url: String,
    /// Its title.
    #[serde(default)]
    #[schema(example = "Add the author page")]
    pub title: String,
    /// A person closed it from the run page.
    #[serde(default)]
    #[schema(example = false)]
    pub closed: bool,
    /// Who closed it.
    #[serde(default)]
    #[schema(example = "")]
    pub closed_by: String,
}

/// A question a run asked a person.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunQuestion {
    /// The question's id within the run (`q1`, `q2`, ...).
    #[schema(example = "q1")]
    pub id: String,
    /// The question, in plain words.
    #[schema(example = "Which environments get the new rate limit?")]
    pub question: String,
    /// Why it matters: what it blocks.
    #[schema(example = "config/limits.yml holds one value per environment.")]
    pub why: Option<String>,
    /// Candidate answers the run found in the code or the data. When
    /// `decision` is set, these are the choices.
    #[schema(example = json!(["Production only", "Every environment"]))]
    pub suggestions: Vec<String>,
    /// Set when the question is a choice CoderHelm records on the ticket and
    /// honours on every later run, such as what to do about a pull request
    /// someone else opened (`open_pr:owner/name#number`).
    #[schema(example = json!(null))]
    pub decision: Option<String>,
    /// The evidence the question cites: a `path:line` in the code or a
    /// lookup the run made. A ticket that states its own root cause and fix
    /// plan is only questioned with evidence that contradicts it.
    #[schema(example = json!(["config/limits.yml:12"]))]
    pub evidence: Vec<String>,
    /// Set when the run was refused AWS reads: what to grant and where.
    /// The run carries on by itself once an AWS admin of the account
    /// applies the update.
    #[schema(example = json!(null))]
    pub aws_grant: Option<RunAwsGrant>,
}

/// AWS access a run's question asks for.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunAwsGrant {
    /// The AWS account.
    #[schema(example = "123456789012")]
    pub account: String,
    /// What the grant reads, in plain words, one entry per grant.
    #[schema(example = json!(["API Gateway"]))]
    pub reads: Vec<String>,
    /// The grant button's words.
    #[schema(example = "Grant API Gateway read")]
    pub button: String,
    /// The account's AWS access page with the grant ticked.
    #[schema(example = "/settings/integrations/aws/access/?account=123456789012&grant=apigateway")]
    pub path: String,
}

impl RunAwsGrant {
    pub fn of(g: &common::aws_access::Grant) -> Self {
        RunAwsGrant {
            account: g.account.clone(),
            reads: g.needs.iter().map(|n| n.label()).collect(),
            button: g.button(),
            path: g.path(),
        }
    }
}

/// An answer given in CoderHelm to a run's question.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunAnswer {
    /// The question it answers.
    #[schema(example = "q1")]
    pub question_id: String,
    /// That question, as asked.
    #[schema(example = "Which environments get the new rate limit?")]
    pub question: String,
    /// The answer, as written.
    #[schema(example = "Production only.")]
    pub answer: String,
    /// Who answered, as the ticket shows them.
    #[schema(example = "Pat Doe")]
    pub author: String,
    /// When (RFC 3339).
    #[schema(example = "2026-10-22T14:20:00Z")]
    pub answered_at: String,
}

/// `?watching=true`: the run's page is in front of the signed-in person, so
/// no notification about the run is sent to them
/// (`common::local_runs::seen`).
#[derive(serde::Deserialize, Default)]
pub struct Watching {
    #[serde(default)]
    pub watching: bool,
}

/// GET /api/runs/:run_id — get single run detail (from runs table).
#[utoipa::path(
    get,
    path = "/api/runs/{run_id}",
    tag = "Runs",
    operation_id = "getRun",
    summary = "Get a run",
    description = "Returns one run in full: its status and current step, the pull requests and \
        branches it opened, the files it changed, token use and cost, and the notes it wrote \
        while working. Poll it to follow a run; a few seconds apart is plenty.",
    params(("run_id" = String, Path, description = "The run's id.", example = "01JB8X6F4M2C9QZ3T7V5W1K0HA")),
    responses(
        (status = 200, description = "The run.", body = Run),
        (status = 404, description = "No run with this id in the team.", body = crate::openapi::ErrorBody),
    ),
    security(("api_key" = ["view"])),
)]
pub async fn get_run(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path(run_id): axum::extract::Path<String>,
    axum::extract::Query(page): axum::extract::Query<Watching>,
) -> Result<Json<Run>, StatusCode> {
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&claims.team_id))
        .key("run_id", attr_s(&run_id))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch run: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let item = result.item().ok_or(StatusCode::NOT_FOUND)?;
    if page.watching && claims.api_key.is_none() {
        if let Err(e) = common::local_runs::seen::mark(
            &state.dynamo,
            &state.config.settings_table_name,
            &claims.team_id,
            &run_id,
            &claims.sub,
        )
        .await
        {
            warn!(run_id, error = %e, "Who has the run's page open wasn't kept");
        }
    }

    // Fallback: if run-level tokens are 0/missing, sum from per-pass traces
    let tokens_in = item
        .get("tokens_in")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    let tokens_out = item
        .get("tokens_out")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    let cache_read = item
        .get("cache_read_tokens")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    let cache_write = item
        .get("cache_write_tokens")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    let cost_usd = item
        .get("cost_usd")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<f64>().ok())
        .unwrap_or(0.0);

    let (tokens_in, tokens_out, cache_read, cache_write, cost_usd) = if tokens_in == 0 {
        // Sum from traces as fallback
        if let Ok(traces) = state
            .dynamo
            .query()
            .table_name(&state.config.traces_table_name)
            .key_condition_expression("team_id = :tid AND begins_with(sk, :prefix)")
            .expression_attribute_values(":tid", attr_s(&claims.team_id))
            .expression_attribute_values(":prefix", attr_s(&format!("RUN#{run_id}#PASS#")))
            .send()
            .await
        {
            let mut ti: u64 = 0;
            let mut to: u64 = 0;
            let mut cr: u64 = 0;
            let mut cw: u64 = 0;
            for t in traces.items() {
                ti += t
                    .get("input_tokens")
                    .and_then(|v| v.as_n().ok())
                    .and_then(|n| n.parse::<u64>().ok())
                    .unwrap_or(0);
                to += t
                    .get("output_tokens")
                    .and_then(|v| v.as_n().ok())
                    .and_then(|n| n.parse::<u64>().ok())
                    .unwrap_or(0);
                cr += t
                    .get("cache_read_tokens")
                    .and_then(|v| v.as_n().ok())
                    .and_then(|n| n.parse::<u64>().ok())
                    .unwrap_or(0);
                cw += t
                    .get("cache_write_tokens")
                    .and_then(|v| v.as_n().ok())
                    .and_then(|n| n.parse::<u64>().ok())
                    .unwrap_or(0);
            }
            // Estimate cost from traces (use Opus rates as default)
            let cost = if ti > 0 {
                let input_rate = 15.0 / 1_000_000.0;
                let output_rate = 75.0 / 1_000_000.0;
                (ti as f64 * input_rate)
                    + (to as f64 * output_rate)
                    + (cr as f64 * input_rate * 0.1)
                    + (cw as f64 * input_rate * 1.25)
            } else {
                0.0
            };
            (ti, to, cr, cw, if cost > 0.0 { cost } else { cost_usd })
        } else {
            (tokens_in, tokens_out, cache_read, cache_write, cost_usd)
        }
    } else {
        (tokens_in, tokens_out, cache_read, cache_write, cost_usd)
    };

    let lookups = run_trigger::load_lookups(&state, &claims.team_id, [item]).await;
    let mut run = run_of(
        item,
        &run_id,
        RunUsage {
            tokens_in,
            tokens_out,
            cache_read,
            cache_write,
            cost_usd,
        },
        &lookups,
    );
    // The open pull request's CI checks and review verdict: never fail the
    // run for them.
    let primary = common::run_prs::primary(&run.prs, run.repo.as_deref().unwrap_or(""))
        .map(|p| (p.repo.clone(), p.pr_number))
        .filter(|(_, n)| *n > 0);
    if let Some((repo, pr)) = primary {
        let open = super::run_checks::open_pr(&run.prs, run.repo.as_deref().unwrap_or(""));
        let installation_id = item
            .get("installation_id")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<u64>().ok())
            .unwrap_or(0);
        let checks = async {
            match &open {
                Some((repo, pr)) => {
                    super::run_checks::for_run(&state, &claims.team_id, installation_id, repo, *pr)
                        .await
                }
                None => None,
            }
        };
        let asks = async {
            match &open {
                Some((repo, pr)) => {
                    super::run_checks::review_asks_for_run(
                        &state,
                        &claims.team_id,
                        installation_id,
                        repo,
                        *pr,
                    )
                    .await
                }
                None => None,
            }
        };
        let review = super::run_checks::pr_review(&state, &claims.team_id, &repo, pr);
        let (checks, review, asks) = tokio::join!(checks, review, asks);
        run.checks = checks;
        run.pr_review = review;
        run.pr_review_comments = asks;
    }
    run.now = Some(super::local_runs::steer::now_of(&state, &claims, item).await);
    Ok(Json(run))
}

/// A run's token use and cost: the run's own, or summed from its traces.
#[derive(Default)]
pub(crate) struct RunUsage {
    tokens_in: u64,
    tokens_out: u64,
    cache_read: u64,
    cache_write: u64,
    cost_usd: f64,
}

/// The run `get_run` answers with, from its row in the runs table. What
/// CoderHelm decided about it comes from [`super::run_facts`], the reader
/// Chat's runs lookup uses too.
pub(crate) fn run_of(
    item: &run_search::Item,
    run_id: &str,
    usage: RunUsage,
    lookups: &run_trigger::Lookups,
) -> Run {
    let RunUsage {
        tokens_in,
        tokens_out,
        cache_read,
        cache_write,
        cost_usd,
    } = usage;
    let st = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
    let num = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<u64>().ok())
    };
    let strings = |k: &str| {
        item.get(k).and_then(|v| v.as_l().ok()).map(|list| {
            list.iter()
                .filter_map(|v| v.as_s().ok().cloned())
                .collect::<Vec<_>>()
        })
    };
    let maps = |k: &str| {
        item.get(k).and_then(|v| v.as_l().ok()).map(|list| {
            list.iter()
                .filter_map(|e| e.as_m().ok())
                .map(|m| {
                    let get = |f: &str| m.get(f).and_then(|v| v.as_s().ok()).cloned();
                    (
                        get("pass"),
                        get("started_at"),
                        get("message"),
                        get("timestamp"),
                    )
                })
                .collect::<Vec<_>>()
        })
    };
    let asked = run_asked(item);
    // Destructured whole: a fact the page doesn't show doesn't compile.
    let super::run_facts::RunFacts {
        error,
        stop_kind,
        tooling_failure,
        covered_by,
        no_change,
        waiting_on,
        draft_hold,
        merge_standing,
        waiting_line,
        preview,
        round_incomplete,
        codegen_env_missing,
        own_review,
        ui_proof,
        cancel_state,
    } = super::run_facts::of_item(item);
    let (models, plan_where) = super::local_runs::plan_on::run_facts(item);
    Run {
        trigger: run_trigger::trigger(item, lookups),
        run_id: run_id.to_string(),
        status: st("status"),
        ticket_source: st("ticket_source"),
        ticket_id: st("ticket_id"),
        title: st("title"),
        repo: st("repo"),
        branch: st("branch"),
        pr_url: st("pr_url"),
        pr_number: num("pr_number"),
        pr_urls: strings("pr_urls"),
        pr_numbers: item
            .get("pr_numbers")
            .and_then(|v| v.as_l().ok())
            .map(|list| {
                list.iter()
                    .filter_map(|v| v.as_n().ok())
                    .filter_map(|n| n.parse::<u64>().ok())
                    .collect()
            }),
        branches: strings("branches"),
        prs: common::run_prs::from_item(item),
        current_pass: st("current_pass"),
        tokens_in,
        tokens_out,
        cache_read_tokens: cache_read,
        cache_write_tokens: cache_write,
        cost_usd,
        files_modified: strings("files_modified"),
        mcp_servers: strings("mcp_servers"),
        // Team standards the run's passes were given in full ("always apply").
        applied_standards: item
            .get("applied_standards")
            .and_then(|v| v.as_ss().ok())
            .map(|set| {
                let mut v: Vec<String> = set.to_vec();
                v.sort_unstable();
                v
            })
            .unwrap_or_default(),
        duration_s: num("duration_s"),
        error,
        policy_note: st("policy_note"),
        github_wait: st("github_wait"),
        policy_approval: st("policy_approval").filter(|s| !s.is_empty()),
        sign_in_prompts: item
            .get("sign_in_prompts")
            .and_then(|v| v.as_s().ok())
            .and_then(|s| serde_json::from_str::<Vec<Value>>(s).ok())
            .unwrap_or_default(),
        // Where the fix belongs, and the report when (part of) it is a change
        // outside the code.
        fix_location: st("fix_location"),
        outside_change_report: st("outside_change_report"),
        // A run that stopped on its own environment, and a run an open pull
        // request already covers.
        stop_kind,
        tooling_failure,
        covered_by,
        no_change,
        traceability: st(common::trace::FIELD).and_then(|s| serde_json::from_str(&s).ok()),
        exploration: {
            let code_map: Option<RunCodeMapRefresh> =
                st(common::code_map::REFRESH_FIELD).and_then(|s| serde_json::from_str(&s).ok());
            let coder: Option<RunCoderExploration> =
                st(common::code_map::EXPLORATION_FIELD).and_then(|s| serde_json::from_str(&s).ok());
            (code_map.is_some() || coder.is_some()).then_some(RunExploration { code_map, coder })
        },
        // A lesson recorded for the repository when the fix was elsewhere.
        lesson: st("lesson"),
        // A person closed the run on purpose (`run_close`): who, when, why,
        // and the status it had then.
        closed_by: item
            .get("closed_by_name")
            .or_else(|| item.get("closed_by"))
            .and_then(|v| v.as_s().ok())
            .cloned(),
        closed_at: st("closed_at"),
        close_reason: st("close_reason"),
        closed_from: st("closed_from"),
        cancel_state,
        created_at: st("created_at"),
        updated_at: st("updated_at"),
        pass_history: maps("pass_history").map(|v| {
            v.into_iter()
                .map(|(pass, started_at, _, _)| RunPass { pass, started_at })
                .collect()
        }),
        progress_notes: maps("progress_notes").map(|v| {
            v.into_iter()
                .map(|(_, _, message, timestamp)| RunNote { message, timestamp })
                .collect()
        }),
        questions: asked
            .as_ref()
            .map(|a| {
                a.questions
                    .iter()
                    .map(|q| RunQuestion {
                        id: q.id.clone(),
                        question: q.question.clone(),
                        why: (!q.why.is_empty()).then(|| q.why.clone()),
                        suggestions: q.suggestions.clone(),
                        decision: (!q.decision.is_empty()).then(|| q.decision.clone()),
                        evidence: q.evidence.clone(),
                        aws_grant: q.aws_grant.as_ref().map(RunAwsGrant::of),
                    })
                    .collect()
            })
            .unwrap_or_default(),
        questions_closed: asked
            .as_ref()
            .and_then(|_| super::run_answer::person_has(item)),
        questions_url: asked.and_then(|a| a.comment_url),
        answers: run_answers(item)
            .into_iter()
            .map(|a| RunAnswer {
                question_id: a.question_id,
                question: a.question,
                answer: a.answer,
                author: a.author,
                answered_at: a.answered_at,
            })
            .collect(),
        answers_url: st("answers_url"),
        continued_run_id: st("continued_run_id"),
        round_incomplete,
        codegen_env_missing,
        waiting_on,
        draft_hold,
        merge_standing,
        waiting_line,
        preview,
        ui_proof,
        own_review,
        checks: None,
        pr_review: None,
        pr_review_comments: None,
        models,
        plan_where,
        now: None,
    }
}

/// What a run asked when it stopped (see `common::run_questions`).
pub(crate) fn run_asked(item: &run_search::Item) -> Option<common::run_questions::Asked> {
    item.get(common::run_questions::FIELD_QUESTIONS)
        .and_then(|v| v.as_s().ok())
        .and_then(|s| serde_json::from_str(s).ok())
}

/// The answers given on a run in CoderHelm.
pub(crate) fn run_answers(item: &run_search::Item) -> Vec<common::run_questions::Answer> {
    item.get(common::run_questions::FIELD_ANSWERS)
        .and_then(|v| v.as_s().ok())
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default()
}

/// What a pass kept about what it did (e.g. which team agents reviewed a
/// plan): its JSON, or the text as kept when it isn't JSON, or null.
fn trace_detail(raw: Option<&String>) -> Value {
    match raw {
        Some(s) => serde_json::from_str(s).unwrap_or_else(|_| json!(s)),
        None => Value::Null,
    }
}

/// GET /api/runs/:run_id/traces — fetch per-pass trace records for a run.
pub async fn get_run_traces(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path(run_id): axum::extract::Path<String>,
) -> Result<Json<Value>, StatusCode> {
    if state.config.traces_table_name.is_empty() {
        return Ok(Json(json!({ "traces": [] })));
    }

    let result = state
        .dynamo
        .query()
        .table_name(&state.config.traces_table_name)
        .key_condition_expression("team_id = :tid AND begins_with(sk, :prefix)")
        .expression_attribute_values(":tid", attr_s(&claims.team_id))
        .expression_attribute_values(":prefix", attr_s(&format!("RUN#{run_id}#PASS#")))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to query traces: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let mut traces: Vec<Value> = result
        .items()
        .iter()
        .map(|item| {
            json!({
                "pass": item.get("pass").and_then(|v| v.as_s().ok()),
                "duration_ms": item.get("duration_ms").and_then(|v| v.as_n().ok()).and_then(|n| n.parse::<u64>().ok()),
                "input_tokens": item.get("input_tokens").and_then(|v| v.as_n().ok()).and_then(|n| n.parse::<u64>().ok()),
                "output_tokens": item.get("output_tokens").and_then(|v| v.as_n().ok()).and_then(|n| n.parse::<u64>().ok()),
                "cache_read_tokens": item.get("cache_read_tokens").and_then(|v| v.as_n().ok()).and_then(|n| n.parse::<u64>().ok()),
                "cache_write_tokens": item.get("cache_write_tokens").and_then(|v| v.as_n().ok()).and_then(|n| n.parse::<u64>().ok()),
                "error": item.get("error").and_then(|v| v.as_s().ok()),
                "timestamp": item.get("timestamp").and_then(|v| v.as_s().ok()),
                "cost_usd": item.get("cost_usd").and_then(|v| v.as_n().ok()).and_then(|n| n.parse::<f64>().ok()),
                "detail": trace_detail(item.get("detail").and_then(|v| v.as_s().ok())),
            })
        })
        .collect();
    // In the order the passes ran: a repeated pass ("plan:2") sorts by key
    // after every "plan…" name, not after the first plan.
    traces.sort_by(|a, b| a["timestamp"].as_str().cmp(&b["timestamp"].as_str()));

    Ok(Json(json!({ "traces": traces })))
}

/// GET /api/runs/:run_id/agent-log: the run's agent logs and live tool
/// events.
///
/// `passes` holds one item per stored log (`common::agent_log` has the
/// format), in the order they ran, each with `{id, pass, round, step,
/// started_at, ended_at, format, conversation}`. `live_events` holds every
/// tool event of the run (read across every page of the query), oldest
/// first; `live_events_truncated` is true when more were left unread.
pub async fn get_agent_log(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path(run_id): axum::extract::Path<String>,
) -> Result<Json<Value>, StatusCode> {
    // Verify the run belongs to this team (and read when each pass began).
    let run = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&claims.team_id))
        .key("run_id", attr_s(&run_id))
        .projection_expression("run_id, pass_history")
        .send()
        .await
        .map_err(|e| {
            error!("Failed to verify run ownership for agent-log: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let run = run.item().ok_or(StatusCode::NOT_FOUND)?;
    let history = agent_log_pass_history(run);

    // Every log file under runs/{team_id}/{run_id}/conversation/, every page.
    let prefix = common::agent_log::log_prefix(&claims.team_id, &run_id);
    let mut objects: Vec<(String, Option<String>)> = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let page = state
            .s3
            .list_objects_v2()
            .bucket(&state.config.bucket_name)
            .prefix(&prefix)
            .set_continuation_token(token.take())
            .send()
            .await
            .map_err(|e| {
                error!("Failed to list agent-log objects: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
        for obj in page.contents() {
            let key = obj.key().unwrap_or_default().to_string();
            let stored_at = obj.last_modified().and_then(|t| {
                chrono::DateTime::<chrono::Utc>::from_timestamp(t.secs(), t.subsec_nanos())
                    .map(common::agent_log::rfc3339)
            });
            objects.push((key, stored_at));
        }
        match page.next_continuation_token() {
            Some(t) if page.is_truncated() == Some(true) => token = Some(t.to_string()),
            _ => break,
        }
    }

    let fetches = objects.into_iter().map(|(key, stored_at)| {
        let state = state.clone();
        let prefix = prefix.clone();
        async move {
            let output = state
                .s3
                .get_object()
                .bucket(&state.config.bucket_name)
                .key(&key)
                .send()
                .await
                .ok()?;
            let bytes = output.body.collect().await.ok()?.into_bytes();
            let body = serde_json::from_slice::<Value>(&bytes).ok()?;
            let name = key.strip_prefix(&prefix).unwrap_or(&key);
            common::agent_log::parse_file(name, body, stored_at)
        }
    });
    let logs: Vec<common::agent_log::PassLog> = futures::future::join_all(fetches)
        .await
        .into_iter()
        .flatten()
        .collect();
    let passes: Vec<Value> = common::agent_log::order_logs(logs, &history)
        .iter()
        .map(|l| l.to_value())
        .collect();

    // Live tool events from the events table, across every page.
    let mut live_events: Vec<Value> = Vec::new();
    let mut live_events_truncated = false;
    if !state.config.events_table_name.is_empty() {
        let query = common::run_events::query(
            &state.dynamo,
            &state.config.events_table_name,
            &run_id,
            "TOOL#",
        );
        match common::paged::all_pages(
            |start| {
                let q = query.clone().set_exclusive_start_key(start);
                async move {
                    let out = q
                        .send()
                        .await
                        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string())?;
                    Ok::<_, String>((out.items.unwrap_or_default(), out.last_evaluated_key))
                }
            },
            AGENT_LOG_EVENT_PAGES,
        )
        .await
        {
            Ok((items, more)) => {
                live_events_truncated = more;
                let today = common::run_events::today();
                for item in items
                    .iter()
                    .filter(|item| common::run_events::owned_by(item, &claims.team_id, &today))
                {
                    let payload: Value = item
                        .get("payload")
                        .and_then(|v| v.as_s().ok())
                        .and_then(|p| serde_json::from_str(p).ok())
                        .unwrap_or_default();
                    let timestamp = item
                        .get("timestamp")
                        .and_then(|v| v.as_s().ok())
                        .map(String::as_str)
                        .unwrap_or_default();
                    live_events.push(common::agent_log::live_event(&payload, timestamp));
                }
            }
            Err(e) => warn!(run_id, error = %e, "Failed to read live tool events"),
        }
    }

    Ok(Json(json!({
        "passes": passes,
        "live_events": live_events,
        "live_events_truncated": live_events_truncated,
    })))
}

/// The most pages of live tool events one agent-log read takes (1 MB each).
const AGENT_LOG_EVENT_PAGES: usize = 20;

/// A run's `pass_history` as `(pass, started_at)` in run order.
fn agent_log_pass_history(
    run: &std::collections::HashMap<String, AttributeValue>,
) -> Vec<(String, String)> {
    run.get("pass_history")
        .and_then(|v| v.as_l().ok())
        .map(|list| {
            list.iter()
                .filter_map(|e| {
                    let m = e.as_m().ok()?;
                    let pass = m.get("pass")?.as_s().ok()?.clone();
                    let at = m.get("started_at")?.as_s().ok()?.clone();
                    Some((pass, at))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// GET /api/runs/:run_id/openspec — fetch the four openspec files from S3.
pub async fn get_run_openspec(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path(run_id): axum::extract::Path<String>,
) -> Result<Json<Value>, StatusCode> {
    read_run_openspec(&state, &claims.team_id, &run_id)
        .await
        .map(|(files, _)| Json(Value::Object(files)))
}

/// A run's planner files (`proposal`, `design`, `tasks`, `spec`, each when
/// present) and its run row, for a run of this team. `NOT_FOUND` for a run
/// that isn't the team's.
pub(crate) async fn read_run_openspec(
    state: &AppState,
    team_id: &str,
    run_id: &str,
) -> Result<
    (
        serde_json::Map<String, Value>,
        std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
    ),
    StatusCode,
> {
    // First verify the run belongs to this team
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch run for openspec: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let item = result.item().ok_or(StatusCode::NOT_FOUND)?.clone();
    let ticket_id = item
        .get("ticket_id")
        .and_then(|v| v.as_s().ok())
        .ok_or(StatusCode::NOT_FOUND)?;

    // Worker writes openspec under a repo-scoped prefix; fall back to the
    // legacy ticket-only prefix for runs that predate the scoping.
    // A plan across repositories is one, under the repository it was made in.
    let home = super::run_now::across(&item).map(|p| p.plan_repo);
    let repo_scoped = home
        .as_ref()
        .or_else(|| item.get("repo").and_then(|v| v.as_s().ok()))
        .and_then(|r| r.split_once('/'))
        .map(|(owner, name)| {
            format!(
                "teams/{}/runs/{}/openspec/{owner}__{name}",
                team_id,
                ticket_id.to_lowercase()
            )
        });
    let legacy = format!(
        "teams/{}/runs/{}/openspec",
        team_id,
        ticket_id.to_lowercase()
    );
    let prefixes: Vec<String> = repo_scoped.into_iter().chain([legacy]).collect();

    let read = |name: &'static str| {
        let prefixes = &prefixes;
        async move {
            for prefix in prefixes {
                let object = state
                    .s3
                    .get_object()
                    .bucket(&state.config.bucket_name)
                    .key(format!("{prefix}/{name}"))
                    .send()
                    .await;
                let Ok(object) = object else { continue };
                let Ok(bytes) = object.body.collect().await else {
                    continue;
                };
                if let Ok(text) = String::from_utf8(bytes.to_vec()) {
                    return Some((name.replace(".md", ""), Value::String(text)));
                }
            }
            None
        }
    };
    let all = ["proposal.md", "design.md", "tasks.md", "spec.md"].map(read);
    let found = futures::future::join_all(all).await;
    let files: serde_json::Map<String, Value> = found.into_iter().flatten().collect();

    Ok((files, item))
}

/// What a run action did.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct RunActionResult {
    /// `retrying` after a retry, `resuming` when a retry resumed the run's
    /// unfinished fix round, `cancelled` after a cancel.
    #[schema(example = "retrying")]
    pub status: String,
}

/// The states a run is retried from.
pub(crate) const RETRIED_FROM: [&str; 7] = [
    "failed",
    "needs_input",
    "needs_outside_change",
    "covered_by_pr",
    "no_change",
    "cancelled",
    "closed",
];

/// Why Retry or Start over started nothing, with a sentence for the person
/// who pressed it.
#[derive(Debug)]
pub struct NotStarted {
    pub status: StatusCode,
    pub why: Option<String>,
    /// The run of the ticket to go to instead.
    pub run_id: Option<String>,
}

impl NotStarted {
    fn because(why: impl Into<String>) -> NotStarted {
        NotStarted {
            status: StatusCode::CONFLICT,
            why: Some(why.into()),
            run_id: None,
        }
    }

    fn see(self, run_id: String) -> NotStarted {
        NotStarted {
            run_id: Some(run_id),
            ..self
        }
    }
}

impl From<StatusCode> for NotStarted {
    fn from(status: StatusCode) -> NotStarted {
        match status {
            // A write that only holds while the run is as it was read.
            StatusCode::CONFLICT => NotStarted::because(
                "This run just changed. Refresh the page to see where it is now.",
            ),
            _ => NotStarted {
                status,
                why: None,
                run_id: None,
            },
        }
    }
}

impl IntoResponse for NotStarted {
    fn into_response(self) -> Response {
        let Some(why) = self.why else {
            return self.status.into_response();
        };
        let code = match self.status {
            StatusCode::BAD_GATEWAY => "github_unread",
            _ => "conflict",
        };
        let mut body = json!({ "error": why, "code": code });
        if let Some(run_id) = self.run_id {
            body["run_id"] = json!(run_id);
        }
        (self.status, Json(body)).into_response()
    }
}

/// POST /api/runs/:run_id/retry — re-enqueue a failed run to the ticket queue.
#[utoipa::path(
    post,
    path = "/api/runs/{run_id}/retry",
    tag = "Runs",
    operation_id = "retryRun",
    summary = "Retry a run",
    description = "Starts the run's ticket again as a new run. Only a run that is `failed`, \
        `needs_input`, `needs_outside_change`, `covered_by_pr`, `no_change`, `cancelled` or \
        `closed` can be \
        retried; the old run \
        becomes `retried`, so retrying it twice is refused with `400`. Find the new run with \
        `GET /api/runs?q=<ticket id>`.\n\n\
        A run whose `stop_kind` is `already_merged` built nothing because a pull request for \
        its ticket had already merged: it already did all of what the ticket asks \
        (`covered_by_pr`), or CoderHelm couldn't tell whether it does (`needs_input`). \
        Retrying it is how a person asks for the ticket to run again anyway: the new run goes \
        ahead without that check, and later runs on the ticket skip \
        it for the same merge.\n\n\
        A `completed` run whose `round_incomplete` is set (its pull request is open but the last \
        fix round on it didn't finish) is resumed instead: the same run picks the round up again \
        on the same pull request, with a fresh time budget, and the answer's status is \
        `resuming`.",
    params(("run_id" = String, Path, description = "The run's id.", example = "01JB8X6F4M2C9QZ3T7V5W1K0HA")),
    responses(
        (status = 200, description = "The ticket is queued again (`retrying`), or the unfinished round is resumed on the same run (`resuming`).", body = RunActionResult,
            example = json!({ "status": "retrying" })),
        (status = 400, description = "The run is not in a state that can be retried.", body = crate::openapi::ErrorBody),
        (status = 409, description = "Somebody has this run or another run of its ticket. `error` says who, and `run_id` is that other run.", body = crate::openapi::ErrorBody),
        (status = 404, description = "No run with this id in the team.", body = crate::openapi::ErrorBody),
    ),
    security(("api_key" = ["runs"])),
)]
pub async fn retry_run(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path(run_id): axum::extract::Path<String>,
    axum::extract::Query(retry_q): axum::extract::Query<RetryWhere>,
) -> Result<Json<RunActionResult>, NotStarted> {
    claims.require_role(1)?; // member+
                             // Block if token limit exceeded
    if super::github_webhook::check_run_budget(&state, &claims.team_id)
        .await
        .is_some()
    {
        return Err(StatusCode::TOO_MANY_REQUESTS.into());
    }

    // Fetch the failed run
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&claims.team_id))
        .key("run_id", attr_s(&run_id))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch run for retry: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let item = result.item().ok_or(StatusCode::NOT_FOUND)?;

    // Its person has it: a new run beside them would leave their work out.
    if let Some(why) = super::run_answer::person_has(item) {
        return Err(NotStarted::because(why));
    }

    let status = item
        .get("status")
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("");
    // The person's machine finished the round and its work never reached the
    // branch: Retry lands that work on the same run, and nothing is done over.
    if let Some(landing) = landing_to_retry(item, status) {
        retry_landing(&state, &claims, &run_id, item, landing).await?;
        common::decision_log::on_run_acted(
            &state.dynamo,
            &state.config.settings_table_name,
            &claims.team_id,
            &run_id,
            common::decision_log::Outcome::Retried,
        )
        .await;
        return Ok(Json(RunActionResult {
            status: "resuming".into(),
        }));
    }
    // It ended because nobody did what it waited for: the same run goes on,
    // with the work its machine sent.
    if waited_too_long(item, status)? {
        if let Some((theirs, why)) = beside(&state, &claims, &run_id, item).await? {
            return Err(NotStarted::because(why).see(theirs));
        }
        retry_wait(&state, &claims, &run_id, item).await?;
        common::decision_log::on_run_acted(
            &state.dynamo,
            &state.config.settings_table_name,
            &claims.team_id,
            &run_id,
            common::decision_log::Outcome::Retried,
        )
        .await;
        return Ok(Json(RunActionResult {
            status: "resuming".into(),
        }));
    }
    // The run's pull request is open and its last fix round didn't finish:
    // resume that round on the same run instead of starting the ticket over.
    if let Some(inc) = common::run_round::Incomplete::from_item(item) {
        let pr_number = item
            .get("pr_number")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<u64>().ok())
            .unwrap_or(0);
        if common::run_round::may_resume_kept(status, pr_number, &inc) {
            resume_round(&state, &claims, &run_id, item, &inc, pr_number).await?;
            return Ok(Json(RunActionResult {
                status: "resuming".into(),
            }));
        }
    }
    // The run stopped on its pull request's red check: Retry goes straight
    // back to that check on the same run, with what its fixes learned.
    let pr_number = item
        .get("pr_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    let ending_reason = item
        .get(common::run_ending::FIELD_ENDING)
        .and_then(|v| v.as_m().ok())
        .and_then(|m| m.get("reason"))
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("");
    if common::run_round::may_retry_red_ci(status, pr_number, ending_reason) {
        retry_red_ci(&state, &claims, &run_id, item).await?;
        common::decision_log::on_run_acted(
            &state.dynamo,
            &state.config.settings_table_name,
            &claims.team_id,
            &run_id,
            common::decision_log::Outcome::Retried,
        )
        .await;
        return Ok(Json(RunActionResult {
            status: "resuming".into(),
        }));
    }
    if !RETRIED_FROM.contains(&status) {
        return Err(StatusCode::BAD_REQUEST.into());
    }

    // Nor beside another run of the ticket that a person has, or that works
    // or waits.
    if let Some((theirs, why)) = beside(&state, &claims, &run_id, item).await? {
        return Err(NotStarted::because(why).see(theirs));
    }

    // A security fix run whose pull request is gone (a person closed it,
    // or the run ended without one): the retry is a new request for the
    // unit's findings as they stand now, so the new run plans from today's
    // findings and opens a new pull request. It never reopens the closed
    // one, and never runs the old plan.
    let ticket_id = item
        .get("ticket_id")
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("");
    if let Some(event) =
        super::security::retry_event(&state, &claims.team_id, ticket_id, &claims.email).await
    {
        mark_retried(&state, &claims.team_id, &run_id, status).await?;
        if super::security::queue_retry(&state, event).await.is_err() {
            error!(run_id, "Failed to enqueue the security retry");
            unmark_retried(&state, &claims.team_id, &run_id, status).await;
            return Err(StatusCode::INTERNAL_SERVER_ERROR.into());
        }
        info!(
            run_id,
            ticket_id, "Security fix run retried as a new request for its findings"
        );
        common::decision_log::on_run_acted(
            &state.dynamo,
            &state.config.settings_table_name,
            &claims.team_id,
            &run_id,
            common::decision_log::Outcome::Retried,
        )
        .await;
        return Ok(Json(RunActionResult {
            status: "retrying".into(),
        }));
    }

    let mut ticket = retry_message(&state, &claims, item).await?;
    // Where the new run goes: the run's assignee as before (the assignee
    // rule and "Where work runs" read it), and the person's choice for
    // this one retry, if they made one.
    retry_route(
        &state,
        &claims,
        item,
        &mut ticket,
        retry_q.run_where.as_deref(),
    )
    .await?;
    // The new run takes up this run's plan and the commits on its branch,
    // unless the plan was what failed (Start over always starts over).
    let text = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .map(|s| s.as_str())
            .unwrap_or("")
    };
    let error = format!("{} {}", text("error_message"), text("error"));
    if common::run_status::retry_resumes_stop(
        text("current_pass"),
        text(common::run_recovery::FIELD_ERROR_KIND),
        &error,
    ) {
        ticket.resume_from = Some(run_id.clone());
    }
    let ticket_id = ticket.ticket_id.clone();
    let message = WorkerMessage::Ticket(ticket);

    let body = serde_json::to_string(&message).map_err(|e| {
        error!("Failed to serialize retry message: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    // Marked before anything is sent: two presses queue one run, and a run
    // somebody took over meanwhile stays theirs.
    mark_retried(&state, &claims.team_id, &run_id, status).await?;
    // Dashboard retry: force-delete existing lock so re-enqueue always succeeds
    delete_ticket_lock(&state, &claims.team_id, &ticket_id).await;
    let sent = state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(&body)
        .send()
        .await;
    if let Err(e) = sent {
        error!("Failed to enqueue retry: {e}");
        unmark_retried(&state, &claims.team_id, &run_id, status).await;
        return Err(StatusCode::INTERNAL_SERVER_ERROR.into());
    }

    info!(run_id, "Run retried — dispatched to SQS");
    // A retry as it was says the stop wasn't needed (the outcome log).
    common::decision_log::on_run_acted(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &run_id,
        common::decision_log::Outcome::Retried,
    )
    .await;

    Ok(Json(RunActionResult {
        status: "retrying".into(),
    }))
}

/// The ticket's other run that Retry of `item` names instead of starting
/// anything ([`super::trigger_gate::other_run_of`]).
pub(crate) async fn beside(
    state: &AppState,
    claims: &Claims,
    run_id: &str,
    item: &run_search::Item,
) -> Result<Option<(String, String)>, StatusCode> {
    super::trigger_gate::other_run_of(state, &claims.team_id, item)
        .await
        .map_err(|e| {
            error!(run_id, error = %e, "Retry: the ticket's runs weren't read");
            StatusCode::INTERNAL_SERVER_ERROR
        })
}

/// Whether Retry goes on with this run because it ended while it waited for
/// somebody. Not once it moved on (another run took its place, the cloud has
/// it, or the round on its pull request was done since), and a round on a pull
/// request that is closed has nowhere to go.
fn waited_too_long(item: &run_search::Item, status: &str) -> Result<bool, NotStarted> {
    use common::local_runs::api::machines::Executor;
    use common::run_status::{COMPLETED, FAILED};
    let rec = common::local_runs::store::RunRecord::from_item(item);
    let unfinished = match status {
        FAILED => true,
        COMPLETED => common::run_round::Incomplete::from_item(item).is_some(),
        _ => false,
    };
    if rec.wait_ended.is_empty() || rec.executor != Executor::Local || !unfinished {
        return Ok(false);
    }
    let over = item.get("pr_outcome").and_then(|v| v.as_s().ok());
    match over.filter(|o| !o.is_empty()) {
        None => Ok(true),
        Some(how) => Err(NotStarted::because(format!(
            "This run's pull request was {how}, so what it waited for is over. Start over begins the ticket again."
        ))),
    }
}

/// Puts a run back that ended because nobody did what it waited for: held
/// files are asked about again, and an interrupted round goes on in the cloud
/// from the work its machine sent. The write finds the run as it was read, so
/// two presses do it once.
async fn retry_wait(
    state: &AppState,
    claims: &Claims,
    run_id: &str,
    item: &run_search::Item,
) -> Result<(), StatusCode> {
    use common::local_runs::api::machines::{LocalState, RouteReason};
    use common::local_runs::store::{RunRecord, NOT_TAKEN, TAKEN};
    let rec = RunRecord::from_item(item);
    state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&claims.team_id))
        .key("run_id", attr_s(run_id))
        .condition_expression(format!(
            "#s = :from AND attribute_exists(local_wait_ended) \
             AND (attribute_not_exists(pr_outcome) OR pr_outcome = :open) AND {NOT_TAKEN}"
        ))
        .update_expression(
            "SET #s = :s, status_run_id = :sri, updated_at = :t \
             REMOVE error_message, failed_pass, local_wait_ended, #inc",
        )
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#inc", common::run_round::INCOMPLETE_FIELD)
        .expression_attribute_values(":taken", attr_s(TAKEN))
        .expression_attribute_values(":open", attr_s(""))
        .expression_attribute_values(":from", attr_s(&rec.status))
        .expression_attribute_values(":s", attr_s("running"))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::Running, run_id).sri_attr(),
        )
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await
        .map_err(|e| {
            if common::run_fail::is_condition_failed(&e) {
                StatusCode::CONFLICT
            } else {
                error!("Failed to put a run back that waited: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            }
        })?;
    if rec.state == Some(LocalState::HeldFiles) {
        return Ok(());
    }
    let why = RouteReason::OverrideCloud.as_str();
    let (team, epoch) = (&claims.team_id, Some(rec.lease.epoch));
    super::local_runs::send_to_cloud_at(state, team, run_id, rec.round, why, epoch)
        .await
        .map_err(|e| {
            // It waits again, with the cloud's button on its page.
            error!(run_id, error = %e, "Retry: the move to the cloud wasn't queued");
            StatusCode::INTERNAL_SERVER_ERROR
        })
}

/// The finished work of a machine's round that never landed, on a run that
/// ended before it did.
fn landing_to_retry(
    item: &run_search::Item,
    status: &str,
) -> Option<common::local_runs::LandMessage> {
    let rec = common::local_runs::store::RunRecord::from_item(item);
    // A fix round lands on a run that is done otherwise, or that waits for
    // a person.
    use common::run_status::{COMPLETED, FAILED, NEEDS_INPUT};
    let ended = [FAILED, COMPLETED, NEEDS_INPUT].contains(&status);
    let theirs = rec.state == Some(common::local_runs::api::machines::LocalState::TakenOver);
    // On its way to its branch, or to the cloud with the run.
    let moving = rec.executor == common::local_runs::api::machines::Executor::Cloud;
    let landing = rec.landing.clone()?;
    let ours = moving || common::local_runs::landing::of_this_round(&rec, &landing);
    (ended && ours && !theirs).then_some(landing)
}

/// Whether Retry would take the run `item`, as far as the run itself says
/// ([`beside`] looks at the ticket's other runs): the cases of [`retry_run`],
/// in its order.
pub(crate) fn may_retry(item: &run_search::Item) -> bool {
    let text = |k: &str| {
        let v = item.get(k).and_then(|v| v.as_s().ok());
        v.map(String::as_str).unwrap_or_default()
    };
    let status = text("status");
    let pr = item.get("pr_number").and_then(|v| v.as_n().ok());
    let pr = pr.and_then(|n| n.parse::<u64>().ok()).unwrap_or(0);
    if super::run_answer::person_has(item).is_some() {
        return false;
    }
    if landing_to_retry(item, status).is_some() {
        return true;
    }
    match waited_too_long(item, status) {
        Ok(false) => {}
        // Its pull request is over: refused.
        Err(_) => return false,
        Ok(true) => return true,
    }
    let resumes = common::run_round::Incomplete::from_item(item)
        .is_some_and(|inc| common::run_round::may_resume_kept(status, pr, &inc));
    let ending = item
        .get(common::run_ending::FIELD_ENDING)
        .and_then(|v| v.as_m().ok())
        .and_then(|m| m.get("reason"))
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
        .unwrap_or("");
    resumes
        || common::run_round::may_retry_red_ci(status, pr, ending)
        || RETRIED_FROM.contains(&status)
}

/// Puts the run back to work and sends its landing again. The write finds the
/// run and its landing as they were read, so two presses land it once.
async fn retry_landing(
    state: &AppState,
    claims: &Claims,
    run_id: &str,
    item: &run_search::Item,
    landing: common::local_runs::LandMessage,
) -> Result<(), StatusCode> {
    let now = chrono::Utc::now();
    let kept = |k: &str| item.get(k).cloned().unwrap_or_else(|| attr_s(""));
    state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&claims.team_id))
        .key("run_id", attr_s(run_id))
        .condition_expression("#s = :from AND local_landing = :landing AND lease_epoch = :epoch")
        .expression_attribute_values(
            ":epoch",
            item.get("lease_epoch")
                .cloned()
                .unwrap_or_else(|| AttributeValue::N("0".into())),
        )
        .update_expression(
            "SET #s = :s, status_run_id = :sri, updated_at = :t, local_state = :checking, \
             local_landing_sends = :zero, local_landing_sent_at = :now \
             REMOVE error_message, failed_pass, #inc",
        )
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#inc", common::run_round::INCOMPLETE_FIELD)
        .expression_attribute_values(":from", kept("status"))
        .expression_attribute_values(":landing", kept(common::local_runs::landing::FIELD))
        .expression_attribute_values(":s", attr_s("running"))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::Running, run_id).sri_attr(),
        )
        .expression_attribute_values(":t", attr_s(&now.to_rfc3339()))
        .expression_attribute_values(":checking", attr_s("checking"))
        .expression_attribute_values(":zero", AttributeValue::N("0".into()))
        .expression_attribute_values(":now", AttributeValue::N(now.timestamp().to_string()))
        .send()
        .await
        .map_err(|e| {
            if common::run_fail::is_condition_failed(&e) {
                StatusCode::CONFLICT
            } else {
                error!("Failed to put the run back to land its work: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            }
        })?;
    // Not queued: the work stays on the run, and the sweep sends it.
    let msg = WorkerMessage::LocalLand(landing);
    if let Err(e) = super::local_runs::to_worker(state, &msg).await {
        warn!(run_id, error = %e, "Retry: the landing wasn't queued; the sweep sends it");
    }
    info!(run_id, "Retry: the machine's finished work lands again");
    Ok(())
}

/// `update` with what a Retry of a CI fix writes on the run.
fn with_retry(
    update: aws_sdk_dynamodb::operation::update_item::builders::UpdateItemFluentBuilder,
    retry: &common::run_round::RetryUpdate,
) -> aws_sdk_dynamodb::operation::update_item::builders::UpdateItemFluentBuilder {
    let mut update = update.update_expression(retry.expression());
    for (k, field) in retry.names() {
        update = update.expression_attribute_names(k, field);
    }
    for (k, v) in retry.values() {
        update = update.expression_attribute_values(k, v);
    }
    update
}

/// Sends a run that stopped on red CI back to its pull request's red
/// check: the run waits on CI again under the same id, the worker reads the
/// checks on the head (never running them again for an unchanged head) and
/// goes straight to the fix loop with a fresh count of cycles and pushes.
/// Nothing is planned, built or reviewed again.
async fn retry_red_ci(
    state: &AppState,
    claims: &Claims,
    run_id: &str,
    item: &run_search::Item,
) -> Result<(), StatusCode> {
    let now = chrono::Utc::now().to_rfc3339();
    let update = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&claims.team_id))
        .key("run_id", attr_s(run_id))
        .condition_expression(format!(
            "#s = :from AND {}",
            common::local_runs::store::NOT_TAKEN
        ))
        .expression_attribute_values(":taken", attr_s(common::local_runs::store::TAKEN))
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":from", attr_s("failed"));
    with_retry(update, &common::run_round::retry_ci_fix(run_id, &now, None))
        .send()
        .await
        .map_err(|e| {
            if common::run_fail::is_condition_failed(&e) {
                StatusCode::CONFLICT
            } else {
                error!("Failed to send the run back to its red check: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            }
        })?;
    let mut installation_id = item
        .get("installation_id")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    if installation_id == 0 {
        installation_id = get_team_installation_id(state, &claims.team_id).await?;
    }
    let message =
        common::messages::ResumeMessage::of_retry(&claims.team_id, run_id, installation_id);
    let body = serde_json::to_string(&message).map_err(|e| {
        error!("Failed to serialize the red check retry: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(&body)
        .send()
        .await
        .map_err(|e| {
            error!("Failed to enqueue the red check retry: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    info!(run_id, "Retry: back to the pull request's red check");
    Ok(())
}

/// `POST /api/runs/{id}/retry?where=`: where this retry runs (`cloud`,
/// `local` for the assignee, or `machine:<device id>`).
#[derive(Debug, Default, serde::Deserialize)]
pub struct RetryWhere {
    #[serde(default, rename = "where")]
    pub run_where: Option<String>,
}

/// The retry's assignee (kept from the run) and one-off route.
pub(crate) async fn retry_route(
    state: &AppState,
    claims: &Claims,
    item: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
    ticket: &mut TicketMessage,
    run_where: Option<&str>,
) -> Result<(), StatusCode> {
    let assignee = item
        .get("assignee_id")
        .and_then(|v| v.as_s().ok())
        .filter(|s| !s.is_empty())
        .cloned();
    if ticket.assignee_id.is_none() {
        ticket.assignee_id = assignee;
    }
    let Some(w) = run_where.map(str::trim).filter(|w| !w.is_empty()) else {
        return Ok(());
    };
    let route = match w {
        "cloud" => "cloud".to_string(),
        "local" if ticket.assignee_id.as_deref() == Some(claims.sub.as_str()) => "local".into(),
        "local" => return Err(StatusCode::FORBIDDEN),
        m if m.starts_with("machine:") => {
            let kind = common::local_runs::team_route::kind_of_fields(
                &ticket.source,
                ticket.voyage_item.is_some(),
                ticket.assignee_id.as_deref().unwrap_or(""),
                &ticket.ticket_id,
                &ticket.title,
            );
            super::local_runs::where_for(state, claims, m, kind)
                .await
                .map_err(|why| {
                    warn!(why, "Retry: the machine wasn't a choice");
                    StatusCode::BAD_REQUEST
                })?
        }
        _ => return Err(StatusCode::BAD_REQUEST),
    };
    ticket.route_override = Some(route);
    Ok(())
}

/// Marks a run as retried, so it can't be retried again: only while it is
/// still `was` and nobody has it.
async fn mark_retried(
    state: &AppState,
    team_id: &str,
    run_id: &str,
    was: &str,
) -> Result<(), StatusCode> {
    let now = chrono::Utc::now().to_rfc3339();
    let marked = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #status = :s, status_run_id = :sri, updated_at = :t")
        .expression_attribute_names("#status", "status")
        .condition_expression(format!(
            "#status = :was AND {}",
            common::local_runs::store::NOT_TAKEN
        ))
        .run_status(
            ":s",
            &common::run_ending::gate(
                run_id,
                &common::run_ending::superseded("the run a person's Retry started"),
            ),
        )
        .expression_attribute_values(":taken", attr_s(common::local_runs::store::taken_in(was)))
        .expression_attribute_values(":was", attr_s(was))
        .expression_attribute_values(":t", attr_s(&now))
        .send()
        .await;
    marked.map(|_| ()).map_err(|e| {
        if common::run_fail::is_condition_failed(&e) {
            return StatusCode::CONFLICT;
        }
        error!(run_id, error = %common::run_fail::error_text(&e), "Retry: the run wasn't marked");
        StatusCode::INTERNAL_SERVER_ERROR
    })
}

/// Puts a run marked as retried back to `was` when nothing could be queued,
/// so Retry still works.
async fn unmark_retried(state: &AppState, team_id: &str, run_id: &str, was: &str) {
    let back = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #status = :was, status_run_id = :sri")
        .condition_expression("#status = :retried")
        .expression_attribute_names("#status", "status")
        .expression_attribute_values(":was", attr_s(was))
        .expression_attribute_values(":sri", common::run_ending::restored_sri(was, run_id))
        .expression_attribute_values(":retried", attr_s(common::run_status::RETRIED))
        .send()
        .await;
    if let Err(e) = back {
        error!(run_id, error = %common::run_fail::error_text(&e), "Retry: the run wasn't put back");
    }
}

/// The message that starts a run's ticket again, from the run's record:
/// the ticket, its repository (cleared for Jira, so the worker picks it
/// fresh), its body for Jira and alerts (GitHub re-reads the issue) and the
/// person asking.
pub(crate) async fn retry_message(
    state: &AppState,
    claims: &Claims,
    item: &std::collections::HashMap<String, AttributeValue>,
) -> Result<TicketMessage, StatusCode> {
    let mut m = retry_message_as(
        state,
        &claims.team_id,
        claims
            .github_login
            .clone()
            .unwrap_or_else(|| claims.email.clone()),
        common::requester::Requester::member(claims.github_login.as_deref(), &claims.email),
        item,
    )
    .await?;
    // A person asked: the run routes as the one it follows, resolved again
    // when only the Jira account was kept, and their own ticket goes to
    // their Mac.
    super::local_runs::route_from_record(state, &claims.sub, &mut m, item).await;
    Ok(m)
}

/// [`retry_message`] for `team_id`, started for `sender` (who `requester`
/// names): a person's Retry, or CoderHelm itself when what a waiting run
/// waited for arrived (`run_wake`).
pub(crate) async fn retry_message_as(
    state: &AppState,
    team_id: &str,
    sender: String,
    requester: Option<common::requester::Requester>,
    item: &std::collections::HashMap<String, AttributeValue>,
) -> Result<TicketMessage, StatusCode> {
    let repo = item
        .get("repo")
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("");
    let parts: Vec<&str> = repo.splitn(2, '/').collect();
    if parts.len() != 2 {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }

    // Prefer stored installation_id; fall back to reading from team META
    let mut installation_id = item
        .get("installation_id")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    if installation_id == 0 {
        installation_id = get_team_installation_id(state, team_id).await?;
    }
    let issue_number = item
        .get("issue_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);

    let ticket_source = item
        .get("ticket_source")
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("github");
    let source = TicketSource::parse(ticket_source);

    let ticket_id = item
        .get("ticket_id")
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("");

    // For Jira tickets, clear repo_owner/repo_name so the worker's
    // select_repo LLM can pick the correct repo fresh (the old run
    // may have been routed to the wrong repo).
    let (retry_owner, retry_name) = if matches!(source, TicketSource::Jira) {
        (String::new(), String::new())
    } else {
        (parts[0].to_string(), parts[1].to_string())
    };

    // For Jira, restore the ticket body from the run record (GitHub re-fetches from API)
    let body = if source.keeps_body() {
        item.get("ticket_body")
            .and_then(|v| v.as_s().ok())
            .map(|s| s.to_string())
            .unwrap_or_default()
    } else {
        String::new()
    };

    let mut m = TicketMessage {
        team_id: team_id.to_string(),
        installation_id,
        source,
        ticket_id: ticket_id.to_string(),
        title: item
            .get("title")
            .and_then(|v| v.as_s().ok())
            .map(|s| s.as_str())
            .unwrap_or("")
            .to_string(),
        body,
        repo_owner: retry_owner,
        repo_name: retry_name,
        issue_number,
        sender,
        requester,
        image_attachments: item
            .get("image_attachments")
            .and_then(|v| v.as_s().ok())
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_default(),
        // Retry on a run that ended on a merge (it merged, or the
        // merged-ticket check ended it) is a person asking for the work
        // anyway (`merged_ticket`): the new run doesn't stop for that merge
        // and need a second retry.
        after_merge: super::trigger_gate::ended_on_merge(item),
        // What already merged for the ticket, when the retried run built
        // only the rest and didn't merge: the new run keeps building only that.
        merged_note: super::trigger_gate::retry_note(item),
        attempt: None,
        voyage_item: common::voyage_run::voyage_item_of(item),
        origin: common::start_work::origin_of(item),
        // What people wrote to it that no pull request has yet.
        words: common::steer::left_over(item),
        ..Default::default()
    };
    // The run routes as the one it follows did: its assignee, an unsettled
    // Jira link, and the give's one-off route (without them the hand-off
    // reads the run as unassigned and it never reaches the assignee's
    // machine).
    common::local_runs::route::carry_route(&mut m, |k| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    });
    Ok(m)
}

/// How Resume picks up a run's unfinished fix round.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ResumeRoute {
    /// The round's own instructions are kept: park it, and the resume runs
    /// it first with a fresh budget.
    Parked(Box<common::run_round::Round>),
    /// Nothing kept to run directly: the resume reads CI and the review on
    /// the head again, which brings the fix back.
    Recheck,
    /// A person's comments: the feedback round reads them again.
    Feedback,
}

fn resume_route(
    inc: &common::run_round::Incomplete,
    now: chrono::DateTime<chrono::Utc>,
) -> ResumeRoute {
    use common::run_round::Kind;
    match inc.kind {
        Some(Kind::Feedback) => ResumeRoute::Feedback,
        Some(_) if !inc.feedback.trim().is_empty() => match inc.resume_round(now) {
            Some(r) => ResumeRoute::Parked(Box::new(r)),
            None => ResumeRoute::Recheck,
        },
        _ => ResumeRoute::Recheck,
    }
}

/// Resumes a run's unfinished fix round on its open pull request: the run
/// goes back to work under the same id, and the round gets a fresh budget.
/// A person asking is one more fix: one slot of the automated-fix budget is
/// given back so the round isn't refused for the budget it already used.
async fn resume_round(
    state: &AppState,
    claims: &Claims,
    run_id: &str,
    item: &run_search::Item,
    inc: &common::run_round::Incomplete,
    pr_number: u64,
) -> Result<(), StatusCode> {
    let text = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let repo = text("repo");
    let (owner, name) = repo
        .split_once('/')
        .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;
    let mut installation_id = item
        .get("installation_id")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    if installation_id == 0 {
        installation_id = get_team_installation_id(state, &claims.team_id).await?;
    }
    let now = chrono::Utc::now();
    let route = resume_route(inc, now);
    let (status, pass) = match route {
        ResumeRoute::Feedback => ("running", "feedback"),
        _ => ("awaiting_ci", "awaiting_ci"),
    };
    let update = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&claims.team_id))
        .key("run_id", attr_s(run_id))
        .condition_expression(format!(
            "#s = :from AND {}",
            common::local_runs::store::NOT_TAKEN
        ))
        .expression_attribute_values(":taken", attr_s(common::local_runs::store::TAKEN))
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":from", attr_s(&text("status")));
    // Each names only what it writes: the table refuses a name nothing uses.
    let resumed = |working| {
        update
            .clone()
            .expression_attribute_values(":s", attr_s(status))
            .expression_attribute_values(
                ":sri",
                common::run_ending::working(working, run_id).sri_attr(),
            )
            .expression_attribute_values(":p", attr_s(pass))
            .expression_attribute_values(":t", attr_s(&now.to_rfc3339()))
            .expression_attribute_names("#round", common::run_round::FIELD)
    };
    use common::run_ending::Working;
    let update = match &route {
        // A CI fix's counts start again, and what held it is checked again
        // first (`common::run_round::RETRY_RED_CI_FIELD`).
        ResumeRoute::Parked(round) if round.kind == common::run_round::Kind::CiFix => {
            let at = now.to_rfc3339();
            with_retry(
                update,
                &common::run_round::retry_ci_fix(run_id, &at, Some(round)),
            )
        }
        ResumeRoute::Parked(round) => resumed(Working::AwaitingCi)
            .update_expression(
                "SET #s = :s, status_run_id = :sri, current_pass = :p, updated_at = :t, #round = :r \
                 REMOVE #inc",
            )
            .expression_attribute_names("#inc", common::run_round::INCOMPLETE_FIELD)
            .expression_attribute_values(":r", round.to_attr()),
        // The feedback round reads its held or unfinished work (its WIP
        // branch, where it started, what it was asked) from the record and
        // continues from it; it clears the record when the work lands.
        ResumeRoute::Feedback => resumed(Working::Running).update_expression(
            "SET #s = :s, status_run_id = :sri, current_pass = :p, updated_at = :t \
             REMOVE #round",
        ),
        ResumeRoute::Recheck => resumed(Working::AwaitingCi)
            .update_expression(
                "SET #s = :s, status_run_id = :sri, current_pass = :p, updated_at = :t \
                 REMOVE #inc, #round",
            )
            .expression_attribute_names("#inc", common::run_round::INCOMPLETE_FIELD),
    };
    update.send().await.map_err(|e| {
        if common::run_fail::is_condition_failed(&e) {
            StatusCode::CONFLICT
        } else {
            error!("Failed to resume the run's round: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    })?;
    // One automated-fix slot back for the person's ask (best effort).
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&claims.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("ADD auto_fix_pushes :minus")
        .condition_expression("auto_fix_pushes > :zero")
        .expression_attribute_values(":minus", AttributeValue::N("-1".into()))
        .expression_attribute_values(":zero", AttributeValue::N("0".into()))
        .send()
        .await;
    let (queue, message) = match route {
        ResumeRoute::Feedback => (
            &state.config.feedback_queue_url,
            WorkerMessage::Feedback(FeedbackMessage {
                team_id: claims.team_id.clone(),
                installation_id,
                run_id: run_id.to_string(),
                repo_owner: owner.to_string(),
                repo_name: name.to_string(),
                pr_number,
                review_id: 0,
                by_person: true,
                ..Default::default()
            }),
        ),
        _ => (
            &state.config.ticket_queue_url,
            common::messages::ResumeMessage::of_retry(&claims.team_id, run_id, installation_id),
        ),
    };
    let body = serde_json::to_string(&message).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    state
        .sqs
        .send_message()
        .queue_url(queue)
        .message_body(&body)
        .send()
        .await
        .map_err(|e| {
            error!("Failed to enqueue the resumed round: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    info!(run_id, pr_number, "Unfinished fix round resumed");
    Ok(())
}

/// Whether a run may be started over. A run still in flight would have its
/// branch deleted out from under the worker and race a duplicate run (cancel
/// it first); a merged run shipped, and starting over would rebuild the same
/// work as a second PR. Same rules as `trigger_gate`.
fn reset_allowed(status: &str) -> bool {
    !matches!(
        status,
        "pending" | "queued" | "running" | "awaiting_ci" | "merged"
    )
}

/// POST /api/runs/:run_id/reset — close the PR, delete the branch, and start
/// a brand-new run from scratch. Unlike retry, works on finished runs of any
/// outcome (not in-flight or merged ones, see `reset_allowed`) — the "start
/// over cleanly" control for a run whose branch is corrupted or whose work
/// should be thrown away.
pub async fn reset_and_rerun(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path(run_id): axum::extract::Path<String>,
) -> Result<Json<Value>, NotStarted> {
    claims.require_role(1)?; // member+
    if super::github_webhook::check_run_budget(&state, &claims.team_id)
        .await
        .is_some()
    {
        return Err(StatusCode::TOO_MANY_REQUESTS.into());
    }

    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&claims.team_id))
        .key("run_id", attr_s(&run_id))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch run for reset: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let item = result.item().ok_or(StatusCode::NOT_FOUND)?;

    let status = item
        .get("status")
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("");
    // Starting over deletes the branch: never while a person has the run, or
    // gave it back with their work and it hasn't gone on yet.
    let rec = common::local_runs::store::RunRecord::from_item(item);
    let theirs = rec.state == Some(common::local_runs::api::machines::LocalState::TakenOver)
        || !rec.given_branch.is_empty();
    if !reset_allowed(status) {
        return Err(NotStarted::because(match status {
            common::run_status::MERGED => {
                "This run's pull request merged, so there is nothing to start over."
            }
            _ => "This run is still working. Cancel it first, then start it over.",
        }));
    }
    if theirs && !common::run_status::ended_by_person(status) {
        return Err(NotStarted::because(
            super::run_answer::person_has(item).unwrap_or_else(|| {
                "Somebody gave this run back with their work, and it hasn't gone on with it yet. \
                 Wait until it has."
                    .to_string()
            }),
        ));
    }
    // Nor while a person has another run of the ticket: that one may be on
    // the same branch and pull request.
    match super::trigger_gate::person_on_ticket_of(&state, &claims.team_id, item).await {
        Ok(None) => {}
        Ok(Some((theirs, why))) => return Err(NotStarted::because(why).see(theirs)),
        Err(e) => {
            error!(run_id, error = %e, "Start over: the ticket's runs weren't read");
            return Err(StatusCode::INTERNAL_SERVER_ERROR.into());
        }
    }
    // Nor when the ticket went on in a later run, whoever works on it: the
    // branch may be that one's now, or hold a person's commits.
    match super::trigger_gate::later_run_counts(&state, &claims.team_id, item).await {
        Ok(None) => {}
        Ok(Some(later)) => {
            info!(
                run_id,
                later, "Start over refused: the ticket has a newer run"
            );
            let why = super::trigger_gate::has_newer(&later);
            return Err(NotStarted::because(why).see(later));
        }
        Err(e) => {
            error!(run_id, error = %e, "Start over: the ticket's runs weren't read");
            return Err(StatusCode::INTERNAL_SERVER_ERROR.into());
        }
    }
    let runs = match super::trigger_gate::runs_of(&state, &claims.team_id, item).await {
        Ok(runs) => runs,
        Err(e) => {
            error!(run_id, error = %e, "Start over: the ticket's runs weren't read");
            return Err(StatusCode::INTERNAL_SERVER_ERROR.into());
        }
    };
    if let Some(other) = super::trigger_gate::gave_way_to(item) {
        let why =
            "This run never started, because another run had its ticket. Go on with that one.";
        return Err(NotStarted::because(why).see(other.to_string()));
    }
    // Tried again a moment ago: the run that goes on may take this branch.
    if super::trigger_gate::next_is_due(&runs, item) {
        return Err(NotStarted::because(
            "This ticket was tried again, and its new run isn't here yet. Go on there once it is. \
             If none starts, comment on the ticket.",
        ));
    }

    let repo = item
        .get("repo")
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("");
    let parts: Vec<&str> = repo.splitn(2, '/').collect();
    if parts.len() != 2 {
        return Err(StatusCode::INTERNAL_SERVER_ERROR.into());
    }

    let mut installation_id = item
        .get("installation_id")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    if installation_id == 0 {
        installation_id = get_team_installation_id(&state, &claims.team_id).await?;
    }

    let branch = item
        .get("branch")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    let pr_number = item
        .get("pr_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);

    // The branch goes only when all that is on it is CoderHelm's.
    let work = super::start_over::Work {
        installation_id,
        repo,
        branch: &branch,
        pr: pr_number,
        retry_works: RETRIED_FROM.contains(&status),
    };
    let mut runs = runs;
    if runs.is_empty() {
        runs.push(item.clone());
    }
    let at = match work.may_go(&state, &runs).await {
        Ok(at) => at,
        Err(super::start_over::Stays::Theirs(why)) => return Err(NotStarted::because(why)),
        Err(super::start_over::Stays::Unread(e)) => {
            warn!(run_id, error = %e, "Start over: GitHub didn't say whose commits the branch has");
            return Err(NotStarted {
                status: StatusCode::BAD_GATEWAY,
                ..NotStarted::because(
                    "GitHub couldn't be read, so it isn't clear whose work is on the branch. \
                     Nothing changed. Try again in a moment.",
                )
            });
        }
    };

    // Marked first, only while nobody has it: from here it can't be taken
    // over, so nobody starts working on the branch that goes.
    mark_retried(&state, &claims.team_id, &run_id, status).await?;
    if let Err(why) = work.drop_it(&state, at).await {
        unmark_retried(&state, &claims.team_id, &run_id, status).await;
        return Err(NotStarted::because(why));
    }

    let ticket_source = item
        .get("ticket_source")
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("github");
    let source = TicketSource::parse(ticket_source);
    let ticket_id = item
        .get("ticket_id")
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("");
    let issue_number = item
        .get("issue_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);

    delete_ticket_lock(&state, &claims.team_id, ticket_id).await;

    let (r_owner, r_name) = if matches!(source, TicketSource::Jira) {
        (String::new(), String::new())
    } else {
        (parts[0].to_string(), parts[1].to_string())
    };
    let body = if source.keeps_body() {
        item.get("ticket_body")
            .and_then(|v| v.as_s().ok())
            .map(|s| s.to_string())
            .unwrap_or_default()
    } else {
        String::new()
    };

    let mut ticket = TicketMessage {
        team_id: claims.team_id.clone(),
        installation_id,
        source,
        ticket_id: ticket_id.to_string(),
        title: item
            .get("title")
            .and_then(|v| v.as_s().ok())
            .map(|s| s.as_str())
            .unwrap_or("")
            .to_string(),
        body,
        repo_owner: r_owner,
        repo_name: r_name,
        issue_number,
        sender: claims
            .github_login
            .clone()
            .unwrap_or_else(|| claims.email.clone()),
        requester: common::requester::Requester::member(
            claims.github_login.as_deref(),
            &claims.email,
        ),
        image_attachments: item
            .get("image_attachments")
            .and_then(|v| v.as_s().ok())
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_default(),
        voyage_item: common::voyage_run::voyage_item_of(item),
        origin: common::start_work::origin_of(item),
        ..Default::default()
    };
    // Start over routes as the run it replaces: without its assignee the
    // plan and the code went to the cloud though the assignee's Mac was
    // ready.
    super::local_runs::route_from_record(&state, &claims.sub, &mut ticket, item).await;
    let message = WorkerMessage::Ticket(ticket);
    let queued = match serde_json::to_string(&message) {
        Ok(body) => state
            .sqs
            .send_message()
            .queue_url(&state.config.ticket_queue_url)
            .message_body(&body)
            .send()
            .await
            .map(|_| ())
            .map_err(|e| e.to_string()),
        Err(e) => Err(e.to_string()),
    };
    if let Err(e) = queued {
        error!(run_id, "Failed to enqueue reset run: {e}");
        unmark_retried(&state, &claims.team_id, &run_id, status).await;
        return Err(StatusCode::INTERNAL_SERVER_ERROR.into());
    }

    info!(
        run_id,
        "Run reset — branch cleaned and fresh run dispatched"
    );
    Ok(Json(json!({ "status": "resetting" })))
}

/// POST /api/runs/:run_id/re-review — re-enqueue feedback for a completed run.
pub async fn re_review_run(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path(run_id): axum::extract::Path<String>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(1)?; // member+
                             // Block if token limit exceeded
    if super::github_webhook::check_run_budget(&state, &claims.team_id)
        .await
        .is_some()
    {
        return Err(StatusCode::TOO_MANY_REQUESTS);
    }

    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&claims.team_id))
        .key("run_id", attr_s(&run_id))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch run for re-review: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let item = result.item().ok_or(StatusCode::NOT_FOUND)?;

    let status = item
        .get("status")
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("");
    // A closed run stays closed until a person reopens it; a re-review would
    // set it running again behind their back.
    if status == "merged" || status == common::run_status::CLOSED {
        return Err(StatusCode::CONFLICT);
    }

    let pr_number = item
        .get("pr_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    if pr_number == 0 {
        return Err(StatusCode::BAD_REQUEST);
    }

    let repo = item
        .get("repo")
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("");
    let parts: Vec<&str> = repo.splitn(2, '/').collect();
    if parts.len() != 2 {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }

    let mut installation_id = item
        .get("installation_id")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    if installation_id == 0 {
        installation_id = get_team_installation_id(&state, &claims.team_id).await?;
    }

    let message = WorkerMessage::Feedback(FeedbackMessage {
        team_id: claims.team_id.clone(),
        installation_id,
        run_id: run_id.clone(),
        repo_owner: parts[0].to_string(),
        repo_name: parts[1].to_string(),
        pr_number,
        review_id: 0,
        review_body: String::new(),
        comments: vec![],
        // Not a GitHub comment: nobody to address on the PR.
        trigger_author: String::new(),
        by_person: true,
        ..Default::default()
    });

    let body = serde_json::to_string(&message).map_err(|e| {
        error!("Failed to serialize re-review message: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    // Set status to running BEFORE sending SQS — prevents the feedback handler's
    // terminal-run guard from seeing stale "completed" status and skipping.
    let now = chrono::Utc::now().to_rfc3339();
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&claims.team_id))
        .key("run_id", attr_s(&run_id))
        .update_expression(
            "SET #s = :s, status_run_id = :sri, updated_at = :t, current_pass = :p \
             REMOVE error_message, #err",
        )
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#err", "error")
        .expression_attribute_values(":s", attr_s("running"))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::Running, &run_id).sri_attr(),
        )
        .expression_attribute_values(":t", attr_s(&now))
        .expression_attribute_values(":p", attr_s("feedback"))
        .send()
        .await;

    state
        .sqs
        .send_message()
        .queue_url(&state.config.feedback_queue_url)
        .message_body(&body)
        .send()
        .await
        .map_err(|e| {
            error!("Failed to enqueue re-review: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    info!(run_id, pr_number, "Re-review dispatched to feedback queue");
    Ok(Json(json!({ "status": "re-reviewing" })))
}

/// POST /api/runs/:run_id/cancel — cancel a running job.
#[utoipa::path(
    post,
    path = "/api/runs/{run_id}/cancel",
    tag = "Runs",
    operation_id = "cancelRun",
    summary = "Cancel a run",
    description = "Stops a run that is `running`. The run becomes `cancelled`, and the work it \
        has not done yet is dropped; a pull request it already opened stays open. A run in any \
        other state answers `400`, so cancelling twice is harmless.",
    params(("run_id" = String, Path, description = "The run's id.", example = "01JB8X6F4M2C9QZ3T7V5W1K0HA")),
    responses(
        (status = 200, description = "The run is cancelled.", body = RunActionResult,
            example = json!({ "status": "cancelled" })),
        (status = 400, description = "The run is not running (or doesn't exist).", body = crate::openapi::ErrorBody),
        (status = 503, description = "The run could not be cancelled just now and goes on. Try again.", body = crate::openapi::ErrorBody),
    ),
    security(("api_key" = ["runs"])),
)]
pub async fn cancel_run(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path(run_id): axum::extract::Path<String>,
) -> Result<Json<RunActionResult>, StatusCode> {
    claims.require_role(1)?; // member+
    cancel_from(&state, &claims, &run_id, CancelFrom::Working).await
}

/// Which run a cancel ends; any other answers `400`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CancelFrom<'a> {
    /// One CoderHelm works on.
    Working,
    /// One that is with the person who asks, in this status: they let it go.
    WithThem(&'a str),
}

/// Cancels the run, if it is where `from` says in the same write.
pub(crate) async fn cancel_from(
    state: &Arc<AppState>,
    claims: &Claims,
    run_id: &str,
    from: CancelFrom<'_>,
) -> Result<Json<RunActionResult>, StatusCode> {
    claims.require_role(1)?; // member+
    let now = chrono::Utc::now().to_rfc3339();

    let write = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&claims.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :s, status_run_id = :sri, updated_at = :t, cancelled_by = :cb, cancel_reason = :cr",
        )
        .expression_attribute_names("#s", "status");
    let write = match from {
        CancelFrom::Working => write
            .condition_expression("#s = :from")
            .expression_attribute_values(":from", attr_s("running")),
        CancelFrom::WithThem(status) => write
            .condition_expression(
                "#s = :from AND local_state = :taken AND local_taken_over_by = :me",
            )
            .expression_attribute_values(":from", attr_s(status))
            .expression_attribute_values(":taken", attr_s("taken_over"))
            .expression_attribute_values(":me", attr_s(&claims.sub)),
    };
    write
        // Stopped by the person who cancelled, named (`common::run_ending`).
        .run_status(
            ":s",
            &common::run_ending::gate(
                run_id,
                &common::run_ending::RunEnd::Stopped(common::run_ending::Stopped {
                    reason: common::run_ending::Stop::CancelledBy {
                        who: claims.email.clone(),
                    },
                    tried: Default::default(),
                }),
            ),
        )
        .expression_attribute_values(":t", attr_s(&now))
        .expression_attribute_values(":cb", attr_s(&claims.email))
        .expression_attribute_values(":cr", attr_s("cancelled_by_user"))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to cancel run {run_id}: {e}");
            // Not where `from` says, or the write itself failed.
            match common::run_fail::is_condition_failed(&e) {
                true => StatusCode::BAD_REQUEST,
                false => StatusCode::SERVICE_UNAVAILABLE,
            }
        })?;

    info!(run_id, "Run cancelled by user");
    // Its work stops within seconds, its machine's lease moves on
    // (`common::run_cancel`).
    common::run_cancel::after_cancel(
        &state.dynamo,
        &state.config.runs_table_name,
        &claims.team_id,
        run_id,
        chrono::Utc::now().timestamp(),
    )
    .await;
    // A security fix run: the findings it claimed are released now (the
    // run opened no pull request, or the pull request's own state decides).
    let ticket = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&claims.team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("ticket_id")
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| i.get("ticket_id").and_then(|v| v.as_s().ok()).cloned());
    if let Some(ticket) = ticket {
        super::security::on_run_ended(state, &claims.team_id, &ticket).await;
        super::chat_apps::run_moved(state, &claims.team_id, &ticket, run_id).await;
    }
    common::decision_log::on_run_acted(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        run_id,
        common::decision_log::Outcome::CancelledRun,
    )
    .await;
    Ok(Json(RunActionResult {
        status: "cancelled".into(),
    }))
}

/// A repository connected to the team.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct Repo {
    /// `owner/name`.
    #[schema(example = "acme/web")]
    pub name: String,
    /// Whether CoderHelm works on it.
    #[schema(example = true)]
    pub enabled: Option<bool>,
    /// Where its tickets come from: `github` or `jira`.
    #[schema(example = "github")]
    pub ticket_source: Option<String>,
    /// How far CoderHelm got reading it when it was connected, such as
    /// `pending`, `ready` or `failed`.
    #[schema(example = "ready")]
    pub onboard_status: Option<String>,
    /// Why reading it failed, when it did.
    #[schema(example = json!(null))]
    pub onboard_error: Option<String>,
    /// What the repository is for, as the team set it, such as `web` or `backend`.
    #[schema(example = "web")]
    pub role: Option<String>,
}

/// The team's repositories.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct ReposList {
    /// Every connected repository, in name order.
    pub repos: Vec<Repo>,
}

/// GET /api/repos — list repos configured for this team.
#[utoipa::path(
    get,
    path = "/api/repos",
    tag = "Repositories",
    operation_id = "listRepos",
    summary = "List repositories",
    description = "Lists the repositories connected to the team through the CoderHelm GitHub App, \
        whether CoderHelm works on each, and where its tickets come from. Not paged: a team's \
        repositories come back in one answer.",
    responses(
        (status = 200, description = "The team's repositories.", body = ReposList),
    ),
    security(("api_key" = ["view"])),
)]
pub async fn list_repos(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<ReposList>, StatusCode> {
    let repos = list_repos_of(&state, &claims.team_id).await?;
    Ok(Json(ReposList { repos }))
}

/// The repositories connected to a team.
pub(crate) async fn list_repos_of(state: &AppState, team: &str) -> Result<Vec<Repo>, StatusCode> {
    let result = state
        .dynamo
        .query()
        .table_name(&state.config.repos_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :prefix)")
        .expression_attribute_values(":pk", attr_s(team))
        .expression_attribute_values(":prefix", attr_s("REPO#"))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to query repos: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    Ok(result
        .items()
        .iter()
        .filter_map(|item| {
            let st = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
            Some(Repo {
                name: st("repo_name")?,
                enabled: item.get("enabled").and_then(|v| v.as_bool().ok()).copied(),
                ticket_source: st("ticket_source"),
                onboard_status: st("onboard_status"),
                onboard_error: st("onboard_error"),
                role: st("role"),
            })
        })
        .collect())
}

/// POST /api/repos/sync — fetch repos from GitHub API and write missing ones to DynamoDB.
/// Used when the initial installation webhook didn't include repos (e.g. "All repositories" access).
pub async fn sync_repos(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?; // admin+
                             // Get installation_id from META record
    let meta = state
        .dynamo
        .get_item()
        .table_name(&state.config.table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s("META"))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch team meta: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let installation_id = meta
        .item()
        .and_then(|i| i.get("github_install_id"))
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .ok_or_else(|| {
            warn!("No installation_id found for team");
            StatusCode::NOT_FOUND
        })?;

    // Fetch repos from GitHub API
    let token = crate::auth::github_app::get_installation_token(&state, installation_id)
        .await
        .map_err(|e| {
            error!("Failed to get installation token: {e}");
            StatusCode::BAD_GATEWAY
        })?;

    let mut fetched: Vec<OnboardRepo> = Vec::new();
    let mut page = 1u32;
    loop {
        let url =
            format!("https://api.github.com/installation/repositories?per_page=100&page={page}");
        let resp = state
            .http
            .get(&url)
            .header("Authorization", format!("Bearer {token}"))
            .header("Accept", "application/vnd.github+json")
            .header("User-Agent", "Coderhelm-bot")
            .send()
            .await
            .map_err(|e| {
                error!("GitHub API request failed: {e}");
                StatusCode::BAD_GATEWAY
            })?
            .error_for_status()
            .map_err(|e| {
                error!("GitHub API error: {e}");
                StatusCode::BAD_GATEWAY
            })?;

        let body: Value = resp.json().await.map_err(|e| {
            error!("Failed to parse GitHub response: {e}");
            StatusCode::BAD_GATEWAY
        })?;

        if let Some(arr) = body["repositories"].as_array() {
            for r in arr {
                if let Some(full_name) = r["full_name"].as_str() {
                    let parts: Vec<&str> = full_name.splitn(2, '/').collect();
                    if parts.len() == 2 {
                        fetched.push(OnboardRepo {
                            owner: parts[0].to_string(),
                            name: parts[1].to_string(),
                            default_branch: r["default_branch"]
                                .as_str()
                                .unwrap_or("main")
                                .to_string(),
                        });
                    }
                }
            }
            if arr.len() < 100 {
                break;
            }
        } else {
            break;
        }
        page += 1;
    }

    // Write any repos not already in DynamoDB
    let now = chrono::Utc::now().to_rfc3339();
    let mut added = 0u64;
    for repo in &fetched {
        let full = format!("{}/{}", repo.owner, repo.name);
        let sk = format!("REPO#{full}");

        // Only write if not already present
        let exists = state
            .dynamo
            .get_item()
            .table_name(&state.config.repos_table_name)
            .key("pk", attr_s(&claims.team_id))
            .key("sk", attr_s(&sk))
            .projection_expression("pk")
            .send()
            .await
            .ok()
            .and_then(|r| r.item().cloned())
            .is_some();

        if !exists {
            let _ = state
                .dynamo
                .put_item()
                .table_name(&state.config.repos_table_name)
                .item("pk", attr_s(&claims.team_id))
                .item("sk", attr_s(&sk))
                .item("repo_name", attr_s(&full))
                .item("enabled", AttributeValue::Bool(false))
                .item("ticket_source", attr_s("github"))
                .item("created_at", attr_s(&now))
                .send()
                .await;
            added += 1;
        }
    }

    info!(total = fetched.len(), added, "Synced repos from GitHub API");

    Ok(Json(json!({ "total": fetched.len(), "added": added })))
}

/// GET /api/integrations/jira/check — quick Jira integration readiness check.
pub async fn get_jira_integration_check(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?; // admin+
    let repos_result = state
        .dynamo
        .query()
        .table_name(&state.config.repos_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :prefix)")
        .expression_attribute_values(":pk", attr_s(&claims.team_id))
        .expression_attribute_values(":prefix", attr_s("REPO#"))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to query repos for Jira check: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let repo_items = repos_result.items();
    let repo_count = repo_items.len();
    let enabled_repos: Vec<_> = repo_items
        .iter()
        .filter(|item| {
            item.get("enabled")
                .and_then(|v| v.as_bool().ok())
                .copied()
                .unwrap_or(true)
        })
        .filter_map(|item| {
            let sk = item.get("sk")?.as_s().ok()?;
            Some(sk.strip_prefix("REPO#")?.to_string())
        })
        .collect();
    let enabled_repo_count = enabled_repos.len();

    let runs_result = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .key_condition_expression("team_id = :tid")
        .expression_attribute_values(":tid", attr_s(&claims.team_id))
        .scan_index_forward(false)
        .limit(25)
        .send()
        .await
        .map_err(|e| {
            error!("Failed to query runs for Jira check: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let jira_runs: Vec<_> = runs_result
        .items()
        .iter()
        .filter(|item| {
            item.get("ticket_source")
                .and_then(|v| v.as_s().ok())
                .map(|v| v == "jira")
                .unwrap_or(false)
        })
        .collect();
    let jira_seen = !jira_runs.is_empty();
    let last_jira_event_at = jira_runs
        .first()
        .and_then(|item| item.get("created_at"))
        .and_then(|v| v.as_s().ok())
        .cloned();

    // Count actual Jira webhook events from the events table
    let jira_event_count = state
        .dynamo
        .query()
        .table_name(&state.config.jira_events_table_name)
        .key_condition_expression("team_id = :tid")
        .expression_attribute_values(":tid", attr_s(&claims.team_id))
        .select(aws_sdk_dynamodb::types::Select::Count)
        .send()
        .await
        .map(|r| r.count())
        .unwrap_or(0);

    // Load per-team JIRA secret from DynamoDB
    let team_secret = load_jira_secret(&state, &claims.team_id).await;
    let secret_configured = team_secret.is_some() || state.secrets.jira_webhook_secret.is_some();

    // Load installation_id from team META
    let meta_result = state
        .dynamo
        .get_item()
        .table_name(&state.config.table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s("META"))
        .send()
        .await
        .ok()
        .and_then(|r| r.item);

    let installation_id = meta_result
        .as_ref()
        .and_then(|item| item.get("github_install_id"))
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);

    let webhook_url = team_secret.as_ref().map(|(token, _)| {
        format!(
            "{}/webhooks/jira/{token}",
            common::public_urls::api_url(&state.config.stage)
        )
    });

    // Load or generate forge_secret for the Forge app integration
    let jira_config = state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s("JIRA#config"))
        .send()
        .await
        .ok()
        .and_then(|r| r.item);

    let forge_secret = jira_config
        .as_ref()
        .and_then(|item| item.get("forge_secret"))
        .and_then(|v| v.as_s().ok())
        .map(|s| s.to_string());

    // Forge app is connected if it has registered its trigger URLs
    let forge_connected = jira_config
        .as_ref()
        .and_then(|item| item.get("add_comment_url"))
        .and_then(|v| v.as_s().ok())
        .is_some();

    let ready = (secret_configured || forge_connected) && enabled_repo_count > 0;

    let forge_secret = match forge_secret {
        Some(s) => s,
        None => {
            use rand::Rng;
            let secret: String = rand::rng()
                .sample_iter(&rand::distr::Alphanumeric)
                .take(48)
                .map(char::from)
                .collect();
            let _ = state
                .dynamo
                .update_item()
                .table_name(&state.config.jira_config_table_name)
                .key("pk", attr_s(&claims.team_id))
                .key("sk", attr_s("JIRA#config"))
                .update_expression("SET forge_secret = :fs")
                .expression_attribute_values(":fs", attr_s(&secret))
                .send()
                .await;
            secret
        }
    };

    Ok(Json(json!({
        "ready": ready,
        "secret_configured": secret_configured,
        "configured_repos": {
            "total": repo_count,
            "enabled": enabled_repo_count
        },
        "enabled_repos": enabled_repos,
        "jira_events_seen": jira_seen,
        "last_jira_event_at": last_jira_event_at,
        "jira_event_count": jira_event_count,
        "installation_id": installation_id,
        "team_id": claims.team_id.strip_prefix("TEAM#").unwrap_or(&claims.team_id),
        "webhook_url": webhook_url,
        "forge_secret": forge_secret,
    })))
}

/// POST /api/integrations/jira/secret — generate a Jira webhook token + signing secret.
/// Creates an opaque URL token (stored in jira-tokens table) and a separate HMAC
/// signing secret the user pastes into Jira's webhook config for signature verification.
pub async fn generate_jira_secret(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?; // admin+
    use rand::Rng;

    let token: String = rand::rng()
        .sample_iter(&rand::distr::Alphanumeric)
        .take(40)
        .map(char::from)
        .collect();

    let webhook_secret: String = rand::rng()
        .sample_iter(&rand::distr::Alphanumeric)
        .take(64)
        .map(char::from)
        .collect();

    let now = chrono::Utc::now().to_rfc3339();

    // Delete old token from jira-tokens table if one exists
    let old = load_jira_secret(&state, &claims.team_id).await;
    if let Some(old_token) = old.as_ref().map(|(t, _)| t) {
        let _ = state
            .dynamo
            .delete_item()
            .table_name(&state.config.jira_tokens_table_name)
            .key("token", attr_s(old_token))
            .send()
            .await;
    }

    // Load installation_id
    let install_id = state
        .dynamo
        .get_item()
        .table_name(&state.config.table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s("META"))
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|item| {
            item.get("github_install_id")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse::<u64>().ok())
        })
        .unwrap_or(0);

    // Store token + webhook_secret on team record (main table)
    state
        .dynamo
        .put_item()
        .table_name(&state.config.jira_config_table_name)
        .item("pk", attr_s(&claims.team_id))
        .item("sk", attr_s("JIRA_SECRET"))
        .item("secret", attr_s(&token))
        .item("webhook_secret", attr_s(&webhook_secret))
        .item("created_at", attr_s(&now))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to store JIRA token: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    // Store token → team mapping in jira-tokens table (with conditional write)
    let put_result = state
        .dynamo
        .put_item()
        .table_name(&state.config.jira_tokens_table_name)
        .item("token", attr_s(&token))
        .item("team_id", attr_s(&claims.team_id))
        .item("installation_id", AttributeValue::N(install_id.to_string()))
        .item("webhook_secret", attr_s(&webhook_secret))
        .item("created_at", attr_s(&now))
        .condition_expression("attribute_not_exists(#t)")
        .expression_attribute_names("#t", "token")
        .send()
        .await;

    if let Err(e) = put_result {
        if e.as_service_error()
            .map(|se| se.is_conditional_check_failed_exception())
            .unwrap_or(false)
        {
            error!("JIRA token collision detected — client should retry");
            let _ = state
                .dynamo
                .delete_item()
                .table_name(&state.config.jira_config_table_name)
                .key("pk", attr_s(&claims.team_id))
                .key("sk", attr_s("JIRA_SECRET"))
                .send()
                .await;
            return Err(StatusCode::CONFLICT);
        }
        error!("Failed to store JIRA token lookup: {e}");
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }

    info!(team_id = %claims.team_id, "Generated Jira webhook token + signing secret");
    Ok(Json(
        json!({ "token": token, "webhook_secret": webhook_secret }),
    ))
}

/// DELETE /api/integrations/jira/secret — remove the Jira webhook token.
pub async fn delete_jira_secret(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?; // admin+
                             // Delete token from jira-tokens table first
    let old = load_jira_secret(&state, &claims.team_id).await;
    if let Some((old_token, _)) = old {
        let _ = state
            .dynamo
            .delete_item()
            .table_name(&state.config.jira_tokens_table_name)
            .key("token", attr_s(&old_token))
            .send()
            .await;
    }

    state
        .dynamo
        .delete_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s("JIRA_SECRET"))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to delete JIRA token: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    info!(team_id = %claims.team_id, "Deleted Jira webhook token");
    Ok(StatusCode::NO_CONTENT)
}

/// DELETE /api/integrations/jira — remove the entire Jira integration.
pub async fn delete_jira_integration(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(4)?; // owner only
    let tid = &claims.team_id;

    // 1. Delete the webhook token from the jira-tokens lookup table
    if let Some((old_token, _)) = load_jira_secret(&state, tid).await {
        let _ = state
            .dynamo
            .delete_item()
            .table_name(&state.config.jira_tokens_table_name)
            .key("token", attr_s(&old_token))
            .send()
            .await;
    }

    // 2. Delete all items in the jira-config table for this team (config, secret, projects)
    let result = state
        .dynamo
        .query()
        .table_name(&state.config.jira_config_table_name)
        .key_condition_expression("pk = :pk")
        .expression_attribute_values(":pk", attr_s(tid))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to query jira config for delete: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    for item in result.items() {
        if let (Some(pk), Some(sk)) = (item.get("pk"), item.get("sk")) {
            let _ = state
                .dynamo
                .delete_item()
                .table_name(&state.config.jira_config_table_name)
                .key("pk", pk.clone())
                .key("sk", sk.clone())
                .send()
                .await;
        }
    }

    // 3. Delete jira events for this team
    if let Ok(events) = state
        .dynamo
        .query()
        .table_name(&state.config.jira_events_table_name)
        .key_condition_expression("team_id = :tid")
        .expression_attribute_values(":tid", attr_s(tid))
        .send()
        .await
    {
        for item in events.items() {
            if let (Some(tid_attr), Some(eid)) = (item.get("team_id"), item.get("event_id")) {
                let _ = state
                    .dynamo
                    .delete_item()
                    .table_name(&state.config.jira_events_table_name)
                    .key("team_id", tid_attr.clone())
                    .key("event_id", eid.clone())
                    .send()
                    .await;
            }
        }
    }

    info!(team_id = %tid, "Deleted entire Jira integration");
    Ok(StatusCode::NO_CONTENT)
}

/// Load per-team JIRA token and webhook secret from DynamoDB.
/// Returns (token, webhook_secret) if configured.
pub async fn load_jira_secret(state: &AppState, team_id: &str) -> Option<(String, String)> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S("JIRA_SECRET".to_string()))
        .send()
        .await
        .ok()
        .and_then(|r| r.item)?;
    let token = item.get("secret").and_then(|v| v.as_s().ok()).cloned()?;
    let webhook_secret = item
        .get("webhook_secret")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    Some((token, webhook_secret))
}

/// GET /api/integrations/jira/events — list recent Jira webhook events for the Events tab.
pub async fn get_jira_events(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(params): Query<std::collections::HashMap<String, String>>,
) -> Result<Json<Value>, StatusCode> {
    let limit: i32 = params
        .get("limit")
        .and_then(|v| v.parse().ok())
        .unwrap_or(20)
        .min(100);

    let events =
        crate::routes::jira_webhook::list_jira_events(&state, &claims.team_id, limit).await?;

    Ok(Json(json!({ "events": events, "total": events.len() })))
}

/// POST /integrations/jira/forge-register — called by the Forge admin page to register trigger URLs.
/// Public endpoint, verified by checking the team exists.
pub async fn forge_register_urls(
    State(state): State<Arc<AppState>>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    let raw_team_id = body
        .get("team_id")
        .and_then(|v| v.as_str())
        .ok_or(StatusCode::BAD_REQUEST)?;
    // Hosted side of hybrid: a Forge app set up for a self-hosted install
    // registers its links with that install, through the relay.
    if common::hybrid::sign::is_install_id(raw_team_id) {
        let bytes = serde_json::to_vec(&body).unwrap_or_default();
        if let Some(code) = super::hybrid::relay_jira(&state, raw_team_id, "register", &bytes).await
        {
            return Ok(code);
        }
    }
    let team_id = if raw_team_id.starts_with("TEAM#") {
        raw_team_id.to_string()
    } else {
        format!("TEAM#{raw_team_id}")
    };
    let forge_secret = body
        .get("forge_secret")
        .and_then(|v| v.as_str())
        .ok_or(StatusCode::BAD_REQUEST)?;
    let list_projects_url = body
        .get("list_projects_url")
        .and_then(|v| v.as_str())
        .ok_or(StatusCode::BAD_REQUEST)?;
    let create_ticket_url = body
        .get("create_ticket_url")
        .and_then(|v| v.as_str())
        .ok_or(StatusCode::BAD_REQUEST)?;
    let add_comment_url = body
        .get("add_comment_url")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let site_url = body.get("site_url").and_then(|v| v.as_str()).unwrap_or("");
    // Every trigger is called with this side's HTTP client and its answer
    // read back, so each must be a Forge web trigger (https on
    // *.atlassian-dev.net, no port or credentials), the same check the
    // hybrid relay makes. Anything else would let whoever holds the Forge
    // secret point CoderHelm at an internal address.
    if let Err(field) = forge_triggers_ok(&body) {
        warn!(team_id = %raw_team_id, field, "Forge registration refused: a trigger isn't a Forge web trigger");
        return Err(StatusCode::BAD_REQUEST);
    }
    // Newer app versions also register the release-notes triggers (Confluence
    // publish + Jira issue lookup). Older installs omit them: stored empty.
    let https_or_empty = |k: &str| -> &str {
        body.get(k)
            .and_then(|v| v.as_str())
            .filter(|u| super::hybrid_jira::callable(u))
            .unwrap_or("")
    };
    let publish_release_url = https_or_empty("publish_release_url");
    let get_issues_url = https_or_empty("get_issues_url");
    // Sent only when Confluence answered the app on its site; agents then
    // read Confluence through the app (`common::live::jira_app`).
    let confluence_trigger_url = https_or_empty(common::live::jira_app::CONFLUENCE_TRIGGER_FIELD);

    // The team CoderHelm hosts, or one that moved to a self-hosted install
    // with its id and whose site stays linked there (the test the Jira
    // intake makes before it relays an event, `hybrid_jira::relay_team`).
    // A moved team has no team record here; its hosted `JIRA#config` is the
    // one the proxy and the install's copy read, so the links are saved on
    // it, checked by the same secret. Nothing is relayed: the install keeps
    // getting proxy links from `/hybrid/jira/config`, never these.
    let team_record = state
        .dynamo
        .get_item()
        .table_name(&state.config.table_name)
        .key("pk", attr_s(&team_id))
        .key("sk", attr_s("META"))
        .send()
        .await
        .map_err(|e| {
            error!("forge-register: failed to query team META: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .item
        .is_some();
    let linked = !team_record
        && super::hybrid_jira::standing_route(&state, &team_id)
            .await
            .is_some();
    let registrant =
        common::jira_connection::Registrant::of(team_record, linked).ok_or_else(|| {
            warn!("forge-register: team not found and not linked to an install: {team_id}");
            StatusCode::NOT_FOUND
        })?;

    // Verify forge_secret matches the stored secret
    let config_item = state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", attr_s(&team_id))
        .key("sk", attr_s("JIRA#config"))
        .send()
        .await
        .map_err(|e| {
            error!("forge-register: failed to load JIRA#config: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .item;
    let stored_secret = config_item
        .as_ref()
        .and_then(|item| item.get("forge_secret"))
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str());
    // Compared in constant time, as the Forge webhook compares it.
    match stored_secret {
        Some(s) if super::jira_webhook::forge_secret_matches(s, forge_secret) => {}
        Some(_) => {
            warn!(team_id, "forge-register: invalid forge_secret");
            return Err(StatusCode::FORBIDDEN);
        }
        None => {
            warn!(
                team_id,
                "forge-register: no forge_secret configured — run /jira/check first"
            );
            return Err(StatusCode::FORBIDDEN);
        }
    }

    // Save trigger URLs to JIRA#config
    let now = chrono::Utc::now().to_rfc3339();
    state
        .dynamo
        .update_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", attr_s(&team_id))
        .key("sk", attr_s("JIRA#config"))
        .update_expression(
            "SET list_projects_url = :lpu, create_ticket_url = :ctu, add_comment_url = :acu, site_url = :su, publish_release_url = :pru, get_issues_url = :giu, confluence_trigger_url = :cfu, updated_at = :ua",
        )
        .expression_attribute_values(":pru", attr_s(publish_release_url))
        .expression_attribute_values(":giu", attr_s(get_issues_url))
        .expression_attribute_values(":cfu", attr_s(confluence_trigger_url))
        .expression_attribute_values(":lpu", attr_s(list_projects_url))
        .expression_attribute_values(":ctu", attr_s(create_ticket_url))
        .expression_attribute_values(":acu", attr_s(add_comment_url))
        .expression_attribute_values(":su", attr_s(site_url))
        .expression_attribute_values(":ua", attr_s(&now))
        .send()
        .await
        .map_err(|e| {
            error!("forge-register: failed to save URLs: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    // Sent on install, on an accepted update and on a settings save: the
    // version the site runs from now on.
    Box::pin(super::jira_app_status::record(
        &state,
        &team_id,
        config_item.as_ref(),
        &body,
    ))
    .await;

    info!(team_id, ?registrant, "Forge trigger URLs registered");
    Ok(StatusCode::from_u16(registrant.status()).unwrap_or(StatusCode::OK))
}

/// GET /api/integrations/jira/config — get Jira config (trigger URLs, default project, label, projects).
pub async fn get_jira_config(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    // Load JIRA#config item
    let config_item = state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s("JIRA#config"))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to load Jira config: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .item;

    let get_str = |item: &std::collections::HashMap<String, AttributeValue>, key: &str| {
        item.get(key)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };

    let (
        default_project,
        trigger_label,
        list_projects_url,
        create_ticket_url,
        add_comment_url,
        site_url,
    ) = if let Some(ref item) = config_item {
        (
            get_str(item, "default_project"),
            get_str(item, "trigger_label"),
            get_str(item, "list_projects_url"),
            get_str(item, "create_ticket_url"),
            get_str(item, "add_comment_url"),
            get_str(item, "site_url"),
        )
    } else {
        (
            String::new(),
            String::new(),
            String::new(),
            String::new(),
            String::new(),
            String::new(),
        )
    };

    // Load enabled projects (JIRA#PROJECT#<key> items)
    let projects_result = state
        .dynamo
        .query()
        .table_name(&state.config.jira_config_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :prefix)")
        .expression_attribute_values(":pk", attr_s(&claims.team_id))
        .expression_attribute_values(":prefix", attr_s("JIRA#PROJECT#"))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to query Jira projects: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let projects: Vec<Value> = projects_result
        .items()
        .iter()
        .filter_map(|item| {
            let sk = item.get("sk")?.as_s().ok()?;
            let key = sk.strip_prefix("JIRA#PROJECT#")?;
            let name = item
                .get("project_name")
                .and_then(|v| v.as_s().ok())
                .map(|s| s.as_str())
                .unwrap_or(key);
            let enabled = item
                .get("enabled")
                .and_then(|v| v.as_bool().ok())
                .copied()
                .unwrap_or(false);
            let repo = item
                .get("repo")
                .and_then(|v| v.as_s().ok())
                .map(|s| s.as_str())
                .unwrap_or("");
            Some(json!({ "key": key, "name": name, "enabled": enabled, "repo": repo }))
        })
        .collect();

    // "Bring Jira epics into Voyages": on unless an admin turned it off.
    let epics_to_voyages = config_item
        .as_ref()
        .map(crate::voyage_api::epic_discover::setting_on)
        .unwrap_or(true);

    Ok(Json(json!({
        "default_project": default_project,
        "trigger_label": trigger_label,
        "list_projects_url": list_projects_url,
        "create_ticket_url": create_ticket_url,
        "add_comment_url": add_comment_url,
        "site_url": site_url,
        "projects": projects,
        "epics_to_voyages": epics_to_voyages,
    })))
}

/// PUT /api/integrations/jira/config — update Jira config.
pub async fn update_jira_config(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?; // admin+
    let now = chrono::Utc::now().to_rfc3339();

    let mut update_expr = vec!["updated_at = :ua".to_string()];
    let mut attr_vals: Vec<(String, AttributeValue)> = vec![(":ua".to_string(), attr_s(&now))];

    for (field, key) in [
        ("default_project", "default_project"),
        ("trigger_label", "trigger_label"),
        ("list_projects_url", "list_projects_url"),
        ("create_ticket_url", "create_ticket_url"),
        ("add_comment_url", "add_comment_url"),
        ("site_url", "site_url"),
    ] {
        if let Some(val) = body.get(field).and_then(|v| v.as_str()) {
            update_expr.push(format!("{key} = :{key}"));
            attr_vals.push((format!(":{key}"), attr_s(val)));
        }
    }

    let mut update = state
        .dynamo
        .update_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s("JIRA#config"))
        .update_expression(format!("SET {}", update_expr.join(", ")));

    for (k, v) in attr_vals {
        update = update.expression_attribute_values(k, v);
    }

    update.send().await.map_err(|e| {
        error!("Failed to update Jira config: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    // "Bring Jira epics into Voyages". Turning it on reads the epics now;
    // turning it off makes nothing more and removes nothing.
    if let Some(on) = body.get("epics_to_voyages").and_then(|v| v.as_bool()) {
        state
            .dynamo
            .update_item()
            .table_name(&state.config.jira_config_table_name)
            .key("pk", attr_s(&claims.team_id))
            .key("sk", attr_s("JIRA#config"))
            .update_expression("SET epics_to_voyages = :on")
            .expression_attribute_values(":on", AttributeValue::Bool(on))
            .send()
            .await
            .map_err(|e| {
                error!("Failed to update Jira epics setting: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
        if on {
            crate::voyage_api::epic_discover::turned_on(&state, &claims.team_id).await;
        }
        info!(team_id = %claims.team_id, on, "Bring Jira epics into Voyages");
    }

    info!(team_id = %claims.team_id, "Updated Jira config");
    Ok(StatusCode::NO_CONTENT)
}

/// PUT /api/integrations/jira/projects — save enabled/disabled project list.
pub async fn update_jira_projects(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?; // admin+
    let projects = body
        .get("projects")
        .and_then(|v| v.as_array())
        .ok_or(StatusCode::BAD_REQUEST)?;

    for proj in projects {
        let key = proj
            .get("key")
            .and_then(|v| v.as_str())
            .ok_or(StatusCode::BAD_REQUEST)?;
        let name = proj.get("name").and_then(|v| v.as_str()).unwrap_or(key);
        let enabled = proj
            .get("enabled")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        let repo = proj.get("repo").and_then(|v| v.as_str()).unwrap_or("");

        let mut put = state
            .dynamo
            .put_item()
            .table_name(&state.config.jira_config_table_name)
            .item("pk", attr_s(&claims.team_id))
            .item("sk", attr_s(&format!("JIRA#PROJECT#{key}")))
            .item("project_name", attr_s(name))
            .item("enabled", AttributeValue::Bool(enabled));

        if !repo.is_empty() {
            put = put.item("repo", attr_s(repo));
        }

        put.send().await.map_err(|e| {
            error!("Failed to save Jira project {key}: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    }

    info!(team_id = %claims.team_id, count = projects.len(), "Updated Jira projects");
    Ok(StatusCode::NO_CONTENT)
}

/// GET /api/integrations/jira/projects/fetch — proxy call to Forge web trigger to list projects.
pub async fn fetch_jira_projects(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    // Load the list-projects URL from Jira config
    let config_item = state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s("JIRA#config"))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to load Jira config: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .item
        .ok_or(StatusCode::NOT_FOUND)?;

    let url = config_item
        .get("list_projects_url")
        .and_then(|v| v.as_s().ok())
        .filter(|s| super::hybrid_jira::callable(s))
        .ok_or_else(|| {
            warn!(team_id = %claims.team_id, "No list_projects_url configured");
            StatusCode::NOT_FOUND
        })?;

    let resp = state
        .http
        .post(url)
        .header("Content-Type", "application/json")
        .body("{}")
        .send()
        .await
        .map_err(|e| {
            error!("Failed to call Forge list-projects: {e}");
            StatusCode::BAD_GATEWAY
        })?;

    if !resp.status().is_success() {
        error!(
            status = resp.status().as_u16(),
            "Forge list-projects returned error"
        );
        return Err(StatusCode::BAD_GATEWAY);
    }

    let body: Value = resp.json().await.map_err(|e| {
        error!("Failed to parse Forge list-projects response: {e}");
        StatusCode::BAD_GATEWAY
    })?;

    Ok(Json(body))
}

/// POST /api/integrations/jira/check — validate a candidate Jira payload before wiring automation.
pub async fn validate_jira_integration_payload(
    Extension(_claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
    let top = |key: &str| body.get(key).and_then(|v| v.as_str()).map(str::to_string);
    let nested = |path1: &str, path2: &str| {
        body.get(path1)
            .and_then(|v| v.get(path2))
            .and_then(|v| v.as_str())
            .map(str::to_string)
    };

    let repo_owner = top("repo_owner").or_else(|| nested("coderhelm", "repo_owner"));
    let repo_name = top("repo_name").or_else(|| nested("coderhelm", "repo_name"));

    let installation_id = body
        .get("installation_id")
        .and_then(|v| v.as_u64())
        .or_else(|| {
            body.get("coderhelm")
                .and_then(|v| v.get("installation_id"))
                .and_then(|v| v.as_u64())
        });
    let team_id = top("team_id").or_else(|| nested("coderhelm", "team_id"));

    let issue_key = body
        .get("issue")
        .and_then(|v| v.get("key"))
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .or_else(|| {
            body.get("issue")
                .and_then(|v| v.get("id"))
                .and_then(|v| v.as_str())
                .map(str::to_string)
        });

    let issue_summary = body
        .get("issue")
        .and_then(|v| v.get("fields"))
        .and_then(|v| v.get("summary"))
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .or_else(|| {
            body.get("issue")
                .and_then(|v| v.get("title"))
                .and_then(|v| v.as_str())
                .map(str::to_string)
        });

    let mut missing = Vec::new();
    if repo_owner.is_none() {
        missing.push("repo_owner (or coderhelm.repo_owner)");
    }
    if repo_name.is_none() {
        missing.push("repo_name (or coderhelm.repo_name)");
    }
    if installation_id.is_none() && team_id.is_none() {
        missing.push("installation_id (or team_id)");
    }
    if issue_key.is_none() {
        missing.push("issue.key (or issue.id)");
    }
    if issue_summary.is_none() {
        missing.push("issue.fields.summary (or issue.title)");
    }

    let valid = missing.is_empty();

    Ok(Json(json!({
        "valid": valid,
        "missing": missing,
        "normalized_preview": {
            "repo_owner": repo_owner,
            "repo_name": repo_name,
            "installation_id": installation_id,
            "team_id": team_id,
            "ticket_id": issue_key,
            "title": issue_summary,
            "event": body.get("webhookEvent").and_then(|v| v.as_str()).unwrap_or("unknown")
        },
        "next_step": if valid {
            "Payload shape looks good. Point Jira automation/webhook to /webhooks/jira."
        } else {
            "Fix missing fields above and run this check again."
        }
    })))
}

/// Valid repo role designations. A repo's role tells the Jira repo-selector which
/// repo owns a domain, so an ambiguous ticket (e.g. a Tailwind change matching two
/// frontends) resolves to the team's designated repo instead of an LLM guess.
pub const VALID_REPO_ROLES: &[&str] = &["web", "backend", "mobile", "cms", "infra", "data"];

/// POST /api/repos/:owner/:name/role — set (or clear, with "") a repo's role.
pub async fn set_repo_role(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path((owner, name)): axum::extract::Path<(String, String)>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?; // admin+
    let repo = format!("{owner}/{name}");
    validate_repo_name(&repo)?;
    let role = body["role"].as_str().unwrap_or("").trim().to_lowercase();
    let now = chrono::Utc::now().to_rfc3339();

    let base = state
        .dynamo
        .update_item()
        .table_name(&state.config.repos_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(&format!("REPO#{repo}")))
        // Only designate a repo that exists (was synced) — never mint a stub.
        .condition_expression("attribute_exists(sk)")
        .expression_attribute_names("#role", "role")
        .expression_attribute_values(":ua", attr_s(&now));

    let update = if role.is_empty() {
        base.update_expression("SET updated_at = :ua REMOVE #role")
    } else {
        if !VALID_REPO_ROLES.contains(&role.as_str()) {
            return Err(StatusCode::BAD_REQUEST);
        }
        base.update_expression("SET #role = :role, updated_at = :ua")
            .expression_attribute_values(":role", attr_s(&role))
    };

    update.send().await.map_err(|e| {
        error!("Failed to set repo role for {repo}: {e}");
        // ConditionalCheckFailed (unknown repo) is a client error.
        StatusCode::BAD_REQUEST
    })?;

    Ok(StatusCode::OK)
}

/// Whether the team's repository `repo` is on now.
/// `None` when it can't be read.
async fn repo_is_on(state: &AppState, team: &str, repo: &str) -> Option<bool> {
    let out = state
        .dynamo
        .get_item()
        .table_name(&state.config.repos_table_name)
        .key("pk", attr_s(team))
        .key("sk", attr_s(&format!("REPO#{repo}")))
        .send()
        .await
        .ok()?;
    Some(
        out.item()
            .and_then(|i| i.get("enabled").and_then(|v| v.as_bool().ok()).copied())
            .unwrap_or(false),
    )
}

/// Whether the Free plan's repository limit is asked about this switch: only
/// for a repository known to be off. One that is on stays on, and a read
/// that failed lets the switch go on (our fault never refuses).
fn repo_limit_applies(this_on: Option<bool>) -> bool {
    this_on == Some(false)
}

/// A person's switch, on or off: `paused_by` goes, so a later move to Team
/// (`resume_repos`) never undoes what the person chose.
pub(crate) const REPO_ON_UPDATE: &str = "SET enabled = :e, ticket_source = :ts, repo_name = :rn, \
     onboard_status = :os, updated_at = :ua REMOVE paused_by";
pub(crate) const REPO_OFF_UPDATE: &str = "SET enabled = :e, updated_at = :ua REMOVE paused_by";

/// POST /api/repos/:owner/:name — update repo config.
pub async fn update_repo(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path((owner, name)): axum::extract::Path<(String, String)>,
    Json(body): Json<Value>,
) -> Result<axum::response::Response, StatusCode> {
    claims.require_role(3)?; // admin+
    let repo = format!("{owner}/{name}");
    validate_repo_name(&repo)?;
    let enabled = body["enabled"].as_bool().unwrap_or(true);
    let now = chrono::Utc::now().to_rfc3339();

    // The hosted Free plan's repositories (only while billing is enforced;
    // a repository already on stays on).
    if enabled
        && common::billing::gate::enforcing(&claims.team_id)
            .await
            .is_some()
    {
        let on = super::plan_gate::active_repos(&state, &claims.team_id).await;
        let this_on = repo_is_on(&state, &claims.team_id, &repo).await;
        if repo_limit_applies(this_on) {
            if let Some(refused) = super::plan_gate::repo_refusal(&claims.team_id, on).await {
                return Ok(refused);
            }
        }
    }

    if enabled {
        state
            .dynamo
            .update_item()
            .table_name(&state.config.repos_table_name)
            .key("pk", attr_s(&claims.team_id))
            .key("sk", attr_s(&format!("REPO#{repo}")))
            .update_expression(REPO_ON_UPDATE)
            .expression_attribute_values(":e", AttributeValue::Bool(true))
            .expression_attribute_values(":ts", attr_s("github"))
            .expression_attribute_values(":rn", attr_s(&repo))
            .expression_attribute_values(":os", attr_s("pending"))
            .expression_attribute_values(":ua", attr_s(&now))
            .send()
            .await
            .map_err(|e| {
                error!("Failed to update repo: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
    } else {
        state
            .dynamo
            .update_item()
            .table_name(&state.config.repos_table_name)
            .key("pk", attr_s(&claims.team_id))
            .key("sk", attr_s(&format!("REPO#{repo}")))
            .update_expression(REPO_OFF_UPDATE)
            .expression_attribute_values(":e", AttributeValue::Bool(false))
            .expression_attribute_values(":ua", attr_s(&now))
            .send()
            .await
            .map_err(|e| {
                error!("Failed to update repo: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
    }

    // A run that waited for this repository to be turned on goes on by
    // itself (`run_wake`).
    if enabled {
        super::run_wake::wake_team(
            &state,
            &claims.team_id,
            common::run_wake::Wake::Access,
            std::slice::from_ref(&repo),
            &format!("{repo} was turned on for runs"),
        )
        .await;
    }

    // When enabling a repo, trigger onboarding to generate voice, instructions, etc.
    if enabled {
        let installation_id = get_team_installation_id(&state, &claims.team_id).await?;

        // Fetch actual default branch from GitHub API
        let default_branch =
            match crate::auth::github_app::get_installation_token(&state, installation_id).await {
                Ok(token) => {
                    let url = format!("https://api.github.com/repos/{owner}/{name}");
                    match state
                        .http
                        .get(&url)
                        .header("Authorization", format!("Bearer {token}"))
                        .header("Accept", "application/vnd.github+json")
                        .header("User-Agent", "Coderhelm-bot")
                        .send()
                        .await
                    {
                        Ok(resp) => resp
                            .json::<Value>()
                            .await
                            .ok()
                            .and_then(|v| v["default_branch"].as_str().map(String::from))
                            .unwrap_or_else(|| "main".to_string()),
                        Err(_) => "main".to_string(),
                    }
                }
                Err(_) => "main".to_string(),
            };

        let message = WorkerMessage::Onboard(OnboardMessage {
            team_id: claims.team_id.clone(),
            installation_id,
            repos: vec![OnboardRepo {
                owner: owner.clone(),
                name: name.clone(),
                default_branch,
            }],
            ..Default::default()
        });

        if let Ok(body) = serde_json::to_string(&message) {
            let _ = state
                .sqs
                .send_message()
                .queue_url(&state.config.ticket_queue_url)
                .message_body(&body)
                .send()
                .await;
            info!(repo = %repo, "Dispatched onboarding for newly enabled repo");
        }

        // Trigger per-repo infrastructure analysis
        let per_repo_msg = WorkerMessage::InfraAnalyze(InfraAnalyzeMessage {
            team_id: claims.team_id.clone(),
            triggered_by: claims.display_name(),
            repo: Some(repo.clone()),
        });
        if let Ok(body) = serde_json::to_string(&per_repo_msg) {
            let now = chrono::Utc::now().to_rfc3339();
            let sk = format!("INFRA#REPO#{repo}");
            let _ = state
                .dynamo
                .put_item()
                .table_name(&state.config.infra_table_name)
                .item("pk", attr_s(&claims.team_id))
                .item("sk", attr_s(&sk))
                .item("status", attr_s("pending"))
                .item("has_infra", AttributeValue::Bool(false))
                .item("updated_at", attr_s(&now))
                .send()
                .await;
            let _ = state
                .sqs
                .send_message()
                .queue_url(&state.config.ticket_queue_url)
                .message_body(&body)
                .send()
                .await;
            info!(repo = %repo, "Dispatched per-repo infra analysis");
        }

        // Also trigger team-wide infrastructure analysis
        let infra_msg = WorkerMessage::InfraAnalyze(InfraAnalyzeMessage {
            team_id: claims.team_id.clone(),
            triggered_by: claims.display_name(),
            repo: None,
        });
        if let Ok(body) = serde_json::to_string(&infra_msg) {
            let now = chrono::Utc::now().to_rfc3339();
            let _ = state
                .dynamo
                .put_item()
                .table_name(&state.config.infra_table_name)
                .item("pk", attr_s(&claims.team_id))
                .item("sk", attr_s("INFRA#analysis"))
                .item("status", attr_s("pending"))
                .item("has_infra", AttributeValue::Bool(false))
                .item("updated_at", attr_s(&now))
                .send()
                .await;
            let _ = state
                .sqs
                .send_message()
                .queue_url(&state.config.ticket_queue_url)
                .message_body(&body)
                .send()
                .await;
            info!(repo = %repo, "Dispatched team-wide infra analysis");
        }
    } else {
        // When disabling a repo, remove its per-repo infra and refresh team-wide
        let sk = format!("INFRA#REPO#{repo}");
        let _ = state
            .dynamo
            .delete_item()
            .table_name(&state.config.infra_table_name)
            .key("pk", attr_s(&claims.team_id))
            .key("sk", attr_s(&sk))
            .send()
            .await;

        let infra_msg = WorkerMessage::InfraAnalyze(InfraAnalyzeMessage {
            team_id: claims.team_id.clone(),
            triggered_by: claims.display_name(),
            repo: None,
        });
        if let Ok(body) = serde_json::to_string(&infra_msg) {
            let now = chrono::Utc::now().to_rfc3339();
            let _ = state
                .dynamo
                .put_item()
                .table_name(&state.config.infra_table_name)
                .item("pk", attr_s(&claims.team_id))
                .item("sk", attr_s("INFRA#analysis"))
                .item("status", attr_s("pending"))
                .item("has_infra", AttributeValue::Bool(false))
                .item("updated_at", attr_s(&now))
                .send()
                .await;
            let _ = state
                .sqs
                .send_message()
                .queue_url(&state.config.ticket_queue_url)
                .message_body(&body)
                .send()
                .await;
            info!(repo = %repo, "Dispatched infra refresh after repo disable");
        }
    }

    Ok(StatusCode::OK.into_response())
}

/// DELETE /api/repos/:owner/:name — remove a repo from this team.
pub async fn delete_repo(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path((owner, name)): axum::extract::Path<(String, String)>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?; // admin+
    let repo = format!("{owner}/{name}");
    validate_repo_name(&repo)?;

    state
        .dynamo
        .delete_item()
        .table_name(&state.config.repos_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(&format!("REPO#{repo}")))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to delete repo: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    Ok(StatusCode::OK)
}

/// A whole-number counter on an analytics item (0 when absent).
fn n_attr(
    item: Option<&std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>>,
    key: &str,
) -> u64 {
    item.and_then(|i| i.get(key))
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<f64>().ok())
        .map(|f| f.max(0.0) as u64)
        .unwrap_or(0)
}

/// GET /api/stats — pre-computed analytics (O(1) read from analytics table).
pub async fn get_stats(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    // Read current month + all-time aggregates in parallel
    let now = chrono::Utc::now();
    let month_period = now.format("%Y-%m").to_string();

    let (month_result, alltime_result) = tokio::join!(
        state
            .dynamo
            .get_item()
            .table_name(&state.config.analytics_table_name)
            .key("team_id", attr_s(&claims.team_id))
            .key("period", attr_s(&month_period))
            .send(),
        state
            .dynamo
            .get_item()
            .table_name(&state.config.analytics_table_name)
            .key("team_id", attr_s(&claims.team_id))
            .key("period", attr_s("ALL_TIME"))
            .send()
    );

    let month = month_result.map_err(|e| {
        error!("Failed to read monthly stats: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    let alltime = alltime_result.map_err(|e| {
        error!("Failed to read all-time stats: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    let extract = |item: Option<
        &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
    >| {
        let total: u64 = item
            .and_then(|i| i.get("total_runs"))
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        let completed: u64 = item
            .and_then(|i| i.get("completed"))
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        let failed: u64 = item
            .and_then(|i| i.get("failed"))
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        let cost: f64 = item
            .and_then(|i| i.get("total_cost_usd"))
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0.0);
        let tokens_in: u64 = item
            .and_then(|i| i.get("total_tokens_in"))
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        let tokens_out: u64 = item
            .and_then(|i| i.get("total_tokens_out"))
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        let t = common::usage::UsageTotals::from_item(item);
        json!({
            "total_runs": total,
            "completed": completed,
            "failed": failed,
            "in_progress": total.saturating_sub(completed + failed),
            "total_cost_usd": cost,
            "total_tokens_in": tokens_in,
            "total_tokens_out": tokens_out,
            "cache_read_tokens": t.cache_read,
            "cache_write_tokens": t.cache_write,
            "total_tokens": t.total(),
            "cache_hit_rate": t.cache_hit_rate(),
            // Calls whose reply broke off, their output estimated, and calls
            // added later from the fallback queue (common::usage).
            "estimated_calls": n_attr(item, common::usage::ESTIMATED_CALLS),
            "recovered_calls": n_attr(item, common::usage::RECOVERED_CALLS),
        })
    };

    Ok(Json(json!({
        "month": extract(month.item()),
        "all_time": extract(alltime.item()),
    })))
}

/// GET /api/stats/history — last 6 months of analytics for charts.
pub async fn get_stats_history(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let now = chrono::Utc::now();
    // Build period keys for the last 6 months
    let periods: Vec<String> = (0..6)
        .map(|i| {
            let d = now - chrono::Duration::days(i * 30);
            d.format("%Y-%m").to_string()
        })
        .collect();

    // All 6 months are read together: they don't depend on each other.
    let (state, claims) = (&state, &claims);
    let results = futures::future::join_all(periods.iter().map(|period| async move {
        state
            .dynamo
            .get_item()
            .table_name(&state.config.analytics_table_name)
            .key("team_id", attr_s(&claims.team_id))
            .key("period", attr_s(period))
            .send()
            .await
            .map_err(|e| {
                error!("Failed to read stats for {period}: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            })
    }))
    .await;
    let mut months = Vec::new();
    for (period, result) in periods.iter().zip(results) {
        let result = result?;

        let item = result.item();
        let get_n = |key: &str| -> u64 {
            item.and_then(|i| i.get(key))
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse().ok())
                .unwrap_or(0)
        };
        let get_f = |key: &str| -> f64 {
            item.and_then(|i| i.get(key))
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse().ok())
                .unwrap_or(0.0)
        };
        months.push(json!({
            "period": period,
            "total_runs": get_n("total_runs"),
            "completed": get_n("completed"),
            "failed": get_n("failed"),
            "total_cost_usd": get_f("total_cost_usd"),
            "total_tokens_in": get_n("total_tokens_in"),
            "total_tokens_out": get_n("total_tokens_out"),
            "cache_read_tokens": get_n("cache_read_tokens"),
            "cache_write_tokens": get_n("cache_write_tokens"),
            "total_tokens": common::usage::UsageTotals::from_item(item).total(),
        }));
    }

    // Reverse so oldest is first (for chart x-axis)
    months.reverse();

    Ok(Json(json!({ "months": months })))
}

// ─── Notification preferences ───────────────────────────────────────

/// GET /api/notifications — get notification preferences for calling user.
pub async fn get_notification_prefs(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let sk = format!("NOTIFICATIONS#{}", claims.sub);
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(&sk))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch notification prefs: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let prefs = result
        .item()
        .map(NotificationPrefs::from_item)
        .unwrap_or_default();

    let mut out = json!(prefs);
    // The "Billing emails" switch is shown only where billing emails exist:
    // the hosted deployment, once billing is live (bounded, fails closed).
    out["billing_emails_shown"] = json!(common::billing::gate::enforced_here().await);
    Ok(Json(out))
}

/// PUT /api/notifications — update notification preferences.
pub async fn update_notification_prefs(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    let sk = format!("NOTIFICATIONS#{}", claims.sub);

    let stored = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(&sk))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch notification prefs: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let prefs = stored
        .item()
        .map(NotificationPrefs::from_item)
        .unwrap_or_default()
        .merged_with(&body);

    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", attr_s(&claims.team_id))
        .item("sk", attr_s(&sk))
        .item(
            "email_weekly_summary",
            attr_bool(prefs.email_weekly_summary),
        )
        .item("email_token_warning", attr_bool(prefs.email_token_warning))
        // Read by `common::billing::mail` before each billing email.
        .item("email_billing", attr_bool(prefs.email_billing))
        .item("updated_at", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to update notification prefs: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    Ok(StatusCode::OK)
}

// ─── Instructions ───────────────────────────────────────────────────

/// Look up the GitHub installation ID from the team's META record in the main table.
pub(crate) async fn get_team_installation_id(
    state: &AppState,
    team_id: &str,
) -> Result<u64, StatusCode> {
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s("META"))
        .projection_expression("github_install_id")
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch team META for installation_id: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    result
        .item()
        .and_then(|i| i.get("github_install_id"))
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .filter(|&id| id > 0)
        .ok_or_else(|| {
            warn!(team_id, "No github_install_id found for team");
            StatusCode::BAD_REQUEST
        })
}

fn attr_s(val: &str) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::S(val.to_string())
}

/// Force-delete a ticket lock (dashboard retry, start over and close).
pub(crate) async fn delete_ticket_lock(state: &AppState, team_id: &str, ticket_id: &str) {
    let sk = format!("TICKET_LOCK#{ticket_id}");
    let _ = state
        .dynamo
        .delete_item()
        .table_name(&state.config.teams_table_name)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(sk))
        .send()
        .await;
}

fn attr_bool(val: bool) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::Bool(val)
}

/// GET /api/instructions/global — get global custom instructions.
pub async fn get_global_instructions(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    get_instructions_inner(&state, &claims.team_id, "INSTRUCTIONS#GLOBAL").await
}

/// PUT /api/instructions/global — update global custom instructions.
pub async fn update_global_instructions(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?; // admin+
    let content = body["content"].as_str().unwrap_or("");
    update_instructions_inner(&state, &claims.team_id, "INSTRUCTIONS#GLOBAL", content).await
}

/// GET /api/instructions/repo/:owner/:name — get per-repo custom instructions.
pub async fn get_repo_instructions(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path((owner, name)): axum::extract::Path<(String, String)>,
) -> Result<Json<Value>, StatusCode> {
    let repo = format!("{owner}/{name}");
    validate_repo_name(&repo)?;
    let sk = format!("INSTRUCTIONS#REPO#{repo}");
    get_instructions_inner(&state, &claims.team_id, &sk).await
}

/// PUT /api/instructions/repo/:owner/:name — update per-repo custom instructions.
pub async fn update_repo_instructions(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path((owner, name)): axum::extract::Path<(String, String)>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?; // admin+
    let repo = format!("{owner}/{name}");
    validate_repo_name(&repo)?;
    let content = body["content"].as_str().unwrap_or("");
    let sk = format!("INSTRUCTIONS#REPO#{repo}");
    update_instructions_inner(&state, &claims.team_id, &sk, content).await
}

/// Validate repo path parameter to prevent DynamoDB key injection.
/// GET /api/repos/:owner/:name/codegen-env — the repository's public
/// codegen environment (admins). Its values are public by rule, so they are
/// shown as kept.
pub async fn get_codegen_env(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path((owner, name)): axum::extract::Path<(String, String)>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?; // admin+
    let repo = format!("{owner}/{name}");
    validate_repo_name(&repo)?;
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(&common::codegen_env::sk(&repo)))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to read the codegen environment for {repo}: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .item;
    let mut vars: Vec<(String, String)> = item
        .and_then(|i| i.get("env").and_then(|v| v.as_m().ok()).cloned())
        .map(|m| {
            m.into_iter()
                .filter_map(|(k, v)| v.as_s().ok().map(|s| (k, s.clone())))
                .collect()
        })
        .unwrap_or_default();
    vars.sort();
    Ok(Json(json!({
        "repo": repo,
        "vars": vars.iter().map(|(n, v)| json!({"name": n, "value": v})).collect::<Vec<_>>(),
    })))
}

/// The variables a codegen environment write carries, checked
/// ([`common::codegen_env::validate`]): public values only.
fn codegen_vars(body: &Value) -> Result<Vec<(String, String)>, String> {
    let vars: Vec<(String, String)> = body["vars"]
        .as_array()
        .ok_or("Send `vars`: a list of {name, value}.")?
        .iter()
        .map(|v| {
            (
                v["name"].as_str().unwrap_or("").trim().to_string(),
                v["value"].as_str().unwrap_or("").trim().to_string(),
            )
        })
        .filter(|(n, _)| !n.is_empty())
        .collect();
    common::codegen_env::validate(&vars)?;
    Ok(vars)
}

/// PUT /api/repos/:owner/:name/codegen-env — replace the repository's public
/// codegen environment (admins). Names or values that look like credentials
/// are refused with the reason; an empty list removes it.
pub async fn put_codegen_env(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path((owner, name)): axum::extract::Path<(String, String)>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let fail = |code: StatusCode, msg: &str| (code, Json(json!({ "error": msg })));
    // admin+
    let allowed = claims.require_role(3);
    allowed.map_err(|c| fail(c, "Only admins can change the codegen environment."))?;
    let repo = format!("{owner}/{name}");
    validate_repo_name(&repo).map_err(|c| fail(c, "Not a repository name."))?;
    let vars = codegen_vars(&body).map_err(|m| fail(StatusCode::BAD_REQUEST, &m))?;
    let key = common::codegen_env::sk(&repo);
    let res = if vars.is_empty() {
        state
            .dynamo
            .delete_item()
            .table_name(&state.config.settings_table_name)
            .key("pk", attr_s(&claims.team_id))
            .key("sk", attr_s(&key))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    } else {
        state
            .dynamo
            .put_item()
            .table_name(&state.config.settings_table_name)
            .item("pk", attr_s(&claims.team_id))
            .item("sk", attr_s(&key))
            .item(
                "env",
                AttributeValue::M(vars.iter().map(|(n, v)| (n.clone(), attr_s(v))).collect()),
            )
            .item("updated_at", attr_s(&chrono::Utc::now().to_rfc3339()))
            .item("updated_by", attr_s(&claims.email))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    };
    res.map_err(|e| {
        error!("Failed to write the codegen environment for {repo}: {e}");
        fail(StatusCode::INTERNAL_SERVER_ERROR, "Could not save.")
    })?;
    info!(repo, count = vars.len(), "Codegen environment saved");
    Ok(Json(json!({ "repo": repo, "count": vars.len() })))
}

fn validate_repo_name(repo: &str) -> Result<(), StatusCode> {
    if repo.is_empty()
        || repo.len() > 200
        || repo.contains("..")
        || repo.contains('\0')
        || !repo
            .chars()
            .all(|c| c.is_alphanumeric() || c == '-' || c == '_' || c == '.' || c == '/')
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(())
}

async fn get_instructions_inner(
    state: &AppState,
    team_id: &str,
    sk: &str,
) -> Result<Json<Value>, StatusCode> {
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(sk))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch instructions: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let content = common::instructions::content_of(result.item());
    Ok(Json(json!({ "content": content })))
}

/// One text setting saved (`common::instructions`, the same item Setup
/// writes).
async fn update_instructions_inner(
    state: &AppState,
    team_id: &str,
    sk: &str,
    content: &str,
) -> Result<StatusCode, StatusCode> {
    let item = common::instructions::item(team_id, sk, content, &chrono::Utc::now().to_rfc3339())
        .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .set_item(Some(item))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to update instructions: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    Ok(StatusCode::OK)
}

// ─── Must-rules ─────────────────────────────────────────────────────

const MAX_RULES_BYTES: usize = 10_240; // 10KB limit

/// GET /api/rules/global — get global must-rules.
pub async fn get_global_rules(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    get_rules_inner(&state, &claims.team_id, "RULES#GLOBAL").await
}

/// PUT /api/rules/global — update global must-rules.
pub async fn update_global_rules(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?; // admin+
    let rules = body["rules"].as_array().ok_or(StatusCode::BAD_REQUEST)?;
    update_rules_inner(&state, &claims.team_id, "RULES#GLOBAL", rules).await
}

/// GET /api/rules/repo/:owner/:name — get per-repo must-rules.
pub async fn get_repo_rules(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path((owner, name)): axum::extract::Path<(String, String)>,
) -> Result<Json<Value>, StatusCode> {
    let repo = format!("{owner}/{name}");
    validate_repo_name(&repo)?;
    let sk = format!("RULES#REPO#{repo}");
    get_rules_inner(&state, &claims.team_id, &sk).await
}

/// PUT /api/rules/repo/:owner/:name — update per-repo must-rules.
pub async fn update_repo_rules(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path((owner, name)): axum::extract::Path<(String, String)>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?; // admin+
    let repo = format!("{owner}/{name}");
    validate_repo_name(&repo)?;
    let rules = body["rules"].as_array().ok_or(StatusCode::BAD_REQUEST)?;
    let sk = format!("RULES#REPO#{repo}");
    update_rules_inner(&state, &claims.team_id, &sk, rules).await
}

async fn get_rules_inner(
    state: &AppState,
    team_id: &str,
    sk: &str,
) -> Result<Json<Value>, StatusCode> {
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(sk))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch rules: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let rules: Vec<String> = result
        .item()
        .and_then(|item| item.get("rules"))
        .and_then(|v| v.as_l().ok())
        .map(|list| list.iter().filter_map(|v| v.as_s().ok().cloned()).collect())
        .unwrap_or_default();

    Ok(Json(json!({ "rules": rules })))
}

async fn update_rules_inner(
    state: &AppState,
    team_id: &str,
    sk: &str,
    rules: &[Value],
) -> Result<StatusCode, StatusCode> {
    let rule_strings: Vec<String> = rules
        .iter()
        .filter_map(|v| v.as_str().map(|s| s.to_string()))
        .collect();

    let serialized = serde_json::to_string(&rule_strings).unwrap_or_default();
    if serialized.len() > MAX_RULES_BYTES {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }

    let rule_attrs: Vec<aws_sdk_dynamodb::types::AttributeValue> = rule_strings
        .iter()
        .map(|s| aws_sdk_dynamodb::types::AttributeValue::S(s.clone()))
        .collect();

    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", attr_s(team_id))
        .item("sk", attr_s(sk))
        .item(
            "rules",
            aws_sdk_dynamodb::types::AttributeValue::L(rule_attrs),
        )
        .item("updated_at", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to update rules: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    Ok(StatusCode::OK)
}

// ─── Voice settings ─────────────────────────────────────────────────

/// GET /api/voice/global — get global voice settings.
pub async fn get_global_voice(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    get_instructions_inner(&state, &claims.team_id, "VOICE#GLOBAL").await
}

/// PUT /api/voice/global — update global voice settings.
pub async fn update_global_voice(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?; // admin+
    let content = body["content"].as_str().unwrap_or("");
    update_instructions_inner(&state, &claims.team_id, "VOICE#GLOBAL", content).await
}

/// GET /api/voice/repo/:owner/:name — get voice/tone settings for a repo.
pub async fn get_repo_voice(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path((owner, name)): axum::extract::Path<(String, String)>,
) -> Result<Json<Value>, StatusCode> {
    let repo = format!("{owner}/{name}");
    validate_repo_name(&repo)?;
    let sk = format!("VOICE#REPO#{repo}");
    get_instructions_inner(&state, &claims.team_id, &sk).await
}

/// PUT /api/voice/repo/:owner/:name — update voice/tone settings for a repo.
pub async fn update_repo_voice(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path((owner, name)): axum::extract::Path<(String, String)>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?; // admin+
    let repo = format!("{owner}/{name}");
    validate_repo_name(&repo)?;
    let content = body["content"].as_str().unwrap_or("");
    let sk = format!("VOICE#REPO#{repo}");
    update_instructions_inner(&state, &claims.team_id, &sk, content).await
}

// ─── Agents context ─────────────────────────────────────────────────

/// GET /api/agents/global — get global agents context.
pub async fn get_global_agents(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    get_instructions_inner(&state, &claims.team_id, "AGENTS#GLOBAL").await
}

/// PUT /api/agents/global — update global agents context.
pub async fn update_global_agents(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?; // admin+
    let content = body["content"].as_str().unwrap_or("");
    update_instructions_inner(&state, &claims.team_id, "AGENTS#GLOBAL", content).await
}

/// GET /api/agents/repo/:owner/:name — get agents context for a repo.
pub async fn get_repo_agents(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path((owner, name)): axum::extract::Path<(String, String)>,
) -> Result<Json<Value>, StatusCode> {
    let repo = format!("{owner}/{name}");
    validate_repo_name(&repo)?;
    // The text, plus when and why CoderHelm last wrote it and whether it is
    // out of date (`common::agent_file`).
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(&common::agent_file::sk(&repo)))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch the agent file: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    Ok(Json(common::agent_file::view(result.item())))
}

/// PUT /api/agents/repo/:owner/:name — update agents context for a repo.
pub async fn update_repo_agents(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path((owner, name)): axum::extract::Path<(String, String)>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?; // admin+
    let repo = format!("{owner}/{name}");
    validate_repo_name(&repo)?;
    let content = body["content"].as_str().unwrap_or("");
    if content.len() > common::instructions::MAX_BYTES {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    // Saved as an edit: the sweep never replaces it by itself, it marks it
    // out of date instead (`common::agent_file`).
    common::agent_file::save_edit(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &repo,
        content,
        &claims.sub,
    )
    .await
    .map_err(|e| {
        error!("Failed to save the agent file: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    Ok(StatusCode::OK)
}

/// POST /api/repos/:owner/:name/regenerate — re-run onboard (voice + agents) for a repo.
pub async fn regenerate_repo(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Path((owner, name)): axum::extract::Path<(String, String)>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?; // admin+
    let repo = format!("{owner}/{name}");
    validate_repo_name(&repo)?;

    let parts: Vec<&str> = repo.splitn(2, '/').collect();
    if parts.len() != 2 {
        return Err(StatusCode::BAD_REQUEST);
    }

    let installation_id = get_team_installation_id(&state, &claims.team_id).await?;
    // The branch onboarding recorded for the repository; empty lets the
    // worker ask GitHub (a repository whose default branch isn't `main`).
    let default_branch = state
        .dynamo
        .get_item()
        .table_name(&state.config.repos_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(&format!("REPO#{repo}")))
        .projection_expression("default_branch")
        .send()
        .await
        .ok()
        .and_then(|o| o.item().cloned())
        .and_then(|i| i.get("default_branch").and_then(|v| v.as_s().ok()).cloned())
        .unwrap_or_default();

    let message = WorkerMessage::Onboard(OnboardMessage {
        team_id: claims.team_id.clone(),
        installation_id,
        repos: vec![OnboardRepo {
            owner: parts[0].to_string(),
            name: parts[1].to_string(),
            default_branch,
        }],
        reason: common::agent_file::Reason::Manual.as_str().to_string(),
        ..Default::default()
    });

    let body = serde_json::to_string(&message).map_err(|e| {
        error!("Failed to serialize onboard message: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(&body)
        .send()
        .await
        .map_err(|e| {
            error!("Failed to send regenerate message: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    info!(repo = %repo, "Dispatched regeneration to SQS");
    Ok(Json(json!({ "status": "regenerating" })))
}

/// GET /api/settings/budget — the team's monthly token limits.
pub async fn get_budget(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let limits = common::token_limits::load(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
    )
    .await
    .map_err(|e| {
        error!("Failed to fetch token limit: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    let mut body = budget_json(&limits);
    // The team's limits for one run (their defaults until set).
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(common::token_limits::SETTINGS_SK))
        .send()
        .await
        .ok();
    let run = common::run_limits::RunLimits::from_item(item.as_ref().and_then(|i| i.item()));
    body[common::run_limits::FIELD_RUN_TOKENS] = json!(run.run_tokens);
    body[common::run_limits::FIELD_DAY_TOKENS] = json!(run.day_tokens);
    body[common::run_limits::FIELD_STALE_DAYS] = json!(run.stale_days);
    Ok(Json(body))
}

/// The limits body: each of the three limits (0 = no limit). A team still on
/// the old single limit has `legacy: true` and its `max_tokens`; when that
/// limit counts new input + output only it is also shown as `max_new_tokens`,
/// which counts the same tokens.
pub fn budget_json(limits: &common::token_limits::TokenLimits) -> Value {
    use common::token_limits::LimitKind;
    let mut body = json!({
        "legacy": limits.legacy,
        "max_tokens": 0,
        "limit_counts_cache": false,
    });
    for kind in LimitKind::ALL {
        body[kind.field()] = json!(limits.get(kind).unwrap_or(0));
    }
    for l in &limits.limits {
        if let LimitKind::Legacy { counts_cache } = l.kind {
            body["max_tokens"] = json!(l.max);
            body["limit_counts_cache"] = json!(counts_cache);
            if !counts_cache {
                body[LimitKind::NewTokens.field()] = json!(l.max);
            }
        }
    }
    body
}

/// PUT /api/settings/budget — set the monthly token limits.
///
/// Body: `max_new_tokens`, `max_cache_read_tokens`, `max_cache_write_tokens`
/// (whole numbers; null or 0 = no limit). Saving them replaces the old single
/// limit. A body with only `max_tokens` (an older client) still sets the old
/// limit.
pub async fn update_budget(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?; // admin or owner
                             // The limits for one run: set, or back to their defaults with 0 or null.
    if common::run_limits::RunLimits::in_body(&body) {
        let mut set: Vec<(&str, u64)> = Vec::new();
        let mut unset: Vec<&str> = Vec::new();
        for field in [
            common::run_limits::FIELD_RUN_TOKENS,
            common::run_limits::FIELD_DAY_TOKENS,
            common::run_limits::FIELD_STALE_DAYS,
        ] {
            match body.get(field) {
                None => {}
                Some(Value::Null) => unset.push(field),
                Some(v) => match v.as_u64() {
                    Some(0) => unset.push(field),
                    Some(n) => set.push((field, n)),
                    None => return Err(StatusCode::BAD_REQUEST),
                },
            }
        }
        let mut expr = String::new();
        if !set.is_empty() {
            expr.push_str("SET ");
            expr.push_str(
                &set.iter()
                    .enumerate()
                    .map(|(i, (f, _))| format!("{f} = :v{i}"))
                    .collect::<Vec<_>>()
                    .join(", "),
            );
        }
        if !unset.is_empty() {
            if !expr.is_empty() {
                expr.push(' ');
            }
            expr.push_str("REMOVE ");
            expr.push_str(&unset.join(", "));
        }
        if !expr.is_empty() {
            let mut req = state
                .dynamo
                .update_item()
                .table_name(&state.config.settings_table_name)
                .key("pk", attr_s(&claims.team_id))
                .key("sk", attr_s(common::token_limits::SETTINGS_SK))
                .update_expression(expr);
            for (i, (_, n)) in set.iter().enumerate() {
                req = req.expression_attribute_values(
                    format!(":v{i}"),
                    aws_sdk_dynamodb::types::AttributeValue::N(n.to_string()),
                );
            }
            req.send().await.map_err(|e| {
                error!("Failed to update the run limits: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
        }
        // A body with only these: the monthly limits are left as they are.
        let monthly = common::token_limits::LimitKind::ALL
            .iter()
            .any(|k| body.get(k.field()).is_some())
            || body.get("max_tokens").is_some();
        if !monthly {
            return Ok(StatusCode::OK);
        }
    }
    let parsed = common::token_limits::parse_new_limits(&body).map_err(|bad| {
        warn!(field = bad.0, "Rejected token limit: not a whole number");
        StatusCode::BAD_REQUEST
    })?;
    if let Some(limits) = parsed {
        common::token_limits::write_new_limits(
            &state.dynamo,
            &state.config.settings_table_name,
            &claims.team_id,
            &limits,
        )
        .await
        .map_err(|e| {
            error!("Failed to update token limits: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
        // Knowledge sources the limit stopped look for room now.
        super::knowledge_sources::resume_budget_stopped(&state, &claims.team_id).await;
        wake_after_limit(&state, &claims.team_id).await;
        return Ok(StatusCode::OK);
    }

    let max_tokens = body["max_tokens"].as_u64().unwrap_or(0);
    // An update, not a put: keeps the item's other settings (counts_cache).
    state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(common::token_limits::SETTINGS_SK))
        .update_expression("SET max_tokens = :m")
        .expression_attribute_values(
            ":m",
            aws_sdk_dynamodb::types::AttributeValue::N(max_tokens.to_string()),
        )
        .send()
        .await
        .map_err(|e| {
            error!("Failed to update token limit: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    super::knowledge_sources::resume_budget_stopped(&state, &claims.team_id).await;
    wake_after_limit(&state, &claims.team_id).await;

    Ok(StatusCode::OK)
}

/// The limits were saved: when they now allow runs, the runs that waited
/// for the limit go on by themselves (`run_wake`). Runs paused on the token
/// limit are resumed in place by the worker's limit wake, runs half way
/// first: the sweep is sent now rather than at its next 15-minute tick.
async fn wake_after_limit(state: &AppState, team_id: &str) {
    if super::github_webhook::check_run_budget(state, team_id)
        .await
        .is_none()
    {
        if let Err(e) = state
            .sqs
            .send_message()
            .queue_url(&state.config.ticket_queue_url)
            .message_body(serde_json::json!({ "type": "self_heal_sweep" }).to_string())
            .send()
            .await
        {
            warn!(team_id, error = %e, "The limit's wake couldn't be sent; the 15-minute sweep starts the paused runs");
        }
        super::run_wake::wake_team(
            state,
            team_id,
            common::run_wake::Wake::Limit,
            &[],
            "the team's usage limit allowed runs again",
        )
        .await;
    }
}

/// GET /api/usage — token usage for the current month + configured limits.
#[utoipa::path(
    get,
    path = "/api/usage",
    tag = "Usage",
    operation_id = "getUsage",
    summary = "Get this month's usage",
    description = "Returns the tokens the team used this calendar month (UTC), split into new \
        input, output, cache reads and cache writes, per feature, and against each limit the team \
        set. When a limit is reached, endpoints that start work answer `429` with \
        `token_limit_reached` until the month turns or an admin raises it.",
    responses(
        (status = 200, description = "This month's usage.", body = Usage),
    ),
    security(("api_key" = ["view"])),
)]
pub async fn get_usage(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Usage>, StatusCode> {
    let month = chrono::Utc::now().format("%Y-%m").to_string();

    let (analytics_result, limit_result) = tokio::join!(
        state
            .dynamo
            .get_item()
            .table_name(&state.config.analytics_table_name)
            .key("team_id", attr_s(&claims.team_id))
            .key("period", attr_s(&month))
            .send(),
        common::token_limits::load(
            &state.dynamo,
            &state.config.settings_table_name,
            &claims.team_id,
        )
    );

    let analytics = analytics_result.map_err(|e| {
        error!("Failed to read analytics: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    let limits = limit_result.map_err(|e| {
        error!("Failed to read token limit: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    Ok(Json(usage_body(&month, analytics.item(), &limits)))
}

/// The usage body: tokens only (no money). `total_tokens` is all four parts.
/// `limits` lists each set limit with what it counts this month (`kind`:
/// `new_tokens` = new input + output, `cache_read`, `cache_write`, or
/// `all_tokens` for an old single limit that counts cache too).
/// `max_tokens` / `counted_tokens` / `limit_counts_cache` describe the old
/// single limit for older clients (0 / new input + output once the new limits
/// are saved).
/// The Forge trigger fields a registration may carry: the required ones
/// must be Forge web triggers; the optional ones empty or Forge web
/// triggers. Answers the first field that isn't (pure; tested).
pub fn forge_triggers_ok(body: &Value) -> Result<(), &'static str> {
    const REQUIRED: [&str; 2] = ["list_projects_url", "create_ticket_url"];
    const OPTIONAL: [&str; 4] = [
        "add_comment_url",
        "publish_release_url",
        "get_issues_url",
        common::live::jira_app::CONFLUENCE_TRIGGER_FIELD,
    ];
    let get = |k: &str| body.get(k).and_then(|v| v.as_str()).unwrap_or("").trim();
    for k in REQUIRED {
        if !super::hybrid_jira::callable(get(k)) {
            return Err(k);
        }
    }
    for k in OPTIONAL {
        let v = get(k);
        if !v.is_empty() && !super::hybrid_jira::callable(v) {
            return Err(k);
        }
    }
    Ok(())
}

#[cfg(test)]
pub fn usage_json(
    month: &str,
    analytics: Option<&std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>>,
    limits: &common::token_limits::TokenLimits,
) -> Value {
    serde_json::to_value(usage_body(month, analytics, limits)).unwrap_or_default()
}

/// One feature's share of the month's tokens.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct UsageFeature {
    /// The feature, such as `run`, `review`, `feedback` or `log_analysis`.
    #[schema(example = "review")]
    pub feature: String,
    /// The feature's name as people see it.
    #[schema(example = "PR reviews")]
    pub label: String,
    /// All four parts together.
    #[schema(example = 2410022)]
    pub total_tokens: u64,
    /// New input tokens (not from the cache).
    #[schema(example = 301200)]
    pub tokens_in: u64,
    /// Tokens read from the prompt cache.
    #[schema(example = 1900410)]
    pub cache_read_tokens: u64,
    /// Tokens written to the prompt cache.
    #[schema(example = 151002)]
    pub cache_write_tokens: u64,
    /// Output tokens.
    #[schema(example = 57410)]
    pub tokens_out: u64,
}

/// One model's share of the month's tokens.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct UsageModel {
    /// The model, without a provider prefix or date, such as `claude-opus-5-6`.
    #[schema(example = "claude-opus-5-6")]
    pub model: String,
    /// All four parts together.
    #[schema(example = 15120400)]
    pub total_tokens: u64,
    /// New input tokens (not from the cache).
    #[schema(example = 2400100)]
    pub tokens_in: u64,
    /// Tokens read from the prompt cache.
    #[schema(example = 11020300)]
    pub cache_read_tokens: u64,
    /// Tokens written to the prompt cache.
    #[schema(example = 700000)]
    pub cache_write_tokens: u64,
    /// Output tokens.
    #[schema(example = 1000000)]
    pub tokens_out: u64,
    /// Model calls counted.
    #[schema(example = 412)]
    pub calls: u64,
    /// Cache reads divided by all input, from 0 to 1.
    #[schema(example = 0.78)]
    pub cache_hit_rate: f64,
}

/// One limit the team set, and what it counts this month.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct UsageLimit {
    /// What it counts: `new_tokens` (new input and output), `cache_read`,
    /// `cache_write`, or `all_tokens` (an older single limit that counts cache too).
    #[schema(example = "new_tokens")]
    pub kind: String,
    /// The limit.
    #[schema(example = 20000000)]
    pub max: u64,
    /// What it counts so far this month.
    #[schema(example = 4310227)]
    pub used: u64,
    /// The warning level it has crossed: 0, 80, 95 or 100 (percent). The
    /// dashboard warns admins at 80 and 95, once each a month.
    #[schema(example = 80)]
    pub warn_level: u8,
    /// When it runs out at this month's pace (RFC 3339), when that falls
    /// before the month turns. Null otherwise.
    #[schema(example = "2026-11-26T14:00:00+00:00")]
    pub projected_at: Option<String>,
}

/// The team's token usage this month.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct Usage {
    /// The month, `YYYY-MM` (UTC).
    #[schema(example = "2026-10")]
    pub month: String,
    /// All tokens: new input, cache reads, cache writes and output.
    #[schema(example = 18233019)]
    pub total_tokens: u64,
    /// New input tokens (not from the cache).
    #[schema(example = 3011022)]
    pub tokens_in: u64,
    /// Tokens read from the prompt cache.
    #[schema(example = 13100400)]
    pub cache_read_tokens: u64,
    /// Tokens written to the prompt cache.
    #[schema(example = 822392)]
    pub cache_write_tokens: u64,
    /// Output tokens.
    #[schema(example = 1299205)]
    pub tokens_out: u64,
    /// New input plus output: what the `new_tokens` limit counts.
    #[schema(example = 4310227)]
    pub new_tokens: u64,
    /// Cache reads divided by all input, from 0 to 1.
    #[schema(example = 0.77)]
    pub cache_hit_rate: f64,
    /// Each limit that is set, in display order. Empty when none is.
    pub limits: Vec<UsageLimit>,
    /// True when the limits were read from the older single-limit setting.
    #[schema(example = false)]
    pub limits_legacy: bool,
    /// What the older single limit counts (kept for older clients).
    #[schema(example = 4310227)]
    pub counted_tokens: u64,
    /// Whether the older single limit counts cache tokens (kept for older clients).
    #[schema(example = false)]
    pub limit_counts_cache: bool,
    /// Usage per feature.
    pub features: Vec<UsageFeature>,
    /// Usage per model, most tokens first.
    pub models: Vec<UsageModel>,
    /// Runs started this month.
    #[schema(example = 37)]
    pub total_runs: u64,
    /// The older single limit, 0 when it isn't used (kept for older clients).
    #[schema(example = 0)]
    pub max_tokens: u64,
}

/// The usage body as a type (see [`usage_json`]).
pub fn usage_body(
    month: &str,
    analytics: Option<&std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>>,
    limits: &common::token_limits::TokenLimits,
) -> Usage {
    use common::token_limits::LimitKind;
    let t = common::usage::UsageTotals::from_item(analytics);
    let features: Vec<UsageFeature> = common::usage::feature_totals(analytics)
        .into_iter()
        .map(|(f, ft)| UsageFeature {
            label: common::usage::feature::label(&f),
            feature: f,
            total_tokens: ft.total(),
            tokens_in: ft.tokens_in_uncached,
            cache_read_tokens: ft.cache_read,
            cache_write_tokens: ft.cache_write,
            tokens_out: ft.tokens_out,
        })
        .collect();
    let mut models: Vec<UsageModel> = analytics
        .map(|i| common::usage::slices(i, "model"))
        .unwrap_or_default()
        .into_iter()
        .map(|(model, m)| UsageModel {
            model,
            total_tokens: m.total(),
            tokens_in: m.tokens_in,
            cache_read_tokens: m.cache_read,
            cache_write_tokens: m.cache_write,
            tokens_out: m.tokens_out,
            calls: m.calls,
            cache_hit_rate: m.cache_hit_share().unwrap_or(0.0),
        })
        .collect();
    models.sort_by(|a, b| {
        b.total_tokens
            .cmp(&a.total_tokens)
            .then(a.model.cmp(&b.model))
    });
    let uses = limits.uses(&t);
    // The pace is this month's: a past month has no day left to run out.
    let now = chrono::Utc::now();
    let this_month = now.format("%Y-%m").to_string() == month;
    let limit_rows: Vec<UsageLimit> = uses
        .iter()
        .map(|u| UsageLimit {
            kind: u.kind.key().to_string(),
            max: u.max,
            used: u.used,
            warn_level: common::token_limits::warning_level(u).unwrap_or(0),
            projected_at: this_month
                .then(|| common::token_room::projected_out(u.used, u.max, now))
                .flatten()
                .map(|t| t.to_rfc3339()),
        })
        .collect();
    let (max_tokens, counted, counts_cache) = uses
        .iter()
        .find_map(|u| match u.kind {
            LimitKind::Legacy { counts_cache } => Some((u.max, u.used, counts_cache)),
            _ => None,
        })
        .unwrap_or((0, t.uncached_total(), false));
    Usage {
        month: month.to_string(),
        total_tokens: t.total(),
        tokens_in: t.tokens_in_uncached,
        cache_read_tokens: t.cache_read,
        cache_write_tokens: t.cache_write,
        tokens_out: t.tokens_out,
        new_tokens: t.uncached_total(),
        cache_hit_rate: t.cache_hit_rate(),
        limits: limit_rows,
        limits_legacy: limits.legacy,
        counted_tokens: counted,
        limit_counts_cache: counts_cache,
        features,
        models,
        total_runs: analytics
            .and_then(|i| i.get("total_runs"))
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<u64>().ok())
            .unwrap_or(0),
        max_tokens,
    }
}

/// GET /api/settings/workflow — get workflow preferences.
pub async fn get_workflow_settings(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s("SETTINGS#WORKFLOW"))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch workflow settings: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let commit_openspec = result
        .item()
        .and_then(|i| i.get("commit_openspec"))
        .and_then(|v| v.as_bool().ok())
        .copied()
        .unwrap_or(false); // default: off

    let default_destination = result
        .item()
        .and_then(|i| i.get("default_destination"))
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_else(|| "github".to_string());

    let allow_plan_log_analyzer = result
        .item()
        .and_then(|i| i.get("allow_plan_log_analyzer"))
        .and_then(|v| v.as_bool().ok())
        .copied()
        .unwrap_or(false); // default: off

    Ok(Json(json!({
        "commit_openspec": commit_openspec,
        "default_destination": default_destination,
        "allow_plan_log_analyzer": allow_plan_log_analyzer,
    })))
}

/// PUT /api/settings/workflow — update workflow preferences.
pub async fn update_workflow_settings(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?; // admin+
    let commit_openspec = body["commit_openspec"].as_bool().unwrap_or(false);
    let default_destination = body["default_destination"]
        .as_str()
        .filter(|d| *d == "github" || *d == "jira")
        .unwrap_or("github");
    let allow_plan_log_analyzer = body["allow_plan_log_analyzer"].as_bool().unwrap_or(false);

    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", attr_s(&claims.team_id))
        .item("sk", attr_s("SETTINGS#WORKFLOW"))
        .item(
            "commit_openspec",
            aws_sdk_dynamodb::types::AttributeValue::Bool(commit_openspec),
        )
        .item("default_destination", attr_s(default_destination))
        .item(
            "allow_plan_log_analyzer",
            aws_sdk_dynamodb::types::AttributeValue::Bool(allow_plan_log_analyzer),
        )
        .send()
        .await
        .map_err(|e| {
            error!("Failed to update workflow settings: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    Ok(StatusCode::OK)
}

/// The git conventions as the dashboard shows them: the team's templates
/// (empty = default), the defaults and the tokens a template may use.
fn git_conventions_json(c: &common::git_conventions::GitConventions) -> Value {
    use common::git_conventions as gc;
    json!({
        "branch": c.branch.clone().unwrap_or_default(),
        "commit": c.commit.clone().unwrap_or_default(),
        "pr_title": c.pr_title.clone().unwrap_or_default(),
        "defaults": {
            "branch": gc::DEFAULT_BRANCH,
            "commit": gc::DEFAULT_COMMIT,
            "pr_title": gc::DEFAULT_PR_TITLE,
        },
        "tokens": gc::TOKENS,
    })
}

/// GET /api/settings/git-conventions — the team's branch, commit and PR
/// title templates.
pub async fn get_git_conventions(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(common::git_conventions::SETTINGS_SK))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch git conventions: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let c = result
        .item()
        .map(common::git_conventions::GitConventions::from_item)
        .unwrap_or_default();
    Ok(Json(git_conventions_json(&c)))
}

/// The templates from a PUT body, each validated. An error names the field
/// and what to change.
fn parse_git_conventions(
    body: &Value,
) -> Result<common::git_conventions::GitConventions, (&'static str, String)> {
    use common::git_conventions::{validate, GitConventions, Kind};
    let field =
        |name: &'static str, kind: Kind| -> Result<Option<String>, (&'static str, String)> {
            let v = body[name].as_str().unwrap_or("").trim();
            validate(kind, v).map_err(|e| (name, e))?;
            Ok((!v.is_empty()).then(|| v.to_string()))
        };
    Ok(GitConventions {
        branch: field("branch", Kind::Branch)?,
        commit: field("commit", Kind::Commit)?,
        pr_title: field("pr_title", Kind::PrTitle)?,
    })
}

/// PUT /api/settings/git-conventions — save the templates. An empty field
/// keeps CoderHelm's default; an invalid one is refused with the reason.
pub async fn update_git_conventions(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    // admin+
    if let Err(s) = claims.require_role(3) {
        return Err((s, Json(json!({ "error": "Only admins can change this." }))));
    }
    let c = parse_git_conventions(&body).map_err(|(field, error)| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": error, "field": field })),
        )
    })?;
    let put = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .set_item(Some(
            c.to_item(&claims.team_id, &chrono::Utc::now().to_rfc3339()),
        ));
    put.send().await.map_err(|e| {
        error!("Failed to save git conventions: {e}");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "Could not save. Try again." })),
        )
    })?;
    Ok(Json(git_conventions_json(&c)))
}

/// GET /api/settings/model-provider — get model provider configuration.
pub async fn get_model_provider(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?; // admin+
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s("SETTINGS#MODEL_PROVIDER"))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch model provider settings: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let Some(item) = result.item() else {
        return Ok(Json(json!({
            "provider": "anthropic",
            "api_key_masked": null,
            "primary_model": null,
            "heavy_model": null,
            "plan_model": null,
            "plan_model_default": common::plan_model::BEST,
            "roles": model_roles(&Default::default()),
            "deployment_provider": deployment_provider(),
        })));
    };

    let provider = item
        .get("provider")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_else(|| "anthropic".to_string());

    let api_key_masked = item.get("api_key").and_then(|v| v.as_s().ok()).map(|key| {
        if key.len() > 4 {
            format!("sk-ant-...{}", &key[key.len() - 4..])
        } else {
            "****".to_string()
        }
    });

    // A role nobody picked follows the recommended model; when the team's
    // key refuses it, the one before it runs (checked here, recorded on the
    // row, so runs and this page agree).
    let mut item = item.clone();
    if !common::model_provider::is_bedrock() {
        if let Some(key) = item.get("api_key").and_then(|v| v.as_s().ok()).cloned() {
            refresh_refused(&state, &claims.team_id, &mut item, &key).await;
        }
    }
    let item = &item;

    // A retired saved id is shown as the model that now runs in its place,
    // with the old id, so the page can say it changed.
    let saved = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
    let picked: Vec<String> = common::team_models::choices(item).into_keys().collect();
    let retired: Vec<String> = [common::team_models::PRIMARY, common::team_models::HEAVY]
        .into_iter()
        .filter(|r| picked.iter().any(|p| p == r))
        .filter_map(saved)
        .filter(|m| common::model_ids::is_retired(m))
        .collect();
    let roles = model_roles(item);
    let shown = |role: &str| roles[role]["shown"].clone();

    Ok(Json(json!({
        "provider": provider,
        "api_key_masked": api_key_masked,
        "primary_model": shown(common::team_models::PRIMARY),
        "heavy_model": shown(common::team_models::HEAVY),
        "review_model_route": review_model_route(saved("review_model_route").as_deref()),
        // The planning model: null when nobody picked one (the plan then
        // runs on `plan_model_default`, the recommended model).
        "plan_model": shown(common::team_models::PLAN),
        "plan_model_default": common::plan_model::BEST,
        "roles": roles,
        "retired_models": retired,
        "deployment_provider": deployment_provider(),
    })))
}

/// Each role as Settings, AI models shows it: `shown` (the model in the
/// select: the picked one, or the recommended one; null for a planning
/// model nobody picked), `runs` (what calls run on), `recommended`,
/// `follows_default`, `chosen` (who picked it and when; `how` is `earlier`
/// for a pick made before picks were recorded) and `refused` (the
/// recommended model the team's key refused, `runs` being the one before).
fn model_roles(item: &common::team_models::Item) -> Value {
    use common::team_models as tm;
    let mut out = serde_json::Map::new();
    for role in tm::ROLES {
        let r = tm::resolve(Some(item), role);
        let shown = match (&r.chosen, role) {
            (Some(_), _) => json!(r.model),
            (None, tm::PLAN) => Value::Null,
            (None, _) => json!(tm::default_of(role)),
        };
        out.insert(
            role.to_string(),
            json!({
                "shown": shown,
                "runs": r.model,
                "recommended": tm::default_of(role),
                "follows_default": r.follows_default(),
                "chosen": r.chosen,
                "refused": r.refused,
            }),
        );
    }
    Value::Object(out)
}

/// Whether the key can use `model` (Models API, one quick try): `Some(true)`
/// when it can't, `Some(false)` when it can, `None` when Anthropic didn't
/// say (an outage keeps what was recorded).
async fn key_refuses(http: &reqwest::Client, key: &str, model: &str) -> Option<bool> {
    let r = http
        .get(format!("https://api.anthropic.com/v1/models/{model}"))
        .header("x-api-key", key)
        .header("anthropic-version", "2023-06-01")
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await
        .ok()?;
    let s = r.status().as_u16();
    if (200..300).contains(&s) {
        Some(false)
    } else if matches!(s, 400 | 403 | 404) {
        Some(true)
    } else {
        None
    }
}

/// Checks the recommended model of every role nobody picked against the
/// team's key, and records what changed on the row (`models_refused`).
async fn refresh_refused(
    state: &AppState,
    team: &str,
    item: &mut common::team_models::Item,
    key: &str,
) {
    use common::team_models as tm;
    let http = reqwest::Client::new();
    let before = tm::refused(item);
    let now = chrono::Utc::now().to_rfc3339();
    let mut asked: Vec<&str> = Vec::new();
    for role in tm::ROLES {
        let d = tm::default_of(role);
        if !tm::resolve(Some(item), role).follows_default() || asked.contains(&d) {
            continue;
        }
        asked.push(d);
        if let Some(refused) = key_refuses(&http, key, d).await {
            tm::set_refused(item, d, refused, &now);
        }
    }
    if tm::refused(item) == before {
        return;
    }
    if let Some(v) = item.get("models_refused").cloned() {
        if let Err(e) = state
            .dynamo
            .update_item()
            .table_name(&state.config.settings_table_name)
            .key("pk", attr_s(team))
            .key("sk", attr_s("SETTINGS#MODEL_PROVIDER"))
            .update_expression("SET models_refused = :r")
            .expression_attribute_values(":r", v)
            .send()
            .await
        {
            warn!(error = %e, "What the key refused wasn't recorded; the next read checks again");
        }
    }
}

/// Which model writes the team's reviews: "measured_light" (the default:
/// the review written on the lighter measured model, its critic on the
/// strongest; see the worker's `ReviewRoute`) or "strongest" (a team that
/// keeps every review on the strongest model). Anything else reads as the
/// default.
fn review_model_route(v: Option<&str>) -> &'static str {
    match v.map(str::trim) {
        Some("strongest") => "strongest",
        _ => "measured_light",
    }
}

/// The route a save keeps: the one in the request when it names one (an
/// unknown name is refused), else the one saved before, so a client that
/// doesn't know the field never resets it.
fn review_route_to_save(body: &Value, saved: Option<&str>) -> Result<&'static str, StatusCode> {
    match body.get("review_model_route").and_then(|v| v.as_str()) {
        Some("strongest") => Ok("strongest"),
        Some("measured_light") => Ok("measured_light"),
        Some(_) => Err(StatusCode::BAD_REQUEST),
        None => Ok(review_model_route(saved)),
    }
}

#[cfg(test)]
mod review_route_tests {
    use super::*;

    #[test]
    fn the_review_route_is_measured_light_unless_a_team_picks_the_strongest() {
        assert_eq!(review_model_route(None), "measured_light");
        assert_eq!(review_model_route(Some("sonnet")), "measured_light");
        assert_eq!(review_model_route(Some("strongest")), "strongest");
        // A save without the field keeps what was saved.
        let none = json!({"primary_model": "claude-sonnet-5-6"});
        assert_eq!(review_route_to_save(&none, None), Ok("measured_light"));
        assert_eq!(
            review_route_to_save(&none, Some("measured_light")),
            Ok("measured_light")
        );
        // A save with it sets it; an unknown name is refused.
        let light = json!({"review_model_route": "measured_light"});
        assert_eq!(review_route_to_save(&light, None), Ok("measured_light"));
        let back = json!({"review_model_route": "strongest"});
        assert_eq!(
            review_route_to_save(&back, Some("measured_light")),
            Ok("strongest")
        );
        let bad = json!({"review_model_route": "haiku"});
        assert_eq!(
            review_route_to_save(&bad, None),
            Err(StatusCode::BAD_REQUEST)
        );
    }
}

/// How this deployment calls Claude: "bedrock" (its own AWS account, no team
/// key needed) or "anthropic" (each team's key).
fn deployment_provider() -> &'static str {
    if common::model_provider::is_bedrock() {
        "bedrock"
    } else {
        "anthropic"
    }
}

/// PUT /api/settings/model-provider — configure Anthropic API key and models.
pub async fn update_model_provider(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?; // admin+
    let provider = "anthropic";

    let api_key_from_body = body["api_key"].as_str().map(|s| s.to_string());
    let primary_model = body["primary_model"]
        .as_str()
        .ok_or(StatusCode::BAD_REQUEST)?;
    let heavy_model = body["heavy_model"]
        .as_str()
        .ok_or(StatusCode::BAD_REQUEST)?;

    // What a team may pick is the release's manifest (common::model_ids).
    if !common::model_ids::is_selectable(primary_model)
        || !common::model_ids::is_selectable(heavy_model)
    {
        return Err(StatusCode::BAD_REQUEST);
    }

    let existing = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s("SETTINGS#MODEL_PROVIDER"))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch existing model provider: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let saved = |k: &str| {
        existing
            .item()
            .and_then(|item| item.get(k))
            .and_then(|v| v.as_s().ok())
            .cloned()
    };
    let review_route = review_route_to_save(&body, saved("review_model_route").as_deref())?;
    let plan_model = plan_model_to_save(&body, saved("plan_model").as_deref())?;

    // The row this save writes. The form sends every role; only a role a
    // person changed counts as their pick (`common::team_models`), and one
    // set to the recommended model follows it from now on.
    use common::team_models as tm;
    let now = chrono::Utc::now().to_rfc3339();
    let mut row: tm::Item = [
        ("pk", claims.team_id.as_str()),
        ("sk", "SETTINGS#MODEL_PROVIDER"),
        ("provider", provider),
        ("primary_model", primary_model),
        ("heavy_model", heavy_model),
        ("review_model_route", review_route),
        ("plan_model", plan_model.as_str()),
        ("updated_at", now.as_str()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), attr_s(v)))
    .collect();
    tm::record(&mut row, existing.item(), &claims.email, &now);
    if let Some(r) = existing.item().and_then(|i| i.get("models_refused")) {
        row.insert("models_refused".into(), r.clone());
    }

    // On Bedrock the install's own role calls the model: only the model
    // choices are saved, with no key to check.
    if common::model_provider::is_bedrock() {
        state
            .dynamo
            .put_item()
            .table_name(&state.config.settings_table_name)
            .set_item(Some(row))
            .send()
            .await
            .map_err(|e| {
                error!("Failed to save model provider settings: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
        return Ok(Json(json!({ "status": "ok", "provider": "bedrock" })));
    }

    // If no new key provided, try to reuse existing one
    let api_key = match api_key_from_body {
        Some(key) => key,
        None => saved("api_key").ok_or(StatusCode::BAD_REQUEST)?,
    };

    // Validate the key against every model the team's settings call (the
    // primary, the heavy and, on the measured review route, the lighter
    // measured model) via the Models API: no generation, so it works the
    // same for thinking and non-thinking models. A transient failure (5xx,
    // 408, 429, 529) is retried and, if it lasts, reported as the service
    // being unavailable, not as a bad key.
    let client = reqwest::Client::new();
    // A role that follows the recommended model runs on the one before it
    // while this key can't use it: checked first, said as a warning.
    let mut fell_back = Vec::new();
    let mut asked: Vec<&str> = Vec::new();
    for role in tm::ROLES {
        let d = tm::default_of(role);
        if !tm::resolve(Some(&row), role).follows_default() || asked.contains(&d) {
            continue;
        }
        asked.push(d);
        if let Some(refused) = key_refuses(&client, &api_key, d).await {
            tm::set_refused(&mut row, d, refused, &now);
        }
    }
    for role in tm::ROLES {
        let r = tm::resolve(Some(&row), role);
        if let Some(d) = r.refused {
            fell_back.push(KeyWarning {
                message: format!(
                    "This key can't use {d}, so {} runs instead until it can.",
                    r.model
                ),
                model: d,
                used_by: match role {
                    tm::PRIMARY => PRIMARY_USE,
                    tm::HEAVY => HEAVY_USE,
                    _ => PLAN_USE,
                },
            });
        }
    }
    let runs = |role: &str| tm::resolve(Some(&row), role).model;
    let models = with_planning(
        models_in_use(&runs(tm::PRIMARY), &runs(tm::HEAVY), review_route),
        &runs(tm::PLAN),
    );
    let checked = check_key(&models, |model: String| {
        let client = client.clone();
        let api_key = api_key.clone();
        async move {
            let url = format!("https://api.anthropic.com/v1/models/{model}");
            common::model_retry::send(
                || {
                    client
                        .get(&url)
                        .header("x-api-key", &api_key)
                        .header("anthropic-version", "2023-06-01")
                },
                &common::model_retry::INTERACTIVE_BACKOFF_SECS,
                "validate_key",
            )
            .await
            .map(|r| r.status)
            .map_err(|e| e.to_string())
        }
    })
    .await;
    let warnings = match checked {
        KeyCheck::Saved { mut warnings } => {
            warnings.extend(fell_back);
            warnings
        }
        KeyCheck::Unreachable(e) => {
            error!("Anthropic validation request failed: {e}");
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
        KeyCheck::Unavailable(status) => {
            error!(status, "Anthropic unavailable while validating a key");
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        KeyCheck::Refused { model, status } => {
            return Ok(Json(json!({
                "error": key_refusal(&model, status),
                "model": model,
            })));
        }
    };

    // On hosted the key is sealed too; the plain field stays for one release
    // (`common::model_key_seal`).
    row.insert("api_key".into(), attr_s(&api_key));
    for (k, v) in common::model_key_seal::fields_for_save(&claims.team_id, &api_key, &now).await {
        row.insert(k.to_string(), attr_s(&v));
    }
    let put = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .set_item(Some(row));
    put.send().await.map_err(|e| {
        error!("Failed to save model provider settings: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    // Runs that waited for a key start within a minute (hosted, while
    // billing is enforced: no run waits on a key otherwise).
    if common::billing::gate::enforced_here().await {
        if let Some(rt) = common::billing::runtime() {
            if let Err(e) = rt.effects().wake_plan_waiters(&claims.team_id).await {
                warn!(team_id = %claims.team_id, error = %e, "Runs waiting for a key not woken; the sweep will");
            }
        }
    }

    Ok(Json(
        json!({ "status": "ok", "provider": "anthropic", "warnings": warnings }),
    ))
}

/// One model a team's settings call, and the setting that calls it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
struct ModelUse {
    model: String,
    /// What uses it, as Settings, AI models names it.
    used_by: &'static str,
}

/// The settings page's names for what each model does.
const PRIMARY_USE: &str = "Simple tickets & light steps";
/// The planning model (`plan_model`; the strongest model when unset).
const PLAN_USE: &str = "Planning";
const HEAVY_USE: &str = "Writing code";
/// Reviews on the route they were measured on (no setting of their own).
const REVIEWS_USE: &str = "Reviews";

/// Every model a team's settings call, each once, the primary first: its
/// primary and heavy models (a retired id as the model it runs as now)
/// and, while reviews take the measured route, the lighter model they were
/// measured on.
fn models_in_use(primary: &str, heavy: &str, review_route: &str) -> Vec<ModelUse> {
    let mut out: Vec<ModelUse> = Vec::new();
    let mut add = |m: &str, used_by: &'static str| {
        let m = common::model_ids::current(m.trim()).to_string();
        if !m.is_empty() && !out.iter().any(|u| u.model == m) {
            out.push(ModelUse { model: m, used_by });
        }
    };
    add(primary, PRIMARY_USE);
    add(heavy, HEAVY_USE);
    if review_model_route(Some(review_route)) == "measured_light" {
        add(common::rewards::models::MEASURED_LIGHT_MODEL, REVIEWS_USE);
    }
    out
}

/// The models a team's settings call with the planning model too: the
/// one it chose, else the strongest (what plans run on).
fn with_planning(mut models: Vec<ModelUse>, plan_model: &str) -> Vec<ModelUse> {
    let m = common::plan_model::chosen(Some(plan_model));
    if !models.iter().any(|u| u.model == m) {
        models.push(ModelUse {
            model: m,
            used_by: PLAN_USE,
        });
    }
    models
}

/// The planning model a save keeps: the one in the request (`""` for the
/// default, an id a team may pick; anything else is refused), else the one
/// saved before, so a client that doesn't know the field never resets it.
fn plan_model_to_save(body: &Value, saved: Option<&str>) -> Result<String, StatusCode> {
    match body.get("plan_model") {
        None => Ok(saved.unwrap_or("").to_string()),
        Some(Value::Null) => Ok(String::new()),
        Some(v) => {
            let m = v.as_str().ok_or(StatusCode::BAD_REQUEST)?.trim();
            if m.is_empty() || common::model_ids::is_selectable(m) {
                Ok(m.to_string())
            } else {
                Err(StatusCode::BAD_REQUEST)
            }
        }
    }
}

#[cfg(test)]
mod plan_model_setting_tests {
    use super::*;

    #[test]
    fn the_planning_model_is_its_own_setting_and_kept_when_a_save_leaves_it_out() {
        let none = json!({"primary_model": "claude-sonnet-5-6", "heavy_model": "claude-opus-5-6"});
        assert_eq!(plan_model_to_save(&none, None), Ok(String::new()));
        assert_eq!(
            plan_model_to_save(&none, Some("claude-fable-5-1")),
            Ok("claude-fable-5-1".to_string())
        );
        let fable = json!({"plan_model": "claude-fable-5-1"});
        assert_eq!(
            plan_model_to_save(&fable, None),
            Ok("claude-fable-5-1".to_string())
        );
        let back = json!({"plan_model": ""});
        assert_eq!(
            plan_model_to_save(&back, Some("claude-fable-5-1")),
            Ok(String::new())
        );
        let bad = json!({"plan_model": "gpt-9"});
        assert_eq!(plan_model_to_save(&bad, None), Err(StatusCode::BAD_REQUEST));
    }

    #[test]
    fn the_key_is_checked_against_the_planning_model_too() {
        let m = with_planning(
            models_in_use("claude-sonnet-5-6", "claude-opus-5-6", "strongest"),
            "claude-fable-5-1",
        );
        assert_eq!(
            m.last(),
            Some(&ModelUse {
                model: "claude-fable-5-1".into(),
                used_by: PLAN_USE
            })
        );
        // Unset: plans run on the strongest, already checked as the heavy.
        let m = with_planning(
            models_in_use("claude-sonnet-5-6", "claude-opus-5-6", "strongest"),
            "",
        );
        assert_eq!(m.len(), 2);
    }
}

/// A model other than the primary that didn't answer for the key: the
/// save still goes, and the page says which setting it affects.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
struct KeyWarning {
    model: String,
    used_by: &'static str,
    message: String,
}

/// What checking a key against a team's models found.
#[derive(Debug, PartialEq, Eq)]
enum KeyCheck {
    /// The primary model answered: the key is saved, with a warning for
    /// each other model that didn't.
    Saved { warnings: Vec<KeyWarning> },
    /// Anthropic didn't answer for the primary model for a while (5xx,
    /// 408, 429, 529).
    Unavailable(u16),
    /// The primary model refused the key.
    Refused { model: String, status: u16 },
    /// The primary model's request couldn't be sent at all.
    Unreachable(String),
}

/// Checks the key: the primary model decides (only it can refuse the
/// save); every other model the settings call is asked too, and one that
/// doesn't answer, for any reason, is a warning, never a refusal.
async fn check_key<F, Fut>(models: &[ModelUse], probe: F) -> KeyCheck
where
    F: Fn(String) -> Fut,
    Fut: std::future::Future<Output = Result<u16, String>>,
{
    let Some((primary, rest)) = models.split_first() else {
        return KeyCheck::Saved { warnings: vec![] };
    };
    match probe(primary.model.clone()).await {
        Err(e) => return KeyCheck::Unreachable(e),
        Ok(s) if common::model_retry::is_transient_status(s) => return KeyCheck::Unavailable(s),
        Ok(s) if !(200..300).contains(&s) => {
            return KeyCheck::Refused {
                model: primary.model.clone(),
                status: s,
            }
        }
        Ok(_) => {}
    }
    let mut warnings = Vec::new();
    for u in rest {
        let message = match probe(u.model.clone()).await {
            Ok(s) if (200..300).contains(&s) => continue,
            Ok(s) if common::model_retry::is_transient_status(s) => format!(
                "Anthropic didn't answer for {} just now ({s}); runs that use it may wait until it does.",
                u.model
            ),
            Ok(_) if u.used_by == HEAVY_USE => format!(
                "This key can't use {}. Check that model's access on your Anthropic account, or \
                 pick another model for writing code.",
                u.model
            ),
            Ok(_) => format!(
                "This key can't use {}, so reviews can't run on it. Check that model's access on \
                 your Anthropic account.",
                u.model
            ),
            Err(_) => format!("{} couldn't be checked just now.", u.model),
        };
        warnings.push(KeyWarning {
            model: u.model.clone(),
            used_by: u.used_by,
            message,
        });
    }
    KeyCheck::Saved { warnings }
}

/// The words for a key the primary model refused: a key Anthropic doesn't
/// accept at all reads "Invalid API key" (the settings page's own
/// message); a key that works but can't use the primary model names it.
fn key_refusal(model: &str, status: u16) -> String {
    if status == 401 {
        "Invalid API key".to_string()
    } else {
        format!(
            "This key can't use {model}, your primary model. Check that model's access on your \
             Anthropic account, or pick another model."
        )
    }
}

#[cfg(test)]
mod key_check_tests {
    use super::*;

    fn names(v: &[ModelUse]) -> Vec<&str> {
        v.iter().map(|u| u.model.as_str()).collect()
    }

    #[test]
    fn every_model_the_settings_call_is_listed_once_primary_first() {
        assert_eq!(
            names(&models_in_use(
                "claude-sonnet-5-6",
                "claude-opus-5-6",
                "measured_light"
            )),
            vec!["claude-sonnet-5-6", "claude-opus-5-6"]
        );
        let m = models_in_use("claude-haiku-4-5", "claude-opus-5-6", "measured_light");
        assert_eq!(
            names(&m),
            vec![
                "claude-haiku-4-5",
                "claude-opus-5-6",
                common::rewards::models::MEASURED_LIGHT_MODEL
            ]
        );
        assert_eq!(m[2].used_by, "Reviews");
        assert_eq!(
            names(&models_in_use(
                "claude-haiku-4-5",
                "claude-opus-4-8",
                "strongest"
            )),
            vec!["claude-haiku-4-5", "claude-opus-4-8"]
        );
        assert_eq!(
            names(&models_in_use(
                "claude-sonnet-4-20250514",
                "claude-opus-5-6",
                "strongest"
            )),
            vec!["claude-sonnet-5-6", "claude-opus-5-6"]
        );
    }

    #[tokio::test]
    async fn a_key_with_only_the_primary_model_saves_with_warnings() {
        let models = models_in_use("claude-haiku-4-5", "claude-opus-4-8", "measured_light");
        // Only the primary answers; the heavy model refuses the key and the
        // measured model is busy: the save goes, with two warnings.
        let r = check_key(&models, |m: String| async move {
            Ok(match m.as_str() {
                "claude-haiku-4-5" => 200,
                "claude-opus-4-8" => 404,
                _ => 529,
            })
        })
        .await;
        let KeyCheck::Saved { warnings } = r else {
            panic!("not saved: {r:?}");
        };
        assert_eq!(warnings.len(), 2);
        assert_eq!(warnings[0].used_by, "Writing code");
        assert!(warnings[0].message.contains("claude-opus-4-8"));
        assert_eq!(warnings[1].used_by, "Reviews");
        // Every model answers: no warnings.
        let ok = check_key(&models, |_| async { Ok(200) }).await;
        assert_eq!(ok, KeyCheck::Saved { warnings: vec![] });
    }

    #[tokio::test]
    async fn only_the_primary_model_can_refuse_the_key() {
        let models = models_in_use("claude-haiku-4-5", "claude-opus-4-8", "strongest");
        let asked = std::sync::Mutex::new(Vec::new());
        let r = check_key(&models, |m: String| {
            asked.lock().unwrap().push(m.clone());
            async { Ok(401) }
        })
        .await;
        assert_eq!(
            r,
            KeyCheck::Refused {
                model: "claude-haiku-4-5".into(),
                status: 401
            }
        );
        // Refused on the primary: nothing else is asked.
        assert_eq!(*asked.lock().unwrap(), vec!["claude-haiku-4-5"]);
        assert_eq!(key_refusal("claude-haiku-4-5", 401), "Invalid API key");
        assert!(key_refusal("claude-haiku-4-5", 404).contains("your primary model"));
        let busy = check_key(&models, |_| async { Ok(529) }).await;
        assert_eq!(busy, KeyCheck::Unavailable(529));
    }
}

/// DELETE /api/settings/model-provider — remove API key configuration.
pub async fn delete_model_provider(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(4)?; // owner only
    state
        .dynamo
        .delete_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s("SETTINGS#MODEL_PROVIDER"))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to delete model provider settings: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    Ok(StatusCode::OK)
}

type RunItem = std::collections::HashMap<String, AttributeValue>;

fn item_s<'a>(item: &'a RunItem, key: &str) -> Option<&'a str> {
    item.get(key)
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
}

/// Runs whose status is `status` and that pass `keep`, newest first, at most
/// `max`. Reads the `status-index` GSI (`status_run_id` = `<status>#<run_id>`)
/// page by page. The health checks used to query the whole team partition
/// with `Limit` 20/50 before the status filter, so they only ever looked at
/// the oldest 20 or 50 runs and missed nearly every stuck or failed run.
async fn runs_with_status(
    state: &AppState,
    team_id: &str,
    status: &str,
    keep: impl Fn(&RunItem) -> bool,
    max: usize,
) -> Result<Vec<RunItem>, ()> {
    let mut out: Vec<RunItem> = Vec::new();
    let mut start: Option<RunItem> = None;
    // A hard stop, so one team's long history cannot make this page slow.
    for _ in 0..20 {
        let result = state
            .dynamo
            .query()
            .table_name(&state.config.runs_table_name)
            .index_name("status-index")
            .key_condition_expression("team_id = :tid AND begins_with(status_run_id, :p)")
            .expression_attribute_values(":tid", attr_s(team_id))
            .expression_attribute_values(":p", attr_s(&format!("{status}#")))
            .scan_index_forward(false)
            .limit(100)
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| error!("health: status-index query failed: {e}"))?;
        for item in result.items() {
            // The index can lag the table; trust the item's own status.
            if item_s(item, "status") == Some(status) && keep(item) {
                out.push(item.clone());
                if out.len() >= max {
                    return Ok(out);
                }
            }
        }
        match result.last_evaluated_key() {
            Some(key) => start = Some(key.clone()),
            None => break,
        }
    }
    Ok(out)
}

/// GET /api/health — system health check (stale runs, the team's failed
/// messages, queue depths).
pub async fn health(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?; // admin+
    let now = chrono::Utc::now();
    let mut checks: Vec<Value> = Vec::new();
    let mut status = "healthy";

    // 1. Crashed runs — "running" with no update for over 20 minutes (worker likely died or timed out)
    let crash_cutoff = (now - chrono::Duration::minutes(20)).to_rfc3339();
    if let Ok(items) = runs_with_status(
        &state,
        &claims.team_id,
        "running",
        |item| item_s(item, "updated_at").is_some_and(|t| t < crash_cutoff.as_str()),
        20,
    )
    .await
    {
        // Crashed runs are marked timed out before the answer: nothing is
        // left running once it is out (the process is frozen then).
        let marks = items.iter().map(|item| {
            let rid = item
                .get("run_id")
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default();
            let (dynamo, table, tid) = (
                state.dynamo.clone(),
                state.config.runs_table_name.clone(),
                claims.team_id.clone(),
            );
            async move {
                // Only while still running (it may have finished since the
                // read); the pass is the one the record names.
                let failure = common::run_fail::RunFailure {
                    cause: common::run_fail::Cause::Error(
                        "Run timed out (worker process was terminated)",
                    ),
                    only_from: Some("running"),
                    ..Default::default()
                };
                if let Err(e) =
                    common::run_fail::fail_run(&dynamo, &table, &tid, &rid, &failure).await
                {
                    tracing::warn!(run_id = %rid, error = %e, "Could not mark a crashed run failed");
                }
            }
        });
        futures::future::join_all(marks).await;
        let crashed: Vec<Value> = items
            .iter()
            .map(|item| {
                let run_id = item
                    .get("run_id")
                    .and_then(|v| v.as_s().ok())
                    .cloned()
                    .unwrap_or_default();
                json!({
                    "run_id": &run_id,
                    "status": item.get("status").and_then(|v| v.as_s().ok()),
                    "title": item.get("title").and_then(|v| v.as_s().ok()),
                    "created_at": item.get("created_at").and_then(|v| v.as_s().ok()),
                    "auto_fixed": true,
                })
            })
            .collect();

        let count = crashed.len();
        if count > 0 {
            status = "degraded";
        }
        checks.push(json!({
            "name": "crashed_runs",
            "status": if count == 0 { "ok" } else { "critical" },
            "count": count,
            "items": crashed,
        }));
    }

    // 2. Stale queued — sitting in queue for over 30 minutes
    let stale_cutoff = (now - chrono::Duration::minutes(30)).to_rfc3339();
    if let Ok(items) = runs_with_status(
        &state,
        &claims.team_id,
        "queued",
        |item| item_s(item, "created_at").is_some_and(|t| t < stale_cutoff.as_str()),
        20,
    )
    .await
    {
        let stale_runs: Vec<Value> = items
            .iter()
            .map(|item| {
                json!({
                    "run_id": item.get("run_id").and_then(|v| v.as_s().ok()),
                    "status": item.get("status").and_then(|v| v.as_s().ok()),
                    "title": item.get("title").and_then(|v| v.as_s().ok()),
                    "created_at": item.get("created_at").and_then(|v| v.as_s().ok()),
                })
            })
            .collect();

        let count = stale_runs.len();
        if count > 0 {
            status = "degraded";
        }
        checks.push(json!({
            "name": "stale_queued",
            "status": if count == 0 { "ok" } else { "warning" },
            "count": count,
            "items": stale_runs,
        }));
    }

    // 3. Failed messages: this team's own, from the same team-filtered list
    // the dashboard shows (never the shared queue's depth).
    if let Some(check) = super::dlq::team_health_check(&state, &claims.team_id).await {
        if check["status"] != "ok" {
            status = "degraded";
        }
        checks.push(check);
    }

    // 4. Queue depths (tickets, ci-fix, feedback)
    for (name, url) in [
        ("tickets", &state.config.ticket_queue_url),
        ("ci_fix", &state.config.ci_fix_queue_url),
        ("feedback", &state.config.feedback_queue_url),
    ] {
        if let Ok(attrs) = state
            .sqs
            .get_queue_attributes()
            .queue_url(url)
            .attribute_names(aws_sdk_sqs::types::QueueAttributeName::ApproximateNumberOfMessages)
            .attribute_names(
                aws_sdk_sqs::types::QueueAttributeName::ApproximateNumberOfMessagesNotVisible,
            )
            .send()
            .await
        {
            let visible: u64 = attrs
                .attributes()
                .and_then(|a| {
                    a.get(&aws_sdk_sqs::types::QueueAttributeName::ApproximateNumberOfMessages)
                })
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            let in_flight: u64 = attrs
                .attributes()
                .and_then(|a| {
                    a.get(
                        &aws_sdk_sqs::types::QueueAttributeName::ApproximateNumberOfMessagesNotVisible,
                    )
                })
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);

            checks.push(json!({
                "name": name,
                "status": "ok",
                "visible": visible,
                "in_flight": in_flight,
            }));
        }
    }

    // 5. Recent failed runs (last 24h)
    let error_cutoff = (now - chrono::Duration::hours(24)).to_rfc3339();
    if let Ok(items) = runs_with_status(
        &state,
        &claims.team_id,
        "failed",
        |item| item_s(item, "created_at").is_some_and(|t| t > error_cutoff.as_str()),
        50,
    )
    .await
    {
        let failed_runs: Vec<Value> = items
            .iter()
            .map(|item| {
                json!({
                    "run_id": item.get("run_id").and_then(|v| v.as_s().ok()),
                    "title": item.get("title").and_then(|v| v.as_s().ok()),
                    "error": item_s(item, "error_message").or_else(|| item_s(item, "error")),
                    "created_at": item.get("created_at").and_then(|v| v.as_s().ok()),
                })
            })
            .collect();

        let count = failed_runs.len();
        // A check that warns makes the whole page "needs a look": the pill
        // and the sentence beside it never disagree.
        if count > 0 {
            status = "degraded";
        }
        checks.push(json!({
            "name": "failed_runs_24h",
            "status": if count == 0 { "ok" } else { "warning" },
            "count": count,
            "items": failed_runs,
        }));
    }

    Ok(Json(json!({
        "status": status,
        "checked_at": now.to_rfc3339(),
        "checks": checks,
    })))
}

/// POST /api/account/reset — wipe all team data across all tables.
/// Keeps the TEAM META record so the account identity remains.
pub async fn reset_account(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<StatusCode, StatusCode> {
    if claims.role != "owner" {
        return Err(StatusCode::FORBIDDEN);
    }
    info!(team_id = %claims.team_id, user = %claims.email, "Account reset requested");

    let tid = &claims.team_id;

    // Helper: delete all items with pk=team_id from a table
    async fn wipe_table(
        dynamo: &aws_sdk_dynamodb::Client,
        table: &str,
        tid: &str,
    ) -> Result<(), StatusCode> {
        let result = dynamo
            .query()
            .table_name(table)
            .key_condition_expression("pk = :pk")
            .expression_attribute_values(
                ":pk",
                aws_sdk_dynamodb::types::AttributeValue::S(tid.to_string()),
            )
            .projection_expression("pk, sk")
            .send()
            .await
            .map_err(|e| {
                error!("Failed to query {table} for reset: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;

        for item in result.items() {
            if let (Some(pk), Some(sk)) = (item.get("pk"), item.get("sk")) {
                let _ = dynamo
                    .delete_item()
                    .table_name(table)
                    .key("pk", pk.clone())
                    .key("sk", sk.clone())
                    .send()
                    .await;
            }
        }
        Ok(())
    }

    // Delete jira token from jira-tokens table (keyed differently)
    if let Some((old_token, _)) = load_jira_secret(&state, tid).await {
        let _ = state
            .dynamo
            .delete_item()
            .table_name(&state.config.jira_tokens_table_name)
            .key("token", attr_s(&old_token))
            .send()
            .await;
    }

    // Wipe all domain tables (pk/sk keyed)
    let tables = [
        &state.config.plans_table_name,
        &state.config.jira_config_table_name,
        &state.config.repos_table_name,
        &state.config.settings_table_name,
        &state.config.infra_table_name,
    ];

    for table in &tables {
        wipe_table(&state.dynamo, table, tid).await?;
    }

    // Wipe jira-events table (keyed by team_id, event_id)
    let jira_events = state
        .dynamo
        .query()
        .table_name(&state.config.jira_events_table_name)
        .key_condition_expression("team_id = :tid")
        .expression_attribute_values(":tid", attr_s(tid))
        .projection_expression("team_id, event_id")
        .send()
        .await
        .map_err(|e| {
            error!("Failed to query jira-events for reset: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    for item in jira_events.items() {
        if let (Some(pk), Some(sk)) = (item.get("team_id"), item.get("event_id")) {
            let _ = state
                .dynamo
                .delete_item()
                .table_name(&state.config.jira_events_table_name)
                .key("team_id", pk.clone())
                .key("event_id", sk.clone())
                .send()
                .await;
        }
    }

    // Wipe runs table (keyed by team_id, run_id)
    let runs = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .key_condition_expression("team_id = :tid")
        .expression_attribute_values(":tid", attr_s(tid))
        .projection_expression("team_id, run_id")
        .send()
        .await
        .map_err(|e| {
            error!("Failed to query runs for reset: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    for item in runs.items() {
        if let (Some(pk), Some(sk)) = (item.get("team_id"), item.get("run_id")) {
            let _ = state
                .dynamo
                .delete_item()
                .table_name(&state.config.runs_table_name)
                .key("team_id", pk.clone())
                .key("run_id", sk.clone())
                .send()
                .await;
        }
    }

    // Delete WELCOME_SENT from main table (keep META, TEAM)
    let _ = state
        .dynamo
        .delete_item()
        .table_name(&state.config.table_name)
        .key("pk", attr_s(tid))
        .key("sk", attr_s("WELCOME_SENT"))
        .send()
        .await;

    info!(team_id = %claims.team_id, "Account data reset complete");
    Ok(StatusCode::OK)
}

#[cfg(test)]
mod tests {
    use super::{
        budget_json, platform_admin_listed, reset_allowed, run_of, usage_json, verified_identity,
        RunUsage,
    };
    use serde_json::json;

    /// The run detail page shows and copies `run_id`; `get_run` answers with
    /// it even when the row has nothing but a status.
    #[test]
    fn get_run_answers_with_the_run_id() {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        let item = std::collections::HashMap::from([
            (
                "run_id".to_string(),
                A::S("01JB8X6F4M2C9QZ3T7V5W1K0HA".into()),
            ),
            ("status".to_string(), A::S("completed".into())),
        ]);
        let usage = || RunUsage {
            tokens_in: 0,
            tokens_out: 0,
            cache_read: 0,
            cache_write: 0,
            cost_usd: 0.0,
        };
        let run = serde_json::to_value(run_of(
            &item,
            "01JB8X6F4M2C9QZ3T7V5W1K0HA",
            usage(),
            &Default::default(),
        ))
        .unwrap();
        assert_eq!(run["run_id"], "01JB8X6F4M2C9QZ3T7V5W1K0HA");
        assert_eq!(run["status"], "completed");
        // The id comes from the request, so a row without the attribute
        // still answers with it.
        let bare =
            std::collections::HashMap::from([("status".to_string(), A::S("running".into()))]);
        let run =
            serde_json::to_value(run_of(&bare, "01JB8Y", usage(), &Default::default())).unwrap();
        assert_eq!(run["run_id"], "01JB8Y");
        assert_eq!(run["questions"], json!([]));
        assert_eq!(run["answers"], json!([]));
    }

    /// What a run stored when it stopped to ask comes back on `get_run`:
    /// each question with its reason and candidate answers, the comment's
    /// address, the answers given and the run that continued.
    #[test]
    fn get_run_returns_the_questions_the_run_stored() {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        let asked = json!({
            "questions": [
                {"id": "q1", "question": "Which environments get the new limit?",
                 "why": "Each environment has its own value.",
                 "suggestions": ["Production only", "Every environment"],
                 "evidence": ["config/limits.yml:12"]},
                {"id": "q2", "question": "What is the new limit?"}
            ],
            "asked_at": "2026-10-27T10:00:00Z",
            "comment_url": "https://example.atlassian.net/browse/ABC-1?focusedCommentId=10001"
        });
        let answers = json!([{
            "question_id": "q1", "question": "Which environments get the new limit?",
            "answer": "Production only", "author": "Pat Doe",
            "answered_at": "2026-10-27T10:05:00Z"
        }]);
        let item = std::collections::HashMap::from([
            ("status".to_string(), A::S("retried".into())),
            ("questions".to_string(), A::S(asked.to_string())),
            ("answers".to_string(), A::S(answers.to_string())),
            ("continued_run_id".to_string(), A::S("01JB8Z".into())),
        ]);
        let run = serde_json::to_value(run_of(
            &item,
            "01JB8Y",
            RunUsage {
                tokens_in: 0,
                tokens_out: 0,
                cache_read: 0,
                cache_write: 0,
                cost_usd: 0.0,
            },
            &Default::default(),
        ))
        .unwrap();
        assert_eq!(
            run["questions"],
            json!([
                {"id": "q1", "question": "Which environments get the new limit?",
                 "why": "Each environment has its own value.",
                 "suggestions": ["Production only", "Every environment"], "decision": null,
                 "evidence": ["config/limits.yml:12"], "aws_grant": null},
                {"id": "q2", "question": "What is the new limit?", "why": null, "suggestions": [],
                 "decision": null, "evidence": [], "aws_grant": null}
            ])
        );
        assert_eq!(
            run["questions_url"],
            "https://example.atlassian.net/browse/ABC-1?focusedCommentId=10001"
        );
        assert_eq!(run["answers"][0]["answer"], "Production only");
        assert_eq!(run["answers"][0]["author"], "Pat Doe");
        assert_eq!(run["continued_run_id"], "01JB8Z");
    }

    /// A run whose PR is open and whose last fix round didn't finish reads
    /// as such, never as failed, and offers Resume.
    #[test]
    fn an_unfinished_round_shows_on_the_run_with_resume() {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        use common::run_round::{Incomplete, Kind, Pushed, Round};
        let round = Round::start(
            Kind::ReviewFix,
            3,
            "abc",
            "Add the tabs",
            true,
            chrono::Utc::now(),
        );
        let mut inc = Incomplete::of(
            &round,
            "the review fix round ran out of its time budget",
            "2026-10-22T15:40:02Z",
        );
        inc.pushed = vec![Pushed {
            sha: "4f2a9c1".into(),
            message: "Add the tabs".into(),
        }];
        let item = std::collections::HashMap::from([
            ("status".to_string(), A::S("completed".into())),
            ("pr_number".to_string(), A::N("41".into())),
            (
                common::run_round::INCOMPLETE_FIELD.to_string(),
                inc.to_attr(),
            ),
        ]);
        let usage = RunUsage {
            tokens_in: 0,
            tokens_out: 0,
            cache_read: 0,
            cache_write: 0,
            cost_usd: 0.0,
        };
        let run = serde_json::to_value(run_of(&item, "r1", usage, &Default::default())).unwrap();
        let r = &run["round_incomplete"];
        assert_eq!(run["status"], "completed");
        assert_eq!(r["kind"], "review_fix");
        assert_eq!(r["number"], 3);
        assert_eq!(r["can_resume"], true);
        assert_eq!(r["pushed"][0]["sha"], "4f2a9c1");
        assert!(r["summary"]
            .as_str()
            .unwrap()
            .starts_with("Pull request open; the last fix round didn't finish"));
        // Without one, the field is null.
        let plain =
            std::collections::HashMap::from([("status".to_string(), A::S("completed".into()))]);
        let usage = RunUsage {
            tokens_in: 0,
            tokens_out: 0,
            cache_read: 0,
            cache_write: 0,
            cost_usd: 0.0,
        };
        assert!(
            serde_json::to_value(run_of(&plain, "r2", usage, &Default::default())).unwrap()
                ["round_incomplete"]
                .is_null()
        );
    }

    #[test]
    fn resume_parks_a_round_it_can_run_and_rechecks_one_it_cannot() {
        use common::run_round::{Incomplete, Kind, Round, State};
        let now = chrono::Utc::now();
        let round = Round::start(Kind::ReviewFix, 2, "abc", "Add the tabs", true, now);
        let inc = Incomplete::of(&round, "out of time", "t");
        match super::resume_route(&inc, now) {
            super::ResumeRoute::Parked(r) => {
                assert_eq!(r.state, State::Pending);
                assert_eq!(r.attempt, 1);
                assert_eq!(r.feedback, "Add the tabs");
                assert_eq!(r.kind, Kind::ReviewFix);
            }
            other => panic!("{other:?}"),
        }
        // The sweep keeps no instructions: the resume reads CI and review again.
        let swept = Incomplete {
            kind: Some(Kind::ReviewFix),
            ..Default::default()
        };
        assert_eq!(
            super::resume_route(&swept, now),
            super::ResumeRoute::Recheck
        );
        let fb = Incomplete {
            kind: Some(Kind::Feedback),
            feedback: "x".into(),
            ..Default::default()
        };
        assert_eq!(super::resume_route(&fb, now), super::ResumeRoute::Feedback);
    }

    #[test]
    fn codegen_env_writes_take_public_values_only() {
        let ok = super::codegen_vars(&json!({"vars": [
            {"name": "SANITY_STUDIO_PROJECT_ID", "value": "abc123"},
            {"name": "  ", "value": "ignored"}
        ]}))
        .unwrap();
        assert_eq!(
            ok,
            vec![("SANITY_STUDIO_PROJECT_ID".to_string(), "abc123".to_string())]
        );
        assert!(super::codegen_vars(
            &json!({"vars": [{"name": "SANITY_AUTH_TOKEN", "value": "x"}]})
        )
        .is_err());
        assert!(super::codegen_vars(&json!({})).is_err());
        assert!(super::codegen_vars(&json!({"vars": []}))
            .unwrap()
            .is_empty());
    }

    #[test]
    fn a_run_stopped_for_missing_codegen_values_names_them() {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        let item = std::collections::HashMap::from([
            ("status".to_string(), A::S("failed".into())),
            (
                "codegen_env_missing".to_string(),
                A::M(std::collections::HashMap::from([
                    ("repo".to_string(), A::S("acme/web".into())),
                    ("command".to_string(), A::S("pnpm run typegen".into())),
                    (
                        "vars".to_string(),
                        A::L(vec![A::S("SANITY_STUDIO_PROJECT_ID".into())]),
                    ),
                ])),
            ),
        ]);
        let usage = RunUsage {
            tokens_in: 0,
            tokens_out: 0,
            cache_read: 0,
            cache_write: 0,
            cost_usd: 0.0,
        };
        let run = serde_json::to_value(run_of(&item, "r", usage, &Default::default())).unwrap();
        assert_eq!(
            run["codegen_env_missing"]["vars"][0],
            "SANITY_STUDIO_PROJECT_ID"
        );
        assert_eq!(run["codegen_env_missing"]["repo"], "acme/web");
    }

    #[test]
    fn github_only_identities_are_never_platform_admins() {
        assert!(verified_identity("USER#Google_1234567890"));
        assert!(verified_identity(
            "USER#2f1c9a4e-1b2c-4d5e-8f90-123456789abc"
        ));
        assert!(!verified_identity("USER#123456"));
        assert!(!verified_identity("USER#"));
        assert!(!verified_identity(""));
    }

    #[test]
    fn usage_shows_all_four_parts_tokens_only() {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        let call = common::usage::CallUsage {
            uncached_input: 120_000,
            cache_read: 61_400_000,
            cache_write_5m: 8_800_000,
            cache_write_1h: 0,
            output: 1_000_000,
        };
        let (_, names, values) = common::usage::add_expression("run", "claude-opus-5-6", &call);
        let mut analytics: std::collections::HashMap<String, A> = names
            .iter()
            .map(|(ph, a)| (a.clone(), values[&ph.replace("#a", ":v")].clone()))
            .collect();
        analytics.insert("total_runs".into(), A::N("3".into()));
        let mut limit = std::collections::HashMap::new();
        limit.insert("max_tokens".to_string(), A::N("200000000".into()));
        let legacy =
            |cc: Option<&str>| common::token_limits::TokenLimits::from_item_with(Some(&limit), cc);

        let off = usage_json("2026-10", Some(&analytics), &legacy(None));
        let parts = [
            "tokens_in",
            "cache_read_tokens",
            "cache_write_tokens",
            "tokens_out",
        ];
        let sum: u64 = parts.iter().map(|k| off[k].as_u64().unwrap()).sum();
        assert_eq!(off["total_tokens"].as_u64().unwrap(), sum);
        assert_eq!(sum, 71_320_000);
        assert_eq!(
            off["counted_tokens"], 1_120_000,
            "old rule while the flag is off"
        );
        assert_eq!(off["limit_counts_cache"], false);
        assert_eq!(off["max_tokens"], 200_000_000u64);
        assert_eq!(off["limits_legacy"], true);
        assert_eq!(
            off["limits"],
            json!([{
                "kind": "new_tokens",
                "max": 200_000_000u64,
                "used": 1_120_000u64,
                "warn_level": 0,
                "projected_at": null,
            }])
        );
        assert_eq!(off["features"][0]["feature"], "run");
        assert_eq!(off["features"][0]["total_tokens"], 71_320_000u64);
        let rate = off["cache_hit_rate"].as_f64().unwrap();
        assert!((rate - 61_400_000.0 / 70_320_000.0).abs() < 1e-9);
        assert_eq!(off["models"][0]["model"], "claude-opus-5-6");
        assert_eq!(off["models"][0]["total_tokens"], 71_320_000u64);
        assert_eq!(off["models"][0]["cache_read_tokens"], 61_400_000u64);
        assert_eq!(off["models"][0]["cache_write_tokens"], 8_800_000u64);
        assert_eq!(off["models"][0]["calls"], 1);
        assert_eq!(off["models"][0]["cache_hit_rate"], off["cache_hit_rate"]);

        let on = usage_json("2026-10", Some(&analytics), &legacy(Some("true")));
        assert_eq!(on["counted_tokens"], on["total_tokens"]);
        assert_eq!(on["limits"][0]["kind"], "all_tokens");
        assert_eq!(on["limits"][0]["used"], 71_320_000u64);
        // No money on the usage view.
        let text = on.to_string();
        assert!(!text.contains("cost") && !text.contains("usd"), "{text}");

        // The three new limits: only the set ones are listed, each with its
        // own count.
        let mut new = std::collections::HashMap::new();
        new.insert("max_new_tokens".to_string(), A::N("5000000".into()));
        new.insert("max_cache_read_tokens".to_string(), A::N("0".into()));
        new.insert("max_cache_write_tokens".to_string(), A::N("9000000".into()));
        new.insert("max_tokens".to_string(), A::N("1".into()));
        let split = common::token_limits::TokenLimits::from_item_with(Some(&new), None);
        let body = usage_json("2026-10", Some(&analytics), &split);
        assert_eq!(body["limits_legacy"], false);
        assert_eq!(body["max_tokens"], 0, "old limit not read once split");
        assert_eq!(
            body["limits"],
            json!([
                {
                    "kind": "new_tokens", "max": 5_000_000u64, "used": 1_120_000u64,
                    "warn_level": 0, "projected_at": null,
                },
                {
                    "kind": "cache_write", "max": 9_000_000u64, "used": 8_800_000u64,
                    "warn_level": 95, "projected_at": null,
                },
            ])
        );
        assert_eq!(body["new_tokens"], 1_120_000u64);
    }

    /// The runs list carries a paused run's pause, so it reads as paused,
    /// never as waiting for an answer; and only while it still waits.
    #[test]
    fn a_paused_run_carries_its_pause_in_the_list() {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        assert!(super::run_search::LIST_ATTRS.contains(&"waiting_on"));
        let now = chrono::DateTime::parse_from_rfc3339("2026-11-30T21:10:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let p = common::token_room::Pause::limit_reached(
            &common::token_room::Refusal {
                limit: "new tokens".into(),
                used: 40_300_000,
                max: 40_000_000,
            },
            now,
        );
        let wait = common::run_wait::WaitingOn {
            action: p.line.clone(),
            handback: "usage_limit".into(),
            pause: Some(p),
            ..Default::default()
        };
        let mut item: std::collections::HashMap<String, A> =
            [("run_id", "01BOOK"), ("status", "needs_input")]
                .iter()
                .map(|(k, v)| (k.to_string(), A::S(v.to_string())))
                .collect();
        item.insert(common::run_wait::FIELD_WAITING_ON.into(), wait.to_attr());
        let got = super::pause_of(&item).expect("paused");
        assert_eq!(got.kind, "token_limit");
        assert_eq!(got.resumes_at, "2026-12-01T00:00:00+00:00");
        item.insert("status".into(), A::S("running".into()));
        assert!(
            super::pause_of(&item).is_none(),
            "resumed: no longer paused"
        );
    }

    #[test]
    fn budget_shows_the_three_limits_and_the_old_one_as_fallback() {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        use common::token_limits::TokenLimits;
        let item = |pairs: &[(&str, A)]| -> std::collections::HashMap<String, A> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect()
        };

        let none = budget_json(&TokenLimits::default());
        assert_eq!(
            none,
            json!({
                "legacy": false, "max_tokens": 0, "limit_counts_cache": false,
                "max_new_tokens": 0, "max_cache_read_tokens": 0, "max_cache_write_tokens": 0,
            })
        );

        // Old limit, new input + output: the same tokens as the new-tokens limit.
        let old = item(&[("max_tokens", A::N("3000000".into()))]);
        let b = budget_json(&TokenLimits::from_item_with(Some(&old), None));
        assert_eq!(b["legacy"], true);
        assert_eq!(b["max_tokens"], 3_000_000u64);
        assert_eq!(b["max_new_tokens"], 3_000_000u64);
        assert_eq!(b["max_cache_read_tokens"], 0);

        // Old limit counting cache too: not shown as a new-tokens limit.
        let all = item(&[
            ("max_tokens", A::N("3000000".into())),
            ("counts_cache", A::Bool(true)),
        ]);
        let b = budget_json(&TokenLimits::from_item_with(Some(&all), None));
        assert_eq!(b["limit_counts_cache"], true);
        assert_eq!(b["max_new_tokens"], 0);

        let split = item(&[
            ("max_new_tokens", A::N("0".into())),
            ("max_cache_read_tokens", A::N("40000000".into())),
        ]);
        let b = budget_json(&TokenLimits::from_item_with(Some(&split), None));
        assert_eq!(b["legacy"], false);
        assert_eq!(b["max_cache_read_tokens"], 40_000_000u64);
        assert_eq!(b["max_new_tokens"], 0);
        assert_eq!(b["max_cache_write_tokens"], 0);
    }

    #[test]
    fn only_listed_emails_are_platform_admins() {
        let admins = "admin@coderhelm.com, ops@coderhelm.com";
        assert!(platform_admin_listed(admins, "admin@coderhelm.com"));
        assert!(platform_admin_listed(admins, "Ops@CoderHelm.com"));
        assert!(!platform_admin_listed(admins, "owner@example.com"));
        assert!(!platform_admin_listed(admins, ""));
        assert!(!platform_admin_listed("", "admin@coderhelm.com"));
        assert!(!platform_admin_listed(" , ", ""));
    }

    #[test]
    fn start_over_refuses_runs_in_flight_and_merged_runs() {
        for status in ["pending", "queued", "running", "awaiting_ci", "merged"] {
            assert!(!reset_allowed(status), "{status} must not be started over");
        }
        for status in [
            "completed",
            "failed",
            "needs_input",
            "cancelled",
            "closed",
            "retried",
            "success",
        ] {
            assert!(reset_allowed(status), "{status} may be started over");
        }
    }
}

#[cfg(test)]
mod git_conventions_tests {
    use super::{git_conventions_json, parse_git_conventions};
    use serde_json::json;

    #[test]
    fn saves_valid_templates_and_blank_keeps_the_default() {
        let c = parse_git_conventions(&json!({
            "branch": " fix/{ticket_lower}-{slug} ",
            "commit": "{ticket}: {summary}",
            "pr_title": ""
        }))
        .unwrap();
        assert_eq!(c.branch.as_deref(), Some("fix/{ticket_lower}-{slug}"));
        assert_eq!(c.commit.as_deref(), Some("{ticket}: {summary}"));
        assert_eq!(c.pr_title, None);
        let shown = git_conventions_json(&c);
        assert_eq!(shown["pr_title"], "");
        assert_eq!(shown["defaults"]["branch"], "coderhelm/{ticket_lower}");
        assert!(shown["tokens"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t == "slug"));
    }

    #[test]
    fn refuses_an_invalid_template_naming_the_field() {
        let (field, error) =
            parse_git_conventions(&json!({ "branch": "fix it/{ticket}" })).unwrap_err();
        assert_eq!(field, "branch");
        assert!(error.contains("valid git branch name"), "{error}");
        let (field, error) =
            parse_git_conventions(&json!({ "pr_title": "{ticket} {owner}" })).unwrap_err();
        assert_eq!(field, "pr_title");
        assert!(error.contains("`{owner}` is not a token"), "{error}");
        let (field, _) = parse_git_conventions(&json!({ "branch": "fix/{slug}" })).unwrap_err();
        assert_eq!(field, "branch");
    }
}

#[cfg(test)]
mod trace_detail_tests {
    use super::trace_detail;
    use serde_json::{json, Value};

    #[test]
    fn a_passs_detail_reads_back_as_json_or_as_kept() {
        let kept = r#"{"step":"plan","revised":true,"reviews":[{"agent":"spec-review","gaps":"No rollback task"}]}"#.to_string();
        let d = trace_detail(Some(&kept));
        assert_eq!(d["revised"], true);
        assert_eq!(d["reviews"][0]["gaps"], "No rollback task");
        assert_eq!(trace_detail(Some(&"cut {".to_string())), json!("cut {"));
        assert_eq!(trace_detail(None), Value::Null);
    }
}

#[cfg(test)]
mod agent_log_tests {
    use super::*;

    #[test]
    fn pass_history_reads_in_run_order_and_skips_bad_entries() {
        let entry = |p: &str, t: &str| {
            AttributeValue::M(std::collections::HashMap::from([
                ("pass".to_string(), AttributeValue::S(p.into())),
                ("started_at".to_string(), AttributeValue::S(t.into())),
            ]))
        };
        let run = std::collections::HashMap::from([(
            "pass_history".to_string(),
            AttributeValue::L(vec![
                entry("plan", "2026-11-10T10:00:00+00:00"),
                AttributeValue::S("junk".into()),
                entry("implement", "2026-11-10T10:05:00+00:00"),
            ]),
        )]);
        assert_eq!(
            agent_log_pass_history(&run),
            vec![
                ("plan".to_string(), "2026-11-10T10:00:00+00:00".to_string()),
                (
                    "implement".to_string(),
                    "2026-11-10T10:05:00+00:00".to_string()
                ),
            ]
        );
        assert!(agent_log_pass_history(&Default::default()).is_empty());
    }

    #[test]
    fn forge_triggers_must_be_forge_web_triggers() {
        let ok = "https://abc.hello.atlassian-dev.net/x1/trigger";
        let body = |extra: Value| {
            let mut v = json!({ "list_projects_url": ok, "create_ticket_url": ok });
            v.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            v
        };
        assert_eq!(super::forge_triggers_ok(&body(json!({}))), Ok(()));
        assert_eq!(
            super::forge_triggers_ok(&body(
                json!({ "add_comment_url": ok, "publish_release_url": "" })
            )),
            Ok(())
        );
        for bad in [
            "http://169.254.169.254/latest/meta-data",
            "https://internal.example.com/x",
            "https://abc.hello.atlassian-dev.net:8443/x",
            "https://u:p@abc.hello.atlassian-dev.net/x",
            "https://atlassian-dev.net.evil.example/x",
        ] {
            assert_eq!(
                super::forge_triggers_ok(
                    &json!({ "list_projects_url": bad, "create_ticket_url": ok })
                ),
                Err("list_projects_url"),
                "{bad}"
            );
            assert_eq!(
                super::forge_triggers_ok(&body(json!({ "add_comment_url": bad }))),
                Err("add_comment_url"),
                "{bad}"
            );
            assert_eq!(
                super::forge_triggers_ok(&body(json!({ "get_issues_url": bad }))),
                Err("get_issues_url"),
                "{bad}"
            );
        }
        assert_eq!(
            super::forge_triggers_ok(&json!({})),
            Err("list_projects_url")
        );
    }
}

/// `forge_register_urls` end to end against a stand-in DynamoDB (a local
/// HTTP server speaking its JSON protocol), so each case runs the handler's
/// own reads and writes.
#[cfg(test)]
mod forge_register_tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use axum::{
        body::Bytes,
        extract::State,
        http::{HeaderMap, StatusCode},
        response::IntoResponse,
        Json, Router,
    };
    use serde_json::{json, Value};

    const JIRA: &str = "jira-config";
    const MAIN: &str = "main";
    const SETTINGS: &str = "settings";
    const TEAM: &str = "TEAM#moved-team";
    const INSTALL: &str = "ins_aaaaaaaaaaaaaaaaaaaaaaaa";
    const SECRET: &str = "site-secret";
    const FORGE: &str = "https://0a1b2c3d.hello.atlassian-dev.net/x1";

    #[derive(Default)]
    struct Store {
        items: HashMap<String, Value>,
        calls: Vec<(String, Value)>,
    }

    type Shared = Arc<Mutex<Store>>;

    fn key_of(table: &str, key: &Value) -> String {
        let s = |k: &str| key[k]["S"].as_str().unwrap_or("").to_string();
        format!("{table}|{}|{}", s("pk"), s("sk"))
    }

    fn attrs(pairs: &[(&str, &str)]) -> Value {
        Value::Object(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), json!({ "S": v })))
                .collect(),
        )
    }

    async fn dynamo(
        State(store): State<Shared>,
        headers: HeaderMap,
        body: Bytes,
    ) -> impl IntoResponse {
        let target = headers
            .get("x-amz-target")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .rsplit('.')
            .next()
            .unwrap_or("")
            .to_string();
        let req: Value = serde_json::from_slice(&body).unwrap_or_default();
        let mut st = store.lock().unwrap();
        st.calls.push((target.clone(), req.clone()));
        let table = req["TableName"].as_str().unwrap_or("");
        let out = match target.as_str() {
            "GetItem" => match st.items.get(&key_of(table, &req["Key"])) {
                Some(item) => json!({ "Item": item }),
                None => json!({}),
            },
            "DeleteItem" => {
                st.items.remove(&key_of(table, &req["Key"]));
                json!({})
            }
            _ => json!({}),
        };
        (
            [("content-type", "application/x-amz-json-1.0")],
            out.to_string(),
        )
    }

    /// A hosted gateway whose DynamoDB is the stand-in, holding `items`.
    async fn hosted(items: Vec<(&str, &str, &str, Value)>) -> (Arc<crate::AppState>, Shared) {
        let store: Shared = Arc::default();
        for (table, pk, sk, item) in items {
            let mut item = item;
            item["pk"] = json!({ "S": pk });
            item["sk"] = json!({ "S": sk });
            store
                .lock()
                .unwrap()
                .items
                .insert(format!("{table}|{pk}|{sk}"), item);
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new().fallback(dynamo).with_state(store.clone());
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let conf = aws_sdk_dynamodb::Config::builder()
            .behavior_version(aws_sdk_dynamodb::config::BehaviorVersion::latest())
            .region(aws_sdk_dynamodb::config::Region::new("us-east-1"))
            .credentials_provider(aws_sdk_dynamodb::config::Credentials::new(
                "test", "test", None, None, "test",
            ))
            .endpoint_url(format!("http://{addr}"))
            .build();
        let Ok(mut state) = Arc::try_unwrap(crate::tests::hosted_state()) else {
            panic!("a fresh state");
        };
        state.dynamo = aws_sdk_dynamodb::Client::from_conf(conf);
        state.config.table_name = MAIN.into();
        state.config.jira_config_table_name = JIRA.into();
        state.config.settings_table_name = SETTINGS.into();
        (Arc::new(state), store)
    }

    /// The moved team's records on hosted: its site's `JIRA#config` (no
    /// lookup link yet), and the link and route to the install. No team record.
    fn moved_team() -> Vec<(&'static str, &'static str, &'static str, Value)> {
        vec![
            (
                JIRA,
                TEAM,
                "JIRA#config",
                attrs(&[
                    ("forge_secret", SECRET),
                    (
                        "list_projects_url",
                        "https://0a1b2c3d.hello.atlassian-dev.net/x1/lp",
                    ),
                    (
                        "create_ticket_url",
                        "https://0a1b2c3d.hello.atlassian-dev.net/x1/ct",
                    ),
                    (
                        "add_comment_url",
                        "https://0a1b2c3d.hello.atlassian-dev.net/x1/ac",
                    ),
                    ("get_issues_url", ""),
                    ("site_url", "https://example.atlassian.net"),
                ]),
            ),
            (
                SETTINGS,
                "HYBRIDJIRA#TEAM#moved-team",
                "LINK",
                attrs(&[
                    ("install_id", INSTALL),
                    ("linked_at", "2026-11-01T00:00:00Z"),
                ]),
            ),
            (
                SETTINGS,
                "HYBRID#ins_aaaaaaaaaaaaaaaaaaaaaaaa",
                "JIRALINK",
                attrs(&[
                    ("team_id", TEAM),
                    ("site_url", "https://example.atlassian.net"),
                    ("linked_at", "2026-11-01T00:00:00Z"),
                ]),
            ),
        ]
    }

    fn registration(team: &str, secret: &str) -> Value {
        json!({
            "team_id": team,
            "forge_secret": secret,
            "list_projects_url": format!("{FORGE}/lp"),
            "create_ticket_url": format!("{FORGE}/ct"),
            "add_comment_url": format!("{FORGE}/ac"),
            "publish_release_url": "",
            "get_issues_url": format!("{FORGE}/gi"),
            "confluence_trigger_url": "",
            "site_url": "https://example.atlassian.net",
            "app_version": "7.4.0",
        })
    }

    /// The trigger links saved: the update that sets the lookup link.
    fn saved(store: &Shared) -> Vec<Value> {
        store
            .lock()
            .unwrap()
            .calls
            .iter()
            .filter(|(t, r)| {
                t == "UpdateItem" && r["ExpressionAttributeValues"].get(":giu").is_some()
            })
            .map(|(_, r)| r.clone())
            .collect()
    }

    async fn register(state: Arc<crate::AppState>, body: Value) -> Result<StatusCode, StatusCode> {
        super::forge_register_urls(State(state), Json(body)).await
    }

    #[tokio::test]
    async fn a_linked_team_that_moved_registers_on_its_hosted_record() {
        let (state, store) = hosted(moved_team()).await;
        let got = register(state, registration(TEAM, SECRET)).await;
        assert_eq!(got, Ok(StatusCode::OK));
        let saved = saved(&store);
        assert_eq!(saved.len(), 1, "one save of the links");
        let u = &saved[0];
        assert_eq!(u["TableName"], JIRA);
        assert_eq!(u["Key"]["pk"]["S"], TEAM);
        assert_eq!(u["Key"]["sk"]["S"], "JIRA#config");
        let v = &u["ExpressionAttributeValues"];
        assert_eq!(v[":giu"]["S"], format!("{FORGE}/gi"));
        assert_eq!(v[":lpu"]["S"], format!("{FORGE}/lp"));
        assert_eq!(v[":su"]["S"], "https://example.atlassian.net");
        // The version it registered with is kept too.
        let calls = store.lock().unwrap().calls.clone();
        assert!(calls.iter().any(|(t, r)| t == "UpdateItem"
            && r["Key"]["pk"]["S"] == TEAM
            && r["ExpressionAttributeValues"][":v"]["S"] == "7.4.0"));
        // Nothing is written for the install: no relay delivery, and the
        // link and route are left as they were.
        assert!(!calls
            .iter()
            .any(|(t, r)| t != "GetItem" && r["TableName"] == SETTINGS));
    }

    #[tokio::test]
    async fn a_linked_team_with_the_wrong_secret_is_refused() {
        let (state, store) = hosted(moved_team()).await;
        let got = register(state, registration(TEAM, "not-the-secret")).await;
        assert_eq!(got, Err(StatusCode::FORBIDDEN));
        assert!(saved(&store).is_empty());
    }

    #[tokio::test]
    async fn a_team_with_neither_a_record_nor_a_link_is_not_found() {
        let (state, store) = hosted(vec![]).await;
        let got = register(state, registration("TEAM#unknown-team", SECRET)).await;
        assert_eq!(got, Err(StatusCode::NOT_FOUND));
        assert!(saved(&store).is_empty());
        // A route left without its link is no link: still not found, and the
        // route is removed.
        let mut half = moved_team();
        half.pop();
        let (state, store) = hosted(half).await;
        let got = register(state, registration(TEAM, SECRET)).await;
        assert_eq!(got, Err(StatusCode::NOT_FOUND));
        assert!(saved(&store).is_empty());
        assert!(
            store
                .lock()
                .unwrap()
                .calls
                .iter()
                .any(|(t, r)| t == "DeleteItem"
                    && r["Key"]["pk"]["S"] == "HYBRIDJIRA#TEAM#moved-team")
        );
    }

    #[tokio::test]
    async fn a_hosted_team_registers_as_before() {
        let mut items = moved_team();
        items.truncate(1);
        items.push((MAIN, TEAM, "META", attrs(&[("name", "A team")])));
        let (state, store) = hosted(items).await;
        let got = register(state, registration(TEAM, SECRET)).await;
        assert_eq!(got, Ok(StatusCode::NO_CONTENT));
        assert_eq!(saved(&store).len(), 1);
    }
}

#[cfg(test)]
mod repo_switch_tests {
    use super::*;

    #[test]
    fn a_repository_that_cant_be_read_is_never_refused() {
        assert!(!repo_limit_applies(None), "our own read failure fails open");
        assert!(!repo_limit_applies(Some(true)), "on stays on");
        assert!(repo_limit_applies(Some(false)));
    }

    #[test]
    fn a_persons_switch_clears_the_plans_mark() {
        let mark = format!("REMOVE {}", common::billing::plan_effects::PAUSED_BY);
        assert!(REPO_ON_UPDATE.ends_with(&mark), "{REPO_ON_UPDATE}");
        assert!(REPO_OFF_UPDATE.ends_with(&mark), "{REPO_OFF_UPDATE}");
    }
}

#[cfg(test)]
mod model_roles_tests {
    use super::*;
    use aws_sdk_dynamodb::types::AttributeValue as A;

    #[test]
    fn the_page_shows_the_recommended_model_for_a_role_nobody_picked() {
        // The form wrote the recommended models of their time, and the key
        // was found unable to use Opus 5.6.
        let mut row: common::team_models::Item = [
            ("primary_model", "claude-sonnet-5-5"),
            ("heavy_model", "claude-opus-5-5"),
            ("plan_model", ""),
            ("updated_at", "2026-11-02T10:00:00Z"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), A::S(v.into())))
        .collect();
        common::team_models::set_refused(&mut row, "claude-opus-5-6", true, "2026-12-22T15:00:00Z");
        let r = model_roles(&row);
        assert_eq!(r["primary_model"]["shown"], "claude-sonnet-5-6");
        assert_eq!(r["primary_model"]["follows_default"], true);
        assert_eq!(r["heavy_model"]["shown"], "claude-opus-5-6");
        assert_eq!(r["heavy_model"]["runs"], "claude-opus-5-5");
        assert_eq!(r["heavy_model"]["refused"], "claude-opus-5-6");
        assert_eq!(r["plan_model"]["shown"], Value::Null);
        // A pick shows the picked model and who.
        let mut picked = row.clone();
        picked.insert("heavy_model".into(), A::S("claude-fable-5-1".into()));
        common::team_models::record(
            &mut picked,
            Some(&row),
            "dana@fernway.example",
            "2026-12-22T16:00:00Z",
        );
        let r = model_roles(&picked);
        assert_eq!(r["heavy_model"]["shown"], "claude-fable-5-1");
        assert_eq!(r["heavy_model"]["chosen"]["by"], "dana@fernway.example");
        assert_eq!(r["heavy_model"]["chosen"]["how"], "person");
    }
}

#[cfg(test)]
mod merge_standing_route_tests {
    use axum::{body::Body, http::Request, routing::get, Extension, Router};
    use common::merge_standing::{examples, FIELD};
    use serde_json::{json, Value};
    use tower::ServiceExt;

    /// Every standing through `GET /api/runs/:run_id`: whether CoderHelm's
    /// work on it ended, and the kind of cause, with nothing of the checks.
    #[tokio::test]
    async fn a_run_says_when_work_ended_and_what_its_check_waits_on() {
        let fake = crate::fake_aws::start().await;
        let state = crate::fake_aws_state::state_all_tables(&fake.url);
        let claims: crate::models::Claims = serde_json::from_value(json!({
            "sub": "USER#dana", "team_id": "TEAM#acme", "email": "dana@acme.example",
            "role": "admin", "exp": 4_000_000_000u64, "iat": 0
        }))
        .unwrap();
        let app = Router::new()
            .route("/api/runs/:run_id", get(super::get_run))
            .layer(Extension(claims))
            .with_state(state.clone());
        let mut seen = Vec::new();
        for (i, s) in examples().into_iter().enumerate() {
            let id = format!("01TESTSTANDING{i:012}");
            fake.store.put(
                &state.config.runs_table_name,
                &[
                    ("team_id", json!("TEAM#acme")),
                    ("run_id", json!(id)),
                    ("status", json!("completed")),
                    ("repo", json!("acme/web")),
                    ("pr_number", json!(7)),
                    ("created_at", json!("2030-01-01T00:00:00Z")),
                    (FIELD, json!(s.to_json())),
                ],
            );
            let asked = Request::get(format!("/api/runs/{id}"))
                .body(Body::empty())
                .unwrap();
            let got = app.clone().oneshot(asked).await.unwrap();
            assert_eq!(got.status(), 200, "{}", s.code);
            let body = axum::body::to_bytes(got.into_body(), usize::MAX)
                .await
                .unwrap();
            let run: Value = serde_json::from_slice(&body).unwrap();
            let m = &run["merge_standing"];
            assert_eq!(m["code"], json!(s.code));
            assert_eq!(m["ended"], json!(s.ended), "{}", s.code);
            let cause = s.outside.as_ref().map(|c| {
                let class = match c.class {
                    common::outside_cause::Class::Permission => "permission",
                    common::outside_cause::Class::Outside => "outside",
                };
                json!({"class": class, "what": c.what, "place": c.place,
                       "starts_again": c.starts_again})
            });
            // Exactly these four: no commit, no check.
            assert_eq!(m["outside"], cause.unwrap_or(Value::Null), "{}", s.code);
            seen.push((s.code, s.ended, m["outside"]["class"].clone()));
        }
        for (code, ended, class) in [
            ("checks_failing", false, Value::Null),
            ("checks_failing", true, Value::Null),
            (common::outside_cause::CODE, true, json!("outside")),
            (common::outside_cause::CODE, true, json!("permission")),
        ] {
            assert!(seen.contains(&(code.to_string(), ended, class)), "{code}");
        }
    }
}
