use aws_sdk_dynamodb::types::{AttributeValue, Delete, TransactWriteItem, Update};
use axum::{
    extract::{Extension, Path, State},
    http::StatusCode,
    response::IntoResponse,
    Json,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{error, info, warn};

use crate::models::Claims;
use crate::permissions::{
    self, can_grant, can_manage, custom_role_id, role_level, within, VALID_ROLES,
};
use crate::routes::auth::{cognito_secret_hash, normalize_email};
use crate::routes::roles::{self, StoredRole};
use crate::AppState;

type Item = HashMap<String, AttributeValue>;
type ApiError = (StatusCode, Json<Value>);

fn fail(code: StatusCode, msg: &str) -> ApiError {
    (code, Json(json!({ "error": msg })))
}

fn internal(context: &str, e: impl std::fmt::Display) -> ApiError {
    error!("{context}: {e}");
    fail(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Something went wrong on our side. Try again.",
    )
}

// ── Request bodies ──────────────────────────────────────────────────

#[derive(Deserialize)]
pub struct InviteRequest {
    pub email: String,
    pub role: Option<String>,
}

#[derive(Deserialize)]
pub struct UpdateRoleRequest {
    pub role: String,
}

#[derive(Deserialize)]
pub struct LinkGithubRequest {
    /// The GitHub-only member record to fold in (its `user_id` from the list).
    pub github_user_id: String,
}

#[derive(Deserialize)]
pub struct ChangePasswordRequest {
    pub current_password: String,
    pub new_password: String,
}

#[derive(Deserialize)]
pub struct EnableMfaRequest {
    pub password: String,
}

#[derive(Deserialize)]
pub struct VerifyMfaRequest {
    pub password: String,
    pub code: String,
    #[serde(default)]
    pub session: Option<String>,
}

// ── Record helpers ──────────────────────────────────────────────────

fn s<'a>(item: &'a Item, key: &str) -> &'a str {
    item.get(key)
        .and_then(|v| v.as_s().ok())
        .map_or("", |v| v.as_str())
}

/// A user id without the `USER#` prefix (path params and JWT subs differ).
fn bare_id(id: &str) -> &str {
    id.strip_prefix("USER#").unwrap_or(id)
}

fn user_sk(id: &str) -> String {
    format!("USER#{}", bare_id(id))
}

fn role_of(item: &Item) -> &str {
    match s(item, "role") {
        "" => "member",
        r => r,
    }
}

pub(crate) fn status_of(item: &Item) -> &'static str {
    if s(item, "status") == "invited" {
        "invited"
    } else {
        "active"
    }
}

fn github_id_of(item: &Item) -> Option<String> {
    match item.get("github_id") {
        Some(AttributeValue::N(n)) => Some(n.clone()),
        Some(AttributeValue::S(v)) if !v.is_empty() => Some(v.clone()),
        _ => None,
    }
}

/// How this person signs in, from what their record holds.
fn sign_in_of(item: &Item) -> &'static str {
    let has_email = !s(item, "email").is_empty();
    let has_github = !s(item, "github_login").is_empty() || github_id_of(item).is_some();
    match (has_email, has_github) {
        (true, true) => "email_and_github",
        (false, true) => "github",
        _ => "email",
    }
}

fn opt(v: &str) -> Value {
    if v.is_empty() {
        Value::Null
    } else {
        Value::String(v.to_string())
    }
}

/// When the member last signed in or used the app, whichever is later
/// (both are UTC RFC 3339, so they compare as text).
pub(crate) fn last_active(item: &Item) -> &str {
    let login = s(item, "last_login_at");
    let seen = s(item, "last_seen_at");
    if seen > login {
        seen
    } else {
        login
    }
}

/// How long an invite stays good after it was last sent. Resending starts the
/// clock again. An expired invite is not accepted at sign-in, but it stays on
/// the team page (marked expired) until an admin resends or revokes it.
pub(crate) const INVITE_VALID_DAYS: i64 = 30;

fn rfc3339(v: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::parse_from_rfc3339(v)
        .ok()
        .map(|t| t.with_timezone(&chrono::Utc))
}

/// When the invite was last sent: `invited_at`, or `updated_at` on invites
/// written before `invited_at` existed.
fn invite_sent_at(item: &Item) -> Option<chrono::DateTime<chrono::Utc>> {
    rfc3339(s(item, "invited_at")).or_else(|| rfc3339(s(item, "updated_at")))
}

/// When a pending invite stops working. `None` for members, and for an invite
/// with no readable date (it is treated as still open).
pub(crate) fn invite_expires_at(item: &Item) -> Option<chrono::DateTime<chrono::Utc>> {
    if status_of(item) != "invited" {
        return None;
    }
    invite_sent_at(item).map(|t| t + chrono::Duration::days(INVITE_VALID_DAYS))
}

pub(crate) fn invite_expired(item: &Item, now: chrono::DateTime<chrono::Utc>) -> bool {
    invite_expires_at(item).is_some_and(|t| t <= now)
}

/// An invite copied from the hosted CoderHelm that this install never sent:
/// dated before the organization was made here (`org_since`) and with no
/// set-up email since. Its only email links to the hosted CoderHelm, which
/// no longer lets them in, so it is sent from here like a set-up email.
pub(crate) fn copied_invite(item: &Item, org_since: Option<&str>) -> bool {
    let Some(since) = org_since.and_then(rfc3339) else {
        return false;
    };
    status_of(item) == "invited"
        && setup_email_log(item).is_empty()
        && invite_sent_at(item).is_some_and(|t| t < since)
}

/// What the team page shows for one record.
fn member_view(item: &Item, self_id: &str, now: chrono::DateTime<chrono::Utc>) -> Value {
    let user_id = bare_id(s(item, "sk"));
    let invited = status_of(item) == "invited";
    let stamp = |t: Option<chrono::DateTime<chrono::Utc>>| {
        t.map_or(Value::Null, |t| {
            Value::String(t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        })
    };
    json!({
        "user_id": user_id,
        "email": opt(s(item, "email")),
        "name": opt(s(item, "name")),
        "github_login": opt(s(item, "github_login")),
        "github_id": github_id_of(item),
        "avatar_url": opt(s(item, "avatar_url")),
        "role": role_of(item),
        "status": status_of(item),
        "sign_in": sign_in_of(item),
        "invited_by": opt(bare_id(s(item, "invited_by"))),
        "last_active_at": opt(last_active(item)),
        "updated_at": opt(s(item, "updated_at")),
        "invited_at": stamp(if invited { invite_sent_at(item) } else { None }),
        "invite_expires_at": stamp(invite_expires_at(item)),
        "invite_expired": invite_expired(item, now),
        "setup_email_sent_at": opt(s(item, "setup_email_sent_at")),
        "is_self": !user_id.is_empty() && user_id == bare_id(self_id),
    })
}

fn display_key(v: &Value) -> String {
    ["name", "email", "github_login", "user_id"]
        .iter()
        .find_map(|k| v[*k].as_str().filter(|x| !x.is_empty()))
        .unwrap_or("")
        .to_lowercase()
}

/// Active people first (owners, then admins, members, viewers), then pending
/// invites; alphabetical by display name inside each group; id breaks ties.
fn sort_members(members: &mut [Value]) {
    members.sort_by(|a, b| {
        let key = |v: &Value| {
            (
                v["status"] == "invited",
                std::cmp::Reverse(role_level(v["role"].as_str().unwrap_or(""))),
                display_key(v),
                v["user_id"].as_str().unwrap_or("").to_string(),
            )
        };
        key(a).cmp(&key(b))
    });
}

fn active_owner_count(items: &[Item]) -> usize {
    items
        .iter()
        .filter(|i| role_of(i) == "owner" && status_of(i) == "active")
        .count()
}

/// Active admins and owners: the people who can manage the team.
fn active_manager_count(items: &[Item]) -> usize {
    items
        .iter()
        .filter(|i| permissions::is_manager_role(role_of(i)) && status_of(i) == "active")
        .count()
}

/// The team keeps someone who can manage it: the last active admin or owner
/// can't be demoted below admin (`new_role`) or removed (`None`).
fn check_last_manager(
    target_role: &str,
    target_active: bool,
    new_role: Option<&str>,
    managers: usize,
) -> Result<(), ApiError> {
    let stays = new_role.is_some_and(permissions::is_manager_role);
    if target_active && permissions::is_manager_role(target_role) && !stays && managers <= 1 {
        return Err(fail(
            StatusCode::CONFLICT,
            "This is the team's last admin or owner. Make someone else an admin first.",
        ));
    }
    Ok(())
}

/// What a role (built-in key or `custom:<id>`) holds; `None` when it is no
/// role of this team.
fn role_caps(
    role: &str,
    custom: &[StoredRole],
) -> Option<std::collections::BTreeSet<&'static str>> {
    match custom_role_id(role) {
        Some(id) => custom.iter().find(|r| r.id == id).map(|r| r.holder().caps),
        None if VALID_ROLES.contains(&role) => Some(permissions::builtin_capabilities(role)),
        None => None,
    }
}

/// Whether a role can be given: a built-in role, or a custom role of this
/// team that only a built-in admin or owner gives, and never more than the
/// giver holds.
fn check_grant(claims: &Claims, new_role: &str, custom: &[StoredRole]) -> Result<(), ApiError> {
    if custom_role_id(new_role).is_some() {
        if roles::role_manager(claims).is_err() {
            return Err(fail(
                StatusCode::FORBIDDEN,
                "Only admins and owners can give someone a custom role.",
            ));
        }
    } else if !VALID_ROLES.contains(&new_role) {
        return Err(fail(StatusCode::BAD_REQUEST, "That isn't a role."));
    }
    let Some(caps) = role_caps(new_role, custom) else {
        return Err(fail(StatusCode::BAD_REQUEST, "That role no longer exists."));
    };
    if !within(&claims.holder(), &caps) {
        return Err(fail(
            StatusCode::FORBIDDEN,
            "You can't give someone a role that can do more than yours.",
        ));
    }
    Ok(())
}

/// May the actor manage someone holding `target_role`? The built-in rule
/// (`can_manage`), and never someone who holds more than the actor.
fn check_manage(
    claims: &Claims,
    target_role: &str,
    custom: &[StoredRole],
    refusal: &str,
) -> Result<(), ApiError> {
    if !can_manage(&claims.role, target_role) {
        return Err(fail(StatusCode::FORBIDDEN, refusal));
    }
    let target_caps =
        role_caps(target_role, custom).unwrap_or_else(|| permissions::custom_capabilities([]));
    if !within(&claims.holder(), &target_caps) {
        return Err(fail(
            StatusCode::FORBIDDEN,
            "Their role can do more than yours, so you can't change it.",
        ));
    }
    Ok(())
}

/// Role-change rules beyond the route's admin check.
fn check_role_change(
    claims: &Claims,
    target_id: &str,
    target_role: &str,
    new_role: &str,
    owners: usize,
    custom: &[StoredRole],
) -> Result<(), ApiError> {
    if custom_role_id(new_role).is_none() && !VALID_ROLES.contains(&new_role) {
        return Err(fail(StatusCode::BAD_REQUEST, "That isn't a role."));
    }
    if bare_id(target_id) == bare_id(&claims.sub) {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "You can't change your own role. Ask another owner.",
        ));
    }
    check_manage(
        claims,
        target_role,
        custom,
        "Only an owner can change an owner's role.",
    )?;
    if custom_role_id(new_role).is_none() && !can_grant(&claims.role, new_role) {
        return Err(fail(
            StatusCode::FORBIDDEN,
            "Only an owner can make someone an owner.",
        ));
    }
    check_grant(claims, new_role, custom)?;
    if target_role == "owner" && new_role != "owner" && owners <= 1 {
        return Err(fail(
            StatusCode::CONFLICT,
            "This is the team's last owner. Make someone else an owner first.",
        ));
    }
    Ok(())
}

fn check_removal(
    claims: &Claims,
    target_id: &str,
    target: &Item,
    owners: usize,
    custom: &[StoredRole],
) -> Result<(), ApiError> {
    if bare_id(target_id) == bare_id(&claims.sub) {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "You can't remove yourself from the team.",
        ));
    }
    // A pending invite gives nobody access yet, so revoking one takes nothing
    // away from anyone: any admin may revoke any invite, whatever role it
    // offers and however old it is. The route has already checked for admin.
    if status_of(target) == "invited" {
        return Ok(());
    }
    let target_role = role_of(target);
    check_manage(
        claims,
        target_role,
        custom,
        "Only an owner can remove an owner.",
    )?;
    if target_role == "owner" && status_of(target) == "active" && owners <= 1 {
        return Err(fail(
            StatusCode::CONFLICT,
            "This is the team's last owner and can't be removed.",
        ));
    }
    Ok(())
}

/// What linking writes, decided from the two records alone.
#[derive(Debug, PartialEq)]
struct LinkPlan {
    github_id: String,
    github_login: String,
    /// Set only when the email record has no avatar of its own.
    avatar_url: Option<String>,
    /// The higher of the two roles: both records are the same person.
    role: String,
}

fn plan_link(claims: &Claims, person: &Item, github: &Item) -> Result<LinkPlan, ApiError> {
    if s(person, "sk") == s(github, "sk") {
        return Err(fail(StatusCode::BAD_REQUEST, "Pick two different records."));
    }
    if status_of(person) != "active" {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "Link to someone who has joined, not a pending invite.",
        ));
    }
    if s(person, "email").is_empty() {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "Link the GitHub account to a member who signs in with email.",
        ));
    }
    let Some(github_id) = github_id_of(github) else {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "That record has no GitHub account to link.",
        ));
    };
    let github_login = s(github, "github_login");
    if github_login.is_empty() || !s(github, "email").is_empty() {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "Only a GitHub sign-in-only record can be linked into someone.",
        ));
    }
    match github_id_of(person) {
        Some(existing) if existing != github_id => {
            return Err(fail(
                StatusCode::CONFLICT,
                "This member already has a different GitHub account linked.",
            ));
        }
        _ => {}
    }
    for role in [role_of(person), role_of(github)] {
        if !can_manage(&claims.role, role) {
            return Err(fail(
                StatusCode::FORBIDDEN,
                "Only an owner can link an owner's records.",
            ));
        }
    }
    // "The higher of the two" has no meaning between a custom role and
    // another role, so those are made the same by hand first.
    let (a, b) = (role_of(person), role_of(github));
    if a != b && (custom_role_id(a).is_some() || custom_role_id(b).is_some()) {
        return Err(fail(
            StatusCode::CONFLICT,
            "These two records have different roles and one is a custom role. Give them the same role first.",
        ));
    }
    let role = if role_level(role_of(github)) > role_level(role_of(person)) {
        role_of(github)
    } else {
        role_of(person)
    };
    let avatar = s(github, "avatar_url");
    Ok(LinkPlan {
        github_id,
        github_login: github_login.to_string(),
        avatar_url: (s(person, "avatar_url").is_empty() && !avatar.is_empty())
            .then(|| avatar.to_string()),
        role: role.to_string(),
    })
}

/// Basic shape check; the invite email itself is the real test.
fn valid_email(email: &str) -> bool {
    let Some((local, domain)) = email.split_once('@') else {
        return false;
    };
    !local.is_empty()
        && domain.contains('.')
        && !domain.starts_with('.')
        && !domain.ends_with('.')
        && !domain.contains('@')
        && !email.chars().any(char::is_whitespace)
        && email.len() <= 254
}

pub(crate) async fn team_items(state: &AppState, team_id: &str) -> Result<Vec<Item>, ApiError> {
    let mut items = Vec::new();
    let mut start: Option<Item> = None;
    loop {
        let out = state
            .dynamo
            .query()
            .table_name(&state.config.users_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :prefix)")
            .expression_attribute_values(":pk", attr_s(team_id))
            .expression_attribute_values(":prefix", attr_s("USER#"))
            .set_exclusive_start_key(start)
            .send()
            .await
            .map_err(|e| internal("Failed to list users", e))?;
        items.extend(out.items().iter().cloned());
        match out.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    Ok(items)
}

async fn get_member(state: &AppState, team_id: &str, id: &str) -> Result<Item, ApiError> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.users_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&user_sk(id)))
        .send()
        .await
        .map_err(|e| internal("Failed to fetch user", e))?
        .item
        .ok_or_else(|| fail(StatusCode::NOT_FOUND, "That person isn't on this team."))
}

fn require_admin(claims: &Claims) -> Result<(), ApiError> {
    claims
        .require_role(3)
        .map_err(|_| fail(StatusCode::FORBIDDEN, "Only admins and owners can do that."))
}

// ── Permissions ──────────────────────────────────────────────────────

/// GET /api/users/permissions — what each role can do, and what you may grant.
///
/// `your_role` is the role on your record (`custom:<id>` for a custom role);
/// `acts_as` is the built-in role your requests run as outside your role's
/// capabilities, and `your_capabilities` what you hold.
pub async fn get_permissions(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, ApiError> {
    let holder = claims.holder();
    let manages_roles = roles::role_manager(&claims).is_ok();
    let custom = roles::list_stored(&state, &claims.team_id)
        .await
        .map_err(|e| internal("Failed to list roles", e))?;
    let builtin_ok = |key: &str| within(&holder, &permissions::builtin_capabilities(key));
    let mut grantable: Vec<String> = permissions::grantable_roles(&claims.role)
        .into_iter()
        .filter(|k| builtin_ok(k))
        .map(str::to_string)
        .collect();
    let mut manageable: Vec<String> = permissions::ROLES
        .iter()
        .filter(|r| can_manage(&claims.role, r.key) && builtin_ok(r.key))
        .map(|r| r.key.to_string())
        .collect();
    for r in &custom {
        let fits = within(&holder, &r.holder().caps);
        if manages_roles && fits {
            grantable.push(r.key());
        }
        if can_manage(&claims.role, &r.key()) && fits {
            manageable.push(r.key());
        }
    }
    // Every built-in role you can't give, and why: the role menu shows it
    // as a choice it can't take, never leaves it out without a word.
    let role_reasons: serde_json::Map<String, Value> = permissions::ROLES
        .iter()
        .filter(|r| r.assignable && !grantable.iter().any(|g| g == r.key))
        .map(|r| {
            let why = permissions::grant_refusal(&claims.role, r.key)
                .unwrap_or("You can't give someone a role that can do more than yours.");
            (r.key.to_string(), Value::from(why))
        })
        .collect();
    // Who to ask for what only an owner may do: the team's active owners.
    let owners: Vec<String> = team_items(&state, &claims.team_id)
        .await
        .map(|items| {
            items
                .iter()
                .filter(|i| role_of(i) == "owner" && status_of(i) == "active")
                .filter_map(|i| {
                    [s(i, "name"), s(i, "email"), s(i, "github_login")]
                        .into_iter()
                        .find(|v| !v.is_empty())
                        .map(str::to_string)
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(Json(json!({
        "role_reasons": role_reasons,
        "owners": owners,
        "roles": permissions::ROLES,
        "capabilities": permissions::CAPABILITIES,
        "your_role": claims.session_role(),
        "acts_as": holder.floor(),
        "your_custom_role": holder.custom,
        "your_capabilities": permissions::CAPABILITIES
            .iter()
            .filter(|c| holder.holds(c.key))
            .map(|c| c.key)
            .collect::<Vec<_>>(),
        "grantable_roles": grantable,
        "can_manage_invites": holder.holds("people"),
        "can_manage_roles": manages_roles,
        "manageable_roles": manageable,
    })))
}

// ── List users ───────────────────────────────────────────────────────

/// GET /api/users — everyone on the team. Pending invites only for admins.
pub async fn list_users(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, ApiError> {
    let items = team_items(&state, &claims.team_id).await?;
    // Whoever holds `people` handles invites, whatever role this read runs as.
    let show_invites = claims.holder().holds("people");
    let now = chrono::Utc::now();
    let mut users: Vec<Value> = items
        .iter()
        .filter(|i| show_invites || status_of(i) != "invited")
        .map(|i| member_view(i, &claims.sub, now))
        .collect();
    // On a self-hosted install, everyone sees who is on the team but has never signed in here
    // (a member copied from another CoderHelm), so their activity there doesn't read as use of
    // this install. Admins can send them a set-up email instead of an invite.
    if super::sign_in::applies() {
        let emails: Vec<String> = users
            .iter()
            .filter(|u| u["status"] != "invited")
            .filter_map(|u| u["email"].as_str().map(normalize_email))
            .filter(|e| !e.is_empty())
            .collect();
        let since = org_since(&state).await;
        let copied: std::collections::HashSet<&str> = items
            .iter()
            .filter(|i| copied_invite(i, since.as_deref()))
            .map(|i| bare_id(s(i, "sk")))
            .collect();
        match pool_emails(&state, emails).await {
            Ok(pool) => {
                for u in users.iter_mut() {
                    let email = u["email"].as_str().map(normalize_email).unwrap_or_default();
                    let id = u["user_id"].as_str().unwrap_or("");
                    u["needs_setup"] = json!(needs_setup(
                        u["status"].as_str().unwrap_or(""),
                        &email,
                        &pool,
                        copied.contains(id)
                    ));
                }
            }
            Err(e) => error!(error = %e, "Sign-ins not listed; set-up emails hidden"),
        }
    }
    sort_members(&mut users);
    Ok(Json(json!({ "users": users })))
}

/// Which of these emails can sign in on this install (Cognito has them). An email whose lookup
/// fails is counted as signed in, so no set-up email is offered on a guess.
pub(crate) async fn pool_emails(
    state: &AppState,
    emails: Vec<String>,
) -> Result<std::collections::HashSet<String>, String> {
    let checks = emails.into_iter().map(|email| async move {
        match pool_user(state, &email).await {
            // An error counts as an account: nobody is emailed on a guess.
            Ok(PoolUser::Account) | Err(_) => Some(email),
            Ok(PoolUser::None | PoolUser::Unconfirmed) => None,
        }
    });
    Ok(futures::future::join_all(checks)
        .await
        .into_iter()
        .flatten()
        .collect())
}

/// What the user pool has for an email.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PoolUser {
    /// No sign-in here.
    None,
    /// Signed up but never entered the code: no way in yet. Counts as no
    /// account (a set-up email, and signing up again replaces it).
    Unconfirmed,
    /// A sign-in that works.
    Account,
}

impl PoolUser {
    pub(crate) fn of(
        status: Option<&aws_sdk_cognitoidentityprovider::types::UserStatusType>,
    ) -> Self {
        use aws_sdk_cognitoidentityprovider::types::UserStatusType;
        match status {
            Some(UserStatusType::Unconfirmed) => PoolUser::Unconfirmed,
            _ => PoolUser::Account,
        }
    }

    /// Whether they can sign in (or reset a password) with it.
    pub(crate) fn has_account(self) -> bool {
        self == PoolUser::Account
    }
}

/// The user pool's word on `email`.
pub(crate) async fn pool_user(state: &AppState, email: &str) -> Result<PoolUser, String> {
    match state
        .cognito
        .admin_get_user()
        .user_pool_id(&state.config.cognito_user_pool_id)
        .username(email)
        .send()
        .await
    {
        Ok(u) => Ok(PoolUser::of(u.user_status())),
        Err(e) if format!("{e:?}").contains("UserNotFound") => Ok(PoolUser::None),
        Err(e) => Err(format!("{e:?}")),
    }
}

/// Who a set-up email is for: a member with an email who has no sign-in on
/// this install, or an invite this install never sent ([`copied_invite`]).
pub(crate) fn needs_setup(
    status: &str,
    email: &str,
    pool: &std::collections::HashSet<String>,
    copied_invite: bool,
) -> bool {
    if email.is_empty() {
        return false;
    }
    if status == "invited" {
        return copied_invite;
    }
    !pool.contains(email)
}

// ── Invite user ──────────────────────────────────────────────────────

/// POST /api/users/invite — Invite a user by email.
pub async fn invite_user(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<InviteRequest>,
) -> Result<Json<Value>, ApiError> {
    require_admin(&claims)?;

    let email = body.email.trim().to_lowercase();
    if !valid_email(&email) {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "Enter a valid email address.",
        ));
    }
    let role = body.role.as_deref().unwrap_or("member");
    let now_ts = chrono::Utc::now();
    if !take_counter(
        &state,
        &claims.team_id,
        &format!("INVITE_RATE#{}", now_ts.format("%Y%m%d")),
        INVITES_PER_TEAM_PER_DAY,
        now_ts.timestamp() + 2 * 86_400,
    )
    .await
    .map_err(|e| internal("Failed to count invites", e))?
    {
        return Err(fail(
            StatusCode::TOO_MANY_REQUESTS,
            "Your team sent a lot of invites today. Try again tomorrow.",
        ));
    }
    if role == "owner" {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "Invite them as an admin, then make them an owner once they join.",
        ));
    }
    let custom = if custom_role_id(role).is_some() {
        roles::list_stored(&state, &claims.team_id)
            .await
            .map_err(|e| internal("Failed to list roles", e))?
    } else {
        Vec::new()
    };
    if custom_role_id(role).is_none() {
        if !VALID_ROLES.contains(&role) {
            return Err(fail(StatusCode::BAD_REQUEST, "That isn't a role."));
        }
        if !can_grant(&claims.role, role) {
            return Err(fail(
                StatusCode::FORBIDDEN,
                "Only an owner can invite an owner.",
            ));
        }
    }
    check_grant(&claims, role, &custom)?;
    let gsi2pk = format!("EMAIL#{}", normalize_email(&email));

    // Already on this team (as a member or an open invite)?
    let existing = state
        .dynamo
        .query()
        .table_name(&state.config.users_table_name)
        .index_name("gsi2")
        .key_condition_expression("gsi2pk = :pk AND gsi2sk = :team")
        .expression_attribute_values(":pk", attr_s(&gsi2pk))
        .expression_attribute_values(":team", attr_s(&claims.team_id))
        .send()
        .await
        .map_err(|e| internal("Failed to check existing membership", e))?;
    if let Some(item) = existing.items().first() {
        return Err(fail(
            StatusCode::CONFLICT,
            if status_of(item) == "invited" {
                "They already have an invite. Resend it from Pending invites."
            } else {
                "They're already on the team."
            },
        ));
    }

    // A team that requires Okta sign-in: always a pending invite, accepted
    // only by signing in with the team's Okta (routes::require_okta).
    let okta_only = crate::routes::sign_in::team_rule(&state, &claims.team_id)
        .await
        .map_err(|e| internal("Sign-in rules not read", e))?
        .require_sso
        .is_some();
    // Check if this email already has a Cognito account
    let existing_sub = state
        .cognito
        .list_users()
        .user_pool_id(&state.config.cognito_user_pool_id)
        .filter(format!("email = \"{email}\""))
        .limit(1)
        .send()
        .await
        .ok()
        .and_then(|r| {
            r.users().first().and_then(|u| {
                u.attributes()
                    .iter()
                    .find(|a| a.name() == "sub")
                    .and_then(|a| a.value().map(|v| v.to_string()))
            })
        });

    let now = chrono::Utc::now().to_rfc3339();
    let (sk, status) = match existing_sub.filter(|_| !okta_only) {
        // They already have an account — add them directly to the team.
        Some(sub) => (format!("USER#{sub}"), "active"),
        None => (format!("USER#invite_{}", ulid::Ulid::new()), "invited"),
    };

    state
        .dynamo
        .put_item()
        .table_name(&state.config.users_table_name)
        .item("pk", attr_s(&claims.team_id))
        .item("sk", attr_s(&sk))
        .item("email", attr_s(&email))
        .item("role", attr_s(role))
        .item("status", attr_s(status))
        .item("avatar_url", attr_s(""))
        .item("updated_at", attr_s(&now))
        .item("invited_at", attr_s(&now))
        .item("invited_by", attr_s(&claims.sub))
        .item("gsi2pk", attr_s(&gsi2pk))
        .item("gsi2sk", attr_s(&claims.team_id))
        // Never overwrite an existing member (their GitHub link, role, name).
        .condition_expression("attribute_not_exists(pk)")
        .send()
        .await
        .map_err(|e| {
            if e.as_service_error()
                .is_some_and(|se| se.is_conditional_check_failed_exception())
            {
                fail(StatusCode::CONFLICT, "They're already on the team.")
            } else {
                internal("Failed to create invite", e)
            }
        })?;

    let team_name = get_team_name(state.clone(), &claims).await;
    let _ = send_invite_email(
        &state,
        &claims.team_id,
        &email,
        &claims.email,
        &team_name,
        role,
    )
    .await;

    info!(role = %role, status, team_id = %claims.team_id, "User invited");

    Ok(Json(json!({
        "status": status,
        "user_id": bare_id(&sk),
    })))
}

// ── Resend invite ────────────────────────────────────────────────────

/// POST /api/users/:user_id/resend — Resend an invite email.
pub async fn resend_invite(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(user_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    require_admin(&claims)?;
    let item = get_member(&state, &claims.team_id, &user_id).await?;
    let email = check_resend(&item)?;
    let role = role_of(&item);
    let now_ts = chrono::Utc::now();
    if resent_too_soon(&item, now_ts) {
        return Err(fail(
            StatusCode::TOO_MANY_REQUESTS,
            "This invite was sent less than an hour ago. Try again later.",
        ));
    }
    if !take_counter(
        &state,
        &claims.team_id,
        &format!(
            "INVITE_RESEND#{}#{}",
            s(&item, "sk"),
            now_ts.format("%G-W%V")
        ),
        RESENDS_PER_INVITE_PER_WEEK,
        now_ts.timestamp() + 8 * 86_400,
    )
    .await
    .map_err(|e| internal("Failed to count resends", e))?
    {
        return Err(fail(
            StatusCode::TOO_MANY_REQUESTS,
            "This invite was resent 5 times this week. Try again next week.",
        ));
    }

    let team_name = get_team_name(state.clone(), &claims).await;
    send_invite_email(
        &state,
        &claims.team_id,
        email,
        &claims.email,
        &team_name,
        role,
    )
    .await
    .map_err(|e| not_sent("Invite not resent", &e))?;

    // The email went out, so the invite is good again from now (this is also
    // how an expired invite is renewed). Only while it is still an invite: if
    // they signed in meanwhile, the record is theirs and is left alone.
    let now = chrono::Utc::now();
    state
        .dynamo
        .update_item()
        .table_name(&state.config.users_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(s(&item, "sk")))
        .update_expression("SET invited_at = :now, updated_at = :now")
        .condition_expression("#st = :invited")
        .expression_attribute_names("#st", "status")
        .expression_attribute_values(":now", attr_s(&now.to_rfc3339()))
        .expression_attribute_values(":invited", attr_s("invited"))
        .send()
        .await
        .map_err(|e| {
            if e.as_service_error()
                .is_some_and(|se| se.is_conditional_check_failed_exception())
            {
                fail(
                    StatusCode::CONFLICT,
                    "They joined or the invite was revoked while you were looking. Refresh the page.",
                )
            } else {
                internal("Failed to renew invite", e)
            }
        })?;

    info!(team_id = %claims.team_id, "Invite resent");

    let expires = now + chrono::Duration::days(INVITE_VALID_DAYS);
    Ok(Json(json!({
        "status": "sent",
        "invited_at": now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        "invite_expires_at": expires.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    })))
}

// ── Set-up email (self-hosted) ───────────────────────────────────────

/// At most one set-up email an hour, and five a week, per person.
const SETUP_EMAIL_GAP_SECS: i64 = 3600;
const SETUP_EMAIL_PER_WEEK: usize = 5;

/// Whether another set-up email may go now, given the ones sent before.
fn setup_email_allowed(
    sent: &[chrono::DateTime<chrono::Utc>],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<(), &'static str> {
    if sent
        .iter()
        .any(|t| (now - *t).num_seconds() < SETUP_EMAIL_GAP_SECS)
    {
        return Err("A set-up email went to them less than an hour ago. Try again later.");
    }
    let week = sent.iter().filter(|t| (now - **t).num_days() < 7).count();
    if week >= SETUP_EMAIL_PER_WEEK {
        return Err("Five set-up emails went to them this week. Try again next week.");
    }
    Ok(())
}

fn setup_email_log(item: &Item) -> Vec<chrono::DateTime<chrono::Utc>> {
    item.get("setup_email_log")
        .and_then(|v| v.as_l().ok())
        .map(|l| {
            l.iter()
                .filter_map(|x| x.as_s().ok())
                .filter_map(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
                .map(|t| t.with_timezone(&chrono::Utc))
                .collect()
        })
        .unwrap_or_default()
}

/// What a set-up email needs from the record: a member, not an invite, with an email.
fn check_setup_email(item: &Item) -> Result<&str, ApiError> {
    if status_of(item) == "invited" {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "They haven't joined yet: resend their invite instead.",
        ));
    }
    match s(item, "email") {
        "" => Err(fail(
            StatusCode::BAD_REQUEST,
            "They have no email to send to.",
        )),
        email => Ok(email),
    }
}

/// POST /api/users/:user_id/setup-email — on a self-hosted install, email a member who is on
/// the team but has never signed in here (copied from another CoderHelm) the link to set up
/// their account. The same email and link as an invite; sign-up admits them as a member.
pub async fn send_setup_email(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(user_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    require_admin(&claims)?;
    if !super::sign_in::applies() {
        return Err(fail(
            StatusCode::NOT_FOUND,
            "Set-up emails are for self-hosted installs.",
        ));
    }
    let item = get_member(&state, &claims.team_id, &user_id).await?;
    let email = check_setup_email(&item)?.to_string();
    // Signed up but never confirmed counts as not set up: the email's link
    // takes them to sign-up, which replaces that unconfirmed sign-in.
    match pool_user(&state, &email).await {
        Ok(PoolUser::Account) => {
            return Err(fail(
                StatusCode::CONFLICT,
                "They've already signed in on this install.",
            ))
        }
        Ok(PoolUser::None | PoolUser::Unconfirmed) => {}
        Err(e) => return Err(internal("Sign-in not checked", e)),
    }
    let stamp = deliver_setup_email(&state, &claims.team_id, &item, &claims.email)
        .await
        .map_err(|e| match e {
            SetupSend::Wait(m) => fail(StatusCode::TOO_MANY_REQUESTS, m),
            SetupSend::Failed(e) => not_sent("Set-up email not sent", &e),
            SetupSend::NotRecorded(e) => internal("Set-up email sent but not recorded", e),
        })?;
    info!(team_id = %claims.team_id, "Set-up email sent");
    Ok(Json(
        json!({ "status": "sent", "setup_email_sent_at": stamp }),
    ))
}

/// Why a set-up email didn't go.
#[derive(Debug)]
pub(crate) enum SetupSend {
    /// One went less than an hour ago, or five this week: the sentence says which.
    Wait(&'static str),
    /// It wasn't sent: the reason code and its words.
    Failed(common::mail::SendError),
    /// It went, but the record of it wasn't written.
    NotRecorded(String),
}

/// Sends `item` (a member with an email, checked by the caller) the set-up email, at most
/// once an hour and five times a week, and records it on their record. `by` is the admin who
/// stands behind it: the one who pressed the button, or for a person who asked from the
/// sign-in page, one of the team's owners or admins. Returns when it went.
pub(crate) async fn deliver_setup_email(
    state: &AppState,
    team_id: &str,
    item: &Item,
    by: &str,
) -> Result<String, SetupSend> {
    let email = s(item, "email");
    let now = chrono::Utc::now();
    let log = setup_email_log(item);
    setup_email_allowed(&log, now).map_err(SetupSend::Wait)?;

    let team_name = team_name(state, team_id).await;
    send_invite_email(state, team_id, email, by, &team_name, role_of(item))
        .await
        .map_err(SetupSend::Failed)?;

    let stamp = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let mut kept: Vec<AttributeValue> = log
        .iter()
        .filter(|t| (now - **t).num_days() < 7)
        .map(|t| attr_s(&t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)))
        .collect();
    kept.push(attr_s(&stamp));
    state
        .dynamo
        .update_item()
        .table_name(&state.config.users_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(s(item, "sk")))
        .update_expression(setup_record_expression(status_of(item)))
        .condition_expression("attribute_exists(pk)")
        .expression_attribute_values(":now", attr_s(&stamp))
        .expression_attribute_values(":log", AttributeValue::L(kept))
        .send()
        .await
        .map_err(|e| SetupSend::NotRecorded(e.to_string()))?;
    Ok(stamp)
}

/// What sending a set-up email writes on the record. To an invite it is the
/// invite sent again, so its 30 days start now ([`INVITE_VALID_DAYS`]).
pub(crate) fn setup_record_expression(status: &str) -> &'static str {
    if status == "invited" {
        "SET setup_email_sent_at = :now, setup_email_log = :log, invited_at = :now"
    } else {
        "SET setup_email_sent_at = :now, setup_email_log = :log"
    }
}

/// When the organization was made on this install (see [`copied_invite`]).
/// Unknown (no organization, or a failed read) copies nothing.
pub(crate) async fn org_since(state: &AppState) -> Option<String> {
    match super::sign_in::load_org(state).await {
        Ok(org) => org.and_then(|o| o.created_at),
        Err(e) => {
            warn!(error = %e, "Organization not read; copied invites not offered set-up emails");
            None
        }
    }
}

/// Whether a set-up email may go to this record now (an hour since the last one, five a week).
pub(crate) fn setup_email_due(item: &Item, now: chrono::DateTime<chrono::Utc>) -> bool {
    setup_email_allowed(&setup_email_log(item), now).is_ok()
}

/// The admin a self-service set-up email is sent in the name of: an owner, else an admin,
/// with an email and an account on the team (the relay lists recipients only on an admin's word).
pub(crate) fn standing_admin(items: &[Item]) -> Option<String> {
    let pick = |role: &str| {
        items
            .iter()
            .filter(|i| status_of(i) == "active" && role_of(i) == role)
            .map(|i| s(i, "email"))
            .filter(|e| !e.is_empty())
            .min()
            .map(str::to_string)
    };
    pick("owner").or_else(|| pick("admin"))
}

/// Set-up emails for the whole team at once: three presses an hour per team.
const BULK_SETUP_PER_HOUR: u32 = 3;

/// What the bulk send did for one person.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BulkStep {
    Send,
    /// A set-up email went less than an hour ago (or five this week).
    SkipRecent,
}

pub(crate) fn bulk_step(item: &Item, now: chrono::DateTime<chrono::Utc>) -> BulkStep {
    if setup_email_due(item, now) {
        BulkStep::Send
    } else {
        BulkStep::SkipRecent
    }
}

/// POST /api/users/setup-emails — on a self-hosted install, send the set-up email to everyone
/// on the team who hasn't set up an account here yet, skipping anyone who got one in the last
/// hour (or five this week).
pub async fn send_setup_emails_all(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, ApiError> {
    require_admin(&claims)?;
    if !super::sign_in::applies() {
        return Err(fail(
            StatusCode::NOT_FOUND,
            "Set-up emails are for self-hosted installs.",
        ));
    }
    let now = chrono::Utc::now();
    if !take_counter(
        &state,
        &claims.team_id,
        &format!("SETUP_BULK#{}", now.format("%Y-%m-%dT%H")),
        BULK_SETUP_PER_HOUR,
        now.timestamp() + 2 * 3600,
    )
    .await
    .map_err(|e| internal("Failed to count bulk set-up emails", e))?
    {
        return Err(fail(
            StatusCode::TOO_MANY_REQUESTS,
            "Set-up emails went to everyone three times this hour. Try again later.",
        ));
    }
    let items = team_items(&state, &claims.team_id).await?;
    let emails: Vec<String> = items
        .iter()
        .filter(|i| status_of(i) == "active")
        .map(|i| normalize_email(s(i, "email")))
        .filter(|e| !e.is_empty())
        .collect();
    let pool = pool_emails(&state, emails)
        .await
        .map_err(|e| internal("Sign-ins not checked", e))?;
    let since = org_since(&state).await;
    let mut sent = serde_json::Map::new();
    let (mut skipped, mut failed) = (0usize, 0usize);
    for item in &items {
        let email = normalize_email(s(item, "email"));
        let copied = copied_invite(item, since.as_deref());
        if !needs_setup(status_of(item), &email, &pool, copied) {
            continue;
        }
        if bulk_step(item, now) == BulkStep::SkipRecent {
            skipped += 1;
            continue;
        }
        match deliver_setup_email(&state, &claims.team_id, item, &claims.email).await {
            Ok(stamp) => {
                sent.insert(bare_id(s(item, "sk")).to_string(), Value::String(stamp));
            }
            Err(SetupSend::Wait(_)) => skipped += 1,
            Err(SetupSend::Failed(e)) => {
                error!(error = %e, "Set-up email not sent");
                failed += 1;
            }
            Err(SetupSend::NotRecorded(e)) => {
                error!(error = %e, "Set-up email sent but not recorded");
                sent.insert(
                    bare_id(s(item, "sk")).to_string(),
                    Value::String(now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)),
                );
            }
        }
    }
    info!(team_id = %claims.team_id, sent = sent.len(), skipped, failed, "Set-up emails sent to all");
    Ok(Json(json!({
        "sent": sent.len(),
        "skipped_recent": skipped,
        "failed": failed,
        "sent_at": sent,
    })))
}

/// What resending needs from the record: still an invite, with an email.
/// Its role and age don't matter; an expired invite is renewed by resending.
fn check_resend(item: &Item) -> Result<&str, ApiError> {
    if status_of(item) != "invited" {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "They've already joined; there's no invite to resend.",
        ));
    }
    match s(item, "email") {
        "" => Err(fail(StatusCode::BAD_REQUEST, "This invite has no email.")),
        email => Ok(email),
    }
}

// ── Update role ──────────────────────────────────────────────────────

/// PUT /api/users/:user_id/role — Change a user's role.
pub async fn update_role(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(user_id): Path<String>,
    Json(body): Json<UpdateRoleRequest>,
) -> Result<Json<Value>, ApiError> {
    require_admin(&claims)?;
    let items = team_items(&state, &claims.team_id).await?;
    let sk = user_sk(&user_id);
    let target = items
        .iter()
        .find(|i| s(i, "sk") == sk)
        .ok_or_else(|| fail(StatusCode::NOT_FOUND, "That person isn't on this team."))?;
    let target_role = role_of(target).to_string();
    let custom = roles::list_stored(&state, &claims.team_id)
        .await
        .map_err(|e| internal("Failed to list roles", e))?;
    check_role_change(
        &claims,
        &user_id,
        &target_role,
        &body.role,
        active_owner_count(&items),
        &custom,
    )?;
    check_last_manager(
        &target_role,
        status_of(target) == "active",
        Some(&body.role),
        active_manager_count(&items),
    )?;
    if body.role != target_role {
        let name_of = |key: &str| {
            custom_role_id(key)
                .and_then(|id| custom.iter().find(|r| r.id == id))
                .map(|r| r.name.clone())
                .or_else(|| {
                    permissions::ROLES
                        .iter()
                        .find(|r| r.key == key)
                        .map(|r| r.label.to_string())
                })
                .unwrap_or_else(|| key.to_string())
        };
        let person = [
            s(target, "email"),
            s(target, "github_login"),
            s(target, "name"),
        ]
        .into_iter()
        .find(|v| !v.is_empty())
        .unwrap_or("A member")
        .to_string();
        roles::record(
            &state,
            &claims,
            roles::AuditEntry {
                action: "assigned",
                role_id: custom_role_id(&body.role).unwrap_or(&body.role),
                role_name: &name_of(&body.role),
                detail: format!(
                    "{person}: {} to {}",
                    name_of(&target_role),
                    name_of(&body.role)
                ),
            },
        )
        .await?;
    }

    let (condition, was) = match s(target, "role") {
        "" => ("attribute_exists(pk) AND attribute_not_exists(#r)", None),
        r => ("attribute_exists(pk) AND #r = :was", Some(r)),
    };
    let mut req = state
        .dynamo
        .update_item()
        .table_name(&state.config.users_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(&sk))
        // Their sessions end with the change: they sign in again with the new role.
        .update_expression("SET #r = :role, updated_at = :now, #va = :va")
        .expression_attribute_names("#r", "role")
        .expression_attribute_names("#va", crate::routes::sign_in::VALID_AFTER)
        .expression_attribute_values(
            ":va",
            AttributeValue::N((chrono::Utc::now().timestamp() + 1).to_string()),
        )
        .expression_attribute_values(":role", attr_s(&body.role))
        .expression_attribute_values(":now", attr_s(&chrono::Utc::now().to_rfc3339()))
        .condition_expression(condition);
    if let Some(was) = was {
        req = req.expression_attribute_values(":was", attr_s(was));
    }
    req.send().await.map_err(|e| {
        if e.as_service_error()
            .is_some_and(|se| se.is_conditional_check_failed_exception())
        {
            fail(
                StatusCode::CONFLICT,
                "Their role changed while you were looking. Refresh and try again.",
            )
        } else {
            internal("Failed to update role", e)
        }
    })?;

    info!(user_id = %sk, new_role = %body.role, team_id = %claims.team_id, "Role updated");
    // The relay's list of who may vouch for invites follows the role.
    super::email_settings::sync_relay_admins_quietly(&state).await;

    Ok(Json(json!({ "status": "updated", "role": body.role })))
}

// ── Remove user ──────────────────────────────────────────────────────

/// DELETE /api/users/:user_id — Remove a user from the team (or revoke an invite).
pub async fn remove_user(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(user_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    require_admin(&claims)?;
    let items = team_items(&state, &claims.team_id).await?;
    let sk = user_sk(&user_id);
    let target = items
        .iter()
        .find(|i| s(i, "sk") == sk)
        .ok_or_else(|| fail(StatusCode::NOT_FOUND, "That person isn't on this team."))?;
    let custom = roles::list_stored(&state, &claims.team_id)
        .await
        .map_err(|e| internal("Failed to list roles", e))?;
    check_removal(
        &claims,
        &user_id,
        target,
        active_owner_count(&items),
        &custom,
    )?;
    check_last_manager(
        role_of(target),
        status_of(target) == "active",
        None,
        active_manager_count(&items),
    )?;

    state
        .dynamo
        .delete_item()
        .table_name(&state.config.users_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(&sk))
        .send()
        .await
        .map_err(|e| internal("Failed to remove user", e))?;
    // Their Okta identity is free to link again.
    super::oidc_signin::delete_link_row(
        &state,
        &claims.team_id,
        s(target, "okta_issuer"),
        s(target, "okta_sub"),
    )
    .await;

    info!(user_id = %sk, team_id = %claims.team_id, "User removed");

    // Their own app connections and keys end with them: revoked now, never
    // left to fail only because the member record is gone.
    let at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let ended = crate::member_access::end_for_member(
        &crate::mcp_oauth::store(&state),
        &crate::api_keys::store(&state),
        &crate::knowledge_keys::store(&state),
        &claims.team_id,
        &sk,
        &claims.display_name(),
        &at,
    )
    .await;
    info!(
        user_id = %sk,
        team_id = %claims.team_id,
        connections = ended.connections,
        api_keys = ended.api_keys,
        knowledge_keys = ended.knowledge_keys,
        "Removed member's credentials revoked"
    );
    for e in &ended.errors {
        tracing::error!(user_id = %sk, team_id = %claims.team_id, error = %e, "A removed member's credential not revoked");
    }
    super::auto_tasks::end_for_member(&state, &claims.team_id, &sk).await;
    // Their machines too: each is removed, its runs go to the cloud, and it
    // deletes CoderHelm's copies at its next contact.
    crate::member_access::end_runners(&state, &claims.team_id, &sk, &claims.email).await;

    // Off every plugin's approvers, unless another record of theirs stays.
    let email = s(target, "email");
    if !email.is_empty()
        && !items
            .iter()
            .any(|i| s(i, "sk") != sk && s(i, "email").eq_ignore_ascii_case(email))
    {
        super::plugin_pkgs::member_removed(&state, &claims.team_id, email, &claims.email).await;
    }
    if matches!(role_of(target), "owner" | "admin") {
        super::email_settings::sync_relay_admins_quietly(&state).await;
    }

    Ok(Json(json!({ "status": "removed" })))
}

// ── Link GitHub account ──────────────────────────────────────────────

/// POST /api/users/:user_id/link-github — fold a GitHub-sign-in-only record
/// into this member's email record, so one person has one row and signs in
/// either way. The email record gains the GitHub id/login (and GSI1 keys); the
/// GitHub-only record is deleted. Both writes happen in one transaction.
pub async fn link_github(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(user_id): Path<String>,
    Json(body): Json<LinkGithubRequest>,
) -> Result<Json<Value>, ApiError> {
    require_admin(&claims)?;
    let person = get_member(&state, &claims.team_id, &user_id).await?;
    let github = get_member(&state, &claims.team_id, &body.github_user_id).await?;
    let plan = plan_link(&claims, &person, &github)?;
    let now = chrono::Utc::now().to_rfc3339();

    let mut set = "SET github_id = :gid, github_login = :gl, gsi1pk = :g1pk, gsi1sk = :team, \
                   #r = :role, updated_at = :now"
        .to_string();
    let mut values = HashMap::from([
        (
            ":gid".to_string(),
            AttributeValue::N(plan.github_id.clone()),
        ),
        (":gl".to_string(), attr_s(&plan.github_login)),
        (
            ":g1pk".to_string(),
            attr_s(&format!("GHUSER#{}", plan.github_id)),
        ),
        (":team".to_string(), attr_s(&claims.team_id)),
        (":role".to_string(), attr_s(&plan.role)),
        (":now".to_string(), attr_s(&now)),
    ]);
    if let Some(avatar) = &plan.avatar_url {
        set.push_str(", avatar_url = :avatar");
        values.insert(":avatar".to_string(), attr_s(avatar));
    }
    let gid_val = values[":gid"].clone();
    let update = Update::builder()
        .table_name(&state.config.users_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(s(&person, "sk")))
        .update_expression(set)
        .condition_expression(
            "attribute_exists(pk) AND (attribute_not_exists(github_id) OR github_id = :gid)",
        )
        .expression_attribute_names("#r", "role")
        .set_expression_attribute_values(Some(values))
        .build()
        .map_err(|e| internal("Failed to build link update", e))?;
    let delete = Delete::builder()
        .table_name(&state.config.users_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(s(&github, "sk")))
        .condition_expression("github_id = :gid")
        .expression_attribute_values(":gid", gid_val)
        .build()
        .map_err(|e| internal("Failed to build link delete", e))?;

    state
        .dynamo
        .transact_write_items()
        .transact_items(TransactWriteItem::builder().update(update).build())
        .transact_items(TransactWriteItem::builder().delete(delete).build())
        .send()
        .await
        .map_err(|e| {
            if e.as_service_error()
                .is_some_and(|se| se.is_transaction_canceled_exception())
            {
                fail(
                    StatusCode::CONFLICT,
                    "One of the records changed while you were looking. Refresh and try again.",
                )
            } else {
                internal("Failed to link GitHub account", e)
            }
        })?;

    info!(
        team_id = %claims.team_id,
        person = %s(&person, "sk"),
        removed = %s(&github, "sk"),
        "Linked a GitHub sign-in record into a member"
    );

    Ok(Json(json!({
        "status": "linked",
        "user_id": bare_id(s(&person, "sk")),
        "github_login": plan.github_login,
        "role": plan.role,
    })))
}

// ── Change password ──────────────────────────────────────────────────

/// PUT /api/users/password — Change own password (Cognito).
pub async fn change_password(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<ChangePasswordRequest>,
) -> Result<Json<Value>, StatusCode> {
    // Verify current password via initiate_auth (succeeds even if MFA challenge is returned)
    let hash = cognito_secret_hash(
        &state.cognito_client_secret,
        &claims.email,
        &state.config.cognito_client_id,
    );

    state
        .cognito
        .initiate_auth()
        .client_id(&state.config.cognito_client_id)
        .auth_flow(aws_sdk_cognitoidentityprovider::types::AuthFlowType::UserPasswordAuth)
        .auth_parameters("USERNAME", &claims.email)
        .auth_parameters("PASSWORD", &body.current_password)
        .auth_parameters("SECRET_HASH", &hash)
        .send()
        .await
        .map_err(|e| {
            error!("Password verification failed: {e}");
            StatusCode::UNAUTHORIZED
        })?;

    // Use admin API to set the new password (works regardless of MFA status)
    state
        .cognito
        .admin_set_user_password()
        .user_pool_id(&state.config.cognito_user_pool_id)
        .username(&claims.email)
        .password(&body.new_password)
        .permanent(true)
        .send()
        .await
        .map_err(|e| {
            error!("Password change failed: {e}");
            StatusCode::BAD_REQUEST
        })?;

    info!(email = %claims.email, "Password changed");

    Ok(Json(json!({ "status": "changed" })))
}

// ── MFA management ───────────────────────────────────────────────────

/// POST /api/users/mfa/setup — Start TOTP MFA setup. Returns secret + QR URI.
pub async fn mfa_setup(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<EnableMfaRequest>,
) -> Result<Json<Value>, StatusCode> {
    // One second factor per member (on every deployment), so none is set
    // up over the authenticator-app code.
    crate::routes::sign_in::check_enroll(&state, &claims)
        .await
        .map_err(|(code, _)| code)?;
    // Authenticate to get a Cognito access token
    let hash = cognito_secret_hash(
        &state.cognito_client_secret,
        &claims.email,
        &state.config.cognito_client_id,
    );

    let auth_result = state
        .cognito
        .initiate_auth()
        .client_id(&state.config.cognito_client_id)
        .auth_flow(aws_sdk_cognitoidentityprovider::types::AuthFlowType::UserPasswordAuth)
        .auth_parameters("USERNAME", &claims.email)
        .auth_parameters("PASSWORD", &body.password)
        .auth_parameters("SECRET_HASH", &hash)
        .send()
        .await
        .map_err(|e| {
            error!("MFA setup auth failed: {e:?}");
            StatusCode::UNAUTHORIZED
        })?;

    // If Cognito returns a challenge (e.g. SOFTWARE_TOKEN_MFA), user already has MFA enabled
    let access_token = match auth_result
        .authentication_result()
        .and_then(|r| r.access_token())
    {
        Some(token) => token.to_string(),
        None => {
            // User already has MFA enabled — return 409 Conflict
            info!(
                email = %claims.email,
                challenge = ?auth_result.challenge_name(),
                "MFA setup: user already has MFA enabled"
            );
            return Err(StatusCode::CONFLICT);
        }
    };

    let result = state
        .cognito
        .associate_software_token()
        .access_token(&access_token)
        .send()
        .await
        .map_err(|e| {
            error!("MFA setup failed: {e:?}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let secret = result.secret_code().unwrap_or_default();
    let qr_uri = format!(
        "otpauth://totp/CoderHelm:{}?secret={}&issuer=CoderHelm",
        claims.email, secret
    );

    Ok(Json(json!({
        "secret": secret,
        "qr_uri": qr_uri,
        "session": result.session(),
    })))
}

/// POST /api/users/mfa/verify — Verify TOTP code and enable MFA.
pub async fn mfa_verify_setup(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    proof: Option<Extension<crate::auth::jwt::SignInProof>>,
    Json(body): Json<VerifyMfaRequest>,
) -> Result<axum::response::Response, StatusCode> {
    // One second factor per member (on every deployment), so none is set
    // up over the authenticator-app code.
    crate::routes::sign_in::check_enroll(&state, &claims)
        .await
        .map_err(|(code, _)| code)?;
    // Authenticate to get a Cognito access token
    let hash = cognito_secret_hash(
        &state.cognito_client_secret,
        &claims.email,
        &state.config.cognito_client_id,
    );

    let auth_result = state
        .cognito
        .initiate_auth()
        .client_id(&state.config.cognito_client_id)
        .auth_flow(aws_sdk_cognitoidentityprovider::types::AuthFlowType::UserPasswordAuth)
        .auth_parameters("USERNAME", &claims.email)
        .auth_parameters("PASSWORD", &body.password)
        .auth_parameters("SECRET_HASH", &hash)
        .send()
        .await
        .map_err(|e| {
            error!("MFA verify auth failed: {e:?}");
            StatusCode::UNAUTHORIZED
        })?;

    let access_token = match auth_result
        .authentication_result()
        .and_then(|r| r.access_token())
    {
        Some(token) => token.to_string(),
        None => {
            info!(
                email = %claims.email,
                challenge = ?auth_result.challenge_name(),
                "MFA verify: user already has MFA, cannot re-setup"
            );
            return Err(StatusCode::CONFLICT);
        }
    };

    // Verify the TOTP token
    let mut req = state
        .cognito
        .verify_software_token()
        .access_token(&access_token)
        .user_code(&body.code);

    if let Some(ref session) = body.session {
        if !session.is_empty() {
            req = req.session(session);
        }
    }

    req.send().await.map_err(|e| {
        error!("MFA verification failed: {e:?}");
        StatusCode::BAD_REQUEST
    })?;

    // Enable MFA for the user
    state
        .cognito
        .admin_set_user_mfa_preference()
        .user_pool_id(&state.config.cognito_user_pool_id)
        .username(&claims.email)
        .software_token_mfa_settings(
            aws_sdk_cognitoidentityprovider::types::SoftwareTokenMfaSettingsType::builder()
                .enabled(true)
                .preferred_mfa(true)
                .build(),
        )
        .send()
        .await
        .map_err(|e| {
            error!("Failed to enable MFA: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    info!(email = %claims.email, "MFA enabled");

    // The factor is recorded for admins, and this session, which just
    // proved the password and a code, counts as signed in with two factors.
    crate::routes::sign_in::note_factor(
        &state,
        &claims.team_id,
        &claims.sub,
        &claims.email,
        Some("cognito"),
    )
    .await;
    // The re-issued session keeps how it signed in (an Okta session stays
    // one, and so does a team tenant session).
    let cookie = crate::routes::sign_in::session_with_second_factor(
        &state,
        &claims,
        proof.as_ref().map(|p| &p.0),
    )
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let mut resp = Json(json!({ "status": "enabled" })).into_response();
    if let Ok(v) = axum::http::HeaderValue::from_str(&cookie) {
        resp.headers_mut().append(axum::http::header::SET_COOKIE, v);
    }
    Ok(resp)
}

/// DELETE /api/users/mfa — Disable TOTP MFA.
pub async fn mfa_disable(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    proof: Option<Extension<crate::auth::jwt::SignInProof>>,
) -> Result<axum::response::Response, StatusCode> {
    if role_level(&claims.role) < 3 && claims.email.is_empty() {
        return Err(StatusCode::FORBIDDEN);
    }
    // Only a session that passed this code turns it off, and it stays on
    // while a team the person is on (self-hosted: the organization) requires
    // two-factor sign-in.
    if !proof.as_ref().is_some_and(|p| p.mfa) {
        return Err(StatusCode::FORBIDDEN);
    }
    if crate::routes::sign_in::must_keep(&state, &claims.team_id, &claims.sub, &claims.email)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
    {
        return Err(StatusCode::CONFLICT);
    }

    state
        .cognito
        .admin_set_user_mfa_preference()
        .user_pool_id(&state.config.cognito_user_pool_id)
        .username(&claims.email)
        .software_token_mfa_settings(
            aws_sdk_cognitoidentityprovider::types::SoftwareTokenMfaSettingsType::builder()
                .enabled(false)
                .preferred_mfa(false)
                .build(),
        )
        .send()
        .await
        .map_err(|e| {
            error!("Failed to disable MFA: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    info!(email = %claims.email, "MFA disabled");
    crate::routes::sign_in::note_factor(&state, &claims.team_id, &claims.sub, &claims.email, None)
        .await;
    // Every other session of theirs ends; this one carries on.
    let proof = proof.map(|p| p.0).unwrap_or_default();
    let cookie = crate::routes::sign_in::end_other_sessions(&state, &claims, &proof)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let mut resp = Json(json!({ "status": "disabled" })).into_response();
    if let Ok(v) = axum::http::HeaderValue::from_str(&cookie) {
        resp.headers_mut().append(axum::http::header::SET_COOKIE, v);
    }
    Ok(resp)
}

// ── Helpers ──────────────────────────────────────────────────────────

fn attr_s(val: &str) -> AttributeValue {
    AttributeValue::S(val.to_string())
}

async fn get_team_name(state: Arc<AppState>, claims: &Claims) -> String {
    team_name(&state, &claims.team_id).await
}

/// The team's name for an email, never anything a person typed freely.
pub(crate) async fn team_name(state: &AppState, team_id: &str) -> String {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s("META"))
        .send()
        .await
        .ok()
        .and_then(|r| r.item().cloned())
        .and_then(|i| {
            i.get("github_org")
                .and_then(|v| v.as_s().ok())
                .and_then(|s| common::mail::naming::org_label(s))
        })
        // Never the inviter's address: it would put any address in the
        // subject of a genuine invite.
        .unwrap_or_else(|| UNNAMED_TEAM.to_string())
}

/// The team name an invite uses when the team has no safe one.
const UNNAMED_TEAM: &str = "a team";
/// Invites one team may send in a day.
pub const INVITES_PER_TEAM_PER_DAY: u32 = 50;
/// Times one invite may be resent in a week (and at most once an hour).
pub const RESENDS_PER_INVITE_PER_WEEK: u32 = 5;

/// Whether the invite was last sent less than an hour before `now`.
fn resent_too_soon(item: &Item, now: chrono::DateTime<chrono::Utc>) -> bool {
    invite_sent_at(item).is_some_and(|at| now - at < chrono::Duration::hours(1))
}

/// Counts one use of `sk` under `pk` on the settings table; false once
/// `limit` is reached. The count expires at `ttl`.
async fn take_counter(
    state: &AppState,
    pk: &str,
    sk: &str,
    limit: u32,
    ttl: i64,
) -> Result<bool, String> {
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(pk))
        .key("sk", attr_s(sk))
        .update_expression("ADD n :one SET #ttl = if_not_exists(#ttl, :ttl)")
        .condition_expression("attribute_not_exists(n) OR n < :limit")
        .expression_attribute_names("#ttl", "ttl")
        .expression_attribute_values(":one", AttributeValue::N("1".into()))
        .expression_attribute_values(":limit", AttributeValue::N(limit.to_string()))
        .expression_attribute_values(":ttl", AttributeValue::N(ttl.to_string()))
        .send()
        .await;
    match r {
        Ok(_) => Ok(true),
        Err(e)
            if e.as_service_error()
                .is_some_and(|se| se.is_conditional_check_failed_exception()) =>
        {
            Ok(false)
        }
        Err(e) => Err(format!(
            "{}",
            aws_sdk_dynamodb::error::DisplayErrorContext(&e)
        )),
    }
}

/// Where an invite email sends someone: the sign-in page with the account form
/// open. On a self-hosted install this link is the only way a new person makes
/// an account (its sign-in page has no open sign-up).
pub(crate) fn invite_link(app: &str) -> String {
    format!("{}/?invite=1", app.trim_end_matches('/'))
}

async fn send_invite_email(
    state: &AppState,
    team: &str,
    to: &str,
    inviter: &str,
    org: &str,
    role: &str,
) -> Result<(), common::mail::SendError> {
    use common::mail::{self, templates::fit};
    let template_name = format!("{}-team-invite", state.config.ses_template_prefix);
    let template_data = serde_json::to_string(&json!({
        "inviter": inviter,
        "org": org,
        "role": role,
    }))
    .unwrap_or_default();
    let sender = super::email_settings::sender(state);
    // Through CoderHelm, the invite is listed first, vouched for by the
    // admin sending it (the gateway only lets admins invite).
    let listed = list_vouched(state, &sender, inviter, to).await;
    // Nothing was sent when the listing failed: that record stays untimed.
    let (result, send_ms) = match listed {
        Err(e) => (Err(e), None),
        Ok(()) => {
            let inviter_name = inviter.split('@').next().unwrap_or("A teammate");
            let m = mail::Mail {
                kind: "invite".into(),
                to: to.to_string(),
                template: "team_invite",
                params: json!({
                    "team": fit(org, 80),
                    "inviter": fit(inviter_name, 80),
                    "role": role,
                    "link": invite_link(common::public_urls::app_url_from_env()),
                })
                .as_object()
                .cloned()
                .unwrap_or_default(),
                ses: mail::SesBody::Template {
                    name: template_name,
                    data: template_data,
                },
            };
            let sending = common::deliveries::Clock::start();
            let r = mail::send(&sender, &m).await;
            (r, sending.ms())
        }
    };
    super::deliveries::record_mail(state, team, "invite", to, &result, send_ms).await;
    result.map(|_| ()).inspect_err(|e| {
        error!("Failed to send invite email: {e}");
    })
}

/// What to do when the relay won't take an admin's word for an address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Vouch {
    /// Listed: send.
    Done,
    /// The relay doesn't count `by` as an admin: tell it who the install's
    /// admins are, then ask again.
    SyncThenRetry,
    /// Still refused after the sync: the config's first admin (the one the
    /// relay listed as an admin first) vouches instead.
    AskConfigAdmin(String),
    /// Nothing more to try: the refusal stands.
    GiveUp,
}

/// The next step after a listing attempt. `attempt` counts from 0.
pub(crate) fn next_vouch(
    result: &Result<(), common::mail::SendError>,
    attempt: u8,
    by: &str,
    config_admin: Option<&str>,
) -> Vouch {
    use common::mail::relay;
    match result {
        Ok(()) => Vouch::Done,
        Err(e) if e.code == relay::Refusal::NotAdmin.code() => match attempt {
            0 => Vouch::SyncThenRetry,
            1 => match config_admin {
                Some(a) if relay::normalize(a) != relay::normalize(by) => {
                    Vouch::AskConfigAdmin(a.to_string())
                }
                _ => Vouch::GiveUp,
            },
            _ => Vouch::GiveUp,
        },
        Err(_) => Vouch::GiveUp,
    }
}

/// Lists `to` with the relay on `by`'s word ([`common::mail::list_invite`]).
/// An admin the relay doesn't know as one yet (added after the relay was
/// turned on, or copied over from the hosted CoderHelm) isn't refused for
/// it: the install tells the relay who its admins are and asks again.
async fn list_vouched(
    state: &AppState,
    sender: &common::mail::Sender<'_>,
    by: &str,
    to: &str,
) -> Result<(), common::mail::SendError> {
    let config_admin = common::mail::install_admin();
    let mut result = common::mail::list_invite(sender, by, to).await;
    for attempt in 0..3u8 {
        match next_vouch(&result, attempt, by, config_admin.as_deref()) {
            Vouch::Done | Vouch::GiveUp => break,
            Vouch::SyncThenRetry => {
                if let Err(e) = super::email_settings::sync_relay_admins(state).await {
                    tracing::warn!(error = %e, "relay admins not synced");
                }
                result = common::mail::list_invite(sender, by, to).await;
            }
            Vouch::AskConfigAdmin(a) => {
                result = common::mail::list_invite(sender, &a, to).await;
            }
        }
    }
    result
}

/// The answer when an email wasn't sent: the true reason and its fix, never
/// "something went wrong" (only admins send these).
pub(crate) fn not_sent(context: &str, e: &common::mail::SendError) -> ApiError {
    error!("{context}: {e}");
    let r = common::deliveries::reason(&e.code);
    let text = if r.code == "unknown" {
        format!("The email wasn't sent: {}", e.message)
    } else {
        format!("The email wasn't sent. {} {}", r.message, r.fix)
    };
    (
        StatusCode::BAD_GATEWAY,
        Json(json!({ "error": text, "code": e.code })),
    )
}

#[cfg(test)]
mod tests {

    fn refused(code: &str) -> Result<(), common::mail::SendError> {
        Err(common::mail::SendError {
            code: code.into(),
            message: "no".into(),
        })
    }

    #[test]
    fn an_admin_the_relay_does_not_know_yet_is_synced_not_refused() {
        // The failure: an admin's resend was refused (inviter_not_admin)
        // and the install gave up at once.
        let r = refused("inviter_not_admin");
        assert_eq!(
            next_vouch(&r, 0, "owner@acme.test", Some("first@acme.test")),
            Vouch::SyncThenRetry
        );
        // Still refused after the sync (a relay from before it): the
        // config's first admin vouches.
        assert_eq!(
            next_vouch(&r, 1, "owner@acme.test", Some("first@acme.test")),
            Vouch::AskConfigAdmin("first@acme.test".into())
        );
        // Never the same admin twice, never a loop, and other refusals stand.
        assert_eq!(
            next_vouch(&r, 1, "First@acme.test", Some("first@acme.test")),
            Vouch::GiveUp
        );
        assert_eq!(
            next_vouch(&r, 2, "o@acme.test", Some("f@acme.test")),
            Vouch::GiveUp
        );
        assert_eq!(
            next_vouch(&refused("email_paused"), 0, "o@acme.test", None),
            Vouch::GiveUp
        );
        assert_eq!(next_vouch(&Ok(()), 0, "o@acme.test", None), Vouch::Done);
    }

    #[test]
    fn a_refused_email_says_why_instead_of_something_went_wrong() {
        let e = common::mail::SendError {
            code: "inviter_not_admin".into(),
            message: "Only an install admin can add people to the email list.".into(),
        };
        let (status, Json(body)) = not_sent("test", &e);
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        let text = body["error"].as_str().unwrap();
        assert!(!text.contains("Something went wrong"), "{text}");
        assert!(text.contains("Only an install admin"), "{text}");
        assert_eq!(body["code"], "inviter_not_admin");
        let other = common::mail::SendError {
            code: "brand_new".into(),
            message: "The relay said no.".into(),
        };
        let (_, Json(body)) = not_sent("test", &other);
        assert_eq!(body["error"], "The email wasn't sent: The relay said no.");
    }

    #[test]
    fn an_unconfirmed_sign_up_is_not_an_account() {
        use aws_sdk_cognitoidentityprovider::types::UserStatusType;
        // The failure: a copied-over member who signed up but never got the
        // code was "already signed in", so no set-up email could go and a
        // reset code was asked of Cognito for a sign-in with no verified email.
        let p = PoolUser::of(Some(&UserStatusType::Unconfirmed));
        assert_eq!(p, PoolUser::Unconfirmed);
        assert!(!p.has_account());
        assert!(PoolUser::of(Some(&UserStatusType::Confirmed)).has_account());
        assert!(PoolUser::of(Some(&UserStatusType::ResetRequired)).has_account());
        assert!(PoolUser::of(None).has_account());
        assert!(!PoolUser::None.has_account());
    }

    #[test]
    fn a_setup_email_waits_an_hour_and_five_a_week() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-11-10T12:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let ago = |h: i64| now - chrono::Duration::hours(h);
        assert!(setup_email_allowed(&[], now).is_ok());
        assert!(setup_email_allowed(&[now - chrono::Duration::minutes(30)], now).is_err());
        assert!(setup_email_allowed(&[ago(2)], now).is_ok());
        let five = [ago(2), ago(30), ago(60), ago(90), ago(120)];
        assert!(setup_email_allowed(&five, now).is_err());
        let old = [ago(2), ago(30), ago(60), ago(90), ago(24 * 8)];
        assert!(setup_email_allowed(&old, now).is_ok());
    }

    #[test]
    fn a_setup_email_is_for_members_with_an_email_only() {
        let mut m: Item = HashMap::new();
        m.insert("sk".into(), attr_s("USER#a"));
        m.insert("email".into(), attr_s("a@example.com"));
        assert_eq!(check_setup_email(&m).ok(), Some("a@example.com"));
        let mut inv = m.clone();
        inv.insert("status".into(), attr_s("invited"));
        assert!(check_setup_email(&inv).is_err());
        let mut none = m.clone();
        none.insert("email".into(), attr_s(""));
        assert!(check_setup_email(&none).is_err());
    }

    #[test]
    fn send_to_all_skips_anyone_sent_one_in_the_last_hour() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-11-10T12:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let with_log = |sent: &[&str]| {
            let mut m: Item = HashMap::new();
            m.insert("email".into(), attr_s("a@acme.dev"));
            m.insert(
                "setup_email_log".into(),
                AttributeValue::L(sent.iter().map(|t| attr_s(t)).collect()),
            );
            m
        };
        assert_eq!(bulk_step(&with_log(&[]), now), BulkStep::Send);
        assert_eq!(
            bulk_step(&with_log(&["2026-11-10T11:15:00Z"]), now),
            BulkStep::SkipRecent
        );
        assert_eq!(
            bulk_step(&with_log(&["2026-11-10T10:59:00Z"]), now),
            BulkStep::Send
        );
    }

    #[test]
    fn a_self_service_set_up_email_stands_on_an_owner_else_an_admin() {
        let person = |sk: &str, role: &str, email: &str, status: &str| {
            let mut m: Item = HashMap::new();
            m.insert("sk".into(), attr_s(sk));
            m.insert("role".into(), attr_s(role));
            m.insert("email".into(), attr_s(email));
            m.insert("status".into(), attr_s(status));
            m
        };
        let team = vec![
            person("USER#1", "member", "m@acme.dev", "active"),
            person("USER#2", "admin", "ad@acme.dev", "active"),
            person("USER#3", "owner", "own@acme.dev", "active"),
            person("USER#4", "owner", "inv@acme.dev", "invited"),
        ];
        assert_eq!(standing_admin(&team).as_deref(), Some("own@acme.dev"));
        assert_eq!(standing_admin(&team[..2]).as_deref(), Some("ad@acme.dev"));
        assert_eq!(standing_admin(&team[..1]), None);
    }

    #[test]
    fn needs_setup_means_a_member_with_no_sign_in_here() {
        let pool: std::collections::HashSet<String> = ["in@example.com".to_string()].into();
        assert!(needs_setup("active", "out@example.com", &pool, false));
        assert!(!needs_setup("active", "in@example.com", &pool, false));
        assert!(!needs_setup("invited", "out@example.com", &pool, false));
        assert!(!needs_setup("active", "", &pool, false));
    }

    fn copied(invited_at: &str, sent: &[&str]) -> Item {
        let mut i = Item::new();
        i.insert("pk".into(), attr_s("TEAM#acme"));
        i.insert("sk".into(), attr_s("USER#invite_1"));
        i.insert("email".into(), attr_s("new@acme.test"));
        i.insert("status".into(), attr_s("invited"));
        i.insert("invited_at".into(), attr_s(invited_at));
        if !sent.is_empty() {
            i.insert(
                "setup_email_log".into(),
                AttributeValue::L(sent.iter().map(|t| attr_s(t)).collect()),
            );
        }
        i
    }

    #[test]
    fn an_invite_copied_from_hosted_is_sent_from_here() {
        // The failure: an invite made on the hosted CoderHelm before the team
        // moved was copied over with its hosted email only. Nothing on the
        // install ever sent it, and the bulk set-up email skipped invites.
        let since = Some("2026-11-03T02:12:09+00:00");
        let pool = std::collections::HashSet::new();
        let hosted = copied("2026-10-27T14:33:25+00:00", &[]);
        assert!(copied_invite(&hosted, since));
        assert!(needs_setup("invited", "new@acme.test", &pool, true));
        // Sent from here once: no longer copied (its own resend takes over).
        assert!(!copied_invite(
            &copied("2026-10-27T14:33:25+00:00", &["2026-11-16T12:00:00Z"]),
            since
        ));
        // Made on this install: its invite email links here.
        assert!(!copied_invite(
            &copied("2026-11-05T10:00:00+00:00", &[]),
            since
        ));
        // No organization date: nothing counts as copied.
        assert!(!copied_invite(&hosted, None));
        // A member is never a copied invite.
        let mut m = hosted.clone();
        m.insert("status".into(), attr_s("active"));
        assert!(!copied_invite(&m, since));
    }

    #[test]
    fn a_set_up_email_to_an_invite_restarts_its_thirty_days() {
        assert!(setup_record_expression("invited").contains("invited_at = :now"));
        assert!(!setup_record_expression("active").contains("invited_at"));
    }

    #[test]
    fn an_invite_resends_at_most_once_an_hour() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-03-01T12:00:00+00:00")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let mut item = Item::new();
        item.insert("invited_at".into(), attr_s("2026-03-01T11:30:00+00:00"));
        assert!(resent_too_soon(&item, now));
        item.insert("invited_at".into(), attr_s("2026-03-01T10:59:00+00:00"));
        assert!(!resent_too_soon(&item, now));
        assert_eq!(UNNAMED_TEAM, "a team");
        const { assert!(INVITES_PER_TEAM_PER_DAY <= 50 && RESENDS_PER_INVITE_PER_WEEK <= 5) };
    }

    #[test]
    fn an_invite_link_opens_the_account_form() {
        assert_eq!(
            invite_link("https://helm.example.org"),
            "https://helm.example.org/?invite=1"
        );
        assert_eq!(
            invite_link("https://helm.example.org/"),
            "https://helm.example.org/?invite=1"
        );
    }
    use super::*;

    #[test]
    fn last_active_is_the_later_of_sign_in_and_use() {
        let mut item: Item = HashMap::new();
        assert_eq!(last_active(&item), "");
        item.insert("last_login_at".into(), attr_s("2026-10-01T09:00:00+00:00"));
        assert_eq!(last_active(&item), "2026-10-01T09:00:00+00:00");
        item.insert("last_seen_at".into(), attr_s("2026-10-21T08:30:00+00:00"));
        assert_eq!(last_active(&item), "2026-10-21T08:30:00+00:00");
    }

    fn claims(sub: &str, role: &str) -> Claims {
        Claims {
            sub: sub.to_string(),
            team_id: "TEAM#t1".to_string(),
            email: "admin@example.com".to_string(),
            role: role.to_string(),
            github_login: None,
            aud: "coderhelm-dashboard".to_string(),
            exp: 0,
            iat: 0,
            support_view: None,
            custom: None,
            api_key: None,
            held: false,
            via_okta: false,
            okta_sub: None,
            entra: None,
        }
    }

    fn rec(pairs: &[(&str, &str)]) -> Item {
        pairs
            .iter()
            .map(|(k, v)| {
                let val = if *k == "github_id" {
                    AttributeValue::N(v.to_string())
                } else {
                    attr_s(v)
                };
                (k.to_string(), val)
            })
            .collect()
    }

    fn email_member(sk: &str, role: &str) -> Item {
        rec(&[
            ("pk", "TEAM#t1"),
            ("sk", sk),
            ("email", "sam@example.com"),
            ("role", role),
            ("status", "active"),
        ])
    }

    fn github_only(sk: &str, role: &str) -> Item {
        rec(&[
            ("pk", "TEAM#t1"),
            ("sk", sk),
            ("email", ""),
            ("github_login", "sam-dev"),
            ("github_id", "4242"),
            ("avatar_url", "https://avatars.example.com/u/4242"),
            ("role", role),
        ])
    }

    #[test]
    fn member_view_reports_sign_in_kind_status_and_self() {
        let gh = member_view(&github_only("USER#4242", "member"), "USER#4242", at(DAY0));
        assert_eq!(gh["user_id"], "4242");
        assert_eq!(gh["email"], Value::Null);
        assert_eq!(gh["github_login"], "sam-dev");
        assert_eq!(gh["github_id"], "4242");
        assert_eq!(gh["sign_in"], "github");
        assert_eq!(gh["status"], "active");
        assert_eq!(gh["is_self"], true);

        let mut owner = email_member("USER#abc", "owner");
        owner.insert("github_login".into(), attr_s("sam-dev"));
        owner.insert("last_login_at".into(), attr_s("2026-01-02T00:00:00Z"));
        let v = member_view(&owner, "abc", at(DAY0));
        assert_eq!(v["sign_in"], "email_and_github");
        assert_eq!(v["last_active_at"], "2026-01-02T00:00:00Z");
        assert_eq!(v["is_self"], true, "bare and prefixed ids match");

        let invite = rec(&[
            ("sk", "USER#invite_01"),
            ("email", "new@example.com"),
            ("status", "invited"),
        ]);
        let v = member_view(&invite, "USER#abc", at(DAY0));
        assert_eq!(v["status"], "invited");
        assert_eq!(v["role"], "member");
        assert_eq!(v["is_self"], false);
    }

    #[test]
    fn members_sort_by_status_then_role_then_name() {
        let mut list = vec![
            json!({"user_id":"5","status":"invited","role":"admin","email":"a@example.com"}),
            json!({"user_id":"4","status":"active","role":"viewer","name":"Ann"}),
            json!({"user_id":"3","status":"active","role":"member","name":"zed"}),
            json!({"user_id":"2","status":"active","role":"member","name":"Bea"}),
            json!({"user_id":"1","status":"active","role":"owner","github_login":"zz"}),
        ];
        sort_members(&mut list);
        let ids: Vec<&str> = list
            .iter()
            .map(|v| v["user_id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec!["1", "2", "3", "4", "5"]);
    }

    fn custom_role(id: &str, caps: &[&str]) -> StoredRole {
        StoredRole {
            id: id.into(),
            name: format!("Role {id}"),
            description: String::new(),
            capabilities: caps.iter().map(|c| c.to_string()).collect(),
            template: String::new(),
            created_at: String::new(),
            created_by: String::new(),
            updated_at: String::new(),
            updated_by: String::new(),
        }
    }

    /// Claims as the auth middleware leaves them for a custom-role holder on
    /// a people route (the `people` capability runs as admin).
    fn custom_holder_claims(role: &StoredRole) -> Claims {
        let mut c = claims("USER#me", "admin");
        c.custom = Some(role.holder());
        c
    }

    #[test]
    fn custom_roles_are_given_only_by_built_in_admins_and_never_past_their_own() {
        let team = vec![
            custom_role("qa", &["plans", "runs"]),
            custom_role("ops", &["repos", "system", "people"]),
        ];
        let admin = claims("USER#me", "admin");
        let owner = claims("USER#me", "owner");
        assert!(check_role_change(&admin, "x", "member", "custom:qa", 1, &team).is_ok());
        assert!(check_role_change(&owner, "x", "custom:qa", "custom:ops", 1, &team).is_ok());
        assert!(check_role_change(&admin, "x", "custom:qa", "viewer", 1, &team).is_ok());
        // A role of another team (or a deleted one) is no role here.
        assert_eq!(
            check_role_change(&admin, "x", "member", "custom:elsewhere", 1, &team)
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST
        );
        // Members and viewers can't give roles at all (the route refuses
        // them first); a custom-role holder with the people capability can't
        // give a custom role.
        let ops_holder = custom_holder_claims(&team[1]);
        assert_eq!(
            check_role_change(&ops_holder, "x", "viewer", "custom:qa", 1, &team)
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
        // Nor a built-in role holding more than theirs (member has plans).
        assert_eq!(
            check_role_change(&ops_holder, "x", "viewer", "member", 1, &team)
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
        // Nor change someone whose role holds more than theirs.
        assert_eq!(
            check_role_change(&ops_holder, "x", "custom:qa", "viewer", 1, &team)
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
        assert!(check_removal(
            &ops_holder,
            "x",
            &email_member("USER#x", "custom:qa"),
            1,
            &team
        )
        .is_err());
        assert!(check_removal(
            &ops_holder,
            "x",
            &email_member("USER#x", "viewer"),
            1,
            &team
        )
        .is_ok());
        // Linking records with different roles where one is custom is refused.
        let person = email_member("USER#p", "custom:qa");
        assert_eq!(
            plan_link(&admin, &person, &github_only("USER#4242", "member"))
                .unwrap_err()
                .0,
            StatusCode::CONFLICT
        );
    }

    #[test]
    fn role_change_rules() {
        let admin = claims("USER#me", "admin");
        let owner = claims("USER#me", "owner");
        assert!(check_role_change(&admin, "x", "member", "viewer", 1, &[]).is_ok());
        assert!(
            check_role_change(&admin, "x", "member", "admin", 1, &[]).is_ok(),
            "admins promote to admin"
        );
        assert_eq!(
            check_role_change(&admin, "x", "member", "owner", 1, &[])
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN,
            "admins can't promote to owner"
        );
        assert_eq!(
            check_role_change(&admin, "x", "owner", "member", 2, &[])
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            check_role_change(&admin, "me", "member", "viewer", 1, &[])
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST,
            "own role, bare id vs USER# sub"
        );
        assert!(check_role_change(&owner, "x", "member", "owner", 1, &[]).is_ok());
        assert!(check_role_change(&owner, "x", "owner", "admin", 2, &[]).is_ok());
        assert_eq!(
            check_role_change(&owner, "x", "owner", "admin", 1, &[])
                .unwrap_err()
                .0,
            StatusCode::CONFLICT,
            "the last owner can't be demoted"
        );
        assert_eq!(
            check_role_change(&owner, "x", "member", "root", 1, &[])
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn who_can_make_someone_an_admin() {
        let admin = claims("USER#me", "admin");
        let owner = claims("USER#me", "owner");
        // An owner makes a member an admin, and makes them a member again.
        assert!(check_role_change(&owner, "x", "member", "admin", 1, &[]).is_ok());
        assert!(check_role_change(&owner, "x", "admin", "member", 1, &[]).is_ok());
        // An admin promotes a member to admin, and demotes another admin.
        assert!(check_role_change(&admin, "x", "member", "admin", 1, &[]).is_ok());
        assert!(check_role_change(&admin, "x", "viewer", "admin", 1, &[]).is_ok());
        assert!(check_role_change(&admin, "x", "admin", "member", 1, &[]).is_ok());
        assert!(check_role_change(&admin, "x", "admin", "viewer", 1, &[]).is_ok());
        // An admin removes another admin.
        assert!(check_removal(&admin, "x", &email_member("USER#x", "admin"), 1, &[]).is_ok());
        // Ownership stays the owner's: an admin can't make an owner, nor
        // change or remove one, and the refusal says who can.
        for (from, to) in [("member", "owner"), ("admin", "owner"), ("owner", "admin")] {
            let err = check_role_change(&admin, "x", from, to, 2, &[]).unwrap_err();
            assert_eq!(err.0, StatusCode::FORBIDDEN, "{from} to {to}");
            assert!(err.1 .0.to_string().contains("owner"), "{from} to {to}");
        }
        assert_eq!(
            check_removal(&admin, "x", &email_member("USER#x", "owner"), 2, &[])
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
        // Nobody raises (or changes) their own role, an admin included.
        for me in [&admin, &owner] {
            assert_eq!(
                check_role_change(me, "USER#me", me.role.as_str(), "owner", 1, &[])
                    .unwrap_err()
                    .0,
                StatusCode::BAD_REQUEST
            );
        }
        // Lower roles never give admin.
        for role in ["billing", "member", "viewer", "reader"] {
            let c = claims("USER#me", role);
            assert!(check_role_change(&c, "x", "member", "admin", 1, &[]).is_err());
        }
        // A custom role never gives admin, whatever it holds.
        let mut custom = claims("USER#me", "member");
        custom.custom = Some(crate::permissions::Holder::custom("r1", None));
        assert!(check_role_change(&custom, "x", "member", "admin", 1, &[]).is_err());
    }

    #[test]
    fn the_last_admin_or_owner_stays() {
        // The only admin or owner left: not demoted below admin, not removed.
        for role in ["admin", "owner"] {
            assert_eq!(
                check_last_manager(role, true, Some("member"), 1)
                    .unwrap_err()
                    .0,
                StatusCode::CONFLICT
            );
            assert_eq!(
                check_last_manager(role, true, None, 1).unwrap_err().0,
                StatusCode::CONFLICT
            );
            // Moving between admin and owner keeps someone in charge.
            assert!(check_last_manager(role, true, Some("admin"), 1).is_ok());
            assert!(check_last_manager(role, true, Some("owner"), 1).is_ok());
            // With another admin or owner, either is fine.
            assert!(check_last_manager(role, true, Some("member"), 2).is_ok());
            assert!(check_last_manager(role, true, None, 2).is_ok());
        }
        // A pending invite and a member are not who keeps the team running.
        assert!(check_last_manager("admin", false, None, 1).is_ok());
        assert!(check_last_manager("member", true, None, 0).is_ok());

        let mut items = vec![
            email_member("USER#a", "owner"),
            email_member("USER#b", "admin"),
            email_member("USER#c", "member"),
        ];
        assert_eq!(active_manager_count(&items), 2);
        items[1].insert("status".into(), attr_s("invited"));
        assert_eq!(active_manager_count(&items), 1);
    }

    #[test]
    fn removal_rules() {
        let admin = claims("USER#me", "admin");
        let owner = claims("USER#me", "owner");
        assert!(check_removal(&admin, "x", &email_member("USER#x", "viewer"), 1, &[]).is_ok());
        assert!(check_removal(&admin, "x", &email_member("USER#x", "admin"), 1, &[]).is_ok());
        assert_eq!(
            check_removal(&admin, "x", &email_member("USER#x", "owner"), 1, &[])
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            check_removal(&admin, "USER#me", &email_member("USER#me", "admin"), 1, &[])
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST
        );
        assert!(check_removal(&owner, "x", &email_member("USER#x", "owner"), 2, &[]).is_ok());
        assert_eq!(
            check_removal(&owner, "x", &email_member("USER#x", "owner"), 1, &[])
                .unwrap_err()
                .0,
            StatusCode::CONFLICT
        );
        let invite = rec(&[
            ("sk", "USER#invite_1"),
            ("status", "invited"),
            ("role", "member"),
        ]);
        assert!(
            check_removal(&admin, "invite_1", &invite, 1, &[]).is_ok(),
            "revoke"
        );
    }

    #[test]
    fn link_moves_github_identity_onto_the_email_record() {
        let admin = claims("USER#me", "admin");
        let plan = plan_link(
            &admin,
            &email_member("USER#abc", "member"),
            &github_only("USER#4242", "viewer"),
        )
        .unwrap();
        assert_eq!(
            plan,
            LinkPlan {
                github_id: "4242".into(),
                github_login: "sam-dev".into(),
                avatar_url: Some("https://avatars.example.com/u/4242".into()),
                role: "member".into(),
            }
        );
        // Higher role wins; an existing avatar is kept.
        let mut person = email_member("USER#abc", "viewer");
        person.insert("avatar_url".into(), attr_s("https://example.com/me.png"));
        let plan = plan_link(&admin, &person, &github_only("USER#4242", "member")).unwrap();
        assert_eq!(plan.role, "member");
        assert_eq!(plan.avatar_url, None);
    }

    #[test]
    fn link_refuses_unsafe_merges() {
        let admin = claims("USER#me", "admin");
        let owner = claims("USER#me", "owner");
        let person = email_member("USER#abc", "member");
        let gh = github_only("USER#4242", "member");
        let code = |r: Result<LinkPlan, ApiError>| r.unwrap_err().0;

        assert_eq!(
            code(plan_link(&admin, &person, &person)),
            StatusCode::BAD_REQUEST
        );
        // Into a GitHub record, or from an email record: refused.
        assert_eq!(
            code(plan_link(&admin, &gh, &person)),
            StatusCode::BAD_REQUEST
        );
        // Into a pending invite: refused.
        let mut invite = email_member("USER#invite_1", "member");
        invite.insert("status".into(), attr_s("invited"));
        assert_eq!(
            code(plan_link(&admin, &invite, &gh)),
            StatusCode::BAD_REQUEST
        );
        // Person already linked to another GitHub account.
        let mut linked = person.clone();
        linked.insert("github_id".into(), AttributeValue::N("9".into()));
        assert_eq!(code(plan_link(&admin, &linked, &gh)), StatusCode::CONFLICT);
        // Same account again is fine (idempotent).
        linked.insert("github_id".into(), AttributeValue::N("4242".into()));
        assert!(plan_link(&admin, &linked, &gh).is_ok());
        // An admin links an admin's records too; an owner's are the owner's.
        let admin_gh = github_only("USER#4242", "admin");
        assert_eq!(plan_link(&admin, &person, &admin_gh).unwrap().role, "admin");
        let owner_gh = github_only("USER#4242", "owner");
        assert_eq!(
            code(plan_link(&admin, &person, &owner_gh)),
            StatusCode::FORBIDDEN
        );
        assert_eq!(plan_link(&owner, &person, &owner_gh).unwrap().role, "owner");
    }

    #[test]
    fn email_validation() {
        assert!(valid_email("sam@example.com"));
        assert!(valid_email("sam+team@sub.example.co"));
        for bad in [
            "",
            "sam",
            "sam@",
            "@example.com",
            "sam@example",
            "sam @example.com",
            "a@b@c.com",
            "sam@.com",
        ] {
            assert!(!valid_email(bad), "{bad}");
        }
    }

    const DAY0: &str = "2026-01-01T12:00:00+00:00";

    fn at(t: &str) -> chrono::DateTime<chrono::Utc> {
        rfc3339(t).unwrap()
    }

    fn invite(role: &str, dates: &[(&str, &str)]) -> Item {
        let mut item = rec(&[
            ("pk", "TEAM#t1"),
            ("sk", "USER#invite_01"),
            ("email", "person@example.com"),
            ("role", role),
            ("status", "invited"),
        ]);
        for (k, v) in dates {
            item.insert(k.to_string(), attr_s(v));
        }
        item
    }

    #[test]
    fn admins_can_revoke_every_pending_invite_whatever_its_role_or_age() {
        let admin = claims("USER#me", "admin");
        let owner = claims("USER#me", "owner");
        let old = [("updated_at", "2025-01-01T00:00:00+00:00")];
        let fresh = [("invited_at", DAY0)];
        for role in ["viewer", "member", "billing", "admin", "owner", ""] {
            for dates in [&[][..], &old[..], &fresh[..]] {
                let item = invite(role, dates);
                assert!(
                    check_removal(&admin, "invite_01", &item, 1, &[]).is_ok(),
                    "admin revokes a {role:?} invite ({dates:?})"
                );
                assert!(check_removal(&owner, "invite_01", &item, 1, &[]).is_ok());
            }
        }
        // Seated owners are still an owner's call.
        assert_eq!(
            check_removal(&admin, "x", &email_member("USER#x", "owner"), 2, &[])
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN
        );
    }

    #[test]
    fn invite_people_routes_refuse_non_admins() {
        for role in ["viewer", "member", "billing", "", "superuser"] {
            assert_eq!(
                require_admin(&claims("USER#me", role)).unwrap_err().0,
                StatusCode::FORBIDDEN,
                "{role:?}"
            );
            assert!(!permissions::Holder::builtin(role).holds("people"));
        }
        for role in ["admin", "owner"] {
            assert!(require_admin(&claims("USER#me", role)).is_ok());
            assert!(permissions::Holder::builtin(role).holds("people"));
        }
    }

    #[test]
    fn invites_expire_after_the_valid_window_and_resending_renews_them() {
        let sent = invite("admin", &[("invited_at", DAY0)]);
        let expires = at(DAY0) + chrono::Duration::days(INVITE_VALID_DAYS);
        assert_eq!(invite_expires_at(&sent), Some(expires));
        assert!(!invite_expired(&sent, at(DAY0)));
        assert!(!invite_expired(
            &sent,
            expires - chrono::Duration::seconds(1)
        ));
        assert!(invite_expired(&sent, expires));

        // Older invites carry no invited_at: their write time (updated_at) counts.
        let legacy = invite(
            "admin",
            &[("updated_at", "2026-01-01T12:00:00.195746945+00:00")],
        );
        assert!(invite_expired(
            &legacy,
            expires + chrono::Duration::seconds(1)
        ));
        assert!(!invite_expired(&legacy, at(DAY0)));

        // A resend sets invited_at, which wins over the old write time.
        let mut renewed = legacy.clone();
        renewed.insert("invited_at".into(), attr_s("2026-03-01T00:00:00+00:00"));
        assert!(!invite_expired(
            &renewed,
            expires + chrono::Duration::days(1)
        ));

        // No readable date: shown as open rather than guessed.
        assert_eq!(invite_expires_at(&invite("member", &[])), None);
        assert!(!invite_expired(
            &invite("member", &[("updated_at", "junk")]),
            at(DAY0)
        ));

        // Members never expire.
        let mut member = email_member("USER#a", "member");
        member.insert("updated_at".into(), attr_s("2000-01-01T00:00:00+00:00"));
        assert_eq!(invite_expires_at(&member), None);
        assert!(!invite_expired(&member, at(DAY0)));
    }

    #[test]
    fn member_view_reports_invite_age_and_expiry() {
        let item = invite("admin", &[("updated_at", DAY0)]);
        let later = at(DAY0) + chrono::Duration::days(INVITE_VALID_DAYS + 1);
        let v = member_view(&item, "USER#me", later);
        assert_eq!(v["status"], "invited");
        assert_eq!(v["role"], "admin");
        assert_eq!(v["invited_at"], "2026-01-01T12:00:00Z");
        assert_eq!(v["invite_expires_at"], "2026-01-31T12:00:00Z");
        assert_eq!(v["invite_expired"], true);
        assert_eq!(
            member_view(&item, "USER#me", at(DAY0))["invite_expired"],
            false
        );

        let m = member_view(&email_member("USER#a", "admin"), "USER#me", later);
        assert_eq!(m["invited_at"], Value::Null);
        assert_eq!(m["invite_expires_at"], Value::Null);
        assert_eq!(m["invite_expired"], false);
    }

    #[test]
    fn resend_works_for_any_pending_invite_including_expired_ones() {
        let old = [("updated_at", "2025-01-01T00:00:00+00:00")];
        for role in ["member", "admin", "owner"] {
            assert_eq!(
                check_resend(&invite(role, &old)).unwrap(),
                "person@example.com"
            );
        }
        assert_eq!(
            check_resend(&email_member("USER#a", "member"))
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST,
            "a member has no invite to resend"
        );
        let mut no_email = invite("member", &[]);
        no_email.insert("email".into(), attr_s(""));
        assert_eq!(
            check_resend(&no_email).unwrap_err().0,
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn owner_count_ignores_invites() {
        let mut invite = email_member("USER#invite_1", "owner");
        invite.insert("status".into(), attr_s("invited"));
        let items = vec![
            email_member("USER#a", "owner"),
            invite,
            email_member("USER#b", "admin"),
        ];
        assert_eq!(active_owner_count(&items), 1);
    }
}
