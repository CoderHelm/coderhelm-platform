use axum::{
    extract::{MatchedPath, Request, State},
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse, Response},
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::api_keys::{self, Outcome, RateWindow};
use crate::auth::jwt;
use crate::mcp_server::{self, McpCaller};
use crate::models::{ApiKeyRef, Claims};
use crate::openapi;
use crate::permissions::{self, Access, Capability, Holder};
use crate::routes::chat_apps::caller::ChatCaller;
use crate::routes::{roles, sign_in, support_access};
use crate::AppState;

/// Session TTL: 7 days. Used by both token creation and cookie Max-Age.
pub const SESSION_TTL_SECS: u64 = 604_800;

/// How often a member's "last seen" is written while they use the app. A
/// session renews itself, so people who stay signed in never sign in again:
/// activity, not sign-ins, says who uses CoderHelm.
const SEEN_EVERY: Duration = Duration::from_secs(3600);

/// Extract and validate JWT from cookie, inject Claims into request extensions.
/// Implements a sliding session: if the token is past 50% of its lifetime,
/// a fresh token + cookie is issued automatically so active users stay logged in.
pub async fn require_auth(
    State(state): State<Arc<AppState>>,
    mut req: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    // A tool call of a connected app (mcp_server::call): set only by the
    // gateway on the requests it makes itself, never from outside.
    if let Some(caller) = req.extensions().get::<McpCaller>().cloned() {
        return Ok(app_request(&state, req, next, caller).await);
    }
    // What a linked person does from Slack (chat_apps::caller::call), set
    // only by the gateway too.
    if let Some(caller) = req.extensions().get::<ChatCaller>().cloned() {
        let proof = caller.proof.clone();
        let decide = |holder: &Holder, handler: Option<&str>| {
            caller
                .decide(holder, handler)
                .map_err(|(status, capability)| match capability {
                    Some(c) => refused_for(c),
                    None => status.into_response(),
                })
        };
        let claims = caller.claims.clone();
        return Ok(person_request(&state, req, next, claims, proof, decide).await);
    }

    // A team API key: its own path, and never a session's (no cookies, no
    // support view, no sliding refresh).
    if let Some(token) = api_keys::bearer_key(req.headers()).map(str::to_string) {
        return Ok(api_key_request(&state, req, next, &token).await);
    }

    let cookie_header = req
        .headers()
        .get("cookie")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    let token = extract_cookie(cookie_header, "__Host-coderhelm_session")
        .ok_or(StatusCode::UNAUTHORIZED)?;

    let mut claims = jwt::validate_token(token, &state.secrets.jwt_secret)
        .map_err(|_| StatusCode::UNAUTHORIZED)?;
    // Only a support-view token carries a support view; a session never does.
    claims.support_view = None;
    // A team's Okta vouches for that team only (routes::oidc_signin): set
    // before anything (the support view included) asks who this is.
    let signed_in = jwt::read_proof(token, &state.secrets.jwt_secret);
    claims = crate::routes::oidc_signin::mark_session(claims, &signed_in);

    // A support view: the platform admin's own session plus a support-view
    // cookie. Enforced here for every route: reads only, every request
    // written to the team's audit log, and the team's grant checked on each
    // request (cached at most a minute). Leaving the view always works.
    if let Some(support_token) =
        extract_cookie(cookie_header, support_access::SUPPORT_COOKIE).filter(|t| !t.is_empty())
    {
        let method = req.method().clone();
        let path = req.uri().path().to_string();
        if !support_access::is_exit(&method, &path) {
            // The admin's own session first, as every request checks it: not
            // ended, and allowed by their own team's sign-in rules.
            if let Err(ended) = sign_in::check_member_session(&state, &claims).await {
                return Ok(ended);
            }
            if let Err(refused) =
                crate::routes::require_sso::check_claims(&state, &claims, &signed_in).await
            {
                return Ok(refused);
            }
            let route = req
                .uri()
                .path_and_query()
                .map(|p| p.as_str().to_string())
                .unwrap_or_else(|| path.clone());
            let access = support_access::store(&state);
            let Some(sv) = support_access::check_session(
                &access,
                &claims,
                support_token,
                &state.secrets.jwt_secret,
            )
            .await
            else {
                return Ok(support_access::refused(
                    "Support view has ended. Open it again from the ticket if the team still allows it.",
                    true,
                ));
            };
            // A team that requires Okta sign-in is viewed only from a session
            // as strong: an Okta session is never a platform admin, so the
            // admin's own session must have passed a second factor.
            match sign_in::team_rule(&state, &sv.team_id).await {
                Ok(rule) if crate::routes::require_sso::support_view_allowed(&rule, &signed_in) => {}
                Ok(_) => {
                    return Ok(support_access::refused(
                        "This team requires Okta sign-in. Sign in with your second factor to open its support view.",
                        true,
                    ))
                }
                Err(e) => {
                    tracing::error!(error = %e, "Viewed team's sign-in rules not read; support view refused");
                    return Err(StatusCode::SERVICE_UNAVAILABLE);
                }
            }
            let now = chrono::Utc::now().timestamp().max(0) as u64;
            if let Some(why) = support_access::support_view_refusal(&method, &path) {
                if let Err(e) =
                    support_access::record(&access, &sv, "refused", &method, &route, now).await
                {
                    tracing::warn!(error = %e, "Support view audit not written");
                }
                return Ok(support_access::refused(why, false));
            }
            // A read is served only once it is in the team's log.
            if let Err(e) = support_access::record(&access, &sv, "read", &method, &route, now).await
            {
                tracing::error!(error = %e, "Support view audit not written; read refused");
                return Err(StatusCode::SERVICE_UNAVAILABLE);
            }
            req.extensions_mut()
                .insert(support_access::view_claims(&sv));
            let response = next.run(req).await;
            return Ok(hide_in_answer(response).await);
        }
    }

    // Check if token needs refresh (sliding session)
    let now = chrono::Utc::now().timestamp() as u64;
    let token_age = now.saturating_sub(claims.iat);
    let needs_refresh = token_age > SESSION_TTL_SECS / 2;

    // Every request is decided here, from the capability its handler belongs
    // to (`permissions::resolve_access`), for built-in and custom roles alike.
    let handler = req
        .extensions()
        .get::<MatchedPath>()
        .and_then(|m| permissions::routed_handler(req.method().as_str(), m.as_str()));
    // How this session signed in. When the team it acts in (a self-hosted
    // install: the organization) requires two-factor sign-in, a session
    // without a second factor reaches only the screens that set one up; the
    // rule is read on every request, so sessions from before it was turned
    // on are held at their next request.
    let proof = jwt::read_proof(token, &state.secrets.jwt_secret);
    // The session against the member's record, read on every request: a
    // removal, a role change, a two-factor reset or turning two-factor off
    // ends every session issued before it.
    // The member's record and the team's rule don't depend on each other:
    // both are read fresh, together. The member's answer is taken first.
    let (member, rule) = tokio::join!(
        sign_in::check_member_session(&state, &claims),
        sign_in::check_session(&state, &claims, &proof, handler, false),
    );
    if let Err(ended) = member {
        return Ok(ended);
    }
    if let Err(held) = rule {
        return Ok(held);
    }
    if let Some(refused) = crate::routes::oidc_signin::held_refusal(&state, &claims, handler).await
    {
        return Ok(refused);
    }

    let holder = roles::holder_for(&state, &claims).await;
    match permissions::resolve_access(&holder, handler) {
        Access::Deny { capability } => return Ok(refused_for(capability)),
        Access::Allow { effective_role } => {
            if holder.custom.is_some() {
                claims.role = effective_role.to_string();
                claims.custom = Some(holder);
            }
        }
    }

    note_activity(&state, &claims.team_id, &claims.sub).await;
    req.extensions_mut().insert(claims.clone());
    req.extensions_mut().insert(proof.clone());
    let mut response = next.run(req).await;

    // The refreshed token carries the member's CURRENT role and GitHub login
    // (`refreshed_token`), and a removed member gets no refresh (their
    // session runs out), so role changes, removals and a GitHub account
    // linked or changed since sign-in reach existing sessions.
    if needs_refresh {
        if let Some(new_token) = refreshed_token(&state, &claims, &proof).await {
            let cookie = format!(
                "__Host-coderhelm_session={new_token}; HttpOnly; Secure; SameSite=Strict; Path=/; Max-Age={SESSION_TTL_SECS}"
            );
            if let Ok(val) = cookie.parse() {
                response.headers_mut().append("set-cookie", val);
            }
        }
    }

    Ok(response)
}

/// The sliding refresh of a session: a new token with the member's current
/// role and the GitHub login their record holds now, read together. A
/// session used to copy the login it signed in with into every refresh, so a
/// person who linked or changed their GitHub account later kept a session
/// that disagreed with their record, and every page reading the session's
/// login disagreed with For you (which reads the record). The login is read
/// the way For you reads it (`foryou_link::with_current_github`: a short
/// budget, and the session's login when the record can't be read). `None`
/// when the member gets no refresh (removed, or only invited). The refreshed
/// session keeps how it signed in.
async fn refreshed_token(
    state: &AppState,
    claims: &crate::models::Claims,
    proof: &jwt::SignInProof,
) -> Option<String> {
    let (role, current) = tokio::join!(
        current_role(state, claims),
        crate::routes::foryou_link::with_current_github(state, claims),
    );
    jwt::create_session_token(
        &claims.sub,
        &claims.team_id,
        &claims.email,
        &role?,
        current.github_login.as_deref(),
        proof,
        &state.secrets.jwt_secret,
        SESSION_TTL_SECS,
    )
    .ok()
}

/// A connected app's request, as the person who connected it: the same
/// checks a session of theirs gets on every request (still on the team, no
/// session ended since they connected the app, the team's two-factor rule,
/// their role's capabilities, custom roles included), plus the connection's
/// scopes and the routes the tools may call (`mcp_server::decide`). No
/// support view, no cookies, no sliding refresh.
async fn app_request(
    state: &Arc<AppState>,
    req: Request,
    next: Next,
    caller: McpCaller,
) -> Response {
    let decide = |holder: &Holder, handler: Option<&str>| {
        mcp_server::decide(&caller.scopes, caller.tool_handlers, holder, handler)
            .map_err(|refusal| refusal.response())
    };
    let claims = caller.claims.clone();
    person_request(state, req, next, claims, caller.grant.proof(), decide).await
}

/// A request the gateway makes for a person who isn't in the browser: the
/// checks of a session of theirs, then `decide` for the route.
async fn person_request(
    state: &Arc<AppState>,
    mut req: Request,
    next: Next,
    mut claims: crate::models::Claims,
    proof: jwt::SignInProof,
    decide: impl Fn(&Holder, Option<&str>) -> Result<&'static str, Response>,
) -> Response {
    let handler = req
        .extensions()
        .get::<MatchedPath>()
        .and_then(|m| permissions::routed_handler(req.method().as_str(), m.as_str()));
    claims.support_view = None;
    claims.api_key = None;
    claims = crate::routes::oidc_signin::mark_session(claims, &proof);
    let (member, rule) = tokio::join!(
        sign_in::check_member_session(state, &claims),
        sign_in::check_session(state, &claims, &proof, handler, true),
    );
    if let Err(ended) = member {
        return ended;
    }
    if let Err(held) = rule {
        return held;
    }
    if let Some(refused) = crate::routes::oidc_signin::held_refusal(state, &claims, handler).await {
        return refused;
    }
    let holder = roles::holder_for(state, &claims).await;
    match decide(&holder, handler) {
        Err(refusal) => return refusal,
        Ok(effective_role) => {
            if holder.custom.is_some() {
                claims.role = effective_role.to_string();
                claims.custom = Some(holder);
            }
        }
    }
    note_activity(state, &claims.team_id, &claims.sub).await;
    req.extensions_mut().insert(claims);
    req.extensions_mut().insert(proof);
    next.run(req).await
}

/// A request made with a team API key. The key is checked and counted
/// against its rate limit; only the public routes are open to it; and what it
/// may do there is decided by `permissions::resolve_access` from its scopes,
/// cut down to what the admin who made it holds now. Every error it gets has
/// a JSON body with `error` and `code`.
async fn api_key_request(
    state: &Arc<AppState>,
    mut req: Request,
    next: Next,
    token: &str,
) -> Response {
    let now = chrono::Utc::now();
    let store = api_keys::store(state);
    let accepted = match api_keys::authenticate(&store, token, now).await {
        Ok(Outcome::Accepted(a)) => *a,
        Ok(Outcome::Refused(r)) => {
            return key_error(StatusCode::UNAUTHORIZED, r.code(), r.message(), None)
        }
        Ok(Outcome::RateLimited(w)) => {
            let mut res = key_error(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                &format!(
                    "This API key may make {} requests a minute. Try again in {} seconds.",
                    w.limit, w.reset_secs
                ),
                None,
            );
            if let Ok(v) = w.reset_secs.to_string().parse() {
                res.headers_mut().insert(axum::http::header::RETRY_AFTER, v);
            }
            return with_rate_headers(res, &w);
        }
        Err(e) => {
            tracing::error!(error = %e, "API key check failed");
            return key_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "CoderHelm couldn't check this API key just now. Try again shortly.",
                None,
            );
        }
    };
    let (key, maker, rate) = (accepted.key, accepted.maker, accepted.rate);
    // While the team requires single sign-on, a key follows its maker.
    match crate::routes::require_sso::key_maker_allowed(state, &key.team_id, &key.created_by).await
    {
        Ok(true) => {}
        Ok(false) => {
            return with_rate_headers(
                key_error(
                    StatusCode::FORBIDDEN,
                    crate::routes::require_sso::KEY_SUSPENDED,
                    crate::routes::require_sso::KEY_SUSPENDED_WORDS,
                    None,
                ),
                &rate,
            )
        }
        Err(e) => {
            tracing::error!(error = %e, "Sign-in rules not read for an API key");
            return key_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "CoderHelm couldn't check this API key just now. Try again shortly.",
                None,
            );
        }
    }

    let method = req.method().as_str().to_ascii_uppercase();
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .map(|m| m.as_str().to_string())
        .unwrap_or_default();
    let handler = permissions::routed_handler(&method, &route);
    if !openapi::is_key_route(&method, handler) {
        return with_rate_headers(
            key_error(
                StatusCode::FORBIDDEN,
                "not_available_to_api_keys",
                "API keys can call only the public endpoints listed at https://docs.coderhelm.com/api. This one is for the dashboard.",
                None,
            ),
            &rate,
        );
    }

    // What the key's maker holds right now (their custom role included).
    let maker_claims = Claims {
        sub: key.created_by.clone(),
        team_id: key.team_id.clone(),
        email: maker.email.clone(),
        role: maker.role.clone(),
        github_login: maker.github_login.clone(),
        aud: "coderhelm-dashboard".into(),
        exp: 0,
        iat: 0,
        support_view: None,
        custom: None,
        api_key: None,
        held: false,
        via_okta: false,
        okta_sub: None,
        entra: None,
    };
    let maker_holder = roles::holder_for(state, &maker_claims).await;
    let holder = api_keys::key_holder(&key, &maker_holder);
    let effective_role = match permissions::resolve_access(&holder, handler) {
        Access::Deny { capability } => {
            return with_rate_headers(
                key_error(
                    StatusCode::FORBIDDEN,
                    "missing_scope",
                    &format!(
                        "This API key doesn't have the \"{}\" scope ({}).",
                        capability.key,
                        api_keys::scope_words(capability)
                    ),
                    Some(capability.key),
                ),
                &rate,
            )
        }
        Access::Allow { effective_role } => effective_role,
    };
    if method != "GET" && !key.repos.is_empty() {
        req = match held_to_repos(state, &key, &route, req).await {
            Ok(r) => r,
            Err(no) => return with_rate_headers(no, &rate),
        };
    }
    let at = now.timestamp().max(0) as u64;
    let claims = Claims {
        sub: format!("APIKEY#{}", key.id),
        team_id: key.team_id.clone(),
        email: maker.email,
        role: effective_role.to_string(),
        github_login: maker.github_login,
        aud: "coderhelm-api".into(),
        exp: at,
        iat: at,
        support_view: None,
        api_key: Some(ApiKeyRef {
            id: key.id.clone(),
            name: key.name.clone(),
            scopes: holder.caps.iter().map(|c| c.to_string()).collect(),
            rate_limit_per_minute: key.rate_limit_per_minute,
            expires_at: key.expires_at.clone(),
            created_by: key.created_by_name.clone(),
            created_by_id: key.created_by.clone(),
            repos: key.repos.clone(),
        }),
        custom: Some(holder),
        held: false,
        via_okta: false,
        okta_sub: None,
        entra: None,
    };
    req.extensions_mut().insert(claims);
    let response = next.run(req).await;
    with_rate_headers(json_error_body(response).await, &rate)
}

/// The most a held key's request may send; the routes' own limits are lower.
const HELD_BODY_LIMIT: usize = 8 * 1024 * 1024;

/// The request, when the repositories its key is held to allow it
/// (`key_reach`).
async fn held_to_repos(
    state: &AppState,
    key: &api_keys::StoredKey,
    route: &str,
    req: Request,
) -> Result<Request, Response> {
    let (parts, body) = req.into_parts();
    let bytes = axum::body::to_bytes(body, HELD_BODY_LIMIT)
        .await
        .map_err(|_| {
            key_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "too_large",
                "That request is too large.",
                None,
            )
        })?;
    let sent = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    let path = parts.uri.path();
    crate::key_reach::check(state, &key.team_id, &key.repos, route, path, &sent)
        .await
        .map_err(|no| {
            let status = StatusCode::from_u16(no.status()).unwrap_or(StatusCode::FORBIDDEN);
            key_error(status, no.code(), &no.message(), None)
        })?;
    Ok(Request::from_parts(parts, axum::body::Body::from(bytes)))
}

/// An error for an API key request.
fn key_error(status: StatusCode, code: &str, message: &str, scope: Option<&str>) -> Response {
    let body = openapi::ErrorBody {
        error: message.to_string(),
        code: code.to_string(),
        scope: scope.map(str::to_string),
    };
    (status, axum::Json(body)).into_response()
}

fn with_rate_headers(mut res: Response, w: &RateWindow) -> Response {
    let h = res.headers_mut();
    for (name, value) in [
        ("ratelimit-limit", u64::from(w.limit)),
        ("ratelimit-remaining", u64::from(w.remaining)),
        ("ratelimit-reset", w.reset_secs),
    ] {
        if let Ok(v) = value.to_string().parse() {
            h.insert(name, v);
        }
    }
    res
}

/// For an API key request, an error answer always has a JSON body with
/// `error` and `code`: an empty body gets one from its status, and a JSON
/// body without `code` gets the status's code.
async fn json_error_body(response: Response) -> Response {
    let status = response.status();
    if status.as_u16() < 400 {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let bytes = axum::body::to_bytes(body, 1024 * 1024)
        .await
        .unwrap_or_default();
    let mut value = if bytes.is_empty() {
        serde_json::json!({})
    } else {
        match serde_json::from_slice::<serde_json::Value>(&bytes) {
            Ok(v) if v.is_object() => v,
            // Plain text: keep it as the message.
            _ => serde_json::json!({ "error": String::from_utf8_lossy(&bytes).trim() }),
        }
    };
    if value["error"].as_str().is_none_or(str::is_empty) {
        value["error"] = serde_json::json!(status.canonical_reason().unwrap_or("Error"));
    }
    if value["code"].as_str().is_none() {
        value["code"] = serde_json::json!(openapi::default_code(status));
    }
    let out = serde_json::to_vec(&value).unwrap_or_default();
    parts.headers.remove(axum::http::header::CONTENT_LENGTH);
    parts.headers.insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json"),
    );
    Response::from_parts(parts, axum::body::Body::from(out))
}

/// The answer when someone's role doesn't include what they asked for.
fn refused_for(capability: &Capability) -> Response {
    (
        StatusCode::FORBIDDEN,
        axum::Json(serde_json::json!({
            "error": format!(
                "Your role doesn't include this ({}). Ask an admin or owner if you need it.",
                capability.label
            ),
            "capability": capability.key,
        })),
    )
        .into_response()
}

/// A support-view answer with its credential fields hidden
/// ([`support_access::hide_secrets`]). Answers that are not JSON pass as
/// they are; a JSON answer that cannot be read is refused.
async fn hide_in_answer(response: Response) -> Response {
    let is_json = response
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("application/json"));
    if !is_json {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, 16 * 1024 * 1024).await else {
        return StatusCode::BAD_GATEWAY.into_response();
    };
    let Ok(mut value) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
        return StatusCode::BAD_GATEWAY.into_response();
    };
    support_access::hide_secrets(&mut value);
    let out = serde_json::to_vec(&value).unwrap_or_default();
    parts.headers.remove(axum::http::header::CONTENT_LENGTH);
    Response::from_parts(parts, axum::body::Body::from(out))
}

/// Whether to write `last_seen_at` for this member now: at most once per
/// [`SEEN_EVERY`] per member in this instance (each instance writes on its own,
/// so it's at most once an hour per instance).
fn due_to_note(
    seen: &mut HashMap<(String, String), Instant>,
    key: (String, String),
    now: Instant,
) -> bool {
    match seen.get(&key) {
        Some(at) if now.duration_since(*at) < SEEN_EVERY => false,
        _ => {
            // Keep the map small in a long-lived instance.
            if seen.len() > 10_000 {
                seen.retain(|_, at| now.duration_since(*at) < SEEN_EVERY);
            }
            seen.insert(key, now);
            true
        }
    }
}

/// Records that the member is using the app (shown on the team page). One
/// attribute, only on a record that exists; a failure is ignored.
async fn note_activity(state: &AppState, team_id: &str, user_id: &str) {
    static SEEN: OnceLock<Mutex<HashMap<(String, String), Instant>>> = OnceLock::new();
    if team_id.is_empty() || user_id.is_empty() {
        return;
    }
    let due = SEEN
        .get_or_init(Default::default)
        .lock()
        .map(|mut m| {
            due_to_note(
                &mut m,
                (team_id.to_string(), user_id.to_string()),
                Instant::now(),
            )
        })
        .unwrap_or(false);
    if !due {
        return;
    }
    use aws_sdk_dynamodb::types::AttributeValue;
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.users_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(user_id.to_string()))
        .update_expression("SET last_seen_at = :now")
        .condition_expression("attribute_exists(pk)")
        .expression_attribute_values(":now", AttributeValue::S(chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
}

/// The member's role on their record now; `None` when they are no longer on
/// the team (or the lookup failed, in which case the old token simply runs on).
async fn current_role(state: &AppState, claims: &crate::models::Claims) -> Option<String> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.users_table_name)
        .key(
            "pk",
            aws_sdk_dynamodb::types::AttributeValue::S(claims.team_id.clone()),
        )
        .key(
            "sk",
            aws_sdk_dynamodb::types::AttributeValue::S(claims.sub.clone()),
        )
        .send()
        .await
        .ok()?
        .item?;
    if item
        .get("status")
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
        == Some("invited")
    {
        return None;
    }
    Some(
        item.get("role")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_else(|| "member".to_string()),
    )
}

/// [`signed_in_as`], and the session still stands as every API request
/// checks it: not ended (a removal, a reset, a role change) and allowed by
/// its team's sign-in rules (an Okta session's link, Require Okta sign-in).
/// Email links that answer something ask for this.
pub async fn session_answers_as(
    state: &AppState,
    headers: &axum::http::HeaderMap,
    team_id: &str,
    email: &str,
) -> bool {
    let secret = &state.secrets.jwt_secret;
    if !signed_in_as(headers, secret, team_id, email) {
        return false;
    }
    let cookie_header = headers
        .get("cookie")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let Some(token) = extract_cookie(cookie_header, "__Host-coderhelm_session") else {
        return false;
    };
    let Ok(mut claims) = jwt::validate_token(token, secret) else {
        return false;
    };
    let proof = jwt::read_proof(token, secret);
    claims = crate::routes::oidc_signin::mark_session(claims, &proof);
    sign_in::check_member_session(state, &claims).await.is_ok()
        && crate::routes::require_sso::check_claims(state, &claims, &proof)
            .await
            .is_ok()
}

/// Whether the request carries a valid session for `email` on `team_id`
/// (the session cookie only; never an API key or a support view). Email
/// links that answer something ask for this, so a forwarded email can't act
/// as the person it was sent to.
pub fn signed_in_as(
    headers: &axum::http::HeaderMap,
    secret: &str,
    team_id: &str,
    email: &str,
) -> bool {
    let cookie_header = headers
        .get("cookie")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let Some(token) = extract_cookie(cookie_header, "__Host-coderhelm_session") else {
        return false;
    };
    let Ok(claims) = jwt::validate_token(token, secret) else {
        return false;
    };
    claims.team_id == team_id && claims.email.trim().eq_ignore_ascii_case(email.trim())
}

fn extract_cookie<'a>(cookie_header: &'a str, name: &str) -> Option<&'a str> {
    cookie_header
        .split(';')
        .map(|c| c.trim())
        .find(|c| c.starts_with(&format!("{name}=")))
        .and_then(|c| c.split_once('='))
        .map(|(_, v)| v)
}

#[cfg(test)]
mod tests {

    #[tokio::test]
    async fn a_held_keys_request_reaches_its_route_whole_or_not_at_all() {
        let f = crate::fake_aws::start().await;
        let state = crate::fake_aws::state_all_tables(&f.url);
        let key: crate::api_keys::StoredKey = serde_json::from_value(serde_json::json!({
            "id": "k1", "team_id": "TEAM#t", "name": "ci", "hash": "h",
            "scopes": ["plans"], "created_by": "USER#a", "created_by_name": "Ann",
            "created_at": "2030-03-04T14:00:00Z", "rate_limit_per_minute": 60,
            "hint": "", "repos": ["fernway/storefront"],
        }))
        .unwrap();
        let req = |body: &str| {
            axum::extract::Request::builder()
                .method("POST")
                .uri("/api/plans")
                .body(axum::body::Body::from(body.to_string()))
                .unwrap()
        };
        let mine = r#"{"title":"Gift notes","repo":"fernway/storefront"}"#;
        let r = held_to_repos(&state, &key, "/api/plans", req(mine))
            .await
            .unwrap();
        let sent = axum::body::to_bytes(r.into_body(), 1024).await.unwrap();
        assert_eq!(sent, mine.as_bytes());
        let no = held_to_repos(
            &state,
            &key,
            "/api/plans",
            req(r#"{"title":"Refunds","repo":"fernway/orders-api"}"#),
        )
        .await
        .unwrap_err();
        assert_eq!(no.status(), StatusCode::FORBIDDEN);
        let said = axum::body::to_bytes(no.into_body(), 4096).await.unwrap();
        let said: serde_json::Value = serde_json::from_slice(&said).unwrap();
        assert_eq!(said["code"], "repo_not_allowed");
    }

    #[test]
    fn an_email_link_answers_only_for_its_recipient_signed_in() {
        let token = crate::auth::jwt::create_token(
            "USER#a",
            "TEAM#t",
            "ann@example.org",
            "member",
            None,
            "s3cret",
            3600,
        )
        .unwrap();
        let mut h = axum::http::HeaderMap::new();
        assert!(!signed_in_as(&h, "s3cret", "TEAM#t", "ann@example.org"));
        h.insert(
            "cookie",
            format!("__Host-coderhelm_session={token}").parse().unwrap(),
        );
        assert!(signed_in_as(&h, "s3cret", "TEAM#t", "Ann@Example.org"));
        assert!(!signed_in_as(&h, "s3cret", "TEAM#t", "bob@example.org"));
        assert!(!signed_in_as(&h, "s3cret", "TEAM#other", "ann@example.org"));
        assert!(!signed_in_as(&h, "wrong", "TEAM#t", "ann@example.org"));
    }

    use super::*;

    #[test]
    fn activity_is_noted_once_an_hour_per_member() {
        let mut seen = HashMap::new();
        let t0 = Instant::now();
        let a = || ("TEAM#1".to_string(), "u1".to_string());
        assert!(due_to_note(&mut seen, a(), t0));
        assert!(!due_to_note(&mut seen, a(), t0 + Duration::from_secs(60)));
        assert!(due_to_note(&mut seen, ("TEAM#1".into(), "u2".into()), t0));
        assert!(due_to_note(
            &mut seen,
            a(),
            t0 + SEEN_EVERY + Duration::from_secs(1)
        ));
    }

    /// The middleware finds the routed handler from the matched path it sees
    /// as a layer of the nested API router, the way main.rs builds it.
    #[tokio::test]
    async fn the_middleware_sees_which_handler_a_request_is_routed_to() {
        use axum::{body::Body, routing::put, Router};
        use tower::ServiceExt;

        async fn seen(req: Request, next: Next) -> Response {
            let handler = req
                .extensions()
                .get::<MatchedPath>()
                .and_then(|m| permissions::routed_handler(req.method().as_str(), m.as_str()))
                .unwrap_or("none")
                .to_string();
            let mut res = next.run(req).await;
            res.headers_mut()
                .insert("x-handler", handler.parse().unwrap());
            res
        }
        let api = Router::new()
            .route("/users/:user_id/role", put(|| async { "ok" }))
            .route("/roles/:role_id", put(|| async { "ok" }))
            .layer(axum::middleware::from_fn(seen));
        let app = Router::new().nest("/api", api);
        for (path, want) in [
            ("/api/users/u1/role", "users::update_role"),
            ("/api/roles/r1", "roles::update_role"),
        ] {
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("PUT")
                        .uri(path)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(res.headers()["x-handler"], want, "{path}");
        }
    }

    #[test]
    fn a_refusal_names_the_missing_capability() {
        let cap = permissions::capability("repos").unwrap();
        let res = refused_for(cap);
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
    }

    #[test]
    fn test_extract_cookie() {
        let header = "other=abc; __Host-coderhelm_session=xyz123; another=def";
        assert_eq!(
            extract_cookie(header, "__Host-coderhelm_session"),
            Some("xyz123")
        );
    }

    #[test]
    fn test_extract_cookie_missing() {
        assert_eq!(
            extract_cookie("other=abc", "__Host-coderhelm_session"),
            None
        );
    }

    mod refresh {
        use super::super::refreshed_token;
        use crate::auth::jwt;
        use crate::fake_aws;
        use crate::models::{ApiKeyRef, Claims, SupportView};
        use serde_json::json;

        const TEAM: &str = "TEAM#lumen";

        fn session(login: Option<&str>) -> Claims {
            Claims {
                sub: "USER#rio".into(),
                team_id: TEAM.into(),
                email: "rio@example.com".into(),
                role: "member".into(),
                github_login: login.map(str::to_string),
                aud: "coderhelm-dashboard".into(),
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

        fn record(store: &fake_aws::Store, login: Option<&str>) {
            let mut item = vec![
                ("pk", json!(TEAM)),
                ("sk", json!("USER#rio")),
                ("role", json!("admin")),
            ];
            if let Some(l) = login {
                item.push(("github_login", json!(l)));
            }
            store.put("users", &item);
        }

        fn read(token: &str, state: &crate::AppState) -> Claims {
            jwt::validate_token(token, &state.secrets.jwt_secret).unwrap()
        }

        #[tokio::test]
        async fn a_refresh_carries_the_login_the_record_holds_now() {
            let f = fake_aws::start().await;
            let s = fake_aws::state(&f.url);
            record(&f.store, Some("rio-new"));
            let token = refreshed_token(&s, &session(Some("rio-old")), &Default::default())
                .await
                .expect("a member on the team is refreshed");
            let got = read(&token, &s);
            assert_eq!(got.github_login.as_deref(), Some("rio-new"));
            assert_eq!(got.role, "admin");

            // Linked since sign-in: the refresh brings the login in.
            let token = refreshed_token(&s, &session(None), &Default::default())
                .await
                .unwrap();
            assert_eq!(read(&token, &s).github_login.as_deref(), Some("rio-new"));

            // Unlinked since sign-in: the refresh drops it.
            record(&f.store, None);
            let token = refreshed_token(&s, &session(Some("rio-old")), &Default::default())
                .await
                .unwrap();
            assert_eq!(read(&token, &s).github_login, None);
        }

        #[tokio::test]
        async fn a_record_read_past_its_budget_keeps_the_sessions_login() {
            let f = fake_aws::start().await;
            let s = fake_aws::state(&f.url);
            record(&f.store, Some("rio-new"));
            // Every read answers after the login's budget: the role still
            // comes back, the login is the session's.
            f.store.hold_calls(1_800);
            let token = refreshed_token(&s, &session(Some("rio-old")), &Default::default())
                .await
                .expect("the role was read, so the session is refreshed");
            let got = read(&token, &s);
            assert_eq!(got.github_login.as_deref(), Some("rio-old"));
            assert_eq!(got.role, "admin");
        }

        #[tokio::test]
        async fn a_failed_record_read_refreshes_nothing() {
            let f = fake_aws::start().await;
            let s = fake_aws::state(&f.url);
            record(&f.store, Some("rio-new"));
            f.store.fail_reads("users", TEAM);
            assert!(
                refreshed_token(&s, &session(Some("rio-old")), &Default::default())
                    .await
                    .is_none(),
                "no role read, no refresh (as before): the session runs out"
            );
        }

        #[tokio::test]
        async fn support_view_and_api_key_claims_keep_their_login() {
            let f = fake_aws::start().await;
            let s = fake_aws::state(&f.url);
            record(&f.store, Some("rio-new"));
            let mut viewing = session(Some("rio-old"));
            viewing.support_view = Some(SupportView {
                team_id: TEAM.into(),
                until: 0,
                grant_id: "grant-1".into(),
                admin_sub: "USER#staff".into(),
                admin_email: "staff@example.com".into(),
            });
            let mut keyed = session(Some("rio-old"));
            keyed.api_key = Some(ApiKeyRef {
                id: "key-1".into(),
                name: "build bot".into(),
                scopes: vec![],
                rate_limit_per_minute: 60,
                expires_at: None,
                created_by: "USER#rio".into(),
                created_by_id: "USER#rio".into(),
                repos: Vec::new(),
            });
            for c in [viewing, keyed] {
                let got = crate::routes::foryou_link::with_current_github(&s, &c).await;
                assert_eq!(got.github_login.as_deref(), Some("rio-old"));
            }
        }

        /// A support view is answered before the refresh is reached, and an
        /// API key takes its own path, which never refreshes.
        #[test]
        fn only_a_sessions_own_requests_are_refreshed() {
            let src = include_str!("auth.rs");
            let body = |name: &str| {
                let from = src.find(name).unwrap();
                let to = src[from..].find("\n}\n").unwrap();
                &src[from..from + to]
            };
            let main = body("pub async fn require_auth(");
            let view = main.find("support_access::view_claims").unwrap();
            let refresh = main.find("refreshed_token(").unwrap();
            assert!(view < refresh);
            assert!(main[view..refresh].contains("return Ok(hide_in_answer(response).await);"));
            assert!(!body("async fn api_key_request(").contains("refreshed_token("));
            assert!(!body("async fn app_request(").contains("refreshed_token("));
        }
    }
}
