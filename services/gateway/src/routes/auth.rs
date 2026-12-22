use axum::{
    extract::{Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Redirect, Response},
    Json,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use hmac::{Hmac, Mac};
use serde::Deserialize;
use sha2::Sha256;
use std::sync::Arc;
use tracing::{error, info, warn};

use super::link_intent;
use super::oauth_signin::{self, CallbackQuery, Provider, Reason, SignInFailure};
use super::sign_in::{self, Join};
use crate::auth::jwt::{self, SecondStep, SignInProof};
use crate::middleware::auth::SESSION_TTL_SECS;
use crate::AppState;

use aws_sdk_dynamodb::types::AttributeValue;
use std::collections::HashMap;

/// Pick which team a login session should land on, given the user's membership
/// records (users-table GSI2 by email) and their Cognito sub.
///
/// Every user gets an auto-created PERSONAL team (`TEAM#{cognito_sub}`) on first
/// login. If they are ALSO an active member of a real team they were invited
/// into, they should land THERE — where the model key and repos live — not on
/// their empty personal team. The old logic just took the first non-`invited`
/// record, and the always-active personal team usually won, so an invited user
/// (e.g. a teammate invited to a company team) got prompted for their own Anthropic key.
///
/// Preference order (all restricted to active, non-`invited` `USER#` records):
///   1. a team the user was ADDED to — `role != "owner"` (member/admin). This
///      is the strongest signal and works regardless of team-id format (the
///      personal team's id is `TEAM#{cognito_sub}` for email users but
///      `TEAM#{ulid}` for Google users, so an id check alone isn't portable).
///   2. else a team that is NOT the Cognito personal team (covers a rare
///      co-owner invited into a real team, for email/Cognito users).
///   3. else any active membership (their personal team).
///
/// Returns `None` when the user has no team yet (first login → create personal).
fn select_session_team<'a>(
    items: &'a [HashMap<String, AttributeValue>],
    cognito_sub: &str,
) -> Option<&'a HashMap<String, AttributeValue>> {
    let personal = format!("TEAM#{cognito_sub}");
    let sval = |it: &HashMap<String, AttributeValue>, k: &str| {
        it.get(k).and_then(|v| v.as_s().ok()).cloned()
    };
    let usable = |it: &HashMap<String, AttributeValue>| {
        sval(it, "sk")
            .map(|s| s.starts_with("USER#"))
            .unwrap_or(false)
            && sval(it, "status").map(|s| s != "invited").unwrap_or(true)
    };
    items
        .iter()
        .find(|it| usable(it) && sval(it, "role").as_deref() != Some("owner"))
        .or_else(|| {
            items
                .iter()
                .find(|it| usable(it) && sval(it, "pk").as_deref() != Some(personal.as_str()))
        })
        .or_else(|| items.iter().find(|it| usable(it)))
}

/// Compute Cognito SECRET_HASH = Base64(HMAC-SHA256(client_secret, username + client_id))
pub fn cognito_secret_hash(client_secret: &str, username: &str, client_id: &str) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(client_secret.as_bytes()).expect("HMAC key length");
    mac.update(username.as_bytes());
    mac.update(client_id.as_bytes());
    STANDARD.encode(mac.finalize().into_bytes())
}

// ── Request bodies ──────────────────────────────────────────────────

#[derive(Deserialize)]
pub struct SignupRequest {
    pub email: String,
    pub password: String,
    #[allow(dead_code)]
    pub name: Option<String>,
}

#[derive(Deserialize)]
pub struct LoginRequest {
    pub email: String,
    pub password: String,
}

#[derive(Deserialize)]
pub struct VerifyEmailRequest {
    pub email: String,
    pub code: String,
}

#[derive(Deserialize)]
pub struct ForgotPasswordRequest {
    pub email: String,
}

#[derive(Deserialize)]
pub struct ConfirmResetRequest {
    pub email: String,
    pub code: String,
    pub new_password: String,
}

/// A sign-in carried over from another CoderHelm whose account there has an
/// authenticator app: the password again, with the app's code.
#[derive(Deserialize)]
pub struct CarryOverCodeRequest {
    pub email: String,
    pub password: String,
    pub code: String,
}

#[derive(Deserialize)]
pub struct MfaChallengeRequest {
    pub session: String,
    pub code: String,
    pub email: String,
}

// ── Signup ───────────────────────────────────────────────────────────

/// POST /auth/signup — Create account with email + password via Cognito.
pub async fn signup(
    State(state): State<Arc<AppState>>,
    ip: crate::middleware::rate_limit::ClientIp,
    Json(body): Json<SignupRequest>,
) -> Result<Response, (StatusCode, Json<serde_json::Value>)> {
    let started = tokio::time::Instant::now();
    let email = body.email.trim().to_lowercase();
    if email.is_empty() || body.password.len() < 8 {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "Email and password (min 8 chars) are required"
            })),
        ));
    }

    // A self-hosted install: one organization, joined only by invite or an
    // allowed email domain (the first admin starts it). Its answer is the same
    // for every email (one_signup_answer), so sign-up can't be used to learn
    // who is invited or already has an account.
    if sign_in::applies() {
        if sign_in::email_domain(&email).is_none() {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": "Invalid email or password format" })),
            ));
        }
        // Checked here, for every email alike: Cognito checks it only for the
        // ones it gets, so its answer would say which those were.
        if !password_fits(&body.password) {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": WEAK_PASSWORD })),
            ));
        }
        let join = match sign_in::may_sign_up(&state, &email).await {
            Ok(j) => j,
            Err(e) => {
                error!("Sign-up check failed: {e}");
                return Err((
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(
                        serde_json::json!({ "error": "Sign-up is unavailable just now. Try again shortly." }),
                    ),
                ));
            }
        };
        if !join.allowed() {
            info!(outcome = join.key(), "Self-hosted sign-up refused");
            return Ok(one_signup_answer(started).await);
        }
        match cognito_sign_up(&state, &email, &body).await {
            Ok(sub) => {
                info!(email = %email, cognito_sub = %sub, "User signed up, verification pending")
            }
            Err(e) if e.contains("UsernameExistsException") => {
                signed_up_again(&state, &email, &body).await;
            }
            Err(e) if e.contains("UserLambdaValidationException") => {
                info!("Self-hosted sign-up refused by the pre-sign-up trigger")
            }
            Err(e) => error!("Cognito signup failed: {e}"),
        }
        return Ok(one_signup_answer(started).await);
    } else if super::open_signup::refuses_email(&email).await {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": super::open_signup::DISPOSABLE_REFUSED,
                "code": "disposable_email"
            })),
        ));
    } else if super::open_signup::allow_new_team(&state, &ip.0)
        .await
        .is_err()
    {
        // Open beta: anyone may sign up, a few times an hour per address.
        return Err((
            StatusCode::TOO_MANY_REQUESTS,
            Json(serde_json::json!({
                "error": "Too many sign-ups from here just now. Try again in an hour."
            })),
        ));
    }

    let cognito_sub = cognito_sign_up(&state, &email, &body)
        .await
        .map_err(|msg| {
            // The pre-sign-up trigger said no (a self-hosted install's rules).
            if msg.contains("UserLambdaValidationException") {
                return not_invited_json();
            }
            if msg.contains("UsernameExistsException") {
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({
                        "error": "An account with this email already exists"
                    })),
                );
            }
            error!("Cognito signup failed: {msg}");
            let user_msg = if msg.contains("InvalidPasswordException")
                || msg.contains("Password did not conform")
            {
                WEAK_PASSWORD
            } else if msg.contains("InvalidParameterException") {
                "Invalid email or password format"
            } else {
                "Signup failed — please try again"
            };
            (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": user_msg })),
            )
        })?;

    info!(email = %email, cognito_sub = %cognito_sub, "User signed up, verification pending");

    Ok(Json(serde_json::json!({
        "status": "verification_required",
        "message": "Check your email for a verification code"
    }))
    .into_response())
}

const WEAK_PASSWORD: &str = "Password must contain at least 8 characters, including uppercase, lowercase, a number, and a special character";

/// The characters Cognito counts as special in a password (its password policy).
const PASSWORD_SYMBOLS: &str = "^$*.[]{}()?\"!@#%&/\\,><':;|_~`=+-";

/// The user pool's password rules (infra/lib/api-stack.ts: at least 8 characters, an
/// upper-case and a lower-case letter, a digit and a symbol).
pub fn password_fits(p: &str) -> bool {
    let inner = p.trim();
    p.chars().count() >= 8
        && p.chars().any(|c| c.is_uppercase())
        && p.chars().any(|c| c.is_lowercase())
        && p.chars().any(|c| c.is_ascii_digit())
        // A space counts too, but not a leading or trailing one (Cognito's rule).
        && (p.chars().any(|c| PASSWORD_SYMBOLS.contains(c)) || inner.contains(' '))
}

/// A self-hosted install's sign-up answer, the same for every email: invited or allowed (a
/// code was sent), already with an account, or not let in (nothing was sent). It goes out
/// [`FORGOT_ANSWER_AFTER`] after the ask, so the time doesn't say which either.
pub async fn one_signup_answer(started: tokio::time::Instant) -> Response {
    tokio::time::sleep_until(started + FORGOT_ANSWER_AFTER).await;
    signup_answer()
}

/// The words of [`one_signup_answer`].
pub fn signup_answer() -> Response {
    Json(serde_json::json!({
        "status": "verification_required",
        "message": "If that email can join here, we've sent a verification code."
    }))
    .into_response()
}

/// What a second sign-up for an email that is already in the user pool does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignUpAgain {
    /// Never confirmed: the old sign-up goes and this one takes its place,
    /// with the password just chosen and a fresh code. Nothing of theirs
    /// hangs on it (their record is found by email at sign-in).
    Replace,
    /// A working account: nothing is sent (the answer is the same anyway).
    Nothing,
}

pub fn sign_up_again(p: super::users::PoolUser) -> SignUpAgain {
    match p {
        super::users::PoolUser::Unconfirmed | super::users::PoolUser::None => SignUpAgain::Replace,
        super::users::PoolUser::Account => SignUpAgain::Nothing,
    }
}

/// A self-hosted sign-up for an email the pool already has
/// ([`sign_up_again`]). Logged, never answered differently.
async fn signed_up_again(state: &AppState, email: &str, body: &SignupRequest) {
    let pool = match super::users::pool_user(state, email).await {
        Ok(p) => p,
        Err(e) => {
            error!(error = %e, "Sign-up: sign-in not checked");
            return;
        }
    };
    if sign_up_again(pool) == SignUpAgain::Nothing {
        info!("Self-hosted sign-up for an email that has an account");
        return;
    }
    if pool == super::users::PoolUser::Unconfirmed {
        if let Err(e) = state
            .cognito
            .admin_delete_user()
            .user_pool_id(&state.config.cognito_user_pool_id)
            .username(email)
            .send()
            .await
        {
            error!(error = %e, "Sign-up: unconfirmed sign-in not replaced");
            return;
        }
    }
    match cognito_sign_up(state, email, body).await {
        Ok(sub) => info!(cognito_sub = %sub, "Unconfirmed sign-up replaced, verification pending"),
        Err(e) => error!("Cognito signup failed: {e}"),
    }
}

/// Cognito sign-up: the new user's sub, or Cognito's error (Debug form).
async fn cognito_sign_up(
    state: &AppState,
    email: &str,
    body: &SignupRequest,
) -> Result<String, String> {
    let hash = cognito_secret_hash(
        &state.cognito_client_secret,
        email,
        &state.config.cognito_client_id,
    );

    let mut req = state
        .cognito
        .sign_up()
        .client_id(&state.config.cognito_client_id)
        .secret_hash(&hash)
        .username(email)
        .password(&body.password)
        .user_attributes(
            aws_sdk_cognitoidentityprovider::types::AttributeType::builder()
                .name("email")
                .value(email)
                .build()
                .unwrap(),
        );

    if let Some(name) = &body.name {
        req = req.user_attributes(
            aws_sdk_cognitoidentityprovider::types::AttributeType::builder()
                .name("name")
                .value(name)
                .build()
                .unwrap(),
        );
    }

    req.send()
        .await
        .map(|r| r.user_sub().to_string())
        .map_err(|e| format!("{e:?}"))
}

// ── Verify email ─────────────────────────────────────────────────────

/// POST /auth/verify-email — Confirm signup with verification code.
pub async fn verify_email(
    State(state): State<Arc<AppState>>,
    Json(body): Json<VerifyEmailRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let email = body.email.trim().to_lowercase();

    let hash = cognito_secret_hash(
        &state.cognito_client_secret,
        &email,
        &state.config.cognito_client_id,
    );

    state
        .cognito
        .confirm_sign_up()
        .client_id(&state.config.cognito_client_id)
        .secret_hash(&hash)
        .username(&email)
        .confirmation_code(&body.code)
        .send()
        .await
        .map_err(|e| {
            error!("Email verification failed: {e}");
            StatusCode::BAD_REQUEST
        })?;

    // Fetch the confirmed user to get cognito_sub
    let user_result = state
        .cognito
        .admin_get_user()
        .user_pool_id(&state.config.cognito_user_pool_id)
        .username(&email)
        .send()
        .await
        .map_err(|e| {
            error!("Failed to fetch user after verification: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let cognito_sub = user_result.username();

    // A self-hosted install makes no team here: the person's place in the
    // organization is settled at their first sign-in.
    if sign_in::applies() {
        return Ok(Json(serde_json::json!({
            "status": "verified",
            "message": "Email verified. You can now log in."
        })));
    }

    // Someone invited (or already on a team) lands there at first sign-in:
    // no personal team for them. A failed lookup falls back to making one, as
    // before.
    let records = state
        .dynamo
        .query()
        .table_name(&state.config.users_table_name)
        .index_name("gsi2")
        .key_condition_expression("gsi2pk = :pk")
        .expression_attribute_values(":pk", attr_s(&format!("EMAIL#{}", normalize_email(&email))))
        .send()
        .await
        .map(|r| r.items().to_vec())
        .unwrap_or_default();
    let records = super::open_signup::drop_moved_invites(&state, records).await;
    if !needs_personal_team(&records, chrono::Utc::now()) {
        info!(email = %email, "Email verified; invited or already on a team, so no personal team");
        send_welcome_email(&state, &email).await;
        return Ok(Json(serde_json::json!({
            "status": "verified",
            "message": "Email verified. You can now log in."
        })));
    }

    // Create a personal team for the new user
    let team_id = format!("TEAM#{cognito_sub}");
    super::open_signup::set_default_limits(&state, &team_id).await;
    let user_id = format!("USER#{cognito_sub}");
    let now = chrono::Utc::now().to_rfc3339();

    // Create team META record
    let _ = state
        .dynamo
        .put_item()
        .table_name(&state.config.table_name)
        .item("pk", attr_s(&team_id))
        .item("sk", attr_s("META"))
        .item("status", attr_s("active"))
        .item("created_at", attr_s(&now))
        .condition_expression("attribute_not_exists(pk)")
        .send()
        .await;

    // Also create teams table record (for future GitHub/Jira linking)
    let _ = state
        .dynamo
        .put_item()
        .table_name(&state.config.teams_table_name)
        .item("team_id", attr_s(&team_id))
        .item("sk", attr_s("META"))
        .item("created_at", attr_s(&now))
        .condition_expression("attribute_not_exists(team_id)")
        .send()
        .await;

    // Create user record
    let _ = state
        .dynamo
        .put_item()
        .table_name(&state.config.users_table_name)
        .item("pk", attr_s(&team_id))
        .item("sk", attr_s(&user_id))
        .item("email", attr_s(&email))
        .item("role", attr_s("owner"))
        .item("avatar_url", attr_s(""))
        .item("updated_at", attr_s(&now))
        .item(
            "gsi2pk",
            attr_s(&format!("EMAIL#{}", normalize_email(&email))),
        )
        .item("gsi2sk", attr_s(&team_id))
        .send()
        .await;

    info!(email = %email, team_id = %team_id, "Email verified, user + team created");

    // Send welcome email
    send_welcome_email(&state, &email).await;

    Ok(Json(serde_json::json!({
        "status": "verified",
        "message": "Email verified. You can now log in."
    })))
}

// ── Login (email/password) ───────────────────────────────────────────

/// POST /auth/login — Authenticate with email + password.
pub async fn login_email(
    State(state): State<Arc<AppState>>,
    Json(body): Json<LoginRequest>,
) -> Result<Response, StatusCode> {
    let email = body.email.trim().to_lowercase();
    let started = chrono::Utc::now().timestamp();

    let hash = cognito_secret_hash(
        &state.cognito_client_secret,
        &email,
        &state.config.cognito_client_id,
    );

    let auth_result = match state
        .cognito
        .initiate_auth()
        .client_id(&state.config.cognito_client_id)
        .auth_flow(aws_sdk_cognitoidentityprovider::types::AuthFlowType::UserPasswordAuth)
        .auth_parameters("USERNAME", &email)
        .auth_parameters("PASSWORD", &body.password)
        .auth_parameters("SECRET_HASH", &hash)
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            let msg = format!("{e:?}");
            if carry_over_asks_code(&state, &email, &msg, started).await {
                return Ok(Json(serde_json::json!({
                    "status": "mfa_required",
                    "carry_over": true,
                }))
                .into_response());
            }
            let refused = login_refusal(&msg);
            match refused {
                LoginRefusal::WrongPassword | LoginRefusal::Unconfirmed => {}
                // Expected for a member copied from another CoderHelm who
                // hasn't set up their sign-in here: their answer is the
                // same as a wrong password, and forgot-password sends the
                // set-up email.
                LoginRefusal::NoSignIn => info!("Password sign-in: no sign-in here for that email"),
                LoginRefusal::Other(code) => error!(code, "Cognito auth failed: {e}"),
            }
            return Err(refused.status());
        }
    };

    finish_password_login(&state, &email, &auth_result, false).await
}

/// Why Cognito refused a password sign-in, from its error (Debug form).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoginRefusal {
    WrongPassword,
    Unconfirmed,
    /// No sign-in on this install for that email (`UserNotFoundException`,
    /// also what a user-migration trigger answers when it can't carry one
    /// over).
    NoSignIn,
    /// Anything else, by Cognito's error name: logged as an error with it.
    Other(&'static str),
}

/// The Cognito error names a password sign-in can meet, for the log.
const COGNITO_ERRORS: &[&str] = &[
    "UserLambdaValidationException",
    "TooManyRequestsException",
    "PasswordResetRequiredException",
    "InvalidParameterException",
    "InvalidUserPoolConfigurationException",
    "ResourceNotFoundException",
    "InternalErrorException",
    "UnexpectedLambdaException",
    "InvalidLambdaResponseException",
];

pub fn login_refusal(err: &str) -> LoginRefusal {
    if err.contains("NotAuthorizedException") {
        LoginRefusal::WrongPassword
    } else if err.contains("UserNotConfirmedException") {
        LoginRefusal::Unconfirmed
    } else if err.contains("UserNotFoundException") {
        LoginRefusal::NoSignIn
    } else {
        LoginRefusal::Other(
            COGNITO_ERRORS
                .iter()
                .find(|c| err.contains(*c))
                .copied()
                .unwrap_or("unknown"),
        )
    }
}

impl LoginRefusal {
    /// The answer: the same 401 for a wrong password and no sign-in here,
    /// so it can't be used to learn who has one.
    pub fn status(self) -> StatusCode {
        match self {
            LoginRefusal::Unconfirmed => StatusCode::FORBIDDEN,
            _ => StatusCode::UNAUTHORIZED,
        }
    }
}

/// The answer to a password sign-in that Cognito accepted: its own
/// authenticator challenge, or the session.
async fn finish_password_login(
    state: &Arc<AppState>,
    email: &str,
    auth_result: &aws_sdk_cognitoidentityprovider::operation::initiate_auth::InitiateAuthOutput,
    second_factor_passed: bool,
) -> Result<Response, StatusCode> {
    // Check if MFA challenge is required
    if let Some(challenge) = auth_result.challenge_name() {
        if *challenge == aws_sdk_cognitoidentityprovider::types::ChallengeNameType::SoftwareTokenMfa
        {
            let session = auth_result.session().unwrap_or_default();
            return Ok(Json(serde_json::json!({
                "status": "mfa_required",
                "session": session,
            }))
            .into_response());
        }
    }

    // No MFA — issue JWT
    let auth_result = auth_result
        .authentication_result()
        .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

    let access_token = auth_result
        .access_token()
        .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

    issue_session_from_cognito(
        state,
        email,
        access_token,
        &SignInProof::new(second_factor_passed, "password"),
    )
    .await
}

// ── Sign-ins carried over from another CoderHelm ─────────────────────
//
// When a team moves to its own install, its people's first password sign-in
// can be checked against the CoderHelm they came from (a user-migration
// trigger on this user pool). If their account there has an authenticator
// app, the trigger answers SECOND_FACTOR_NEEDED once the password matched,
// and, since Cognito may not pass a trigger's message through, also sets
// `carry_over_code_until` (the time it asked plus CARRY_OVER_ASK_SECS) on
// their member record. Sign-in then asks for the code and tries again with
// it as ClientMetadata `second_factor_code`.

/// The trigger's word for "the password matched; send the code".
const CARRY_OVER_WORD: &str = "SECOND_FACTOR_NEEDED";
/// How long the trigger's mark on a member record lasts.
const CARRY_OVER_ASK_SECS: i64 = 300;

/// Whether a refused password sign-in started at `started` is a carried-over
/// one that needs its authenticator code: the trigger's word in the error, or
/// a mark it set during this very sign-in (a mark from an earlier try says
/// nothing about this password).
async fn carry_over_asks_code(state: &AppState, email: &str, err: &str, started: i64) -> bool {
    if err.contains(CARRY_OVER_WORD) {
        return true;
    }
    if !(err.contains("NotAuthorizedException") || err.contains("UserNotFoundException")) {
        return false;
    }
    let records = match sign_in::records_by_email(state, email).await {
        Ok(r) => r,
        Err(e) => {
            warn!(error = %e, "Member records not read for a carried-over sign-in");
            return false;
        }
    };
    records.iter().any(|r| {
        let until = r
            .get("carry_over_code_until")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<i64>().ok());
        let theirs = r
            .get("email")
            .and_then(|v| v.as_s().ok())
            .is_some_and(|e| e.trim().eq_ignore_ascii_case(email));
        theirs && marked_during(until, started)
    })
}

/// A mark set by a trigger run that began at or after `started` (one second
/// of slack for clocks).
fn marked_during(until: Option<i64>, started: i64) -> bool {
    until.is_some_and(|u| u - CARRY_OVER_ASK_SECS >= started - 1)
}

/// A six-digit authenticator code.
fn is_code(code: &str) -> bool {
    code.len() == 6 && code.bytes().all(|b| b.is_ascii_digit())
}

/// POST /auth/login/code — a carried-over sign-in's second try: the same
/// email and password, with the authenticator code of the account they came
/// from. Counted and paused like any wrong second-factor code.
pub async fn login_carry_over_code(
    State(state): State<Arc<AppState>>,
    Json(body): Json<CarryOverCodeRequest>,
) -> Result<Response, StatusCode> {
    let email = body.email.trim().to_lowercase();
    let key = sign_in::person_key(&email, "", "");
    if let Some(left) = sign_in::lockout_left(&state, &key).await {
        return Ok(sign_in::locked_response(left));
    }
    if !is_code(body.code.trim()) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let hash = cognito_secret_hash(
        &state.cognito_client_secret,
        &email,
        &state.config.cognito_client_id,
    );
    let auth_result = match state
        .cognito
        .initiate_auth()
        .client_id(&state.config.cognito_client_id)
        .auth_flow(aws_sdk_cognitoidentityprovider::types::AuthFlowType::UserPasswordAuth)
        .auth_parameters("USERNAME", &email)
        .auth_parameters("PASSWORD", &body.password)
        .auth_parameters("SECRET_HASH", &hash)
        .client_metadata("second_factor_code", body.code.trim())
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            if format!("{e:?}").contains("NotAuthorizedException") {
                if let Some(left) = sign_in::record_failure(&state, &key).await {
                    sign_in::notify_lockout(&state, &email, left).await;
                    return Ok(sign_in::locked_response(left));
                }
            } else {
                error!("Carried-over sign-in failed: {e}");
            }
            return Err(StatusCode::UNAUTHORIZED);
        }
    };
    sign_in::record_success(&state, &key).await;
    // Never counted as this CoderHelm's second factor. The code only lets the
    // CoderHelm they came from release the account (and nothing here can tell
    // that it was checked, or that this sign-in carried an account over at
    // all), so the session goes through the same second-factor step as any
    // password sign-in: asked for its code, or held until one is set up.
    finish_password_login(&state, &email, &auth_result, false).await
}

// ── MFA verify ───────────────────────────────────────────────────────

/// POST /auth/mfa/verify — Complete MFA challenge during login.
pub async fn mfa_verify(
    State(state): State<Arc<AppState>>,
    Json(body): Json<MfaChallengeRequest>,
) -> Result<Response, StatusCode> {
    let email = body.email.trim().to_lowercase();
    // A paused person gets no more tries; a wrong code counts against them.
    let key = sign_in::person_key(&email, "", "");
    if let Some(left) = sign_in::lockout_left(&state, &key).await {
        return Ok(sign_in::locked_response(left));
    }
    let hash = cognito_secret_hash(
        &state.cognito_client_secret,
        &email,
        &state.config.cognito_client_id,
    );

    let challenge = state
        .cognito
        .respond_to_auth_challenge()
        .client_id(&state.config.cognito_client_id)
        .challenge_name(aws_sdk_cognitoidentityprovider::types::ChallengeNameType::SoftwareTokenMfa)
        .session(&body.session)
        .challenge_responses("SOFTWARE_TOKEN_MFA_CODE", &body.code)
        .challenge_responses("USERNAME", &email)
        .challenge_responses("SECRET_HASH", &hash)
        .send()
        .await;
    let result = match challenge {
        Ok(r) => r,
        Err(e) => {
            error!("MFA verification failed: {e}");
            // Only a wrong code counts (not an expired Cognito session).
            if format!("{e:?}").contains("CodeMismatch") {
                if let Some(left) = sign_in::record_failure(&state, &key).await {
                    sign_in::notify_lockout(&state, &email, left).await;
                    return Ok(sign_in::locked_response(left));
                }
            }
            return Err(StatusCode::UNAUTHORIZED);
        }
    };
    sign_in::record_success(&state, &key).await;

    let auth_result = result
        .authentication_result()
        .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

    let access_token = auth_result
        .access_token()
        .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;

    // Get user email from Cognito
    let user = state
        .cognito
        .get_user()
        .access_token(access_token)
        .send()
        .await
        .map_err(|e| {
            error!("Failed to get user after MFA: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let email = user
        .user_attributes()
        .iter()
        .find(|a| a.name() == "email")
        .and_then(|a| a.value().map(|v| v.to_string()))
        .unwrap_or_default();

    let resp = issue_session_from_cognito(
        &state,
        &email,
        access_token,
        &SignInProof::new(true, "password"),
    )
    .await?;
    if resp.status().is_success() {
        let sub = format!("USER#{}", user.username());
        if sign_in::applies() {
            if let Some((team, user_id)) = cognito_member_record(&state, &email, &sub).await {
                sign_in::note_factor(&state, &team, &user_id, &email, Some("cognito")).await;
            }
        } else {
            // Hosted: the person's own record, by email.
            sign_in::note_factor(&state, "", &sub, &email, Some("cognito")).await;
        }
    }
    Ok(resp)
}

/// The organization record a Cognito user signs in to: `(team, user id)`.
/// Their own record (keyed by this sign-in's sub), else the member record
/// for their email, as sign-in lands them: a record copied over from the
/// hosted CoderHelm keeps the sub it had there.
async fn cognito_member_record(
    state: &AppState,
    email: &str,
    sub: &str,
) -> Option<(String, String)> {
    let org = sign_in::load_org(state).await.ok()??;
    let own = state
        .dynamo
        .get_item()
        .table_name(&state.config.users_table_name)
        .key("pk", attr_s(&org.team_id))
        .key("sk", attr_s(sub))
        .send()
        .await
        .ok()?
        .item
        .filter(|i| {
            i.get("email")
                .and_then(|v| v.as_s().ok())
                .map(|e| normalize_email(e))
                == Some(normalize_email(email))
        });
    if own.is_some() {
        return Some((org.team_id, sub.to_string()));
    }
    let facts = sign_in::facts_for(state, email).await.ok()?;
    match sign_in::decide_join(&facts, chrono::Utc::now()) {
        Join::Member { team_id, user_id } => Some((team_id, user_id)),
        _ => None,
    }
}

/// The answer to someone a self-hosted install won't let in.
fn not_invited_json() -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::FORBIDDEN,
        Json(serde_json::json!({ "error": sign_in::NOT_INVITED, "code": "not_invited" })),
    )
}

/// Where a refused Google or GitHub sign-in lands.
fn not_invited_url(dash: &str) -> String {
    format!("{dash}?error=not_invited")
}

/// A self-hosted install: the organization record this person signs in to,
/// made when the rules let them in (the first admin, an invite, an allowed
/// domain). `None` when they may not join.
async fn selfhost_landing(
    state: &AppState,
    email: &str,
    user_id: &str,
    name: &str,
    avatar: &str,
) -> Result<Option<HashMap<String, AttributeValue>>, String> {
    let facts = sign_in::facts_for(state, email).await?;
    let join = sign_in::decide_join(&facts, chrono::Utc::now());
    info!(outcome = join.key(), "Self-hosted sign-in");
    match join {
        Join::Member { team_id, user_id } => {
            let record = facts
                .records
                .iter()
                .find(|i| {
                    i.get("pk").and_then(|v| v.as_s().ok()) == Some(&team_id)
                        && i.get("sk").and_then(|v| v.as_s().ok()) == Some(&user_id)
                })
                .cloned();
            // The install's named admin owns an organization that came with
            // its people, when no other owner signs in here.
            Ok(match record {
                Some(r) => Some(sign_in::recognise_install_owner(state, &facts, r).await),
                None => None,
            })
        }
        Join::Invite => {
            let Some(org) = facts.org.as_ref() else {
                return Ok(None);
            };
            let mine: Vec<_> = facts
                .records
                .iter()
                .filter(|i| i.get("pk").and_then(|v| v.as_s().ok()) == Some(&org.team_id))
                .cloned()
                .collect();
            Ok(accept_pending_invites(state, &mine, user_id, email)
                .await
                .into_iter()
                .next())
        }
        Join::Domain => {
            let Some(org) = facts.org.as_ref() else {
                return Ok(None);
            };
            sign_in::join_by_domain(state, org, user_id, email, name, avatar)
                .await
                .map(Some)
        }
        Join::FirstAdmin => {
            let Some(team_id) = sign_in::create_org(state, user_id, email, name, avatar).await?
            else {
                return Ok(None);
            };
            Ok(state
                .dynamo
                .get_item()
                .table_name(&state.config.users_table_name)
                .key("pk", attr_s(&team_id))
                .key("sk", attr_s(user_id))
                .consistent_read(true)
                .send()
                .await
                .map_err(|e| format!("{e}"))?
                .item)
        }
        Join::Listed | Join::Refused => Ok(None),
    }
}

/// The landing record's team, user id, role and GitHub login.
fn landing_parts(
    item: &HashMap<String, AttributeValue>,
) -> (String, String, String, Option<String>) {
    let g = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
    (
        g("pk").unwrap_or_default(),
        g("sk").unwrap_or_default(),
        g("role")
            .filter(|r| !r.is_empty())
            .unwrap_or_else(|| "member".to_string()),
        g("github_login").filter(|l| !l.is_empty()),
    )
}

// ── Forgot password ──────────────────────────────────────────────────

/// Forgot-password asks from one address: ten an hour (on top of the sign-in routes' limit).
const FORGOT_PER_IP_PER_HOUR: u64 = 10;
/// Forgot-password asks for one email: five an hour, from anywhere.
const FORGOT_PER_EMAIL_PER_HOUR: u64 = 5;

/// Every forgot-password answer goes out this long after the ask, whatever the email: the
/// work for an account (a Cognito reset code) and for a team member with no account here (the
/// set-up email) takes longer than for an email with nothing to send, so without a floor the
/// time to answer would say which case it was.
pub const FORGOT_ANSWER_AFTER: std::time::Duration = std::time::Duration::from_millis(2500);

/// The one forgot-password answer, for every email on every install: it never says whether
/// the email has an account, is on the team, is invited, or is unknown here.
pub const FORGOT_SENT: &str =
    "If that email can sign in here, we've sent a reset code or a set-up link.";

/// What forgot-password does for an email. The answer is the same for every case
/// ([`forgot_answer`]); the case only decides what is sent, and is logged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Forgot {
    /// They have an account here: Cognito sends a reset code.
    ResetCode,
    /// On the team (copied from another CoderHelm) but with no account here: the set-up email
    /// goes instead, from this team record (`pk`, `sk`).
    SetUp { team_id: String, sk: String },
    /// As [`Forgot::SetUp`], but one went less than an hour ago (or five this week): nothing
    /// is sent.
    SetUpRecent,
    /// Invited and not signed up yet: nothing is sent (their invite email has the link).
    Invited,
    /// Not on this install: nothing is sent.
    NoAccount,
}

impl Forgot {
    /// Whether this case sends an email (only these two ever do).
    pub fn sends(&self) -> bool {
        matches!(self, Forgot::ResetCode | Forgot::SetUp { .. })
    }

    /// A name for the log.
    pub fn key(&self) -> &'static str {
        match self {
            Forgot::ResetCode => "reset_code",
            Forgot::SetUp { .. } => "setup",
            Forgot::SetUpRecent => "setup_recent",
            Forgot::Invited => "invited",
            Forgot::NoAccount => "no_account",
        }
    }
}

/// The one place the case is decided. Pure: `in_pool` is whether the user pool has the email,
/// `join` the install's word on it, `member` that member's record when `join` is one, or for
/// an invite, the invite when this install never sent it ([`super::users::copied_invite`]).
pub fn plan_forgot(
    in_pool: bool,
    join: &Join,
    member: Option<&HashMap<String, AttributeValue>>,
    now: chrono::DateTime<chrono::Utc>,
) -> Forgot {
    if in_pool {
        return Forgot::ResetCode;
    }
    let g = |item: &HashMap<String, AttributeValue>, k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let set_up = |item: &HashMap<String, AttributeValue>, team_id: String, sk: String| {
        if super::users::setup_email_due(item, now) {
            Forgot::SetUp { team_id, sk }
        } else {
            Forgot::SetUpRecent
        }
    };
    match (join, member) {
        (Join::Member { team_id, user_id }, Some(item)) if !g(item, "email").is_empty() => {
            set_up(item, team_id.clone(), user_id.clone())
        }
        // Copied from the hosted CoderHelm: their invite email links there,
        // which no longer lets them in, so it goes again from here.
        (Join::Invite, Some(item)) if !g(item, "email").is_empty() => {
            set_up(item, g(item, "pk"), g(item, "sk"))
        }
        (Join::Invite, _) => Forgot::Invited,
        _ => Forgot::NoAccount,
    }
}

/// The forgot-password answer: one status, one body, one set of headers, for everyone.
pub fn forgot_answer() -> Response {
    (
        StatusCode::OK,
        Json(serde_json::json!({ "status": "sent", "message": FORGOT_SENT })),
    )
        .into_response()
}

/// Does `work` and answers [`forgot_answer`] no sooner than `floor` after `started`, whatever
/// the work found or how long it took. Work still running at the floor carries on behind the
/// answer inside the request (`behind`): on Lambda a task left after the answer is frozen and
/// its send lost, so a send slower than the floor is finished first, within the request's
/// budget for work behind it.
pub async fn answer_evenly<F>(
    started: tokio::time::Instant,
    floor: std::time::Duration,
    work: F,
) -> Response
where
    F: std::future::Future<Output = Forgot> + Send + 'static,
{
    let task = crate::behind::start_for(async move {
        let case = work.await;
        info!(
            outcome = case.key(),
            sends = case.sends(),
            "Forgot password"
        );
        case
    });
    let _ = tokio::time::timeout_at(started + floor, task).await;
    tokio::time::sleep_until(started + floor).await;
    forgot_answer()
}

fn too_many_forgot() -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::TOO_MANY_REQUESTS,
        Json(serde_json::json!({
            "error": "Too many password resets asked for just now. Try again in an hour."
        })),
    )
}

/// The key a per-email count is kept under: a hash, so the counter table holds no addresses.
fn email_key(email: &str) -> String {
    use sha2::Digest;
    let d = Sha256::digest(email.as_bytes());
    d.iter().take(16).map(|b| format!("{b:02x}")).collect()
}

/// POST /auth/forgot-password: a reset code for an account, or on a self-hosted install for
/// someone on the team with no account here, the set-up email. The answer is the same for
/// every email (status, body, headers and time), so it can't be used to learn who has an
/// account or is on the team. Only a malformed email or the rate limits (which count every
/// email alike) answer differently.
pub async fn forgot_password(
    State(state): State<Arc<AppState>>,
    ip: crate::middleware::rate_limit::ClientIp,
    Json(body): Json<ForgotPasswordRequest>,
) -> Result<Response, (StatusCode, Json<serde_json::Value>)> {
    use crate::middleware::rate_limit::allow_shared;
    let started = tokio::time::Instant::now();
    let email = normalize_email(&body.email);
    if sign_in::email_domain(&email).is_none() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Enter the email you sign in with." })),
        ));
    }
    allow_shared(&state, "forgot_ip", &ip.0, FORGOT_PER_IP_PER_HOUR, 3600)
        .await
        .map_err(|_| too_many_forgot())?;
    allow_shared(
        &state,
        "forgot_email",
        &email_key(&email),
        FORGOT_PER_EMAIL_PER_HOUR,
        3600,
    )
    .await
    .map_err(|_| too_many_forgot())?;

    Ok(answer_evenly(started, FORGOT_ANSWER_AFTER, forgot_work(state, email)).await)
}

/// What forgot-password sends for `email`. Every failure is logged, never answered: an answer
/// that differed would say which case it was.
async fn forgot_work(state: Arc<AppState>, email: String) -> Forgot {
    if !sign_in::applies() {
        // The hosted service: a reset code when Cognito has the email.
        if let Err(e) = send_reset_code(&state, &email).await {
            if !e.contains("UserNotFound") {
                warn!(error = %e, "Reset code not sent");
            }
        }
        return Forgot::ResetCode;
    }
    // An unconfirmed sign-up has no verified email, so Cognito can't send it
    // a reset code: it counts as no account (a member gets the set-up email,
    // and signing up again replaces it).
    let in_pool = match super::users::pool_user(&state, &email).await {
        Ok(p) => p.has_account(),
        Err(e) => {
            error!(error = %e, "Forgot password: sign-in not checked");
            return Forgot::NoAccount;
        }
    };
    let (join, member) = if in_pool {
        (Join::Refused, None)
    } else {
        let facts = match sign_in::facts_for(&state, &email).await {
            Ok(f) => f,
            Err(e) => {
                error!(error = %e, "Forgot password: join not checked");
                return Forgot::NoAccount;
            }
        };
        let join = sign_in::decide_join(&facts, chrono::Utc::now());
        let member = match &join {
            Join::Member { team_id, user_id } => facts.records.iter().find(|i| {
                let g = |k: &str| i.get(k).and_then(|v| v.as_s().ok()).map(String::as_str);
                g("pk") == Some(team_id.as_str()) && g("sk") == Some(user_id.as_str())
            }),
            Join::Invite => {
                let org = facts.org.as_ref();
                facts.records.iter().find(|i| {
                    org.is_some_and(|o| {
                        i.get("pk").and_then(|v| v.as_s().ok()) == Some(&o.team_id)
                            && super::users::copied_invite(i, o.created_at.as_deref())
                            && !super::users::invite_expired(i, chrono::Utc::now())
                    })
                })
            }
            _ => None,
        }
        .cloned();
        (join, member)
    };
    let case = plan_forgot(in_pool, &join, member.as_ref(), chrono::Utc::now());
    match &case {
        Forgot::ResetCode => {
            if let Err(e) = send_reset_code(&state, &email).await {
                warn!(error = %e, "Reset code not sent");
            }
        }
        Forgot::SetUp { team_id, .. } => {
            let Some(item) = member.as_ref() else {
                return case;
            };
            let team = match super::users::team_items(&state, team_id).await {
                Ok(t) => t,
                Err(e) => {
                    error!(%team_id, error = ?e, "Forgot password: team not read");
                    return case;
                }
            };
            let by = super::users::standing_admin(&team).unwrap_or_else(|| email.clone());
            match super::users::deliver_setup_email(&state, team_id, item, &by).await {
                Ok(_) => info!(%team_id, "Set-up email sent from the sign-in page"),
                Err(super::users::SetupSend::Wait(_)) => return Forgot::SetUpRecent,
                Err(super::users::SetupSend::Failed(e)) => {
                    warn!(%team_id, error = %e, "Set-up email not sent from the sign-in page");
                }
                Err(super::users::SetupSend::NotRecorded(e)) => {
                    warn!(%team_id, error = %e, "Set-up email sent from the sign-in page, not recorded");
                }
            }
        }
        _ => {}
    }
    case
}

/// Asks Cognito to send `email` a reset code.
async fn send_reset_code(state: &AppState, email: &str) -> Result<(), String> {
    let hash = cognito_secret_hash(
        &state.cognito_client_secret,
        email,
        &state.config.cognito_client_id,
    );
    state
        .cognito
        .forgot_password()
        .client_id(&state.config.cognito_client_id)
        .secret_hash(&hash)
        .username(email)
        .send()
        .await
        .map(|_| ())
        .map_err(|e| format!("{e:?}"))
}

/// POST /auth/confirm-reset — Reset password with code.
pub async fn confirm_reset(
    State(state): State<Arc<AppState>>,
    Json(body): Json<ConfirmResetRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let email = body.email.trim().to_lowercase();
    let hash = cognito_secret_hash(
        &state.cognito_client_secret,
        &email,
        &state.config.cognito_client_id,
    );

    state
        .cognito
        .confirm_forgot_password()
        .client_id(&state.config.cognito_client_id)
        .secret_hash(&hash)
        .username(&email)
        .confirmation_code(&body.code)
        .password(&body.new_password)
        .send()
        .await
        .map_err(|e| {
            error!("Password reset confirmation failed: {e}");
            StatusCode::BAD_REQUEST
        })?;

    Ok(Json(serde_json::json!({
        "status": "reset",
        "message": "Password was reset successfully"
    })))
}

// ── Google OAuth ─────────────────────────────────────────────────────

// CSRF `state` for OAuth: a random value carried both in the authorize URL and
// an HttpOnly cookie; the callback requires them to match. Without it, an
// attacker could complete the dance with their own `code` in a victim's
// browser (login-CSRF / session fixation). See oauth_signin.rs.

fn user_agent(headers: &HeaderMap) -> &str {
    headers
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}

pub(crate) fn cookie_header(headers: &HeaderMap) -> &str {
    headers
        .get(header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}

/// The Cognito hosted UI's address: a custom domain as it is, a prefix
/// domain in the region the user pool lives in (the Lambda's own region,
/// `AWS_REGION`; us-east-1 when unset).
pub(crate) fn cognito_base(domain: &str, region: &str) -> String {
    if domain.contains('.') {
        format!("https://{domain}")
    } else {
        let region = if region.trim().is_empty() {
            "us-east-1"
        } else {
            region.trim()
        };
        format!("https://{domain}.auth.{region}.amazoncognito.com")
    }
}

/// The end of every successful sign-in: the session cookie, the state cookie
/// cleared, and the dashboard.
fn session_redirect(provider: Provider, token: &str, dashboard_url: &str) -> Response {
    let session = format!(
        "__Host-coderhelm_session={token}; HttpOnly; Secure; SameSite=Strict; Path=/; Max-Age={SESSION_TTL_SECS}"
    );
    let mut resp = (
        StatusCode::FOUND,
        [(header::LOCATION, dashboard_url.to_string())],
    )
        .into_response();
    for c in std::iter::once(session).chain(oauth_signin::clear_cookies(provider)) {
        if let Ok(v) = HeaderValue::from_str(&c) {
            resp.headers_mut().append(header::SET_COOKIE, v);
        }
    }
    resp
}

/// A self-hosted install has no Google sign-in (people sign in with email
/// and password, and two-factor where it's set): its Google routes answer
/// 404 with that, whatever an older config or a stale page asks for.
pub fn google_not_here() -> Option<Response> {
    super::setup_checks::self_hosted().then(|| {
        (
            StatusCode::NOT_FOUND,
            "Sign in with Google isn't available on a self-hosted CoderHelm. Sign in with your email and password; if you used Google before, choose Forgot password with the same email.",
        )
            .into_response()
    })
}

/// GET /auth/google — Redirect to Cognito hosted UI for Google login.
///
/// Google refuses sign-in inside an app's built-in browser and shows "This
/// browser or app may not be secure", a dead end with no way back. Such a
/// browser goes back to the sign-in screen instead, which says to open the page
/// in Safari or Chrome.
pub async fn google_login(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Some(r) = google_not_here() {
        return r;
    }
    if oauth_signin::is_in_app_browser(user_agent(&headers)) {
        return SignInFailure::new(
            Provider::Google,
            Reason::InAppBrowser,
            "start",
            user_agent(&headers).chars().take(200).collect::<String>(),
        )
        .into_redirect(common::public_urls::app_url(&state.config.stage));
    }
    let redirect_uri = format!(
        "{}/auth/google/callback",
        common::public_urls::api_url(&state.config.stage)
    );

    let domain = &state.config.cognito_domain;
    let client_id = &state.config.cognito_client_id;

    // Custom domains (contain '.') use https://{domain}/oauth2/...
    // Cognito prefix domains use https://{domain}.auth.{region}.amazoncognito.com/oauth2/...
    let base = cognito_base(domain, &std::env::var("AWS_REGION").unwrap_or_default());

    let csrf = ulid::Ulid::new().to_string();
    let url = format!(
        "{base}/oauth2/authorize?\
         response_type=code&client_id={client_id}&\
         redirect_uri={redirect_uri}&\
         identity_provider=Google&\
         state={csrf}&\
         scope=openid+email+profile+aws.cognito.signin.user.admin"
    );

    (
        [(
            header::SET_COOKIE,
            oauth_signin::state_cookie(Provider::Google, &csrf),
        )],
        Redirect::temporary(&url),
    )
        .into_response()
}

/// GET /auth/google/callback — Handle Cognito/Google OAuth callback. Any
/// failure lands on the dashboard's sign-in screen with a short reason.
pub async fn google_callback(
    State(state): State<Arc<AppState>>,
    ip: crate::middleware::rate_limit::ClientIp,
    headers: HeaderMap,
    Query(params): Query<CallbackQuery>,
) -> Response {
    if let Some(r) = google_not_here() {
        return r;
    }
    let app = common::public_urls::app_url(&state.config.stage);
    match google_callback_inner(&state, &ip.0, &headers, &params).await {
        Ok(resp) => resp,
        Err(f) => f.into_redirect(app),
    }
}

async fn google_callback_inner(
    state: &Arc<AppState>,
    ip: &str,
    headers: &HeaderMap,
    params: &CallbackQuery,
) -> Result<Response, SignInFailure> {
    const P: Provider = Provider::Google;
    let code = oauth_signin::check_callback(P, cookie_header(headers), params)?;
    let redirect_uri = format!(
        "{}/auth/google/callback",
        common::public_urls::api_url(&state.config.stage)
    );

    let domain = &state.config.cognito_domain;
    let client_id = &state.config.cognito_client_id;

    // Exchange code for tokens with Cognito token endpoint
    let base = cognito_base(domain, &std::env::var("AWS_REGION").unwrap_or_default());
    let token_url = format!("{base}/oauth2/token");

    let client_secret = &state.cognito_client_secret;

    let token_resp = state
        .http
        .post(&token_url)
        .form(&[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("client_id", client_id),
            ("client_secret", client_secret),
            ("redirect_uri", &redirect_uri),
        ])
        .send()
        .await
        .map_err(|e| SignInFailure::new(P, Reason::Provider, "token_exchange", e))?;

    let token_data: serde_json::Value = token_resp
        .json()
        .await
        .map_err(|e| SignInFailure::new(P, Reason::Provider, "token_exchange", e))?;

    let access_token = token_data["access_token"].as_str().ok_or_else(|| {
        let err = token_data["error"].as_str().unwrap_or("no access_token");
        SignInFailure::new(P, Reason::Provider, "token_exchange", err)
    })?;

    // Get user info from Cognito
    let user = state
        .cognito
        .get_user()
        .access_token(access_token)
        .send()
        .await
        .map_err(|e| SignInFailure::new(P, Reason::Provider, "profile", format!("{e:?}")))?;

    let cognito_sub = user.username();
    let email = user
        .user_attributes()
        .iter()
        .find(|a| a.name() == "email")
        .and_then(|a| a.value().map(|v| v.to_string()))
        .unwrap_or_default();

    let name = user
        .user_attributes()
        .iter()
        .find(|a| a.name() == "name")
        .and_then(|a| a.value().map(|v| v.to_string()));

    let picture = user
        .user_attributes()
        .iter()
        .find(|a| a.name() == "picture")
        .and_then(|a| a.value().map(|v| v.to_string()));

    // Check if user already exists (by normalized email GSI2)
    let existing = state
        .dynamo
        .query()
        .table_name(&state.config.users_table_name)
        .index_name("gsi2")
        .key_condition_expression("gsi2pk = :pk")
        .expression_attribute_values(":pk", attr_s(&format!("EMAIL#{}", normalize_email(&email))))
        .send()
        .await
        .ok()
        .and_then(|r| r.items)
        .unwrap_or_default();

    if sign_in::applies() {
        let dash = common::public_urls::app_url(&state.config.stage);
        // The organization requires Okta sign-in: nothing is joined or made.
        if let Err(r) =
            super::require_sso::selfhost_pre_gate(state, &super::require_sso::way_in("google"))
                .await
                .map_err(|e| SignInFailure::new(P, Reason::Server, "okta_rule", e))?
        {
            return Ok(r.redirect(P, dash));
        }
        let landed = selfhost_landing(
            state,
            &email,
            &format!("USER#{cognito_sub}"),
            name.as_deref().unwrap_or(""),
            picture.as_deref().unwrap_or(""),
        )
        .await
        .map_err(|e| SignInFailure::new(P, Reason::Server, "join", e))?;
        let Some(record) = landed else {
            return Ok(Redirect::temporary(&not_invited_url(dash)).into_response());
        };
        let (team_id, user_id, role, github_login) = landing_parts(&record);
        if let Err(r) =
            super::require_sso::issue_check(state, &team_id, &super::require_sso::way_in("google"))
                .await
                .map_err(|e| SignInFailure::new(P, Reason::Server, "okta_rule", e))?
        {
            return Ok(r.redirect(P, dash));
        }
        touch_last_login(state, &team_id, &user_id).await;
        let step = SecondStep {
            sub: user_id.clone(),
            team_id: team_id.clone(),
            email: email.clone(),
            role: role.clone(),
            github_login: github_login.clone(),
            via: "google".into(),
            jti: String::new(),
            okta_sub: None,
            entra: None,
            aud: String::new(),
            iat: 0,
            exp: 0,
        };
        if let Some(resp) = sign_in::second_step(state, step, dash)
            .await
            .map_err(|e| SignInFailure::new(P, Reason::Server, "second_step", e))?
        {
            return Ok(resp);
        }
        let token = jwt::create_session_token(
            &user_id,
            &team_id,
            &email,
            &role,
            github_login.as_deref(),
            &SignInProof::new(false, "google"),
            &state.secrets.jwt_secret,
            SESSION_TTL_SECS,
        )
        .map_err(|e| SignInFailure::new(P, Reason::Server, "session_token", e))?;
        return Ok(session_redirect(P, &token, dash));
    }

    // A disposable address never starts a team (while billing is enforced).
    if existing.is_empty() && super::open_signup::refuses_email(&email).await {
        let dash = common::public_urls::app_url(&state.config.stage);
        return Ok(Redirect::temporary(&format!("{dash}?error=signup_email")).into_response());
    }
    // Open beta: a first sign-in starts a team, a few times an hour per address.
    if existing.is_empty() && super::open_signup::allow_new_team(state, ip).await.is_err() {
        let dash = common::public_urls::app_url(&state.config.stage);
        return Ok(Redirect::temporary(&format!("{dash}?error=signup_limit")).into_response());
    }
    // An invite from a team that moved to its own install is never accepted here.
    let existing = super::open_signup::drop_moved_invites(state, existing).await;
    // Teams that require Okta sign-in are held back: their records are not
    // landed on and their invites are not accepted this way.
    let gated =
        super::require_sso::gated_teams(state, &existing, &super::require_sso::way_in("google"))
            .await
            .map_err(|e| SignInFailure::new(P, Reason::Server, "okta_rule", e))?;
    let held = super::require_sso::filter(&existing, &gated);
    let existing = held.kept;

    // Accept pending invites first: Google sign-ins never accepted them, so an
    // invited teammate got a personal team and the invite stayed pending.
    let accepted =
        accept_pending_invites(state, &existing, &format!("USER#{cognito_sub}"), &email).await;
    let pool = landing_records(&existing, accepted);

    // Prefer a real team the user joined over their personal team (dropped the
    // .limit(1) above so all memberships are visible to the picker).
    let selected = select_session_team(&pool, cognito_sub);
    if selected.is_none() {
        if let Some(team) = &held.refused {
            // Only teams that require Okta: no personal team is made instead.
            let dash = common::public_urls::app_url(&state.config.stage);
            return Ok(super::require_sso::refused_for(state, team)
                .await
                .redirect(P, dash));
        }
    }
    let (team_id, user_id, role) = if let Some(item) = selected {
        let tid = item
            .get("pk")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default();
        let uid = item
            .get("sk")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default();
        let r = item
            .get("role")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_else(|| "member".to_string());
        touch_last_login(state, &tid, &uid).await;
        (tid, uid, r)
    } else {
        // New user — create personal team
        let tid = format!("TEAM#{}", ulid::Ulid::new().to_string().to_lowercase());
        super::open_signup::set_default_limits(state, &tid).await;
        let uid = format!("USER#{cognito_sub}");
        let now = chrono::Utc::now().to_rfc3339();

        let _ = state
            .dynamo
            .put_item()
            .table_name(&state.config.table_name)
            .item("pk", attr_s(&tid))
            .item("sk", attr_s("META"))
            .item("status", attr_s("active"))
            .item("created_at", attr_s(&now))
            .condition_expression("attribute_not_exists(pk)")
            .send()
            .await;

        let _ = state
            .dynamo
            .put_item()
            .table_name(&state.config.users_table_name)
            .item("pk", attr_s(&tid))
            .item("sk", attr_s(&uid))
            .item("email", attr_s(&email))
            .item("avatar_url", attr_s(picture.as_deref().unwrap_or("")))
            .item("role", attr_s("owner"))
            .item("name", attr_s(name.as_deref().unwrap_or("")))
            .item("updated_at", attr_s(&now))
            .item(
                "gsi2pk",
                attr_s(&format!("EMAIL#{}", normalize_email(&email))),
            )
            .item("gsi2sk", attr_s(&tid))
            .send()
            .await;

        info!(email = %email, team_id = %tid, "Google user created");
        (tid, uid, "owner".to_string())
    };

    // The person's second factor, whichever it is, comes before a session,
    // whether or not a team requires it.
    let dashboard_url = common::public_urls::app_url(&state.config.stage);
    if let Err(r) =
        super::require_sso::issue_check(state, &team_id, &super::require_sso::way_in("google"))
            .await
            .map_err(|e| SignInFailure::new(P, Reason::Server, "okta_rule", e))?
    {
        return Ok(r.redirect(P, dashboard_url));
    }
    let step = SecondStep {
        sub: user_id.clone(),
        team_id: team_id.clone(),
        email: email.clone(),
        role: role.clone(),
        github_login: None,
        via: "google".into(),
        jti: String::new(),
        okta_sub: None,
        entra: None,
        aud: String::new(),
        iat: 0,
        exp: 0,
    };
    if let Some(resp) = sign_in::second_step(state, step, dashboard_url)
        .await
        .map_err(|e| SignInFailure::new(P, Reason::Server, "second_step", e))?
    {
        return Ok(resp);
    }
    let token = jwt::create_session_token(
        &user_id,
        &team_id,
        &email,
        &role,
        None,
        &SignInProof::new(false, "google"),
        &state.secrets.jwt_secret,
        SESSION_TTL_SECS,
    )
    .map_err(|e| SignInFailure::new(P, Reason::Server, "session_token", e))?;
    Ok(session_redirect(P, &token, dashboard_url))
}

// ── Microsoft and Okta (routes::oidc_signin) ────────────────────────

/// Whether the join rules landed a self-hosted Okta sign-in on exactly the
/// linked member's record.
pub(crate) fn okta_landing_matches(
    landed: Option<&HashMap<String, AttributeValue>>,
    team: &str,
    user: &str,
) -> bool {
    landed.is_some_and(|r| {
        let (t, u, _, _) = landing_parts(r);
        t == team && u == user
    })
}

/// A sign-in through a team's own provider (its Okta, or its Microsoft
/// Entra tenant) that found the member record: the record, whether it was
/// made just now (an invite or a claim accepted, which needs no join check),
/// and the identity the session carries.
pub(crate) struct SsoLanding<'a> {
    pub record: &'a HashMap<String, AttributeValue>,
    pub joined_now: bool,
    pub okta_sub: Option<String>,
    pub entra: Option<String>,
}

/// The end of a Microsoft or Okta sign-in, once the provider's id_token and
/// the email in it are checked: the same gates as Google and GitHub.
///
/// - Self-hosted: [`selfhost_landing`] (decide_join: a member, an invite, an
///   allowed domain or the first admin), else `?error=not_invited`.
/// - Okta (`okta` set, both deployments): exactly the member record that
///   linked this Okta identity (issuer and subject) from a session of its
///   own (routes::oidc_signin). Never by email, never an invite, never a
///   new record or team.
/// - Hosted, Microsoft (`team` unset): as Google. Their invites are
///   accepted, they land on a team they joined over their personal team, and
///   a first sign-in starts a personal team (open beta limit).
///
/// Then the person's second factor, whichever it is, before any session.
pub(crate) async fn finish_oidc(
    state: &Arc<AppState>,
    ip: &str,
    provider: Provider,
    person: &super::oidc_signin::Person,
    sso: Option<SsoLanding<'_>>,
) -> Result<Response, SignInFailure> {
    let p = provider;
    let via = p.slug();
    let dash = common::public_urls::app_url(&state.config.stage);
    // A team's own provider: the member who linked this identity, by their
    // record's own email, never the token's.
    let linked_email = sso
        .as_ref()
        .and_then(|l| l.record.get("email"))
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    let email = if sso.is_some() {
        linked_email.as_str()
    } else {
        person.email.as_str()
    };
    let okta_sub = sso.as_ref().and_then(|l| l.okta_sub.clone());
    let entra = sso.as_ref().and_then(|l| l.entra.clone());
    // How this sign-in came in, as every rule reads it.
    let way_in = super::require_sso::way_in(via)
        .with_okta_sub(okta_sub.clone())
        .with_entra(entra.clone());

    let (team_id, user_id, role, github_login) = if let Some(landing) = &sso {
        let record = landing.record;
        // A record made just now from an invite or a claim accepted through
        // the provider (routes::require_sso) needs no join check.
        if sign_in::applies() && !landing.joined_now {
            // Self-hosted: the linked member still passes the organization's
            // join rules, and lands on exactly their own record.
            let (rec_team, rec_user, _, _) = landing_parts(record);
            let landed = selfhost_landing(state, email, &rec_user, &person.name, "")
                .await
                .map_err(|e| SignInFailure::new(p, Reason::Server, "join", e))?;
            if !okta_landing_matches(landed.as_ref(), &rec_team, &rec_user) {
                return Ok(Redirect::temporary(&not_invited_url(dash)).into_response());
            }
        }
        landing_parts(record)
    } else if sign_in::applies() {
        // The organization requires Okta sign-in: nothing is joined or made.
        if let Err(r) = super::require_sso::selfhost_pre_gate(state, &way_in)
            .await
            .map_err(|e| SignInFailure::new(p, Reason::Server, "okta_rule", e))?
        {
            return Ok(r.redirect(p, dash));
        }
        let landed = selfhost_landing(state, email, &person.new_user_id, &person.name, "")
            .await
            .map_err(|e| SignInFailure::new(p, Reason::Server, "join", e))?;
        let Some(record) = landed else {
            return Ok(Redirect::temporary(&not_invited_url(dash)).into_response());
        };
        landing_parts(&record)
    } else {
        let existing = sign_in::records_by_email(state, email)
            .await
            .map_err(|e| SignInFailure::new(p, Reason::Server, "records", e))?;
        if existing.is_empty() && super::open_signup::refuses_email(email).await {
            return Ok(Redirect::temporary(&format!("{dash}?error=signup_email")).into_response());
        }
        if existing.is_empty() && super::open_signup::allow_new_team(state, ip).await.is_err() {
            return Ok(Redirect::temporary(&format!("{dash}?error=signup_limit")).into_response());
        }
        let existing = super::open_signup::drop_moved_invites(state, existing).await;
        // Teams that require Okta sign-in are held back (records and invites).
        let gated = super::require_sso::gated_teams(state, &existing, &way_in)
            .await
            .map_err(|e| SignInFailure::new(p, Reason::Server, "okta_rule", e))?;
        let held = super::require_sso::filter(&existing, &gated);
        let existing = held.kept;
        let accepted = accept_pending_invites(state, &existing, &person.new_user_id, email).await;
        let pool = landing_records(&existing, accepted);
        let own_id = person.new_user_id.trim_start_matches("USER#");
        match select_session_team(&pool, own_id) {
            Some(item) => landing_parts(item),
            None if held.refused.is_some() => {
                let team = held.refused.unwrap_or_default();
                return Ok(super::require_sso::refused_for(state, &team)
                    .await
                    .redirect(p, dash));
            }
            None => {
                let tid = format!("TEAM#{}", ulid::Ulid::new().to_string().to_lowercase());
                super::open_signup::set_default_limits(state, &tid).await;
                let now = chrono::Utc::now().to_rfc3339();
                state
                    .dynamo
                    .put_item()
                    .table_name(&state.config.table_name)
                    .item("pk", attr_s(&tid))
                    .item("sk", attr_s("META"))
                    .item("status", attr_s("active"))
                    .item("created_at", attr_s(&now))
                    .condition_expression("attribute_not_exists(pk)")
                    .send()
                    .await
                    .map_err(|e| SignInFailure::new(p, Reason::Server, "team", e))?;
                state
                    .dynamo
                    .put_item()
                    .table_name(&state.config.users_table_name)
                    .item("pk", attr_s(&tid))
                    .item("sk", attr_s(&person.new_user_id))
                    .item("email", attr_s(email))
                    .item("avatar_url", attr_s(""))
                    .item("role", attr_s("owner"))
                    .item("name", attr_s(&person.name))
                    .item("updated_at", attr_s(&now))
                    .item(
                        "gsi2pk",
                        attr_s(&format!("EMAIL#{}", normalize_email(email))),
                    )
                    .item("gsi2sk", attr_s(&tid))
                    .send()
                    .await
                    .map_err(|e| SignInFailure::new(p, Reason::Server, "member", e))?;
                info!(team_id = %tid, provider = via, "Personal team made at first sign-in");
                (tid, person.new_user_id.clone(), "owner".to_string(), None)
            }
        }
    };
    // The last word of a team that requires Okta sign-in (an Okta sign-in
    // passes; Microsoft doesn't).
    if let Err(r) = super::require_sso::issue_check(state, &team_id, &way_in)
        .await
        .map_err(|e| SignInFailure::new(p, Reason::Server, "okta_rule", e))?
    {
        return Ok(r.redirect(p, dash));
    }
    touch_last_login(state, &team_id, &user_id).await;
    let step = SecondStep {
        sub: user_id.clone(),
        team_id: team_id.clone(),
        email: email.to_string(),
        role: role.clone(),
        github_login: github_login.clone(),
        via: via.into(),
        jti: String::new(),
        okta_sub: okta_sub.clone(),
        entra: entra.clone(),
        aud: String::new(),
        iat: 0,
        exp: 0,
    };
    if let Some(resp) = sign_in::second_step(state, step, dash)
        .await
        .map_err(|e| SignInFailure::new(p, Reason::Server, "second_step", e))?
    {
        let mut resp = resp;
        for c in oauth_signin::clear_cookies(p) {
            if let Ok(v) = HeaderValue::from_str(&c) {
                resp.headers_mut().append(header::SET_COOKIE, v);
            }
        }
        return Ok(resp);
    }
    let token = jwt::create_session_token(
        &user_id,
        &team_id,
        email,
        &role,
        github_login.as_deref(),
        &way_in,
        &state.secrets.jwt_secret,
        SESSION_TTL_SECS,
    )
    .map_err(|e| SignInFailure::new(p, Reason::Server, "session_token", e))?;
    Ok(session_redirect(p, &token, dash))
}

// ── GitHub OAuth (connect GitHub, not identity) ──────────────────────

/// GET /auth/methods: the sign-in methods that work on this deployment
/// (public, no session). The sign-in page shows these and no others.
pub async fn methods(State(state): State<Arc<AppState>>) -> Response {
    let github = own_github_client(&state) || super::github_hybrid::available();
    let self_hosted = super::setup_checks::self_hosted();
    // The deployment's Entra app, or on self-hosted the organization's own
    // (Settings, Sign-in, Microsoft).
    let microsoft = super::entra_app::plain_ready(&state).await;
    let okta = super::oidc_signin::okta_available(&state).await;
    let m = oauth_signin::sign_in_methods(self_hosted, github, microsoft, okta);
    let mut v = serde_json::to_value(m).unwrap_or_default();
    // A self-hosted organization that requires single sign-on: the sign-in
    // page shows only its provider (`okta` or `microsoft`). Hosted rules are
    // per team, so the page learns them from a refused sign-in.
    let required = if self_hosted {
        sign_in::team_rule(&state, "")
            .await
            .ok()
            .and_then(|r| r.require_sso)
            .map(|p| p.slug())
    } else {
        None
    };
    v["sso_required"] = serde_json::json!(required);
    if self_hosted {
        // Where the sign-in page's emails come from, so a person can ask IT to let them in.
        v["senders"] = senders(&state).await;
    }
    Json(v).into_response()
}

/// Amazon Cognito's own sender, when the pool sends its emails itself.
pub const COGNITO_DEFAULT_SENDER: &str = "no-reply@verificationemail.com";

/// The address in a From line ("Acme <noreply@acme.dev>" or a bare address).
pub fn address_of(from: &str) -> Option<String> {
    let from = from.trim();
    let addr = match (from.rfind('<'), from.rfind('>')) {
        (Some(a), Some(b)) if a < b => &from[a + 1..b],
        _ => from,
    };
    let addr = addr.trim().to_lowercase();
    (addr.contains('@') && !addr.contains(char::is_whitespace)).then_some(addr)
}

/// Who sends the pool's reset codes, from its EmailConfiguration: Cognito's own address
/// (COGNITO_DEFAULT, or none set), else the pool's From address, else its SES identity when
/// that is an address.
pub fn cognito_sender(
    account: Option<&str>,
    from: Option<&str>,
    source_arn: Option<&str>,
) -> Option<String> {
    if account.is_none_or(|a| a == "COGNITO_DEFAULT") {
        return Some(COGNITO_DEFAULT_SENDER.to_string());
    }
    from.and_then(address_of).or_else(|| {
        source_arn
            .and_then(|a| a.rsplit_once("identity/"))
            .and_then(|(_, id)| address_of(id))
    })
}

/// `{setup, reset_codes}`: the install's own sender (the set-up email) and Cognito's (reset
/// codes). Either is null when it can't be read just now. Kept five minutes per instance.
async fn senders(state: &AppState) -> serde_json::Value {
    use std::sync::Mutex;
    static CACHE: Mutex<Option<(i64, serde_json::Value)>> = Mutex::new(None);
    let now = chrono::Utc::now().timestamp();
    if let Some((at, v)) = CACHE.lock().ok().and_then(|c| c.clone()) {
        if now - at < 300 {
            return v;
        }
    }
    let (setup, reset) = tokio::join!(install_sender(state), pool_sender(state));
    let v = serde_json::json!({ "setup": setup, "reset_codes": reset });
    if let Ok(mut c) = CACHE.lock() {
        *c = Some((now, v.clone()));
    }
    v
}

/// The address the install's own email goes out from: its SES address, or the relay's.
async fn install_sender(state: &AppState) -> Option<String> {
    use common::mail::{self, Transport};
    let settings = mail::load(&state.dynamo, &state.config.settings_table_name)
        .await
        .ok()?;
    match mail::transport_of(settings.as_ref(), mail::transport_default()) {
        Transport::Coderhelm => {
            let creds = common::hybrid::client::credentials()?;
            let status = common::hybrid::client::call(
                &state.http,
                &creds,
                "GET",
                mail::relay::PATH_STATUS,
                None,
            )
            .await
            .ok()?;
            status
                .get("from")
                .and_then(serde_json::Value::as_str)
                .and_then(address_of)
        }
        _ => address_of(&state.config.ses_from_address),
    }
}

/// Who sends the pool's reset codes, read from the pool.
async fn pool_sender(state: &AppState) -> Option<String> {
    let out = state
        .cognito
        .describe_user_pool()
        .user_pool_id(&state.config.cognito_user_pool_id)
        .send()
        .await
        .map_err(|e| warn!(error = %e, "User pool not described"))
        .ok()?;
    let cfg = out.user_pool().and_then(|p| p.email_configuration());
    cognito_sender(
        cfg.and_then(|c| c.email_sending_account())
            .map(|a| a.as_str()),
        cfg.and_then(|c| c.from()),
        cfg.and_then(|c| c.source_arn()),
    )
}

/// This deployment's own GitHub OAuth client (id and secret both stored).
pub(crate) fn own_github_client(state: &AppState) -> bool {
    oauth_signin::github_sign_in_ready(
        &state.secrets.github_client_id,
        &state.secrets.github_client_secret,
    )
}

/// Without an OAuth client of the install's own, the trip to GitHub would
/// end on GitHub's 404: back to the sign-in screen with a plain sentence.
fn github_not_set_up(state: &AppState, step: &'static str) -> Option<Response> {
    oauth_signin::github_not_set_up(
        &state.secrets.github_client_id,
        &state.secrets.github_client_secret,
        common::public_urls::app_url(&state.config.stage),
        step,
    )
}

/// GET /auth/github — Redirect to GitHub OAuth (sign in, an admin linking the
/// team's installation, or a person linking their own GitHub account with
/// `purpose=user_link`). Without an OAuth client of its own, a hybrid install
/// goes through CoderHelm's GitHub App (routes::github_hybrid).
///
/// The purpose and the page the person started from (`return_to`, a path on
/// this dashboard) ride in one sealed cookie bound to the OAuth state
/// (routes::link_intent), so the callback comes back to that page.
pub async fn github_login(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<GithubLoginQuery>,
) -> Response {
    // A personal link needs the person's session at the start, where the
    // click from the dashboard still carries it; without one the person signs
    // in and the link carries on (never an error page).
    if let Some(r) = user_link_needs_sign_in(&state, &headers, &q) {
        return r;
    }
    if !own_github_client(&state) && super::github_hybrid::available() {
        return super::github_hybrid::start(&state, &headers, &q).await;
    }
    if let Some(r) = github_not_set_up(&state, "start") {
        // A person linking their own account lands back on their page with
        // the reason, never on the sign-in screen (which a signed-in person
        // is sent past, to Runs, without a word).
        return link_failure_back(&state, &q, Reason::NotSetUp).unwrap_or(r);
    }
    let client_id = &state.secrets.github_client_id;
    let redirect_uri = format!(
        "{}/auth/github/callback",
        common::public_urls::api_url(&state.config.stage)
    );
    let csrf = ulid::Ulid::new().to_string();
    let url = format!(
        "https://github.com/login/oauth/authorize?client_id={client_id}&redirect_uri={redirect_uri}&scope=read:user,read:org&state={csrf}"
    );
    let mut resp = (
        [(
            header::SET_COOKIE,
            oauth_signin::state_cookie(Provider::Github, &csrf),
        )],
        Redirect::temporary(&url),
    )
        .into_response();
    add_intent_cookie(&state, &headers, &mut resp, &q, &csrf);
    resp
}

/// The trip's sealed purpose and return page, when it has either.
pub(crate) fn add_intent_cookie(
    state: &AppState,
    headers: &HeaderMap,
    resp: &mut Response,
    q: &GithubLoginQuery,
    nonce: &str,
) {
    let now = chrono::Utc::now().timestamp();
    if let Some(mut i) =
        link_intent::start(nonce, q.purpose.as_deref(), q.return_to.as_deref(), now)
    {
        if i.purpose == link_intent::Purpose::UserLink {
            i.session = extract_cookie(cookie_header(headers), "__Host-coderhelm_session")
                .filter(|t| jwt::validate_token(t, &state.secrets.jwt_secret).is_ok())
                .map(str::to_string);
        }
        if let Some(v) = link_intent::set_cookie(&state.secrets.jwt_secret, &i) {
            resp.headers_mut().append(header::SET_COOKIE, v);
        }
    }
}

/// A personal link pressed without a standing session (it ended, or the
/// cookie isn't sent): back to the page it began on with `github_link=signin`.
/// The dashboard asks for sign-in there and sends the person on to the link
/// once they are in.
fn user_link_needs_sign_in(
    state: &AppState,
    headers: &HeaderMap,
    q: &GithubLoginQuery,
) -> Option<Response> {
    if link_intent::Purpose::parse(q.purpose.as_deref()) != link_intent::Purpose::UserLink {
        return None;
    }
    let live = extract_cookie(cookie_header(headers), "__Host-coderhelm_session")
        .is_some_and(|t| jwt::validate_token(t, &state.secrets.jwt_secret).is_ok());
    if live {
        return None;
    }
    warn!("GitHub link pressed without a session: sent to sign in first");
    let back = q.return_to.as_deref().and_then(link_intent::safe_return_to);
    let app = common::public_urls::app_url(&state.config.stage);
    let to = link_intent::back_url(app, back.as_deref(), "/foryou/", "signin");
    Some((StatusCode::FOUND, [(header::LOCATION, to)]).into_response())
}

/// A trip that couldn't start (hybrid): a personal link goes back to its page
/// with the reason, anything else to the sign-in screen.
pub(crate) fn start_failed(
    state: &AppState,
    q: &GithubLoginQuery,
    f: SignInFailure,
    app: &str,
) -> Response {
    match link_failure_back(state, q, f.reason) {
        Some(r) => {
            warn!(step = f.step, reason = f.reason.code(), detail = %f.detail, "GitHub link did not start");
            r
        }
        None => f.into_redirect(app),
    }
}

/// A personal link that can't start or finish: back to the page it began on
/// with the reason, when it began on one.
pub(crate) fn link_failure_back(
    state: &AppState,
    q: &GithubLoginQuery,
    reason: Reason,
) -> Option<Response> {
    if link_intent::Purpose::parse(q.purpose.as_deref()) != link_intent::Purpose::UserLink {
        return None;
    }
    let back = q.return_to.as_deref().and_then(link_intent::safe_return_to);
    Some(intent_failure_redirect(state, back.as_deref(), reason))
}

fn intent_failure_redirect(state: &AppState, back: Option<&str>, reason: Reason) -> Response {
    let app = common::public_urls::app_url(&state.config.stage);
    let to = link_intent::back_url(app, back, "/foryou/", reason.code());
    let mut resp = (StatusCode::FOUND, [(header::LOCATION, to)]).into_response();
    resp.headers_mut()
        .append(header::SET_COOKIE, link_intent::clear_cookie());
    if let Ok(v) = HeaderValue::from_str(&oauth_signin::clear_state_cookie(Provider::Github)) {
        resp.headers_mut().append(header::SET_COOKIE, v);
    }
    resp
}

#[derive(Deserialize, Default)]
pub struct GithubLoginQuery {
    #[serde(default)]
    pub return_to: Option<String>,
    /// `user_link`: the person links their own GitHub account.
    #[serde(default)]
    pub purpose: Option<String>,
}

/// Whether a first GitHub sign-in may join `team` as a reader: the team lets
/// people connect AI tools as readers, and GitHub just showed, with the
/// person's own token, that they can reach the team's installation (they
/// are in its organization).
pub(crate) fn may_join_as_reader(readers_enabled: bool, owns_installation: bool) -> bool {
    readers_enabled && owns_installation
}

/// GET /auth/github/callback — GitHub OAuth callback.
/// Works in two modes:
/// 1. If user has a session cookie → connect GitHub to existing account
/// 2. If no session → legacy login flow (creates account from GitHub)
///
/// Any failure lands on the dashboard's sign-in screen with a short reason.
pub async fn github_callback(
    State(state): State<Arc<AppState>>,
    ip: crate::middleware::rate_limit::ClientIp,
    headers: HeaderMap,
    Query(params): Query<CallbackQuery>,
) -> Response {
    if let Some(r) = github_not_set_up(&state, "callback") {
        return r;
    }
    let app = common::public_urls::app_url(&state.config.stage);
    match github_callback_inner(&state, &ip.0, &headers, &params).await {
        Ok(resp) => resp,
        Err(f) => link_failed_or_redirect(&state, &headers, params.state.as_deref(), f, app),
    }
}

/// A failed trip: a personal link goes back to the page it began on with the
/// reason (and is logged like any failure); anything else to the sign-in
/// screen.
pub(crate) fn link_failed_or_redirect(
    state: &AppState,
    headers: &HeaderMap,
    returned_state: Option<&str>,
    f: SignInFailure,
    app: &str,
) -> Response {
    let intent = link_intent::read(
        &state.secrets.jwt_secret,
        headers,
        returned_state.unwrap_or(""),
        chrono::Utc::now().timestamp(),
    )
    .filter(|i| i.purpose == link_intent::Purpose::UserLink);
    match intent {
        Some(i) => {
            warn!(step = f.step, reason = f.reason.code(), detail = %f.detail, "GitHub link did not finish");
            intent_failure_redirect(state, i.return_to.as_deref(), f.reason)
        }
        None => f.into_redirect(app),
    }
}

async fn github_callback_inner(
    state: &Arc<AppState>,
    ip: &str,
    headers: &HeaderMap,
    params: &CallbackQuery,
) -> Result<Response, SignInFailure> {
    const P: Provider = Provider::Github;
    let code = oauth_signin::check_callback(P, cookie_header(headers), params)?;

    // Exchange code for access token
    let client = &state.http;
    let token_resp = client
        .post("https://github.com/login/oauth/access_token")
        .header("Accept", "application/json")
        .json(&serde_json::json!({
            "client_id": state.secrets.github_client_id,
            "client_secret": state.secrets.github_client_secret,
            "code": code,
        }))
        .send()
        .await
        .map_err(|e| SignInFailure::new(P, Reason::Provider, "token_exchange", e))?;

    let token_data: serde_json::Value = token_resp
        .json()
        .await
        .map_err(|e| SignInFailure::new(P, Reason::Provider, "token_exchange", e))?;

    // GitHub answers 200 with {"error": "bad_verification_code", ...} for a
    // used or expired code.
    let access_token = token_data["access_token"].as_str().ok_or_else(|| {
        let err = token_data["error"].as_str().unwrap_or("no access_token");
        SignInFailure::new(P, Reason::Provider, "token_exchange", err)
    })?;

    github_sign_in_with_token(
        state,
        ip,
        headers,
        access_token,
        TokenFrom::OwnClient,
        params.state.as_deref().unwrap_or(""),
    )
    .await
}

/// Where a GitHub user token came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TokenFrom {
    /// This deployment's own OAuth client exchanged the code.
    OwnClient,
    /// CoderHelm's hosted side exchanged it for this install (hybrid,
    /// routes::github_hybrid). It signs the person in and nothing more: an
    /// installation joins a hybrid install only through the hosted link
    /// flow, never through a sign-in.
    Coderhelm,
}

/// The rest of every GitHub sign-in, from the person's own GitHub token: who
/// they are is read from GitHub with it here, never taken from anyone else,
/// and then this deployment's own rules apply (team and invites, sign-up,
/// two-factor). The token is used for these calls only and then dropped.
pub(crate) async fn github_sign_in_with_token(
    state: &Arc<AppState>,
    ip: &str,
    headers: &HeaderMap,
    access_token: &str,
    from: TokenFrom,
    returned_state: &str,
) -> Result<Response, SignInFailure> {
    const P: Provider = Provider::Github;
    let client = &state.http;
    let intent = link_intent::read(
        &state.secrets.jwt_secret,
        headers,
        returned_state,
        chrono::Utc::now().timestamp(),
    );

    // Fetch user profile
    let user_resp = client
        .get("https://api.github.com/user")
        .header("Authorization", format!("Bearer {access_token}"))
        .header("User-Agent", "Coderhelm")
        .send()
        .await
        .map_err(|e| SignInFailure::new(P, Reason::Provider, "profile", e))?;

    let user: serde_json::Value = user_resp
        .json()
        .await
        .map_err(|e| SignInFailure::new(P, Reason::Provider, "profile", e))?;
    let github_id = user["id"].as_u64().ok_or_else(|| {
        SignInFailure::new(
            P,
            Reason::Provider,
            "profile",
            "no id in the GitHub profile",
        )
    })?;
    let github_login = user["login"].as_str().ok_or_else(|| {
        SignInFailure::new(
            P,
            Reason::Provider,
            "profile",
            "no login in the GitHub profile",
        )
    })?;

    // A person linking their own account: that and nothing else.
    if let Some(i) = intent
        .as_ref()
        .filter(|i| i.purpose == link_intent::Purpose::UserLink)
    {
        let github_name = user["name"].as_str().unwrap_or("");
        return finish_user_link(state, headers, i, github_id, github_login, github_name).await;
    }

    // The installations of our app this GitHub user can access, as GitHub
    // reports them for the user's own token.
    let all_installations = match from {
        TokenFrom::OwnClient => user_app_installations(state, access_token)
            .await
            .map_err(|e| SignInFailure::new(P, Reason::Provider, "installations", e))?,
        TokenFrom::Coderhelm => Vec::new(),
    };

    // Check if user already has a session (connecting GitHub to existing account)
    let session_token = extract_cookie(cookie_header(headers), "__Host-coderhelm_session");
    let existing_claims =
        session_token.and_then(|token| jwt::validate_token(token, &state.secrets.jwt_secret).ok());
    let existing_proof = session_token
        .map(|t| jwt::read_proof(t, &state.secrets.jwt_secret))
        .unwrap_or_default();

    let now = chrono::Utc::now().to_rfc3339();

    // A session from a team's Okta (hosted) links no other sign-in: a GitHub
    // account linked here would sign in later without the team hold.
    if existing_claims.is_some()
        && super::oidc_signin::is_held(&existing_proof, super::setup_checks::self_hosted())
    {
        return Err(SignInFailure::new(
            P,
            Reason::TeamOnly,
            "connect",
            "GitHub connect from a session a team's Okta signed in",
        ));
    }
    if let Some(mut claims) = existing_claims {
        // The session must still stand, the same checks every API request
        // makes: not ended (a removal, a reset, a role change), and allowed
        // by its team's Okta rule. A session that no longer counts links
        // nothing and is not renewed here.
        claims = super::oidc_signin::mark_session(claims, &existing_proof);
        if let Err(r) = sign_in::check_member_session(state, &claims).await {
            // A member record that couldn't be read is our failure, not an
            // ended session.
            if r.status().is_server_error() {
                return Err(SignInFailure::new(
                    P,
                    Reason::Server,
                    "connect",
                    "GitHub connect: the member record couldn't be read",
                ));
            }
            return Err(SignInFailure::new(
                P,
                Reason::Expired,
                "connect",
                "GitHub connect from a session that has ended",
            ));
        }
        if super::require_sso::check_claims(state, &claims, &existing_proof)
            .await
            .is_err()
        {
            return Ok(super::require_sso::refused_for(state, &claims.team_id)
                .await
                .redirect(P, common::public_urls::app_url(&state.config.stage)));
        }
        // User is already logged in — connect GitHub to their account
        // Update their user record with github_id and github_login
        let _ = state
            .dynamo
            .update_item()
            .table_name(&state.config.users_table_name)
            .key("pk", attr_s(&claims.team_id))
            .key("sk", attr_s(&claims.sub))
            .update_expression(
                "SET github_id = :gid, github_login = :gl, \
                 gsi1pk = :g1pk, gsi1sk = :g1sk, updated_at = :now",
            )
            .expression_attribute_values(":gid", attr_n(github_id))
            .expression_attribute_values(":gl", attr_s(github_login))
            .expression_attribute_values(":g1pk", attr_s(&format!("GHUSER#{github_id}")))
            .expression_attribute_values(":g1sk", attr_s(&claims.team_id))
            .expression_attribute_values(":now", attr_s(&now))
            .send()
            .await;

        // Link GitHub installations to the user's team in both tables. This
        // is the one verified way an installation joins a team: GitHub just
        // confirmed, with this user's own token, that they can access it.
        // Linking changes the whole team, so it takes an admin, as it does
        // in the dashboard.
        let may_link_for_team = may_link_for_role(&claims.role);
        if !may_link_for_team && !all_installations.is_empty() {
            info!(
                team_id = %claims.team_id,
                role = %claims.role,
                "GitHub connected by a non-admin — installations are not linked to the team"
            );
        }
        let linkable: &[(u64, String)] = if may_link_for_team {
            &all_installations
        } else {
            &[]
        };
        let mut linked = 0usize;
        for (inst_id, org) in linkable {
            let owner = super::github_webhook::resolve_team_by_installation(state, *inst_id).await;
            // One Free team per GitHub account (hosted, while billing is
            // enforced): the installation stays with the team that has it.
            if super::plan_gate::link_refused(state, &claims.team_id, *inst_id).await {
                warn!(
                    installation_id = inst_id,
                    team_id = %claims.team_id,
                    "GitHub account already on the Free plan in another team; not linking it here"
                );
                continue;
            }
            if !may_link_installation(owner.as_deref(), &claims.team_id) {
                warn!(
                    installation_id = inst_id,
                    org,
                    team_id = %claims.team_id,
                    owner = owner.as_deref().unwrap_or(""),
                    "Installation already belongs to another team — not linking it here"
                );
                continue;
            }
            let _ = state
                .dynamo
                .update_item()
                .table_name(&state.config.teams_table_name)
                .key("team_id", attr_s(&claims.team_id))
                .key("sk", attr_s("META"))
                .update_expression(
                    "SET github_installation_id = :iid, github_org = :org, updated_at = :now, \
                     installation_linked_at = if_not_exists(installation_linked_at, :now)",
                )
                .expression_attribute_values(
                    ":iid",
                    aws_sdk_dynamodb::types::AttributeValue::N(inst_id.to_string()),
                )
                .expression_attribute_values(":org", attr_s(org))
                .expression_attribute_values(":now", attr_s(&now))
                .send()
                .await;

            // Also write to main table for worker compatibility
            let _ = state
                .dynamo
                .update_item()
                .table_name(&state.config.table_name)
                .key("pk", attr_s(&claims.team_id))
                .key("sk", attr_s("META"))
                .update_expression(
                    "SET github_install_id = :iid, github_org = :org, updated_at = :now",
                )
                .expression_attribute_values(
                    ":iid",
                    aws_sdk_dynamodb::types::AttributeValue::N(inst_id.to_string()),
                )
                .expression_attribute_values(":org", attr_s(org))
                .expression_attribute_values(":now", attr_s(&now))
                .send()
                .await;

            linked += 1;
            info!(
                installation_id = inst_id,
                org,
                team_id = %claims.team_id,
                "Linked GitHub installation to team"
            );

            // Sync repos from the installation (only add repos not already present)
            let repos = super::github_webhook::fetch_installation_repos(state, *inst_id).await;
            for repo in &repos {
                let full = format!("{}/{}", repo.owner, repo.name);
                let _ = state
                    .dynamo
                    .put_item()
                    .table_name(&state.config.repos_table_name)
                    .item("pk", attr_s(&claims.team_id))
                    .item("sk", attr_s(&format!("REPO#{full}")))
                    .item("repo_name", attr_s(&full))
                    .item(
                        "enabled",
                        aws_sdk_dynamodb::types::AttributeValue::Bool(false),
                    )
                    .item("ticket_source", attr_s("github"))
                    .item("created_at", attr_s(&now))
                    .condition_expression("attribute_not_exists(pk)")
                    .send()
                    .await;
            }
            info!(
                installation_id = inst_id,
                repos_synced = repos.len(),
                team_id = %claims.team_id,
                "Synced repos for connected GitHub installation"
            );
        }

        // Re-issue JWT with github_login (keep the user's existing team and
        // how they signed in)
        let token = jwt::create_session_token(
            &claims.sub,
            &claims.team_id,
            &claims.email,
            &claims.role,
            Some(github_login),
            &existing_proof,
            &state.secrets.jwt_secret,
            SESSION_TTL_SECS,
        )
        .map_err(|e| SignInFailure::new(P, Reason::Server, "session_token", e))?;

        info!(github_login, "GitHub connected to existing account");

        // Say what happened to the installation the person meant to link,
        // on the GitHub page, instead of landing on the dashboard as if it
        // had worked whatever happened.
        let outcome = link_outcome(may_link_for_team, all_installations.len(), linked);
        let back = format!(
            "{}/settings/integrations/github/?github_link={outcome}",
            common::public_urls::app_url(&state.config.stage)
        );
        return Ok(session_redirect(P, &token, &back));
    }

    // No existing session — GitHub-only login flow
    let github_user_id = format!("USER#{github_id}");
    // The profile email is empty when the person keeps it private; their
    // primary verified address comes from `GET /user/emails` (the app's
    // "Email addresses: read" account permission). Without either, the
    // invite can't be matched by email.
    let emails: serde_json::Value = if user["email"].as_str().is_some_and(|e| !e.is_empty()) {
        serde_json::Value::Null
    } else {
        match client
            .get("https://api.github.com/user/emails")
            .header("Authorization", format!("Bearer {access_token}"))
            .header("User-Agent", "Coderhelm")
            .header("Accept", "application/vnd.github+json")
            .send()
            .await
        {
            Ok(r) if r.status().is_success() => r.json().await.unwrap_or_default(),
            _ => serde_json::Value::Null,
        }
    };
    let email = pick_github_email(&user, &emails);
    let email = email.as_str();
    let normalized_email = normalize_email(email);
    let dash = common::public_urls::app_url(&state.config.stage);
    // A self-hosted organization that requires Okta sign-in: nothing is
    // joined or made, and no session.
    if let Err(r) =
        super::require_sso::selfhost_pre_gate(state, &super::require_sso::way_in("github"))
            .await
            .map_err(|e| SignInFailure::new(P, Reason::Server, "okta_rule", e))?
    {
        return Ok(r.redirect(P, dash));
    }

    // The person's records by GitHub id (every team: GSI1) and by the GitHub
    // account's email (GSI2). All of them: one picked at random was how a
    // GitHub sign-in landed on the wrong team.
    let by_github = query_all(state, "gsi1", "gsi1pk", &format!("GHUSER#{github_id}")).await;
    let by_email = if normalized_email.is_empty() {
        Vec::new()
    } else {
        query_all(
            state,
            "gsi2",
            "gsi2pk",
            &format!("EMAIL#{normalized_email}"),
        )
        .await
    };
    // Teams that require Okta sign-in are held back (hosted; a self-hosted
    // organization that requires it was refused above).
    let gated = super::require_sso::gated_teams(
        state,
        &by_github
            .iter()
            .chain(&by_email)
            .cloned()
            .collect::<Vec<_>>(),
        &super::require_sso::way_in("github"),
    )
    .await
    .map_err(|e| SignInFailure::new(P, Reason::Server, "okta_rule", e))?;
    let held_gh = super::require_sso::filter(&by_github, &gated);
    let held_email = super::require_sso::filter(&by_email, &gated);
    let okta_refused = held_gh.refused.clone().or(held_email.refused.clone());
    let (by_github, by_email) = (held_gh.kept, held_email.kept);
    // A self-hosted install: only the organization's own records, or a join
    // its rules allow; never a new team.
    let org_team = if sign_in::applies() {
        sign_in::ensure_org(state)
            .await
            .map_err(|e| SignInFailure::new(P, Reason::Server, "join", e))?
            .map(|o| o.team_id)
    } else {
        None
    };
    let landing = github_landing(
        &by_github,
        &by_email,
        &github_id.to_string(),
        sign_in::applies(),
        org_team.as_deref(),
    );
    // Their email goes on the record only when no other record of theirs
    // on that team has it (else the team would hold them twice by email).
    let email_for_record = if landing.email_taken { "" } else { email };

    let existing_user = if sign_in::applies() {
        let landed = match landing.record.clone() {
            Some(rec) => Some(rec),
            None if !email.is_empty() => selfhost_landing(
                state,
                email,
                &github_user_id,
                user["name"].as_str().unwrap_or(""),
                user["avatar_url"].as_str().unwrap_or(""),
            )
            .await
            .map_err(|e| SignInFailure::new(P, Reason::Server, "join", e))?,
            None => None,
        };
        let Some(rec) = landed else {
            let dash = common::public_urls::app_url(&state.config.stage);
            return Ok(Redirect::temporary(&not_invited_url(dash)).into_response());
        };
        Some(rec)
    } else {
        landing.record.clone()
    };

    let has_existing_record = existing_user.is_some();
    if !has_existing_record {
        if let Some(team) = &okta_refused {
            // Only teams that require Okta: no team is made instead.
            return Ok(super::require_sso::refused_for(state, team)
                .await
                .redirect(P, dash));
        }
    }

    // A first sign-in from the organization of a team that lets people
    // connect AI tools as readers: a reader of that team (no seat, no
    // invite). Otherwise the rules below.
    let mut reader_team: Option<String> = None;
    if !has_existing_record && from == TokenFrom::OwnClient {
        for (inst_id, org) in &all_installations {
            if let Some(owner) =
                super::github_webhook::resolve_team_by_installation(state, *inst_id).await
            {
                if may_join_as_reader(crate::bases::readers_enabled(state, &owner).await, true) {
                    // A team that requires Okta sign-in takes no reader
                    // through GitHub.
                    if sign_in::team_rule(state, &owner)
                        .await
                        .map_err(|e| SignInFailure::new(P, Reason::Server, "okta_rule", e))?
                        .require_sso
                        .is_some()
                    {
                        return Ok(super::require_sso::refused_for(state, &owner)
                            .await
                            .redirect(P, dash));
                    }
                    info!(
                        github_login,
                        org = org.as_str(),
                        team_id = %owner,
                        "First GitHub sign-in joins as a reader"
                    );
                    reader_team = Some(owner);
                    break;
                }
            }
        }
    }

    // A disposable address never starts a team (while billing is enforced).
    if !has_existing_record
        && reader_team.is_none()
        && super::open_signup::refuses_email(email).await
    {
        let dash = common::public_urls::app_url(&state.config.stage);
        return Ok(Redirect::temporary(&format!("{dash}?error=signup_email")).into_response());
    }
    // Open beta: a first sign-in starts a team, a few times an hour per address.
    if !has_existing_record
        && reader_team.is_none()
        && super::open_signup::allow_new_team(state, ip).await.is_err()
    {
        let dash = common::public_urls::app_url(&state.config.stage);
        return Ok(Redirect::temporary(&format!("{dash}?error=signup_limit")).into_response());
    }

    // A first-time sign-in with no invite, from an org whose installation a
    // team already owns: do NOT mint a new team that also claims the
    // installation (each such team split the org and stole its webhooks).
    // The person needs an invite from that team; an invited person already
    // has a record and never reaches this branch.
    if !has_existing_record && reader_team.is_none() {
        for (inst_id, org) in &all_installations {
            if let Some(owner) =
                super::github_webhook::resolve_team_by_installation(state, *inst_id).await
            {
                info!(
                    github_login,
                    installation_id = inst_id,
                    org = org.as_str(),
                    owner_team = %owner,
                    "First GitHub sign-in for an installation another team owns — asking for an invite"
                );
                let dash = common::public_urls::app_url(&state.config.stage);
                return Ok(Redirect::temporary(&ask_for_invite_url(dash, org)).into_response());
            }
        }
    }

    let (team_id, user_id, role) = if let Some(ref item) = existing_user {
        // Existing user — extract team_id, user_id, role
        let tid = item
            .get("pk")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default();
        let uid = item
            .get("sk")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_else(|| github_user_id.clone());
        let r = item
            .get("role")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_else(|| "member".to_string());
        (tid, uid, r)
    } else if let Some(team) = reader_team.clone() {
        (
            team,
            github_user_id.clone(),
            crate::bases::READER_ROLE.to_string(),
        )
    } else {
        // Brand new user — create a new team with ULID
        let new_team_id = format!("TEAM#{}", ulid::Ulid::new().to_string().to_lowercase());
        super::open_signup::set_default_limits(state, &new_team_id).await;
        let uid = github_user_id.clone();

        // Create team META in main table
        let _ = state
            .dynamo
            .put_item()
            .table_name(&state.config.table_name)
            .item("pk", attr_s(&new_team_id))
            .item("sk", attr_s("META"))
            .item("status", attr_s("active"))
            .item("plan", attr_s("free"))
            .item("run_count_mtd", attr_n(0))
            .item("created_at", attr_s(&now))
            .condition_expression("attribute_not_exists(pk)")
            .send()
            .await;

        (new_team_id, uid, "owner".to_string())
    };

    // Upsert the member record. An UPDATE that only sets the GitHub fields:
    // a put here used to replace the whole record, wiping a linked member's
    // email (GitHub's is often empty), status, name, invited_by and email
    // index keys.
    let upsert = github_signin_update(
        existing_user.as_ref(),
        &GithubProfile {
            id: github_id,
            login: github_login,
            email: email_for_record,
            avatar_url: user["avatar_url"].as_str().unwrap_or(""),
            name: user["name"].as_str().unwrap_or(""),
        },
        &team_id,
        &role,
        &now,
    );
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.users_table_name)
        .key("pk", attr_s(&team_id))
        .key("sk", attr_s(&user_id))
        .update_expression(upsert.expression)
        .set_expression_attribute_names(upsert.names)
        .set_expression_attribute_values(Some(upsert.values))
        .send()
        .await
    {
        error!(github_login, team_id = %team_id, "Failed to upsert GitHub user record: {e}");
    }
    // The same person's GitHub-only record, beside the record by email this
    // sign-in landed on: its higher role kept, then removed.
    let role = match &landing.fold {
        Some(dup) if existing_user.is_some() => {
            fold_github_record(state, &team_id, &user_id, &role, dup).await
        }
        _ => role,
    };
    // The session carries the member's own email when GitHub has none.
    let email = existing_user
        .as_ref()
        .and_then(|item| item.get("email"))
        .and_then(|v| v.as_s().ok())
        .filter(|e| !e.is_empty())
        .map_or(email, |e| e.as_str());

    // Ensure teams table record exists (for new users without an existing record)
    if !has_existing_record && reader_team.is_none() {
        let _ = state
            .dynamo
            .put_item()
            .table_name(&state.config.teams_table_name)
            .item("team_id", attr_s(&team_id))
            .item("sk", attr_s("META"))
            .item("created_at", attr_s(&now))
            .condition_expression("attribute_not_exists(team_id)")
            .send()
            .await;

        // Send welcome email for new GitHub signups
        send_welcome_email(state, email).await;
    }

    // Link GitHub installations to the team in the teams table — only when no
    // OTHER team owns the installation already.
    let link_target = match all_installations.first() {
        // A reader never links an installation.
        Some(_) if reader_team.is_some() => None,
        Some(&(inst_id, _)) => {
            let owner = super::github_webhook::resolve_team_by_installation(state, inst_id).await;
            if super::plan_gate::link_refused(state, &team_id, inst_id).await {
                warn!(
                    installation_id = inst_id,
                    team_id = %team_id,
                    "GitHub account already on the Free plan in another team; not linking it here"
                );
                None
            } else if may_link_installation(owner.as_deref(), &team_id) {
                Some(inst_id)
            } else {
                warn!(
                    github_login,
                    installation_id = inst_id,
                    team_id = %team_id,
                    owner = owner.as_deref().unwrap_or(""),
                    "Installation already belongs to another team — not linking it here"
                );
                None
            }
        }
        None => None,
    };
    if link_target.is_some() {
        let (inst_id, ref org) = all_installations[0];
        let _ = state
            .dynamo
            .update_item()
            .table_name(&state.config.teams_table_name)
            .key("team_id", attr_s(&team_id))
            .key("sk", attr_s("META"))
            .update_expression(
                "SET github_installation_id = :iid, github_org = :org, updated_at = :now, \
                 installation_linked_at = if_not_exists(installation_linked_at, :now)",
            )
            .expression_attribute_values(
                ":iid",
                aws_sdk_dynamodb::types::AttributeValue::N(inst_id.to_string()),
            )
            .expression_attribute_values(":org", attr_s(org))
            .expression_attribute_values(":now", attr_s(&now))
            .send()
            .await;

        // Also write to main table for worker compatibility
        let _ = state
            .dynamo
            .update_item()
            .table_name(&state.config.table_name)
            .key("pk", attr_s(&team_id))
            .key("sk", attr_s("META"))
            .update_expression("SET github_install_id = :iid, github_org = :org, updated_at = :now")
            .expression_attribute_values(
                ":iid",
                aws_sdk_dynamodb::types::AttributeValue::N(inst_id.to_string()),
            )
            .expression_attribute_values(":org", attr_s(org))
            .expression_attribute_values(":now", attr_s(&now))
            .send()
            .await;

        info!(
            github_login,
            installation_id = inst_id,
            org = org.as_str(),
            team_id = %team_id,
            "Linked GitHub installation to team"
        );

        // Sync repos from the installation (only add repos not already present)
        let repos = super::github_webhook::fetch_installation_repos(state, inst_id).await;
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
                .condition_expression("attribute_not_exists(pk)")
                .send()
                .await;
        }
    }

    info!(
        github_login,
        %role,
        %team_id,
        "User authenticated via GitHub"
    );

    if sign_in::applies() {
        touch_last_login(state, &team_id, &user_id).await;
    }
    // The last word of a team that requires Okta sign-in.
    if let Err(r) =
        super::require_sso::issue_check(state, &team_id, &super::require_sso::way_in("github"))
            .await
            .map_err(|e| SignInFailure::new(P, Reason::Server, "okta_rule", e))?
    {
        return Ok(r.redirect(P, dash));
    }
    // The person's second factor, whichever it is, comes before a session,
    // on every deployment and whether or not a team requires it.
    let step = SecondStep {
        sub: user_id.clone(),
        team_id: team_id.clone(),
        email: email.to_string(),
        role: role.clone(),
        github_login: Some(github_login.to_string()),
        via: "github".into(),
        jti: String::new(),
        okta_sub: None,
        entra: None,
        aud: String::new(),
        iat: 0,
        exp: 0,
    };
    if let Some(resp) = sign_in::second_step(state, step, dash)
        .await
        .map_err(|e| SignInFailure::new(P, Reason::Server, "second_step", e))?
    {
        return Ok(resp);
    }

    let token = jwt::create_session_token(
        &user_id,
        &team_id,
        email,
        &role,
        Some(github_login),
        &SignInProof::new(false, "github"),
        &state.secrets.jwt_secret,
        SESSION_TTL_SECS,
    )
    .map_err(|e| SignInFailure::new(P, Reason::Server, "session_token", e))?;

    let dashboard_url = common::public_urls::app_url(&state.config.stage);
    // Back to the page the sign-in began on (an AI tool's consent page, or
    // the page a signed-out person opened), else the dashboard.
    let back = match intent.as_ref().and_then(|i| i.return_to.as_deref()) {
        Some(path) => format!("{}{path}", dashboard_url.trim_end_matches('/')),
        None => dashboard_url.to_string(),
    };
    let mut resp = session_redirect(P, &token, &back);
    resp.headers_mut()
        .append(header::SET_COOKIE, link_intent::clear_cookie());
    Ok(resp)
}

/// The end of a personal GitHub link: store the GitHub id and login on the
/// signed-in person's own user record, renew their session with the login,
/// and go back to the page they started from.
///
/// This touches the person's user record and nothing else: no installation,
/// no team record, no repository, no Jira connection, and no other person.
/// An `installation_id` or anything else on the callback is never read. The
/// session is the one the person already has: a link that finds no standing
/// session goes back with `expired`, it never signs anyone in.
pub(crate) async fn finish_user_link(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    intent: &link_intent::Intent,
    github_id: u64,
    github_login: &str,
    github_name: &str,
) -> Result<Response, SignInFailure> {
    const P: Provider = Provider::Github;
    // The session the person pressed Link with (sealed at the start); the
    // cookie is the fallback for a trip that began without one stored.
    let session_token = intent
        .session
        .as_deref()
        .or_else(|| extract_cookie(cookie_header(headers), "__Host-coderhelm_session"));
    let claims = session_token.and_then(|t| jwt::validate_token(t, &state.secrets.jwt_secret).ok());
    let proof = session_token
        .map(|t| jwt::read_proof(t, &state.secrets.jwt_secret))
        .unwrap_or_default();
    let Some(claims) = claims else {
        warn!("GitHub link: no standing session on the callback");
        return Ok(intent_failure_redirect(
            state,
            intent.return_to.as_deref(),
            Reason::Expired,
        ));
    };
    if super::oidc_signin::is_held(&proof, super::setup_checks::self_hosted()) {
        return Ok(intent_failure_redirect(
            state,
            intent.return_to.as_deref(),
            Reason::TeamOnly,
        ));
    }
    let claims = super::oidc_signin::mark_session(claims, &proof);
    if let Err(r) = sign_in::check_member_session(state, &claims).await {
        let reason = if r.status().is_server_error() {
            Reason::Server
        } else {
            Reason::Expired
        };
        return Ok(intent_failure_redirect(
            state,
            intent.return_to.as_deref(),
            reason,
        ));
    }
    if super::require_sso::check_claims(state, &claims, &proof)
        .await
        .is_err()
    {
        return Ok(intent_failure_redirect(
            state,
            intent.return_to.as_deref(),
            Reason::TeamOnly,
        ));
    }
    let now = chrono::Utc::now().to_rfc3339();
    state
        .dynamo
        .update_item()
        .table_name(&state.config.users_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(&claims.sub))
        .update_expression(
            "SET github_id = :gid, github_login = :gl, \
             gsi1pk = :g1pk, gsi1sk = :g1sk, updated_at = :now",
        )
        .condition_expression("attribute_exists(pk)")
        .expression_attribute_values(":gid", attr_n(github_id))
        .expression_attribute_values(":gl", attr_s(github_login))
        .expression_attribute_values(":g1pk", attr_s(&format!("GHUSER#{github_id}")))
        .expression_attribute_values(":g1sk", attr_s(&claims.team_id))
        .expression_attribute_values(":now", attr_s(&now))
        .send()
        .await
        .map_err(|e| SignInFailure::new(P, Reason::Server, "link_store", e))?;
    fill_profile_name(state, &claims.team_id, &claims.sub, github_name).await;
    let token = jwt::create_session_token(
        &claims.sub,
        &claims.team_id,
        &claims.email,
        &claims.role,
        Some(github_login),
        &proof,
        &state.secrets.jwt_secret,
        SESSION_TTL_SECS,
    )
    .map_err(|e| SignInFailure::new(P, Reason::Server, "session_token", e))?;
    info!(
        github_login,
        "GitHub linked to the signed-in person's account"
    );
    let back = link_intent::back_url(
        common::public_urls::app_url(&state.config.stage),
        intent.return_to.as_deref(),
        "/foryou/",
        "linked",
    );
    let mut resp = session_redirect(P, &token, &back);
    resp.headers_mut()
        .append(header::SET_COOKIE, link_intent::clear_cookie());
    Ok(resp)
}

/// Record when a member last signed in (shown on the team page). Only that one
/// attribute is written, and only on a record that exists.
async fn touch_last_login(state: &AppState, team_id: &str, user_id: &str) {
    if team_id.is_empty() || user_id.is_empty() {
        return;
    }
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.users_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(user_id))
        .update_expression("SET last_login_at = :now")
        .condition_expression("attribute_exists(pk)")
        .expression_attribute_values(":now", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
}

/// The name to write on a profile that has none: GitHub's public name, trimmed.
/// A name a person set by hand is never replaced.
pub(crate) fn name_to_fill(existing: &str, github: &str) -> Option<String> {
    let github = github.trim();
    (existing.trim().is_empty() && !github.is_empty()).then(|| github.to_string())
}

/// Writes GitHub's public name on a profile that has none. The write itself is
/// conditioned on there being no name, so a name a person set (even one set
/// a moment ago) is never replaced, and a failure only leaves the name empty.
async fn fill_profile_name(state: &AppState, team_id: &str, user_sk: &str, github_name: &str) {
    let Some(name) = name_to_fill("", github_name) else {
        return;
    };
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.users_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(user_sk))
        .update_expression("SET #n = :name")
        .condition_expression("attribute_exists(pk) AND (attribute_not_exists(#n) OR #n = :empty)")
        .expression_attribute_names("#n", "name")
        .expression_attribute_values(":name", attr_s(&name))
        .expression_attribute_values(":empty", attr_s(""))
        .send()
        .await;
    if let Err(e) = r {
        // A name already there is the expected refusal.
        info!(error = %e, "profile name not filled from GitHub");
    }
}

/// The GitHub profile fields a sign-in may write.
struct GithubProfile<'a> {
    id: u64,
    login: &'a str,
    email: &'a str,
    avatar_url: &'a str,
    name: &'a str,
}

/// An `UpdateItem` expression and its values.
#[derive(Debug)]
struct RecordUpdate {
    expression: String,
    names: Option<HashMap<String, String>>,
    values: HashMap<String, AttributeValue>,
}

/// Every record on a users-table index under one key (paged). A failed read
/// is logged and reads as none.
async fn query_all(
    state: &AppState,
    index: &str,
    key: &str,
    value: &str,
) -> Vec<HashMap<String, AttributeValue>> {
    let mut out = Vec::new();
    let mut start = None;
    for _ in 0..20 {
        let r = state
            .dynamo
            .query()
            .table_name(&state.config.users_table_name)
            .index_name(index)
            .key_condition_expression("#k = :v")
            .expression_attribute_names("#k", key)
            .expression_attribute_values(":v", attr_s(value))
            .set_exclusive_start_key(start.take())
            .send()
            .await;
        match r {
            Ok(r) => {
                out.extend(r.items().iter().cloned());
                match r.last_evaluated_key() {
                    Some(k) if !k.is_empty() => start = Some(k.clone()),
                    _ => break,
                }
            }
            Err(e) => {
                warn!(index, error = %e, "Member records not read for a GitHub sign-in");
                break;
            }
        }
    }
    out
}

/// Where a GitHub sign-in lands ([`github_landing`]).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct GithubLanding {
    /// The record to sign in to, if they have one.
    pub record: Option<HashMap<String, AttributeValue>>,
    /// Another record of the same person on that team, with only their
    /// GitHub id and no email: folded into `record` and removed.
    pub fold: Option<HashMap<String, AttributeValue>>,
    /// Another record on `record`'s team already has their email, so the
    /// GitHub account's email isn't written onto `record`.
    pub email_taken: bool,
}

/// Which record a GitHub sign-in lands on, from the person's records by
/// GitHub id (`by_github`, every team) and by the GitHub account's email
/// (`by_email`). Pure.
///
/// - Self-hosted (`org_team`): only the organization's records. A record
///   with this GitHub id and an email wins. A GitHub-only record (no email,
///   e.g. copied from the hosted CoderHelm) next to a record for their email
///   that has no other GitHub account: the email record wins and the
///   GitHub-only one is folded in, so the person isn't on the team twice.
/// - Hosted: their records by GitHub id, else by email, preferring a team
///   they were added to over their own ([`select_session_team`]).
pub(crate) fn github_landing(
    by_github: &[HashMap<String, AttributeValue>],
    by_email: &[HashMap<String, AttributeValue>],
    github_id: &str,
    self_hosted: bool,
    org_team: Option<&str>,
) -> GithubLanding {
    let g = |i: &HashMap<String, AttributeValue>, k: &str| {
        i.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let member = |i: &&HashMap<String, AttributeValue>| {
        g(i, "sk").starts_with("USER#") && g(i, "status") != "invited"
    };
    let gh_of = |i: &HashMap<String, AttributeValue>| match i.get("github_id") {
        Some(AttributeValue::N(n)) => n.clone(),
        Some(AttributeValue::S(v)) => v.clone(),
        _ => String::new(),
    };
    // Another member record on `rec`'s team with this email.
    let email_beside = |rec: &HashMap<String, AttributeValue>| {
        by_email
            .iter()
            .filter(member)
            .find(|e| g(e, "pk") == g(rec, "pk") && g(e, "sk") != g(rec, "sk"))
            .cloned()
    };
    let landing = |record: Option<HashMap<String, AttributeValue>>| {
        let email_taken = record
            .as_ref()
            .is_some_and(|r| g(r, "email").is_empty() && email_beside(r).is_some());
        GithubLanding {
            record,
            fold: None,
            email_taken,
        }
    };

    if !self_hosted {
        let pick = select_session_team(by_github, github_id)
            .or_else(|| select_session_team(by_email, github_id))
            .cloned();
        return landing(pick);
    }
    let Some(org) = org_team else {
        return landing(None);
    };
    let in_org = |i: &&HashMap<String, AttributeValue>| g(i, "pk") == org;
    let mine: Vec<&HashMap<String, AttributeValue>> =
        by_github.iter().filter(member).filter(in_org).collect();
    if let Some(rec) = mine.iter().find(|i| !g(i, "email").is_empty()) {
        return landing(Some((*rec).clone()));
    }
    if let Some(dup) = mine.first() {
        return match email_beside(dup) {
            Some(rec) if gh_of(&rec).is_empty() || gh_of(&rec) == github_id => GithubLanding {
                record: Some(rec),
                fold: Some((*dup).clone()),
                email_taken: false,
            },
            _ => landing(Some((*dup).clone())),
        };
    }
    landing(by_email.iter().filter(member).find(|i| in_org(i)).cloned())
}

/// Built-in roles from least to most (a custom role ranks as a member).
fn role_rank(role: &str) -> u8 {
    match role {
        "owner" => 3,
        "admin" => 2,
        _ => 1,
    }
}

/// The role a folded pair keeps: the higher built-in one, else the landing
/// record's own (a custom role there stays).
pub(crate) fn folded_role<'a>(landing: &'a str, dup: &'a str) -> &'a str {
    if role_rank(dup) > role_rank(landing) {
        dup
    } else {
        landing
    }
}

/// Folds a GitHub-only record into the record this sign-in landed on (see
/// [`github_landing`]): the higher role is kept on the landing record, then
/// the GitHub-only record is removed (only while it still has no email).
/// Returns the role the session carries.
async fn fold_github_record(
    state: &AppState,
    team_id: &str,
    user_id: &str,
    role: &str,
    dup: &HashMap<String, AttributeValue>,
) -> String {
    let g = |k: &str| {
        dup.get(k)
            .and_then(|v| v.as_s().ok())
            .map_or("", |v| v.as_str())
    };
    let kept = folded_role(role, g("role")).to_string();
    if kept != role {
        if let Err(e) = state
            .dynamo
            .update_item()
            .table_name(&state.config.users_table_name)
            .key("pk", attr_s(team_id))
            .key("sk", attr_s(user_id))
            .update_expression("SET #r = :r")
            .condition_expression("attribute_exists(pk)")
            .expression_attribute_names("#r", "role")
            .expression_attribute_values(":r", attr_s(&kept))
            .send()
            .await
        {
            warn!(%team_id, error = %e, "GitHub-only record not folded: role not kept");
            return role.to_string();
        }
    }
    match state
        .dynamo
        .delete_item()
        .table_name(&state.config.users_table_name)
        .key("pk", attr_s(g("pk")))
        .key("sk", attr_s(g("sk")))
        .condition_expression(
            "attribute_exists(pk) AND (attribute_not_exists(email) OR email = :none)",
        )
        .expression_attribute_values(":none", attr_s(""))
        .send()
        .await
    {
        Ok(_) => info!(%team_id, "GitHub-only record folded into the member's record"),
        Err(e) => warn!(%team_id, error = %e, "GitHub-only record not removed"),
    }
    kept
}

/// The write a GitHub sign-in makes to a member record. It always refreshes the
/// GitHub id/login, GSI1 keys, avatar and timestamps. On an existing record it
/// never touches role, status, invited_by, or an email/name already set: it
/// fills email (and the GSI2 email keys) or name only when the record has none.
/// A brand-new record also gets its role, status and creation time.
fn github_signin_update(
    existing: Option<&HashMap<String, AttributeValue>>,
    gh: &GithubProfile<'_>,
    team_id: &str,
    role: &str,
    now: &str,
) -> RecordUpdate {
    let field = |k: &str| {
        existing
            .and_then(|i| i.get(k))
            .and_then(|v| v.as_s().ok())
            .map_or("", |v| v.as_str())
    };
    let mut sets = vec![
        "github_id = :gid",
        "github_login = :gl",
        "gsi1pk = :g1pk",
        "gsi1sk = :team",
        "updated_at = :now",
        "last_login_at = :now",
    ];
    let mut values = HashMap::from([
        (":gid".to_string(), attr_n(gh.id)),
        (":gl".to_string(), attr_s(gh.login)),
        (":g1pk".to_string(), attr_s(&format!("GHUSER#{}", gh.id))),
        (":team".to_string(), attr_s(team_id)),
        (":now".to_string(), attr_s(now)),
    ]);
    let mut names = HashMap::new();
    if !gh.avatar_url.is_empty() {
        sets.push("avatar_url = :avatar");
        values.insert(":avatar".to_string(), attr_s(gh.avatar_url));
    }
    let normalized = normalize_email(gh.email);
    if field("email").is_empty() && !normalized.is_empty() {
        sets.extend(["email = :email", "gsi2pk = :g2pk", "gsi2sk = :team"]);
        values.insert(":email".to_string(), attr_s(gh.email));
        values.insert(":g2pk".to_string(), attr_s(&format!("EMAIL#{normalized}")));
    }
    if field("name").is_empty() && !gh.name.is_empty() {
        sets.push("#n = :name");
        names.insert("#n".to_string(), "name".to_string());
        values.insert(":name".to_string(), attr_s(gh.name));
    }
    if existing.is_none() {
        sets.extend(["#r = :role", "#st = :active", "created_at = :now"]);
        names.insert("#r".to_string(), "role".to_string());
        names.insert("#st".to_string(), "status".to_string());
        values.insert(":role".to_string(), attr_s(role));
        values.insert(":active".to_string(), attr_s("active"));
    }
    RecordUpdate {
        expression: format!("SET {}", sets.join(", ")),
        names: (!names.is_empty()).then_some(names),
        values,
    }
}

/// Only a team's owner or admin may link a GitHub installation to it.
pub(crate) fn may_link_for_role(role: &str) -> bool {
    matches!(role, "owner" | "admin")
}

/// The installations of our GitHub App that the holder of `access_token` (a
/// user's own OAuth token) can access: GitHub's `GET /user/installations`,
/// kept to our app. This is the proof that a person may link an installation.
pub(crate) async fn user_app_installations(
    state: &AppState,
    access_token: &str,
) -> Result<Vec<(u64, String)>, reqwest::Error> {
    let our_app_id: u64 = state.secrets.github_app_id.parse().unwrap_or(0);
    // GitHub pages this list (30 by default): ask for 100 at a time, and
    // read every page, so a person in many organizations still finds ours.
    let mut out = Vec::new();
    for page in 1..=10 {
        let installs: serde_json::Value = state
            .http
            .get(format!(
                "https://api.github.com/user/installations?per_page=100&page={page}"
            ))
            .header("Authorization", format!("Bearer {access_token}"))
            .header("User-Agent", "Coderhelm")
            .send()
            .await?
            .json()
            .await?;
        let n = installs["installations"].as_array().map_or(0, |a| a.len());
        out.extend(our_installations(&installs, our_app_id));
        if n < 100 {
            break;
        }
    }
    Ok(out)
}

/// What linking did when someone connected GitHub while signed in, for the
/// GitHub page to say: `linked`, `not_admin` (only owners and admins link),
/// `owned_elsewhere` (another team has every installation they can see), or
/// `none_visible` (GitHub shows them no installation of the app).
pub(crate) fn link_outcome(may_link: bool, visible: usize, linked: usize) -> &'static str {
    if visible == 0 {
        "none_visible"
    } else if !may_link {
        "not_admin"
    } else if linked == 0 {
        "owned_elsewhere"
    } else {
        "linked"
    }
}

/// The email a GitHub sign-in is matched by: the profile's public email,
/// else the primary verified address from `GET /user/emails`, else any
/// verified one. Unverified addresses never count.
pub(crate) fn pick_github_email(profile: &serde_json::Value, emails: &serde_json::Value) -> String {
    if let Some(e) = profile["email"].as_str().filter(|e| !e.trim().is_empty()) {
        return e.trim().to_string();
    }
    let list = emails.as_array().map(|a| a.as_slice()).unwrap_or_default();
    let verified = |e: &&serde_json::Value| e["verified"].as_bool() == Some(true);
    list.iter()
        .filter(verified)
        .find(|e| e["primary"].as_bool() == Some(true))
        .or_else(|| list.iter().find(verified))
        .and_then(|e| e["email"].as_str())
        .unwrap_or("")
        .trim()
        .to_string()
}

/// Our app's installations in a `GET /user/installations` response, as
/// (installation id, account login).
fn our_installations(installs: &serde_json::Value, our_app_id: u64) -> Vec<(u64, String)> {
    installs["installations"]
        .as_array()
        .map(|a| a.as_slice())
        .unwrap_or_default()
        .iter()
        .filter(|i| our_app_id != 0 && i["app_id"].as_u64() == Some(our_app_id))
        .filter_map(|i| {
            let id = i["id"].as_u64()?;
            let org = i["account"]["login"].as_str().unwrap_or("unknown");
            Some((id, org.to_string()))
        })
        .collect()
}

/// A team may link an installation only when no other team owns it.
fn may_link_installation(owner: Option<&str>, team_id: &str) -> bool {
    owner.is_none_or(|o| o == team_id)
}

/// Where a first-time sign-in lands when their org's installation already
/// belongs to a team: the dashboard tells them to ask that team's admin for an
/// invite.
fn ask_for_invite_url(dash: &str, org: &str) -> String {
    format!(
        "{dash}?error=ask_admin_invite&org={}",
        urlencoding::encode(org)
    )
}

// ── Logout ───────────────────────────────────────────────────────────

/// POST /auth/logout — Clear session cookie.
pub async fn logout() -> impl IntoResponse {
    let cookie = "__Host-coderhelm_session=; HttpOnly; Secure; SameSite=Strict; Path=/; Max-Age=0";
    ([(header::SET_COOKIE, cookie.to_string())], StatusCode::OK)
}

// ── Helpers ──────────────────────────────────────────────────────────

/// After Cognito auth, look up user in DynamoDB and issue a session JWT.
async fn issue_session_from_cognito(
    state: &Arc<AppState>,
    email: &str,
    access_token: &str,
    proof: &SignInProof,
) -> Result<Response, StatusCode> {
    // Get Cognito user info
    let user = state
        .cognito
        .get_user()
        .access_token(access_token)
        .send()
        .await
        .map_err(|e| {
            error!("Failed to get Cognito user: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let cognito_sub = user.username();

    let unavailable = |e: String| {
        error!("Single sign-on rule not read: {e}");
        StatusCode::SERVICE_UNAVAILABLE
    };
    if sign_in::applies() {
        // The organization requires single sign-on: a password never signs
        // in, nothing is joined or made.
        if let Err(r) = super::require_sso::selfhost_pre_gate(state, proof)
            .await
            .map_err(unavailable)?
        {
            return Ok(r.json());
        }
        let landed = selfhost_landing(state, email, &format!("USER#{cognito_sub}"), "", "")
            .await
            .map_err(|e| {
                error!("Self-hosted sign-in check failed: {e}");
                StatusCode::SERVICE_UNAVAILABLE
            })?;
        let Some(record) = landed else {
            return Ok(not_invited_json().into_response());
        };
        let (team_id, user_id, role, github_login) = landing_parts(&record);
        return password_session(
            state,
            Landed {
                team_id,
                user_id,
                role,
                github_login,
            },
            email,
            proof,
        )
        .await;
    }

    // Look up user by email (GSI2) — includes personal team + any pending invites
    let existing = state
        .dynamo
        .query()
        .table_name(&state.config.users_table_name)
        .index_name("gsi2")
        .key_condition_expression("gsi2pk = :pk")
        .expression_attribute_values(":pk", attr_s(&format!("EMAIL#{}", normalize_email(email))))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to look up user by email: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    // An invite from a team that moved to its own install is never accepted here.
    let items = super::open_signup::drop_moved_invites(state, existing.items().to_vec()).await;
    // Teams that require single sign-on are held back (records and invites):
    // a password never signs in to them, whoever's it is.
    let gated = super::require_sso::gated_teams(state, &items, proof)
        .await
        .map_err(unavailable)?;
    let held = super::require_sso::filter(&items, &gated);
    let items = held.kept;

    // Accept pending invites FIRST, so a teammate's first sign-in lands on the
    // team that invited them instead of minting a personal team that then
    // lingers, empty, in the admin overview.
    let accepted =
        accept_pending_invites(state, &items, &format!("USER#{cognito_sub}"), email).await;
    let pool = landing_records(&items, accepted);

    // Prefer a real team the user was added to over their auto-created personal
    // team (see select_session_team) — else an invited teammate lands on their
    // empty personal team and gets prompted for an Anthropic key.
    let active_item = select_session_team(&pool, cognito_sub);
    if active_item.is_none() {
        if let Some(team) = &held.refused {
            // Only teams that require Okta: no personal team is made instead.
            return Ok(super::require_sso::refused_for(state, team).await.json());
        }
    }

    let (team_id, user_id, role, github_login) = if let Some(item) = active_item {
        let tid = item
            .get("pk")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default();
        let uid = item
            .get("sk")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default();
        let r = item
            .get("role")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_else(|| "member".to_string());
        let gl = item
            .get("github_login")
            .and_then(|v| v.as_s().ok())
            .cloned();
        (tid, uid, r, gl)
    } else {
        // First login — create personal team
        let tid = format!("TEAM#{cognito_sub}");
        let uid = format!("USER#{cognito_sub}");
        let now = chrono::Utc::now().to_rfc3339();

        let _ = state
            .dynamo
            .put_item()
            .table_name(&state.config.table_name)
            .item("pk", attr_s(&tid))
            .item("sk", attr_s("META"))
            .item("status", attr_s("active"))
            .item("created_at", attr_s(&now))
            .condition_expression("attribute_not_exists(pk)")
            .send()
            .await;

        // Create teams table record
        let _ = state
            .dynamo
            .put_item()
            .table_name(&state.config.teams_table_name)
            .item("team_id", attr_s(&tid))
            .item("sk", attr_s("META"))
            .item("created_at", attr_s(&now))
            .condition_expression("attribute_not_exists(team_id)")
            .send()
            .await;

        let _ = state
            .dynamo
            .put_item()
            .table_name(&state.config.users_table_name)
            .item("pk", attr_s(&tid))
            .item("sk", attr_s(&uid))
            .item("email", attr_s(email))
            .item("role", attr_s("owner"))
            .item("avatar_url", attr_s(""))
            .item("updated_at", attr_s(&now))
            .item(
                "gsi2pk",
                attr_s(&format!("EMAIL#{}", normalize_email(email))),
            )
            .item("gsi2sk", attr_s(&tid))
            .send()
            .await;

        info!(email = %email, "Created new user + team on first login");
        (tid, uid, "owner".to_string(), None)
    };

    password_session(
        state,
        Landed {
            team_id,
            user_id,
            role,
            github_login,
        },
        email,
        proof,
    )
    .await
}

/// The member record a password sign-in landed on.
struct Landed {
    team_id: String,
    user_id: String,
    role: String,
    github_login: Option<String>,
}

/// The end of a password sign-in, on both deployments: the single sign-on
/// rule's last word (refused while the team requires it, for everyone, the
/// owner included), then the member's second factor, then the session.
async fn password_session(
    state: &Arc<AppState>,
    landed: Landed,
    email: &str,
    proof: &SignInProof,
) -> Result<Response, StatusCode> {
    let Landed {
        team_id,
        user_id,
        role,
        github_login,
    } = landed;
    if let Err(r) = super::require_sso::issue_check(state, &team_id, proof)
        .await
        .map_err(|e| {
            error!("Single sign-on rule not read: {e}");
            StatusCode::SERVICE_UNAVAILABLE
        })?
    {
        return Ok(r.json());
    }
    touch_last_login(state, &team_id, &user_id).await;
    // The person's second factor, whichever it is, comes before a session,
    // whether or not a team requires it.
    let step = SecondStep {
        sub: user_id.clone(),
        team_id: team_id.clone(),
        email: email.to_string(),
        role: role.clone(),
        github_login: github_login.clone(),
        via: "password".into(),
        jti: String::new(),
        okta_sub: None,
        entra: None,
        aud: String::new(),
        iat: 0,
        exp: 0,
    };
    if let Some(resp) = sign_in::password_step(state, step, proof.mfa)
        .await
        .map_err(|e| {
            error!("Second factor not read: {e}");
            StatusCode::SERVICE_UNAVAILABLE
        })?
    {
        return Ok(resp);
    }
    session_json(
        state,
        &team_id,
        &user_id,
        email,
        &role,
        github_login.as_deref(),
        proof,
    )
}

/// The JSON answer to an email sign-in, with its session cookie.
fn session_json(
    state: &AppState,
    team_id: &str,
    user_id: &str,
    email: &str,
    role: &str,
    github_login: Option<&str>,
    proof: &SignInProof,
) -> Result<Response, StatusCode> {
    let token = jwt::create_session_token(
        user_id,
        team_id,
        email,
        role,
        github_login,
        proof,
        &state.secrets.jwt_secret,
        SESSION_TTL_SECS,
    )
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let cookie = format!(
        "__Host-coderhelm_session={token}; HttpOnly; Secure; SameSite=Strict; Path=/; Max-Age={SESSION_TTL_SECS}"
    );

    Ok((
        [(header::SET_COOKIE, cookie)],
        Json(serde_json::json!({
            "status": "ok",
            "team_id": team_id,
        })),
    )
        .into_response())
}

/// Accept every live invite among `items` (the person's records by email):
/// a member record in each inviting team, and the invite removed. Returns the
/// member records it made, so the sign-in can land on one of them. An expired
/// invite is skipped and stays on the team page, marked expired.
async fn accept_pending_invites(
    state: &AppState,
    items: &[HashMap<String, AttributeValue>],
    real_user_id: &str,
    email: &str,
) -> Vec<HashMap<String, AttributeValue>> {
    let now = chrono::Utc::now().to_rfc3339();
    let mut accepted = Vec::new();
    for item in items {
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
        if crate::routes::users::invite_expired(item, chrono::Utc::now()) {
            info!(team_id = %invite_tid, "Skipped an expired invite on login");
            continue;
        }
        let invite_role = item
            .get("role")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_else(|| "member".to_string());
        let record = HashMap::from([
            ("pk".to_string(), attr_s(&invite_tid)),
            ("sk".to_string(), attr_s(real_user_id)),
            ("email".to_string(), attr_s(email)),
            ("role".to_string(), attr_s(&invite_role)),
            ("avatar_url".to_string(), attr_s("")),
            ("updated_at".to_string(), attr_s(&now)),
            (
                "gsi2pk".to_string(),
                attr_s(&format!("EMAIL#{}", normalize_email(email))),
            ),
            ("gsi2sk".to_string(), attr_s(&invite_tid)),
            ("status".to_string(), attr_s("active")),
            (
                "invited_by".to_string(),
                attr_s(
                    item.get("invited_by")
                        .and_then(|v| v.as_s().ok())
                        .map_or("", |v| v),
                ),
            ),
        ]);
        // Already a member of that team (e.g. linked to GitHub): keep their
        // record as it is and just drop the invite.
        let created = state
            .dynamo
            .put_item()
            .table_name(&state.config.users_table_name)
            .set_item(Some(record.clone()))
            .condition_expression("attribute_not_exists(pk)")
            .send()
            .await
            .is_ok();

        if let Some(invite_sk) = item.get("sk").and_then(|v| v.as_s().ok()) {
            let _ = state
                .dynamo
                .delete_item()
                .table_name(&state.config.users_table_name)
                .key("pk", attr_s(&invite_tid))
                .key("sk", attr_s(invite_sk))
                .send()
                .await;
            info!(email = %email, team_id = %invite_tid, role = %invite_role, "Processed pending invite on login");
        }
        if created {
            accepted.push(record);
        }
    }
    accepted
}

/// The records a sign-in may land on: the person's memberships (never a bare
/// invite) plus the ones just made from accepted invites.
fn landing_records(
    items: &[HashMap<String, AttributeValue>],
    accepted: Vec<HashMap<String, AttributeValue>>,
) -> Vec<HashMap<String, AttributeValue>> {
    items
        .iter()
        .filter(|i| {
            i.get("status")
                .and_then(|v| v.as_s().ok())
                .map(String::as_str)
                != Some("invited")
        })
        .cloned()
        .chain(accepted)
        .collect()
}

/// Whether confirming an email sign-up should make a personal team: only when
/// the email has no membership and no live invite. Someone invited lands on
/// the inviting team at first sign-in; a personal team made here would sit
/// empty forever (most of the admin overview's duplicate teams).
fn needs_personal_team(
    items: &[HashMap<String, AttributeValue>],
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    !items.iter().any(|i| {
        let user = i
            .get("sk")
            .and_then(|v| v.as_s().ok())
            .is_some_and(|s| s.starts_with("USER#"));
        let invited = i
            .get("status")
            .and_then(|v| v.as_s().ok())
            .map(String::as_str)
            == Some("invited");
        user && (!invited || !crate::routes::users::invite_expired(i, now))
    })
}

fn extract_cookie<'a>(cookie_header: &'a str, name: &str) -> Option<&'a str> {
    cookie_header
        .split(';')
        .map(|c| c.trim())
        .find(|c| c.starts_with(&format!("{name}=")))
        .and_then(|c| c.split_once('='))
        .map(|(_, v)| v)
}

/// Normalize an email: lowercase + strip plus-alias (user+tag@domain.com → user@domain.com)
pub(crate) fn normalize_email(email: &str) -> String {
    let email = email.trim().to_lowercase();
    if let Some((local, domain)) = email.split_once('@') {
        let base = local.split('+').next().unwrap_or(local);
        format!("{base}@{domain}")
    } else {
        email
    }
}

fn attr_s(val: &str) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::S(val.to_string())
}

fn attr_n(val: impl std::fmt::Display) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::N(val.to_string())
}

/// Send the welcome email to a single address (best-effort, non-blocking).
/// Optional: on a self-hosted install it goes out only once an install
/// admin turned it on (Settings, Emails).
async fn send_welcome_email(state: &AppState, email: &str) {
    use common::mail;
    if !mail::optional_allowed(
        &state.dynamo,
        &state.config.settings_table_name,
        mail::WELCOME,
    )
    .await
    {
        info!("Welcome email is off for this install; not sent");
        return;
    }
    let template_name = format!("{}-welcome", state.config.ses_template_prefix);
    let template_data = serde_json::json!({ "org": "", "repo_count": 0 }).to_string();
    let m = mail::Mail {
        kind: "welcome".into(),
        to: email.to_string(),
        template: "welcome",
        params: serde_json::json!({ "link": common::public_urls::app_url_from_env() })
            .as_object()
            .cloned()
            .unwrap_or_default(),
        ses: mail::SesBody::Template {
            name: template_name,
            data: template_data,
        },
    };
    match mail::send(&super::email_settings::sender(state), &m).await {
        Ok(_) => info!("Welcome email sent"),
        Err(e) => error!(code = %e.code, "Failed to send welcome email: {}", e.message),
    }
}

#[cfg(test)]
mod carry_over_tests {
    use super::*;

    #[test]
    fn a_mark_counts_only_when_set_during_this_sign_in() {
        let started = 1_800_000_000;
        assert!(marked_during(Some(started + CARRY_OVER_ASK_SECS), started));
        assert!(marked_during(
            Some(started + 2 + CARRY_OVER_ASK_SECS),
            started
        ));
        // one second of clock slack
        assert!(marked_during(
            Some(started - 1 + CARRY_OVER_ASK_SECS),
            started
        ));
        // a mark from an earlier try says nothing about this password
        assert!(!marked_during(
            Some(started - 60 + CARRY_OVER_ASK_SECS),
            started
        ));
        assert!(!marked_during(None, started));
    }

    #[test]
    fn a_code_is_six_digits() {
        assert!(is_code("123456"));
        for bad in ["", "12345", "1234567", "12345a", "12 456", "١٢٣٤٥٦"] {
            assert!(!is_code(bad), "{bad}");
        }
    }

    #[test]
    fn the_trigger_word_is_the_one_the_bridge_sends() {
        assert_eq!(CARRY_OVER_WORD, "SECOND_FACTOR_NEEDED");
    }
}

#[cfg(test)]
mod team_select_tests {
    use super::{select_session_team, AttributeValue, HashMap};

    /// Build a membership record: (team_id pk, USER# sk, role, optional status).
    fn rec(
        pk: &str,
        sk: &str,
        role: &str,
        status: Option<&str>,
    ) -> HashMap<String, AttributeValue> {
        let mut m = HashMap::new();
        m.insert("pk".into(), AttributeValue::S(pk.into()));
        m.insert("sk".into(), AttributeValue::S(sk.into()));
        m.insert("role".into(), AttributeValue::S(role.into()));
        if let Some(s) = status {
            m.insert("status".into(), AttributeValue::S(s.into()));
        }
        m
    }
    fn pk_of(it: &HashMap<String, AttributeValue>) -> &str {
        it.get("pk").and_then(|v| v.as_s().ok()).unwrap()
    }

    #[test]
    fn prefers_joined_team_over_personal() {
        // A user who owns a personal team and is a member of a company team (both active).
        let sub = "7498f458";
        let items = vec![
            rec("TEAM#7498f458", "USER#7498f458", "owner", None),
            rec("TEAM#Google_123", "USER#7498f458", "member", None),
        ];
        assert_eq!(
            pk_of(select_session_team(&items, sub).unwrap()),
            "TEAM#Google_123"
        );
        // Order must not matter.
        let items_rev: Vec<_> = items.into_iter().rev().collect();
        assert_eq!(
            pk_of(select_session_team(&items_rev, sub).unwrap()),
            "TEAM#Google_123"
        );
    }

    #[test]
    fn solo_user_lands_on_personal() {
        let items = vec![rec("TEAM#abc", "USER#abc", "owner", None)];
        assert_eq!(
            pk_of(select_session_team(&items, "abc").unwrap()),
            "TEAM#abc"
        );
    }

    #[test]
    fn pending_invite_is_skipped() {
        // Real-team membership still "invited" → not chosen; land on personal.
        let items = vec![
            rec("TEAM#abc", "USER#abc", "owner", None),
            rec("TEAM#Real", "USER#abc", "member", Some("invited")),
        ];
        assert_eq!(
            pk_of(select_session_team(&items, "abc").unwrap()),
            "TEAM#abc"
        );
    }

    #[test]
    fn google_user_ulid_personal_still_resolves_by_role() {
        // Google personal team is a ulid (id check can't help) — role does.
        let sub = "Google_999";
        let items = vec![
            rec("TEAM#01julid", "USER#Google_999", "owner", None),
            rec("TEAM#Real", "USER#Google_999", "member", None),
        ];
        assert_eq!(
            pk_of(select_session_team(&items, sub).unwrap()),
            "TEAM#Real"
        );
    }

    #[test]
    fn no_team_yet_returns_none() {
        assert!(select_session_team(&[], "abc").is_none());
    }
}

#[cfg(test)]
mod installation_link_tests {
    use super::*;

    #[test]
    fn link_only_unowned_or_own_installations() {
        assert!(may_link_installation(None, "TEAM#a"));
        assert!(may_link_installation(Some("TEAM#a"), "TEAM#a"));
        assert!(!may_link_installation(Some("TEAM#b"), "TEAM#a"));
    }

    #[test]
    fn only_owners_and_admins_link_installations() {
        assert!(may_link_for_role("owner"));
        assert!(may_link_for_role("admin"));
        for role in ["member", "billing", "", "Owner"] {
            assert!(!may_link_for_role(role), "{role}");
        }
    }

    #[test]
    fn user_installations_are_kept_to_our_app() {
        let installs = serde_json::json!({"installations": [
            {"id": 11, "app_id": 5, "account": {"login": "acme"}},
            {"id": 12, "app_id": 6, "account": {"login": "acme"}},
            {"id": 13, "app_id": 5, "account": {}},
            {"app_id": 5, "account": {"login": "no-id"}},
        ]});
        assert_eq!(
            our_installations(&installs, 5),
            vec![(11, "acme".to_string()), (13, "unknown".to_string())]
        );
        // An app id that failed to parse (0) matches nothing.
        assert!(our_installations(&installs, 0).is_empty());
        assert!(our_installations(&serde_json::json!({}), 5).is_empty());
    }

    #[test]
    fn invite_url_names_the_org_safely() {
        assert_eq!(
            ask_for_invite_url("https://app.example.com", "acme co"),
            "https://app.example.com?error=ask_admin_invite&org=acme%20co"
        );
    }
}

#[cfg(test)]
mod github_signin_update_tests {
    use super::*;

    fn profile<'a>(email: &'a str) -> GithubProfile<'a> {
        GithubProfile {
            id: 4242,
            login: "sam-dev",
            email,
            avatar_url: "https://avatars.example.com/u/4242",
            name: "Sam Dev",
        }
    }

    fn sets(u: &RecordUpdate) -> Vec<String> {
        u.expression
            .trim_start_matches("SET ")
            .split(", ")
            .map(|s| s.split(" = ").next().unwrap().to_string())
            .collect()
    }

    fn existing(pairs: &[(&str, &str)]) -> HashMap<String, AttributeValue> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), attr_s(v)))
            .collect()
    }

    #[test]
    fn linked_member_keeps_email_status_name_role_and_invited_by() {
        let rec = existing(&[
            ("email", "sam@example.com"),
            ("status", "active"),
            ("name", "Sam"),
            ("role", "admin"),
            ("invited_by", "USER#someone"),
            ("gsi2pk", "EMAIL#sam@example.com"),
        ]);
        let u = github_signin_update(Some(&rec), &profile(""), "TEAM#t1", "member", "now");
        let fields = sets(&u);
        for kept in ["email", "gsi2pk", "gsi2sk", "#n", "#r", "#st", "invited_by"] {
            assert!(
                !fields.contains(&kept.to_string()),
                "{kept} must not be written: {fields:?}"
            );
        }
        for set in [
            "github_id",
            "github_login",
            "gsi1pk",
            "gsi1sk",
            "avatar_url",
            "updated_at",
            "last_login_at",
        ] {
            assert!(
                fields.contains(&set.to_string()),
                "{set} missing: {fields:?}"
            );
        }
        assert_eq!(u.values[":g1pk"], attr_s("GHUSER#4242"));
        assert_eq!(u.values[":gid"], AttributeValue::N("4242".into()));
        assert!(u.names.is_none());

        // Even when GitHub has a (different) email, the member's stays.
        let u = github_signin_update(
            Some(&rec),
            &profile("other@example.com"),
            "TEAM#t1",
            "member",
            "now",
        );
        assert!(!sets(&u).contains(&"email".to_string()));
    }

    #[test]
    fn github_only_record_gains_email_when_github_shares_one() {
        let rec = existing(&[("email", ""), ("github_login", "sam-dev")]);
        let u = github_signin_update(
            Some(&rec),
            &profile("Sam+x@Example.com"),
            "TEAM#t1",
            "member",
            "now",
        );
        let fields = sets(&u);
        assert!(fields.contains(&"email".to_string()));
        assert_eq!(u.values[":g2pk"], attr_s("EMAIL#sam@example.com"));
        assert!(
            fields.contains(&"#n".to_string()),
            "name filled when missing"
        );
        assert!(
            !fields.contains(&"#r".to_string()),
            "role untouched on existing"
        );
    }

    #[test]
    fn empty_github_email_never_writes_an_empty_email_index_key() {
        let u = github_signin_update(None, &profile(""), "TEAM#t1", "owner", "now");
        let fields = sets(&u);
        assert!(!fields.contains(&"gsi2pk".to_string()));
        assert!(!fields.contains(&"email".to_string()));
        // A new record gets its role and status.
        assert!(fields.contains(&"#r".to_string()) && fields.contains(&"#st".to_string()));
        assert_eq!(u.values[":role"], attr_s("owner"));
        assert_eq!(u.values[":active"], attr_s("active"));
    }

    #[test]
    fn expression_placeholders_all_have_values() {
        for (rec, email) in [
            (None, "a@example.com"),
            (Some(existing(&[("email", "")])), ""),
        ] {
            let u = github_signin_update(rec.as_ref(), &profile(email), "TEAM#t1", "member", "now");
            for token in u
                .expression
                .split(|c: char| !(c.is_alphanumeric() || c == ':' || c == '#' || c == '_'))
            {
                if token.starts_with(':') {
                    assert!(u.values.contains_key(token), "{token} has no value");
                }
                if token.starts_with('#') {
                    assert!(
                        u.names.as_ref().is_some_and(|n| n.contains_key(token)),
                        "{token} has no name"
                    );
                }
            }
            for key in u.values.keys() {
                assert!(
                    u.expression.contains(key.as_str()),
                    "{key} unused (DynamoDB rejects it)"
                );
            }
        }
    }
}

#[cfg(test)]
mod first_sign_in_tests {

    #[test]
    fn a_carried_over_code_never_counts_as_the_second_factor() {
        // A password and any six digits must not make a session that passed
        // two-factor: the handler finishes as a plain password sign-in.
        let src = include_str!("auth.rs");
        let start = src.find("pub async fn login_carry_over_code").unwrap();
        let end = start + src[start..].find("\n}\n").unwrap();
        let body = &src[start..end];
        // Never counted as the second factor.
        assert!(body.contains("finish_password_login(&state, &email, &auth_result, false)"));
        assert!(!body.contains("auth_result, true"));
    }

    use super::*;

    fn rec(
        pk: &str,
        sk: &str,
        role: &str,
        status: Option<&str>,
        sent: Option<&str>,
    ) -> HashMap<String, AttributeValue> {
        let mut m = HashMap::from([
            ("pk".to_string(), attr_s(pk)),
            ("sk".to_string(), attr_s(sk)),
            ("role".to_string(), attr_s(role)),
        ]);
        if let Some(s) = status {
            m.insert("status".into(), attr_s(s));
        }
        if let Some(t) = sent {
            m.insert("updated_at".into(), attr_s(t));
        }
        m
    }

    fn at(t: &str) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339(t).unwrap().into()
    }

    #[test]
    fn an_invited_email_gets_no_personal_team() {
        let now = at("2026-10-22T00:00:00Z");
        // Nobody knows this email: a personal team, as always.
        assert!(needs_personal_team(&[], now));
        // A live invite: they land on the inviting team instead.
        let invite = rec(
            "TEAM#co",
            "USER#invite_1",
            "member",
            Some("invited"),
            Some("2026-10-20T00:00:00Z"),
        );
        assert!(!needs_personal_team(&[invite], now));
        // Already a member somewhere (e.g. linked through GitHub).
        let member = rec("TEAM#co", "USER#123", "member", None, None);
        assert!(!needs_personal_team(&[member], now));
    }

    #[test]
    fn an_expired_invite_still_gets_a_personal_team() {
        let now = at("2026-10-22T00:00:00Z");
        let old = rec(
            "TEAM#co",
            "USER#invite_1",
            "member",
            Some("invited"),
            Some("2026-07-01T00:00:00Z"),
        );
        assert!(needs_personal_team(&[old], now));
    }

    #[test]
    fn a_first_sign_in_lands_on_the_team_whose_invite_it_accepted() {
        let sub = "abc";
        let invite = rec("TEAM#co", "USER#invite_1", "member", Some("invited"), None);
        // Before: only the invite, so nothing to land on and a personal team was made.
        assert!(
            select_session_team(&landing_records(std::slice::from_ref(&invite), vec![]), sub)
                .is_none()
        );
        let accepted = rec("TEAM#co", "USER#abc", "member", Some("active"), None);
        let pool = landing_records(&[invite], vec![accepted]);
        assert_eq!(pool.len(), 1, "the invite itself is never a landing record");
        let chosen = select_session_team(&pool, sub).unwrap();
        assert_eq!(
            chosen.get("pk").and_then(|v| v.as_s().ok()).unwrap(),
            "TEAM#co"
        );
    }
}

#[cfg(test)]
mod forgot_tests {
    use super::*;

    fn now() -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-11-04T12:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc)
    }

    fn member(email: &str, sent: &[&str]) -> HashMap<String, AttributeValue> {
        let mut m = HashMap::new();
        m.insert("pk".into(), AttributeValue::S("TEAM#acme".into()));
        m.insert("sk".into(), AttributeValue::S("USER#u1".into()));
        m.insert("email".into(), AttributeValue::S(email.into()));
        m.insert("status".into(), AttributeValue::S("active".into()));
        if !sent.is_empty() {
            m.insert(
                "setup_email_log".into(),
                AttributeValue::L(
                    sent.iter()
                        .map(|t| AttributeValue::S(t.to_string()))
                        .collect(),
                ),
            );
        }
        m
    }

    fn joined() -> Join {
        Join::Member {
            team_id: "TEAM#acme".into(),
            user_id: "USER#u1".into(),
        }
    }

    #[test]
    fn a_member_with_no_account_here_gets_the_set_up_email() {
        let m = member("jo@acme.dev", &[]);
        let case = plan_forgot(false, &joined(), Some(&m), now());
        assert_eq!(
            case,
            Forgot::SetUp {
                team_id: "TEAM#acme".into(),
                sk: "USER#u1".into()
            }
        );
        assert!(case.sends());
    }

    #[test]
    fn a_set_up_email_waits_an_hour_even_from_the_sign_in_page() {
        let m = member("jo@acme.dev", &["2026-11-04T11:30:00Z"]);
        let case = plan_forgot(false, &joined(), Some(&m), now());
        assert_eq!(case, Forgot::SetUpRecent);
        assert!(!case.sends());
        let m = member("jo@acme.dev", &["2026-11-04T10:30:00Z"]);
        assert!(plan_forgot(false, &joined(), Some(&m), now()).sends());
    }

    #[test]
    fn an_email_not_on_the_install_sends_nothing() {
        for join in [Join::Refused, Join::Domain, Join::Listed, Join::FirstAdmin] {
            let case = plan_forgot(false, &join, None, now());
            assert_eq!(case, Forgot::NoAccount, "{join:?}");
            assert!(!case.sends());
        }
    }

    #[test]
    fn an_account_here_gets_a_reset_code_whatever_the_team_says() {
        let m = member("jo@acme.dev", &[]);
        for join in [joined(), Join::Refused, Join::Invite] {
            assert_eq!(plan_forgot(true, &join, Some(&m), now()), Forgot::ResetCode);
        }
    }

    #[test]
    fn an_invite_points_at_the_invite_email_and_sends_nothing() {
        let case = plan_forgot(false, &Join::Invite, None, now());
        assert_eq!(case, Forgot::Invited);
        assert!(!case.sends());
    }

    #[test]
    fn a_member_record_with_no_email_is_no_account() {
        let m = member("", &[]);
        assert_eq!(
            plan_forgot(false, &joined(), Some(&m), now()),
            Forgot::NoAccount
        );
    }

    /// Status, headers and body bytes of an answer, and how long it took.
    async fn taken(
        started: tokio::time::Instant,
        r: Response,
    ) -> (
        StatusCode,
        Vec<(String, Vec<u8>)>,
        Vec<u8>,
        std::time::Duration,
    ) {
        let took = started.elapsed();
        let status = r.status();
        let mut headers: Vec<(String, Vec<u8>)> = r
            .headers()
            .iter()
            .map(|(k, v)| (k.to_string(), v.as_bytes().to_vec()))
            .collect();
        headers.sort();
        let body = axum::body::to_bytes(r.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec();
        (status, headers, body, took)
    }

    /// Has an account, on the team without one, invited, not on the install: each case's work
    /// takes its own time (the slowest past the floor), and every answer is the same bytes,
    /// no sooner than the floor.
    #[tokio::test]
    async fn every_case_gets_the_same_answer_at_the_same_time() {
        let floor = std::time::Duration::from_millis(150);
        let cases = [
            (Forgot::ResetCode, 60),
            (
                Forgot::SetUp {
                    team_id: "TEAM#acme".into(),
                    sk: "USER#u1".into(),
                },
                400,
            ),
            (Forgot::Invited, 5),
            (Forgot::NoAccount, 0),
        ];
        let mut answers = Vec::new();
        for (case, ms) in cases {
            let started = tokio::time::Instant::now();
            let work = async move {
                tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                case
            };
            answers.push(taken(started, answer_evenly(started, floor, work).await).await);
        }
        let (status, headers, body, _) = &answers[0];
        assert_eq!(*status, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(body).unwrap(),
            serde_json::json!({ "status": "sent", "message": FORGOT_SENT })
        );
        for (s, h, b, took) in &answers {
            assert_eq!(s, status);
            assert_eq!(h, headers);
            assert_eq!(b, body);
            assert!(*took >= floor, "{took:?}");
            // The slow send carries on after the answer instead of holding it back.
            assert!(
                *took < floor + std::time::Duration::from_millis(150),
                "{took:?}"
            );
        }
    }

    #[test]
    fn the_answer_names_no_email_and_no_case() {
        let s = FORGOT_SENT.to_lowercase();
        for word in ["account here", "invite", "no account", "@"] {
            assert!(!s.contains(word), "{word}");
        }
    }

    #[tokio::test]
    async fn self_hosted_sign_up_answers_alike_and_on_time() {
        let started = tokio::time::Instant::now();
        let (status, headers, body, took) = taken(started, one_signup_answer(started).await).await;
        assert!(took >= FORGOT_ANSWER_AFTER);
        let (s2, h2, b2, _) = taken(started, signup_answer()).await;
        assert_eq!((status, headers, body), (s2, h2, b2));
    }

    #[test]
    fn passwords_are_checked_before_anyone_is_looked_up() {
        assert!(password_fits("Acme2026x!"));
        assert!(password_fits("Acme 2026x"));
        for p in [
            "acme2026x!",
            "ACME2026X!",
            "AcmeAcmeX!",
            "Ac2!",
            "Acme2026x",
            " Acme2026x ",
        ] {
            assert!(!password_fits(p), "{p}");
        }
    }

    #[test]
    fn the_per_email_counter_holds_no_address() {
        let k = email_key("jo@acme.dev");
        assert_eq!(k.len(), 32);
        assert!(!k.contains("acme"));
        assert_eq!(k, email_key("jo@acme.dev"));
        assert_ne!(k, email_key("al@acme.dev"));
    }

    #[test]
    fn reset_codes_come_from_cognito_or_the_pools_own_address() {
        assert_eq!(
            cognito_sender(Some("COGNITO_DEFAULT"), None, None).as_deref(),
            Some("no-reply@verificationemail.com")
        );
        assert_eq!(
            cognito_sender(None, None, None).as_deref(),
            Some(COGNITO_DEFAULT_SENDER)
        );
        assert_eq!(
            cognito_sender(
                Some("DEVELOPER"),
                Some("Acme CoderHelm <noreply@acme.dev>"),
                Some("arn:aws:ses:us-east-1:111122223333:identity/acme.dev")
            )
            .as_deref(),
            Some("noreply@acme.dev")
        );
        assert_eq!(
            cognito_sender(
                Some("DEVELOPER"),
                None,
                Some("arn:aws:ses:us-east-1:111122223333:identity/coderhelm@acme.dev")
            )
            .as_deref(),
            Some("coderhelm@acme.dev")
        );
        assert_eq!(
            cognito_sender(
                Some("DEVELOPER"),
                None,
                Some("arn:aws:ses:us-east-1:111122223333:identity/acme.dev")
            ),
            None
        );
    }

    #[test]
    fn from_lines_give_their_address() {
        assert_eq!(
            address_of("noreply@acme.dev").as_deref(),
            Some("noreply@acme.dev")
        );
        assert_eq!(
            address_of("Acme <NoReply@Acme.dev>").as_deref(),
            Some("noreply@acme.dev")
        );
        assert_eq!(address_of("acme.dev"), None);
        assert_eq!(address_of(""), None);
    }
}

#[cfg(test)]
mod github_link_tests {
    use super::{cognito_base, link_outcome, pick_github_email};

    #[test]
    fn cognito_prefix_domains_use_the_pools_region() {
        assert_eq!(
            cognito_base("auth.acme.dev", "eu-west-1"),
            "https://auth.acme.dev"
        );
        assert_eq!(
            cognito_base("coderhelm", "eu-west-1"),
            "https://coderhelm.auth.eu-west-1.amazoncognito.com"
        );
        assert_eq!(
            cognito_base("coderhelm", ""),
            "https://coderhelm.auth.us-east-1.amazoncognito.com"
        );
    }
    use serde_json::json;

    #[test]
    fn a_private_github_email_is_read_from_the_verified_list() {
        let public = json!({"email": "ada@acme.com"});
        assert_eq!(
            pick_github_email(&public, &serde_json::Value::Null),
            "ada@acme.com"
        );
        let private = json!({"email": null});
        let emails = json!([
            {"email": "old@acme.com", "verified": false, "primary": false},
            {"email": "ada@users.noreply.github.com", "verified": true, "primary": false},
            {"email": "ada@acme.com", "verified": true, "primary": true},
        ]);
        assert_eq!(pick_github_email(&private, &emails), "ada@acme.com");
        let no_primary = json!([{"email": "x@acme.com", "verified": true, "primary": false}]);
        assert_eq!(pick_github_email(&private, &no_primary), "x@acme.com");
        let unverified = json!([{"email": "x@acme.com", "verified": false, "primary": true}]);
        assert_eq!(pick_github_email(&private, &unverified), "");
        assert_eq!(pick_github_email(&private, &serde_json::Value::Null), "");
    }

    #[test]
    fn connecting_github_says_what_linking_did() {
        assert_eq!(link_outcome(true, 0, 0), "none_visible");
        assert_eq!(link_outcome(false, 2, 0), "not_admin");
        assert_eq!(link_outcome(true, 2, 0), "owned_elsewhere");
        assert_eq!(link_outcome(true, 2, 1), "linked");
    }

    #[test]
    fn a_reader_joins_only_where_the_team_lets_readers_in() {
        assert!(crate::routes::auth::may_join_as_reader(true, true));
        assert!(!crate::routes::auth::may_join_as_reader(false, true));
        assert!(!crate::routes::auth::may_join_as_reader(true, false));
    }
}

#[cfg(test)]
mod unconfirmed_tests {
    use super::*;
    use crate::routes::users::PoolUser;

    #[test]
    fn a_copied_over_member_with_an_unconfirmed_sign_up_gets_the_set_up_email() {
        // The failure: they signed up but the code never reached them, so
        // forgot-password asked Cognito for a reset code it can't send (no
        // verified email) and nothing went out.
        let mut item = HashMap::new();
        item.insert("email".to_string(), attr_s("person@acme.test"));
        item.insert("sk".to_string(), attr_s("USER#copied"));
        let join = Join::Member {
            team_id: "TEAM#t".into(),
            user_id: "USER#copied".into(),
        };
        let now = chrono::Utc::now();
        assert_eq!(
            plan_forgot(PoolUser::Unconfirmed.has_account(), &join, Some(&item), now),
            Forgot::SetUp {
                team_id: "TEAM#t".into(),
                sk: "USER#copied".into(),
            }
        );
        // A working account still gets a reset code.
        assert_eq!(
            plan_forgot(PoolUser::Account.has_account(), &join, Some(&item), now),
            Forgot::ResetCode
        );
    }

    #[test]
    fn signing_up_again_replaces_an_unconfirmed_sign_up_only() {
        // Replaced, so the password chosen now is the one that works after
        // the code; their record is found by email, never duplicated.
        assert_eq!(sign_up_again(PoolUser::Unconfirmed), SignUpAgain::Replace);
        assert_eq!(sign_up_again(PoolUser::Account), SignUpAgain::Nothing);
    }
}

#[cfg(test)]
mod landing_tests {
    use super::*;

    type Item = HashMap<String, AttributeValue>;

    fn rec(pk: &str, sk: &str, email: &str, role: &str, github_id: Option<&str>) -> Item {
        let mut i = HashMap::new();
        i.insert("pk".to_string(), attr_s(pk));
        i.insert("sk".to_string(), attr_s(sk));
        i.insert("email".to_string(), attr_s(email));
        i.insert("role".to_string(), attr_s(role));
        i.insert("status".to_string(), attr_s("active"));
        if let Some(g) = github_id {
            i.insert("github_id".to_string(), AttributeValue::N(g.to_string()));
        }
        i
    }

    fn sk(i: &Option<Item>) -> String {
        i.as_ref()
            .and_then(|i| i.get("sk"))
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    }

    const ORG: &str = "TEAM#org";

    #[test]
    fn a_github_only_copy_beside_their_email_record_is_folded_into_it() {
        // The failure: a person copied from the hosted CoderHelm with two
        // records on the team, one by email (their sign-in, role and history)
        // and one with only their GitHub id. A GitHub sign-in landed on the
        // GitHub-only one, and wrote their email onto it, so the team held
        // them twice by email and a password sign-in could land on either.
        let gh_only = rec(ORG, "USER#4242", "", "member", Some("4242"));
        let by_email = rec(ORG, "USER#hosted-sub", "pat@acme.test", "admin", None);
        let l = github_landing(
            std::slice::from_ref(&gh_only),
            std::slice::from_ref(&by_email),
            "4242",
            true,
            Some(ORG),
        );
        assert_eq!(sk(&l.record), "USER#hosted-sub");
        assert_eq!(sk(&l.fold), "USER#4242");
        assert!(!l.email_taken);
    }

    #[test]
    fn a_github_only_record_alone_is_where_they_land() {
        let gh_only = rec(ORG, "USER#4242", "", "member", Some("4242"));
        let l = github_landing(std::slice::from_ref(&gh_only), &[], "4242", true, Some(ORG));
        assert_eq!(sk(&l.record), "USER#4242");
        assert_eq!(l.fold, None);
        assert!(!l.email_taken);
    }

    #[test]
    fn an_email_record_with_another_github_account_is_not_folded_and_its_email_not_copied() {
        let gh_only = rec(ORG, "USER#4242", "", "member", Some("4242"));
        let by_email = rec(
            ORG,
            "USER#hosted-sub",
            "pat@acme.test",
            "admin",
            Some("777"),
        );
        let l = github_landing(
            std::slice::from_ref(&gh_only),
            std::slice::from_ref(&by_email),
            "4242",
            true,
            Some(ORG),
        );
        assert_eq!(sk(&l.record), "USER#4242");
        assert_eq!(l.fold, None);
        // Their email stays on the record that has it: never two by email.
        assert!(l.email_taken);
    }

    #[test]
    fn a_github_record_on_another_team_never_hides_the_organization_one() {
        // The failure: the GitHub id lookup took one record at random
        // (limit 1). On an install with a record left on another team, a
        // GitHub-only member could be sent away as not invited.
        let elsewhere = rec("TEAM#old", "USER#4242", "", "owner", Some("4242"));
        let mine = rec(ORG, "USER#4242", "", "member", Some("4242"));
        let l = github_landing(&[elsewhere, mine], &[], "4242", true, Some(ORG));
        assert_eq!(
            l.record
                .as_ref()
                .and_then(|i| i.get("pk"))
                .and_then(|v| v.as_s().ok())
                .map(String::as_str),
            Some(ORG)
        );
    }

    #[test]
    fn hosted_github_sign_in_prefers_the_team_they_were_added_to() {
        let own = rec("TEAM#mine", "USER#4242", "", "owner", Some("4242"));
        let added = rec("TEAM#theirs", "USER#4242", "", "member", Some("4242"));
        let l = github_landing(&[own, added], &[], "4242", false, None);
        assert_eq!(
            l.record
                .as_ref()
                .and_then(|i| i.get("pk"))
                .and_then(|v| v.as_s().ok())
                .map(String::as_str),
            Some("TEAM#theirs")
        );
        assert_eq!(l.fold, None);
    }

    #[test]
    fn a_fold_keeps_the_higher_built_in_role() {
        assert_eq!(folded_role("member", "admin"), "admin");
        assert_eq!(folded_role("admin", "member"), "admin");
        assert_eq!(folded_role("owner", "admin"), "owner");
        assert_eq!(folded_role("role_custom", "member"), "role_custom");
    }

    #[test]
    fn a_password_sign_in_with_no_sign_in_here_is_named_in_the_log() {
        // The failure: every refusal but a wrong password logged "service
        // error", so 21 failed sign-ins in two weeks had no cause.
        let r = login_refusal(
            "ServiceError { source: UserNotFoundException { message: \"User does not exist.\" } }",
        );
        assert_eq!(r, LoginRefusal::NoSignIn);
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            login_refusal("NotAuthorizedException").status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            login_refusal("UserNotConfirmedException").status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            login_refusal("UserLambdaValidationException: PreSignUp failed"),
            LoginRefusal::Other("UserLambdaValidationException")
        );
        assert_eq!(login_refusal("timeout"), LoginRefusal::Other("unknown"));
    }

    #[test]
    fn a_copied_invite_gets_its_invite_again_from_forgot_password() {
        // The failure: forgot-password sent nothing to an invite ("their
        // invite email has the link"), but a copied invite's only email
        // links to the hosted CoderHelm, which no longer lets them in.
        let mut inv = rec(ORG, "USER#invite_1", "new@acme.test", "admin", None);
        inv.insert("status".to_string(), attr_s("invited"));
        let now = chrono::Utc::now();
        assert_eq!(
            plan_forgot(false, &Join::Invite, Some(&inv), now),
            Forgot::SetUp {
                team_id: ORG.into(),
                sk: "USER#invite_1".into()
            }
        );
        // An invite made here keeps pointing at its own email.
        assert_eq!(
            plan_forgot(false, &Join::Invite, None, now),
            Forgot::Invited
        );
    }
}
