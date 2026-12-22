use crate::models::Claims;
use jsonwebtoken::{decode, encode, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};

/// How a session signed in, carried in the session token beside its claims:
/// whether the sign-in passed a second factor, and the way in (`password`,
/// `google` or `github`). A token from before this existed reads as no second
/// factor, so a required second factor reaches old sessions too.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct SignInProof {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub mfa: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub via: Option<String>,
    /// An Okta sign-in: the Okta subject it was for. A session lasts only
    /// while that is still the member's linked subject.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub okta_sub: Option<String>,
    /// A sign-in through a team's own Microsoft Entra tenant
    /// (routes::entra_sso): `<tid>/<oid>`. A session lasts only while that
    /// is still the member's linked identity under the live setup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entra: Option<String>,
    /// When the person signed in, in seconds. Every re-issue of the session
    /// (sliding refresh, switching team, ending other sessions, a second
    /// factor, connecting GitHub, stream tokens) carries it unchanged, so the
    /// single sign-on cut-off is held against the sign-in, never against a
    /// token minted later. A token from before this reads its `iat` here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_time: Option<u64>,
}

impl SignInProof {
    pub fn new(mfa: bool, via: &str) -> Self {
        Self {
            mfa,
            via: Some(via.to_string()),
            okta_sub: None,
            entra: None,
            auth_time: None,
        }
    }

    /// The same, carrying the sign-in time of the session it re-issues.
    pub fn with_auth_time(mut self, auth_time: Option<u64>) -> Self {
        self.auth_time = auth_time;
        self
    }

    /// When the sign-in happened: its recorded time, else `iat` (the token
    /// can't be older than that), never later than `iat`.
    pub fn signed_in_at(&self, iat: u64) -> u64 {
        self.auth_time.map_or(iat, |a| a.min(iat))
    }

    /// The same, signed in at `now` when it carries no sign-in time yet.
    fn stamped(&self, now: u64) -> Self {
        let mut p = self.clone();
        p.auth_time.get_or_insert(now);
        p
    }

    /// The same, recording the team tenant identity the sign-in was for.
    pub fn with_entra(mut self, entra: Option<String>) -> Self {
        self.entra = entra.filter(|s| !s.is_empty());
        self
    }

    /// The same, recording the Okta subject the sign-in was for.
    pub fn with_okta_sub(mut self, okta_sub: Option<String>) -> Self {
        self.okta_sub = okta_sub.filter(|s| !s.is_empty());
        self
    }
}

/// A session token: the claims and the sign-in proof, flattened into one.
#[derive(Serialize)]
struct SessionToken<'a> {
    #[serde(flatten)]
    claims: &'a Claims,
    #[serde(flatten)]
    proof: &'a SignInProof,
}

/// A plain session token with no sign-in proof (tests only: the dashboard
/// signs people in through the session code, and streams use
/// [`create_scoped_token`]).
#[cfg(test)]
pub fn create_token(
    user_id: &str,
    team_id: &str,
    email: &str,
    role: &str,
    github_login: Option<&str>,
    secret: &str,
    ttl_secs: u64,
) -> Result<String, jsonwebtoken::errors::Error> {
    create_session_token(
        user_id,
        team_id,
        email,
        role,
        github_login,
        &SignInProof::default(),
        secret,
        ttl_secs,
    )
}

/// A session token that records how the person signed in.
#[allow(clippy::too_many_arguments)]
pub fn create_session_token(
    user_id: &str,
    team_id: &str,
    email: &str,
    role: &str,
    github_login: Option<&str>,
    proof: &SignInProof,
    secret: &str,
    ttl_secs: u64,
) -> Result<String, jsonwebtoken::errors::Error> {
    let now = chrono::Utc::now().timestamp() as u64;
    let claims = Claims {
        sub: user_id.to_string(),
        team_id: team_id.to_string(),
        email: email.to_string(),
        role: role.to_string(),
        github_login: github_login.map(|s| s.to_string()),
        aud: "coderhelm-dashboard".to_string(),
        iat: now,
        exp: now + ttl_secs,
        support_view: None,
        custom: None,
        api_key: None,
        held: false,
        via_okta: false,
        okta_sub: None,
        entra: None,
    };
    encode(
        &Header::default(),
        &SessionToken {
            claims: &claims,
            proof: &proof.stamped(now),
        },
        &EncodingKey::from_secret(secret.as_bytes()),
    )
}

/// The sign-in proof of a session token. Call it only on a token
/// [`validate_token`] accepted; anything unreadable is no proof.
pub fn read_proof(token: &str, secret: &str) -> SignInProof {
    let mut validation = Validation::default();
    validation.set_audience(&["coderhelm-dashboard"]);
    proof_of(token, secret, &validation)
}

/// A token's proof beside its `iat`: a token from before sign-in times were
/// recorded reads its `iat` as its sign-in time.
#[derive(Deserialize)]
struct ProofAndIat {
    #[serde(flatten)]
    proof: SignInProof,
    #[serde(default)]
    iat: u64,
}

fn proof_of(token: &str, secret: &str, validation: &Validation) -> SignInProof {
    decode::<ProofAndIat>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        validation,
    )
    .map(|t| {
        let ProofAndIat { mut proof, iat } = t.claims;
        if iat > 0 {
            proof.auth_time = Some(proof.signed_in_at(iat));
        }
        proof
    })
    .unwrap_or_default()
}

/// Audience of the short token between a Google or GitHub sign-in and its
/// second step: accepted only by `POST /auth/2fa/verify`.
pub const SECOND_STEP_AUDIENCE: &str = "coderhelm-2fa";

/// Who is between a federated sign-in and their two-factor code.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct SecondStep {
    pub sub: String,
    pub team_id: String,
    pub email: String,
    pub role: String,
    #[serde(default)]
    pub github_login: Option<String>,
    pub via: String,
    /// An Okta sign-in: the Okta subject, kept for the session it becomes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub okta_sub: Option<String>,
    /// A sign-in through a team's own Microsoft Entra tenant: its
    /// `<tid>/<oid>`, kept for the session it becomes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entra: Option<String>,
    /// This token's id: its wrong codes are counted, and it dies after five.
    #[serde(default)]
    pub jti: String,
    pub aud: String,
    pub iat: u64,
    pub exp: u64,
}

pub fn create_second_step(
    step: &SecondStep,
    secret: &str,
    ttl_secs: u64,
) -> Result<String, jsonwebtoken::errors::Error> {
    let now = chrono::Utc::now().timestamp() as u64;
    let s = SecondStep {
        jti: if step.jti.is_empty() {
            ulid::Ulid::new().to_string()
        } else {
            step.jti.clone()
        },
        aud: SECOND_STEP_AUDIENCE.to_string(),
        iat: now,
        exp: now + ttl_secs,
        ..step.clone()
    };
    encode(
        &Header::default(),
        &s,
        &EncodingKey::from_secret(secret.as_bytes()),
    )
}

pub fn validate_second_step(
    token: &str,
    secret: &str,
) -> Result<SecondStep, jsonwebtoken::errors::Error> {
    let mut validation = Validation::default();
    validation.set_audience(&[SECOND_STEP_AUDIENCE]);
    Ok(decode::<SecondStep>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        &validation,
    )?
    .claims)
}

/// Audience of the brain chat's short-lived stream token: accepted only by
/// `/api/brain/stream`, never as a session or a plan chat token.
pub const BRAIN_AUDIENCE: &str = "coderhelm-brain";

/// Audience of the plan chat's short-lived stream token: accepted only by
/// `/api/plans/chat/stream`, never as a session or a brain token.
pub const PLAN_CHAT_AUDIENCE: &str = "coderhelm-plan-chat";

/// Audience of the run terminal's short-lived stream token: accepted only
/// by `/api/runs/terminal/stream`.
pub const TERMINAL_AUDIENCE: &str = "coderhelm-run-terminal";

/// A short-lived token for `audience` carrying the member's stored role,
/// and how the session that minted it signed in (`proof`), so the rules a
/// session meets are checked again when the token is used.
pub fn create_scoped_token(
    claims: &Claims,
    proof: &SignInProof,
    audience: &str,
    secret: &str,
    ttl_secs: u64,
) -> Result<String, jsonwebtoken::errors::Error> {
    let now = chrono::Utc::now().timestamp() as u64;
    let scoped = Claims {
        sub: claims.sub.clone(),
        team_id: claims.team_id.clone(),
        email: claims.email.clone(),
        role: claims.session_role().to_string(),
        github_login: claims.github_login.clone(),
        aud: audience.to_string(),
        iat: now,
        exp: now + ttl_secs,
        support_view: None,
        custom: None,
        // A scoped token is minted from a signed-in session; it never
        // carries an API key, which only reaches the public routes.
        api_key: None,
        held: false,
        via_okta: false,
        okta_sub: None,
        entra: None,
    };
    encode(
        &Header::default(),
        &SessionToken {
            claims: &scoped,
            proof: &proof.stamped(now),
        },
        &EncodingKey::from_secret(secret.as_bytes()),
    )
}

/// The sign-in proof a scoped token carries (none for one that can't be
/// read for `audience`).
pub fn read_scoped_proof(token: &str, audience: &str, secret: &str) -> SignInProof {
    let mut validation = Validation::default();
    validation.set_audience(&[audience]);
    proof_of(token, secret, &validation)
}

/// A token minted by [`create_scoped_token`] for `audience`.
pub fn validate_scoped_token(
    token: &str,
    audience: &str,
    secret: &str,
) -> Result<Claims, jsonwebtoken::errors::Error> {
    let mut validation = Validation::default();
    validation.set_audience(&[audience]);
    Ok(decode::<Claims>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        &validation,
    )?
    .claims)
}

pub fn validate_token(token: &str, secret: &str) -> Result<Claims, jsonwebtoken::errors::Error> {
    let mut validation = Validation::default();
    validation.set_audience(&["coderhelm-dashboard"]);
    let token_data = decode::<Claims>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        &validation,
    )?;
    Ok(token_data.claims)
}

/// Where the dashboard puts a stream token when the stream goes through the
/// install's own CloudFront. CloudFront signs every request to the streaming
/// function's URL (origin access control, the URL takes only signed calls),
/// and that signature is the request's `Authorization` header, so a token
/// can't travel there.
pub const STREAM_TOKEN_HEADER: &str = "x-coderhelm-stream-token";

/// The short-lived token of a stream request (`/api/plans/chat/stream`,
/// `/api/brain/stream`, `/api/runs/terminal/stream`): [`STREAM_TOKEN_HEADER`], else `Authorization: Bearer`
/// (a stream answered straight from the function URL, as CoderHelm's own
/// deployment does). The token itself is checked by the route.
pub fn stream_token(headers: &axum::http::HeaderMap) -> Option<&str> {
    if let Some(t) = headers
        .get(STREAM_TOKEN_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|t| !t.is_empty())
    {
        return Some(t);
    }
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|t| !t.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stream_token_comes_from_its_header_or_a_bearer_authorization() {
        use axum::http::{HeaderMap, HeaderValue};
        let mut h = HeaderMap::new();
        assert_eq!(stream_token(&h), None);
        h.insert("authorization", HeaderValue::from_static("Bearer abc"));
        assert_eq!(stream_token(&h), Some("abc"));
        // Through CloudFront the Authorization header is CloudFront's own
        // signature: the token is in its header, which wins.
        h.insert(
            "authorization",
            HeaderValue::from_static(
                "AWS4-HMAC-SHA256 Credential=AKIA/20261110/us-east-1/lambda/aws4_request",
            ),
        );
        assert_eq!(stream_token(&h), None);
        h.insert(STREAM_TOKEN_HEADER, HeaderValue::from_static("xyz"));
        assert_eq!(stream_token(&h), Some("xyz"));
        // An empty header doesn't hide a bearer token.
        let mut e = HeaderMap::new();
        e.insert(STREAM_TOKEN_HEADER, HeaderValue::from_static(""));
        e.insert("authorization", HeaderValue::from_static("Bearer abc"));
        assert_eq!(stream_token(&e), Some("abc"));
        e.insert("authorization", HeaderValue::from_static("Bearer "));
        assert_eq!(stream_token(&e), None);
    }

    #[test]
    fn test_roundtrip_jwt() {
        let secret = "test-jwt-secret-at-least-32-chars!";
        let token = create_token(
            "user-1",
            "team-1",
            "user@example.com",
            "owner",
            Some("octocat"),
            secret,
            3600,
        )
        .unwrap();
        let claims = validate_token(&token, secret).unwrap();
        assert_eq!(claims.sub, "user-1");
        assert_eq!(claims.team_id, "team-1");
        assert_eq!(claims.email, "user@example.com");
        assert_eq!(claims.role, "owner");
        assert_eq!(claims.github_login.as_deref(), Some("octocat"));
    }

    #[test]
    fn a_brain_token_is_not_a_session_and_a_session_is_not_a_brain_token() {
        let secret = "test-jwt-secret-at-least-32-chars!";
        let session = create_token("u", "t", "e@x.com", "member", None, secret, 300).unwrap();
        let claims = validate_token(&session, secret).unwrap();
        let brain = create_scoped_token(
            &claims,
            &SignInProof::default(),
            BRAIN_AUDIENCE,
            secret,
            300,
        )
        .unwrap();
        assert!(validate_token(&brain, secret).is_err());
        assert!(validate_scoped_token(&session, BRAIN_AUDIENCE, secret).is_err());
        let back = validate_scoped_token(&brain, BRAIN_AUDIENCE, secret).unwrap();
        assert_eq!((back.sub.as_str(), back.role.as_str()), ("u", "member"));
    }

    #[test]
    fn a_plan_chat_token_opens_only_the_plan_chat_stream() {
        let secret = "test-jwt-secret-at-least-32-chars!";
        let session = create_token("u", "TEAM#a", "e@x.com", "member", None, secret, 300).unwrap();
        let claims = validate_token(&session, secret).unwrap();
        let plan = create_scoped_token(
            &claims,
            &SignInProof::default(),
            PLAN_CHAT_AUDIENCE,
            secret,
            300,
        )
        .unwrap();
        assert!(validate_token(&plan, secret).is_err(), "never a session");
        assert!(validate_scoped_token(&plan, BRAIN_AUDIENCE, secret).is_err());
        assert!(validate_scoped_token(&session, PLAN_CHAT_AUDIENCE, secret).is_err());
        let back = validate_scoped_token(&plan, PLAN_CHAT_AUDIENCE, secret).unwrap();
        assert_eq!(back.team_id, "TEAM#a");
    }

    #[test]
    fn every_re_issue_keeps_the_sign_in_time() {
        let secret = "test-jwt-secret-at-least-32-chars!";
        // A session from an hour ago, re-issued now (any re-mint passes the
        // proof it read): the sign-in time stays an hour ago.
        let hour_ago = chrono::Utc::now().timestamp() as u64 - 3_600;
        let read = SignInProof::new(false, "google").with_auth_time(Some(hour_ago));
        let t = create_session_token("u", "t", "e", "member", None, &read, secret, 300).unwrap();
        let again = read_proof(&t, secret);
        assert_eq!(again.auth_time, Some(hour_ago));
        let claims = validate_token(&t, secret).unwrap();
        assert!(claims.iat > hour_ago);
        assert_eq!(again.signed_in_at(claims.iat), hour_ago);
        let scoped = create_scoped_token(&claims, &again, BRAIN_AUDIENCE, secret, 60).unwrap();
        assert_eq!(
            read_scoped_proof(&scoped, BRAIN_AUDIENCE, secret).auth_time,
            Some(hour_ago)
        );
        // A token with no sign-in time (from before it was recorded) reads
        // its iat, so a re-issue never makes it look newer.
        let old = create_token("u", "t", "e", "member", None, secret, 300).unwrap();
        let old_iat = validate_token(&old, secret).unwrap().iat;
        let mut bare: serde_json::Value = serde_json::from_slice(
            &base64::Engine::decode(
                &base64::engine::general_purpose::URL_SAFE_NO_PAD,
                old.split('.').nth(1).unwrap(),
            )
            .unwrap(),
        )
        .unwrap();
        assert!(bare.as_object_mut().unwrap().remove("auth_time").is_some());
        let unstamped = encode(
            &Header::default(),
            &bare,
            &EncodingKey::from_secret(secret.as_bytes()),
        )
        .unwrap();
        assert_eq!(read_proof(&unstamped, secret).auth_time, Some(old_iat));
    }

    #[test]
    fn a_session_carries_its_sign_in_proof_and_old_tokens_have_none() {
        let secret = "test-jwt-secret-at-least-32-chars!";
        let proof = SignInProof::new(true, "google");
        let t =
            create_session_token("u", "t", "e@x.com", "member", None, &proof, secret, 300).unwrap();
        assert_eq!(validate_token(&t, secret).unwrap().sub, "u");
        let read = read_proof(&t, secret);
        assert_eq!(read.clone().with_auth_time(None), proof);
        assert!(read.auth_time.is_some(), "stamped at the sign-in");
        let old = create_token("u", "t", "e@x.com", "member", None, secret, 300).unwrap();
        assert!(!read_proof(&old, secret).mfa);
        // A proof is read only from a token signed with the secret.
        assert!(!read_proof(&t, "another-secret-of-at-least-32-chars").mfa);
    }

    #[test]
    fn a_second_step_token_is_not_a_session_and_a_session_is_not_one() {
        let secret = "test-jwt-secret-at-least-32-chars!";
        let step = SecondStep {
            sub: "USER#1".into(),
            team_id: "TEAM#a".into(),
            email: "a@x.com".into(),
            role: "member".into(),
            github_login: None,
            via: "github".into(),
            jti: String::new(),
            okta_sub: None,
            entra: None,
            aud: String::new(),
            iat: 0,
            exp: 0,
        };
        let t = create_second_step(&step, secret, 300).unwrap();
        assert!(validate_token(&t, secret).is_err());
        let back = validate_second_step(&t, secret).unwrap();
        assert_eq!(back.sub, "USER#1");
        // Each token gets its own id (wrong codes are counted against it).
        assert_eq!(back.jti.len(), 26);
        let other =
            validate_second_step(&create_second_step(&step, secret, 300).unwrap(), secret).unwrap();
        assert_ne!(back.jti, other.jti);
        let session = create_token("u", "t", "e@x.com", "member", None, secret, 300).unwrap();
        assert!(validate_second_step(&session, secret).is_err());
    }

    #[test]
    fn test_invalid_token_rejected() {
        let result = validate_token("not.a.valid.token", "secret");
        assert!(result.is_err());
    }
}
