//! Connecting a machine: OAuth device consent (RFC 8628's shape), so the
//! runner never listens on a port.
//!
//! 1. The runner asks for a code: `POST /api/runner/enrol/start` with the
//!    machine's name and OS user. The answer has a secret `device_code`
//!    (kept by the runner), a `verification_uri_complete` to open in the
//!    browser, and a 4-digit `match_code` the terminal prints.
//! 2. The person, already signed in to CoderHelm, sees the consent page:
//!    the machine, the OS user and the same 4 digits. Allow binds a grant
//!    with scope [`crate::SCOPE`] to this person, this team and this device.
//!    A person with no linked GitHub login can't allow it
//!    ([`crate::ErrorCode::NoGithubLink`]).
//! 3. The runner polls `POST /api/runner/enrol/token` with the device code
//!    every `interval_secs` until it gets [`Tokens`].
//!
//! The access token is short (15 minutes). The refresh token lasts 7 days
//! from its last use, is replaced on every use, and a replaced one used
//! again removes the machine (as MCP grants do).

use serde::{Deserialize, Serialize};

use crate::Os;

/// Access tokens for a runner last this long.
pub const ACCESS_SECS: u64 = 15 * 60;
/// Refresh tokens last this long from their last use.
pub const REFRESH_DAYS: i64 = 7;
/// A device code waits this long for the person.
pub const CODE_SECS: i64 = 10 * 60;
/// The runner polls the token route no faster than this.
pub const POLL_INTERVAL_SECS: u64 = 5;

/// `POST /api/runner/enrol/start`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct EnrolStart {
    /// The machine's name as its owner knows it ("Priya's MacBook").
    pub machine_name: String,
    /// The OS user the runner runs as.
    pub os_user: String,
    pub os: Os,
    /// `arm64` or `x86_64`.
    pub arch: String,
    pub runner_version: String,
    /// The server address the runner was set up with (for self-hosted
    /// installs; shown on the consent page).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub server: String,
}

/// The answer to [`EnrolStart`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct EnrolStarted {
    /// Secret: only the runner holds it, and swaps it for tokens.
    pub device_code: String,
    /// The consent request's id (in the link; not a secret).
    pub request_id: String,
    /// Four digits the terminal prints and the consent page shows.
    pub match_code: String,
    /// The consent page.
    pub verification_uri: String,
    /// The consent page for this request.
    pub verification_uri_complete: String,
    pub interval_secs: u64,
    pub expires_in_secs: u64,
}

/// `POST /api/runner/enrol/token`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct EnrolToken {
    pub device_code: String,
}

/// `POST /api/runner/token/refresh`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Refresh {
    pub device_id: String,
    pub refresh_token: String,
}

/// A runner's tokens, from [`EnrolToken`] once allowed, or from [`Refresh`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
// Another `Tokens` counts what a run used: in the API's document each needs
// a name of its own.
#[cfg_attr(feature = "openapi", schema(as = SignInTokens))]
pub struct Tokens {
    /// A bearer token for the runner routes.
    pub access_token: String,
    pub expires_in: u64,
    /// Kept in the OS keychain; replaced on every refresh.
    pub refresh_token: String,
    pub device_id: String,
    pub team_id: String,
    pub team_name: String,
    /// The person's name, as the terminal greets them.
    pub person_name: String,
    /// Who that is, so the machine knows the same person later.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub person_id: String,
    /// Always [`crate::SCOPE`].
    pub scope: String,
}

/// What the consent page shows (`GET /api/local-runs/enrol/{request_id}`,
/// with the person's signed-in session).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ConsentView {
    pub request_id: String,
    pub machine_name: String,
    pub os_user: String,
    pub os: Os,
    pub match_code: String,
    pub team_name: String,
    /// The person has a linked GitHub login (needed to allow).
    pub github_linked: bool,
    /// Local runs are on for the team (the feature flag and the policy).
    pub local_runs_on: bool,
    /// `pending`, `allowed`, `denied` or `expired`.
    pub state: String,
    pub expires_at: String,
}

/// The person's answer on the consent page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ConsentAnswer {
    pub allow: bool,
}
