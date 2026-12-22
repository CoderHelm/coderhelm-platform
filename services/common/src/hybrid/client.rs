//! The install side of hybrid: its registration with the hosted platform,
//! signed calls to it, and GitHub installation tokens from the hosted broker.
//!
//! The gateway and the worker set the credentials once at start (from the
//! install's secret, [`set_credentials`]); every caller then asks here. When
//! no credentials are set, the install isn't hybrid and nothing here is used.

use std::collections::HashMap;
use std::sync::{Mutex, RwLock};

use serde_json::Value;

use super::{hosted_sig, sign};

/// What an install holds after registering: its id, its registration secret
/// and the key the hosted router signs relayed events with.
#[derive(Clone, PartialEq, Eq)]
pub struct Credentials {
    pub install_id: String,
    pub secret: String,
    pub relay_key: String,
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("install_id", &self.install_id)
            .finish_non_exhaustive()
    }
}

impl Credentials {
    /// From the install's secret fields, when all three are there.
    pub fn from_parts(id: Option<&str>, secret: Option<&str>, relay: Option<&str>) -> Option<Self> {
        let t = |v: Option<&str>| {
            v.map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_string)
        };
        Some(Self {
            install_id: t(id).filter(|i| sign::is_install_id(i))?,
            secret: t(secret)?,
            relay_key: t(relay)?,
        })
    }
}

static CREDS: RwLock<Option<Credentials>> = RwLock::new(None);

pub fn set_credentials(c: Option<Credentials>) {
    if let Ok(mut g) = CREDS.write() {
        *g = c;
    }
}

pub fn credentials() -> Option<Credentials> {
    CREDS.read().ok().and_then(|g| g.clone())
}

/// A failed call to the hosted side, with the reason code the Deliveries
/// page explains.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallError {
    pub status: Option<u16>,
    pub code: String,
    pub message: String,
    /// When the client asks CoderHelm's servers again (epoch seconds), for
    /// an error it holds for an installation ([`token_backoff`]): a call
    /// made sooner gets this same error back and nobody is asked. `None`
    /// for an error nothing holds.
    pub retry_at: Option<i64>,
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({})", self.message, self.code)
    }
}

impl std::error::Error for CallError {}

/// CoderHelm's servers failed to answer for themselves (any status that
/// carries no reason of CoderHelm's own: a gateway that couldn't start its
/// function, an address it no longer routes, a proxy): an outage on
/// CoderHelm's side, not a refusal of this install ([`answer_error`]).
pub const UNAVAILABLE: &str = "broker_unavailable";

impl CallError {
    /// An outage on CoderHelm's side ([`UNAVAILABLE`], or no answer at all):
    /// asking again later works without anyone changing anything.
    pub fn is_outage(&self) -> bool {
        matches!(self.code.as_str(), UNAVAILABLE | UNREACHABLE)
    }

    /// CoderHelm's relay isn't paid for this install ([`RELAY_UNPAID`]):
    /// neither an outage nor a refusal of the work. It is "held": a run
    /// parks on it like an outage, and it is asked again at the refusal's
    /// pace (someone has to set up billing or switch to their own app).
    pub fn is_held(&self) -> bool {
        self.code == RELAY_UNPAID
    }

    /// A run waits on this error at its step instead of ending: an outage,
    /// or the relay held for billing.
    pub fn parks(&self) -> bool {
        self.is_outage() || self.is_held()
    }

    /// Seconds from `now` (epoch) until the client asks again, while it
    /// holds this error. `None` when nothing holds it or the time has come.
    pub fn retry_in(&self, now: i64) -> Option<u64> {
        self.retry_at
            .filter(|at| *at > now)
            .map(|at| (at - now) as u64)
    }
}

/// CoderHelm's relay is paused for this install until its billing is set
/// up (HTTP 402, signed). Sent only to releases that send their version
/// ([`VERSION_HEADER`]) at or above the hosted side's minimum.
pub const RELAY_UNPAID: &str = "relay_unpaid";

/// The header that tells the hosted side which release makes the call, so
/// it knows this install reads [`RELAY_UNPAID`] as held.
pub const VERSION_HEADER: &str = "x-coderhelm-version";

/// What a run says when it waited for the relay as long as an outage may
/// last and goes to a person (the held error's own message).
pub const RELAY_UNPAID_MESSAGE: &str = "This run waited a week for CoderHelm's relay. Set up \
relay billing (Settings, System, Hybrid) or switch to your own GitHub App, then Retry.";

/// The line a run's page shows while it waits on the unpaid relay.
pub const RELAY_UNPAID_WAITING: &str = "Waiting: CoderHelm's relay isn't paid for this install. \
An install admin can set up relay billing in Settings, System, Hybrid, or switch to your own \
GitHub App; the run goes on by itself from where it stopped.";

/// CoderHelm's servers never answered (no connection, a timeout): an outage
/// like [`UNAVAILABLE`].
pub const UNREACHABLE: &str = "broker_unreachable";

/// The error for an answer outside 2xx. Every refusal CoderHelm's handlers
/// make carries a `code` and an `error` sentence. An answer without them
/// came from in front of those handlers (its API gateway answering for a
/// function that failed or for an address it no longer routes, or a proxy),
/// whatever its status: an outage on CoderHelm's side, never a refusal of
/// this install. A bare 404 was once read as a refusal, held for minutes and
/// handed to every caller, and healthy runs ended on it.
pub fn answer_error(status: u16, v: &Value) -> CallError {
    if let Some(code) = v["code"].as_str().filter(|c| !c.is_empty()) {
        if code == RELAY_UNPAID {
            return CallError {
                status: Some(status),
                code: code.to_string(),
                message: RELAY_UNPAID_MESSAGE.to_string(),
                retry_at: None,
            };
        }
        return CallError {
            status: Some(status),
            code: code.to_string(),
            message: v["error"]
                .as_str()
                .unwrap_or("CoderHelm's servers refused the request.")
                .to_string(),
            retry_at: None,
        };
    }
    CallError {
        status: Some(status),
        code: UNAVAILABLE.into(),
        message: format!(
            "CoderHelm's servers failed to answer (HTTP {status}): an outage on CoderHelm's \
             side, not a refusal of this install. CoderHelm asks again by itself."
        ),
        retry_at: None,
    }
}

/// The error for an answer CoderHelm didn't sign (`refused`, from
/// [`check_answer`]). Outside 2xx it came from in front of CoderHelm's
/// handlers, which sign what they answer: an outage, and nothing in it is
/// used either way. A 2xx nobody signed is refused as it is.
fn unsigned_error(status: u16, refused: CallError) -> CallError {
    if (200..300).contains(&status) {
        refused
    } else {
        answer_error(status, &Value::Null)
    }
}

/// A signed request to the hosted platform. `path` starts with `/hybrid/`.
/// How long one call to CoderHelm's servers may take.
pub const CALL_TIMEOUT_SECS: i64 = 8;

/// Whether a call that started at `started` and ended at `ended` (epoch
/// seconds, the wall clock) outlived a frozen instance: far longer than any
/// call can take. A Lambda frozen after its answer went out thaws on its
/// next invocation with every call it left in flight failing (a timeout, a
/// signature now too old); none of that says anything about the broker.
pub fn thawed(started: i64, ended: i64) -> bool {
    ended - started > 3 * CALL_TIMEOUT_SECS
}

pub async fn call(
    http: &reqwest::Client,
    creds: &Credentials,
    method: &str,
    path: &str,
    body: Option<&Value>,
) -> Result<Value, CallError> {
    let bytes = body
        .map(|b| serde_json::to_vec(b).unwrap_or_default())
        .unwrap_or_default();
    let ts = chrono::Utc::now().timestamp();
    let request_id = hosted_sig::new_request_id();
    let sig = sign::sign_request_v2(&creds.secret, ts, &request_id, method, path, &bytes);
    let url = format!("{}{path}", super::hosted_url());
    let m = reqwest::Method::from_bytes(method.as_bytes()).unwrap_or(reqwest::Method::GET);
    let mut req = http
        .request(m, &url)
        .timeout(std::time::Duration::from_secs(CALL_TIMEOUT_SECS as u64))
        .header(sign::INSTALL_HEADER, &creds.install_id)
        .header(sign::TIMESTAMP_HEADER, ts.to_string())
        .header(sign::SIGNATURE_HEADER, sig)
        .header(hosted_sig::REQUEST_ID_HEADER, &request_id)
        .header("user-agent", "coderhelm-selfhost");
    if let Some(v) = crate::release_use::running_version() {
        req = req.header(VERSION_HEADER, v);
    }
    if body.is_some() {
        req = req.header("content-type", "application/json").body(bytes);
    }
    let resp = req.send().await.map_err(|e| CallError {
        status: None,
        code: UNREACHABLE.into(),
        message: format!("CoderHelm's servers didn't answer: {}", e.without_url()),
        retry_at: None,
    })?;
    let status = resp.status().as_u16();
    let headers = resp.headers().clone();
    let raw = resp.bytes().await.unwrap_or_default();
    let signed = check_answer(
        hosted_sig::trusted(),
        &creds.install_id,
        &request_id,
        status,
        method,
        path,
        &headers,
        &raw,
        chrono::Utc::now().timestamp(),
    );
    let v: Value = serde_json::from_slice(&raw).unwrap_or(Value::Null);
    if let Err(e) = signed {
        return Err(unsigned_error(status, e));
    }
    if (200..300).contains(&status) {
        return Ok(v);
    }
    Err(answer_error(status, &v))
}

/// Checks that an answer from CoderHelm's servers carries CoderHelm's
/// signature for this call, once this release pins CoderHelm's keys (until
/// then TLS to the hosted address is the check). `install_id` is empty for
/// the calls made before the install has one (registration, a name lookup).
#[allow(clippy::too_many_arguments)]
pub fn check_answer(
    keys: &hosted_sig::TrustedKeys,
    install_id: &str,
    request_id: &str,
    status: u16,
    method: &str,
    path: &str,
    headers: &reqwest::header::HeaderMap,
    body: &[u8],
    now: i64,
) -> Result<(), CallError> {
    if keys.is_empty() {
        return Ok(());
    }
    let refused = |p: sign::SignatureProblem| {
        tracing::warn!(
            code = p.code(),
            path,
            "hybrid: an answer not signed by CoderHelm was refused"
        );
        CallError {
            status: Some(status),
            code: "not_signed_by_coderhelm".into(),
            message: format!("Refused: not signed by CoderHelm. {}", p.message()),
            retry_at: None,
        }
    };
    let stamp = keys
        .verify(
            headers
                .get(hosted_sig::HOSTED_HEADER)
                .and_then(|v| v.to_str().ok()),
            install_id,
            hosted_sig::RESPONSE_SOURCE,
            &hosted_sig::response_event(status, method, path),
            body,
            now,
        )
        .map_err(refused)?;
    if stamp.delivery_id != request_id {
        return Err(refused(sign::SignatureProblem::Mismatch));
    }
    Ok(())
}

#[derive(Clone)]
struct Cached {
    token: String,
    expires_at: i64,
    grant: TokenGrant,
}

/// What the broker's last token for an installation carries.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TokenGrant {
    /// Permission name to level, as minted.
    pub permissions: std::collections::BTreeMap<String, String>,
    /// Permissions CoderHelm's app carries that the installation hasn't
    /// granted (its owner hasn't accepted them yet).
    pub withheld: Vec<String>,
    /// Whether the broker read the installation's permissions (false: an
    /// older broker, or GitHub couldn't say).
    pub installation_known: bool,
}

impl TokenGrant {
    /// Reads the broker's token answer.
    pub fn from_answer(v: &serde_json::Value) -> Self {
        TokenGrant {
            permissions: crate::hybrid::broker::granted_permissions(v),
            withheld: v["withheld"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|w| w.as_str().map(String::from))
                .collect(),
            installation_known: v["installation_permissions_known"].as_bool() == Some(true),
        }
    }
}

/// The permissions of the broker's current token for an installation, once
/// one was minted.
pub fn token_grant(installation_id: u64) -> Option<TokenGrant> {
    TOKENS.lock().ok().and_then(|g| {
        g.as_ref()
            .and_then(|m| m.get(&installation_id).map(|c| c.grant.clone()))
    })
}

static TOKENS: Mutex<Option<HashMap<u64, Cached>>> = Mutex::new(None);
static BOT_LOGIN: RwLock<Option<String>> = RwLock::new(None);

/// An installation the broker gave no token for: asked again only after
/// `until`, so sweeps over many repositories ask once, not once a repository
/// a tick.
#[derive(Debug, Clone)]
struct Failing {
    error: CallError,
    failures: u32,
    until: i64,
}

static FAILING: Mutex<Option<HashMap<u64, Failing>>> = Mutex::new(None);

/// How long to wait before asking the broker again after `failures` failures
/// in a row: an outage from 30 seconds doubling to 10 minutes, a refusal
/// (which needs someone to change something) from 5 minutes to an hour.
pub fn retry_after_secs(e: &CallError, failures: u32) -> i64 {
    let (first, most) = if e.is_outage() {
        (30, 600)
    } else {
        (300, 3600)
    };
    (first << failures.saturating_sub(1).min(10)).min(most)
}

/// The broker's last refusal for an installation while it is not asked
/// again, with when it will be. None when a token may be asked for now.
pub fn token_backoff(installation_id: u64) -> Option<CallError> {
    token_backoff_at(installation_id, chrono::Utc::now().timestamp())
}

/// [`token_backoff`] at `now` (epoch seconds).
pub fn token_backoff_at(installation_id: u64, now: i64) -> Option<CallError> {
    let f = FAILING
        .lock()
        .ok()?
        .as_ref()?
        .get(&installation_id)
        .cloned()?;
    if now >= f.until {
        return None;
    }
    let at = chrono::DateTime::from_timestamp(f.until, 0)
        .map(|t| t.format("%H:%M UTC").to_string())
        .unwrap_or_default();
    let mut e = f.error;
    e.message = format!("{} CoderHelm asks again at {at}.", e.message.trim_end());
    e.retry_at = Some(f.until);
    Some(e)
}

/// Records the broker's answer for an installation: a failure starts or
/// extends its wait (logged once, when it starts or its reason changes), a
/// token ends it. Returns when the broker is asked again after a failure.
fn note_token_answer(
    installation_id: u64,
    answer: Result<(), &CallError>,
    now: i64,
) -> Option<i64> {
    let Ok(mut g) = FAILING.lock() else {
        return None;
    };
    let all = g.get_or_insert_with(HashMap::new);
    match answer {
        Ok(()) => {
            if let Some(f) = all.remove(&installation_id) {
                tracing::info!(
                    installation_id,
                    failures = f.failures,
                    "hybrid: CoderHelm's broker gives tokens again"
                );
            }
            None
        }
        Err(e) => {
            let prev = all.get(&installation_id);
            let same = prev.is_some_and(|p| p.error.code == e.code);
            let failures = if same {
                prev.map_or(1, |p| p.failures + 1)
            } else {
                1
            };
            let wait = retry_after_secs(e, failures);
            if !same {
                tracing::warn!(
                    installation_id,
                    code = %e.code,
                    status = ?e.status,
                    retry_in_secs = wait,
                    error = %e.message,
                    "hybrid: no GitHub token from CoderHelm's broker; asking again later"
                );
            }
            all.insert(
                installation_id,
                Failing {
                    error: e.clone(),
                    failures,
                    until: now + wait,
                },
            );
            Some(now + wait)
        }
    }
}

/// Forgets an installation's wait, so the next ask goes to the broker (a
/// person re-checking the Status page after fixing the cause).
pub fn forget_token_backoff(installation_id: u64) {
    if let Ok(mut g) = FAILING.lock() {
        if let Some(all) = g.as_mut() {
            all.remove(&installation_id);
        }
    }
}

/// A GitHub installation token from the hosted broker (cached until five
/// minutes before it expires). An error carries when the broker is asked
/// again ([`CallError::retry_at`]): until then every call gets it back.
pub async fn github_token(
    http: &reqwest::Client,
    installation_id: u64,
) -> Result<String, CallError> {
    let now = chrono::Utc::now().timestamp();
    if let Some(known) = cached_or_held(installation_id, now) {
        return known;
    }
    let creds = credentials().ok_or_else(|| CallError {
        status: None,
        code: "broker_not_linked".into(),
        message: "This install isn't registered with CoderHelm's apps.".into(),
        retry_at: None,
    })?;
    let answer = call(
        http,
        &creds,
        "POST",
        "/hybrid/github/token",
        Some(&serde_json::json!({ "installation_id": installation_id })),
    )
    .await;
    take_answer(
        installation_id,
        answer,
        now,
        thawed(now, chrono::Utc::now().timestamp()),
    )
}

/// [`github_token`] at `now`, with the broker's part given: `ask` is called
/// only when no cached token serves and no earlier failure is held, exactly
/// as the hosted call is. The incident suite plays a broker's recorded
/// answers through it on its own clock.
pub async fn github_token_with<F, Fut>(
    installation_id: u64,
    now: i64,
    ask: F,
) -> Result<String, CallError>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<Value, CallError>>,
{
    github_token_timed(installation_id, now, || now, ask).await
}

/// [`github_token_with`], with the clock read again once the broker
/// answered (`ended`): an answer that outlived a frozen instance
/// ([`thawed`]) starts no wait.
pub async fn github_token_timed<F, Fut, E>(
    installation_id: u64,
    now: i64,
    ended: E,
    ask: F,
) -> Result<String, CallError>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<Value, CallError>>,
    E: FnOnce() -> i64,
{
    if let Some(known) = cached_or_held(installation_id, now) {
        return known;
    }
    let answer = ask().await;
    take_answer(installation_id, answer, now, thawed(now, ended()))
}

/// What is known without asking: the cached token while it serves, else the
/// error held for the installation.
fn cached_or_held(installation_id: u64, now: i64) -> Option<Result<String, CallError>> {
    if let Some(c) = TOKENS
        .lock()
        .ok()
        .and_then(|g| g.as_ref().and_then(|m| m.get(&installation_id).cloned()))
    {
        if now < c.expires_at - 300 {
            return Some(Ok(c.token));
        }
    }
    token_backoff_at(installation_id, now).map(Err)
}

/// Reads the broker's answer: a token is cached and ends any wait; a
/// failure starts or extends the wait and carries when it ends. A failure
/// of a call that outlived a frozen instance (`thawed`) starts none: the
/// next call asks the broker again.
fn take_answer(
    installation_id: u64,
    answer: Result<Value, CallError>,
    now: i64,
    thawed: bool,
) -> Result<String, CallError> {
    let answer = answer.and_then(|v| {
        if v["token"].as_str().unwrap_or_default().is_empty() {
            Err(CallError {
                status: None,
                code: "broker_refused".into(),
                message: "The broker answered without a token.".into(),
                retry_at: None,
            })
        } else {
            Ok(v)
        }
    });
    if let (Err(e), true) = (&answer, thawed) {
        tracing::info!(
            installation_id,
            code = %e.code,
            "hybrid: a token call outlived a frozen instance; the broker is asked again on the next call"
        );
        return Err(e.clone());
    }
    let retry_at = note_token_answer(installation_id, answer.as_ref().map(|_| ()), now);
    let v = answer.map_err(|mut e| {
        e.retry_at = retry_at;
        e
    })?;
    let token = v["token"].as_str().unwrap_or_default().to_string();
    let expires_at = v["expires_at"]
        .as_str()
        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        .map(|t| t.timestamp())
        .unwrap_or(now + 3600);
    crate::github_grants::record(installation_id, &v["permissions"]);
    if let Some(login) = v["bot_login"].as_str().filter(|l| !l.is_empty()) {
        if let Ok(mut g) = BOT_LOGIN.write() {
            *g = Some(login.to_string());
        }
    }
    if let Ok(mut g) = TOKENS.lock() {
        g.get_or_insert_with(HashMap::new).insert(
            installation_id,
            Cached {
                token: token.clone(),
                expires_at,
                grant: TokenGrant::from_answer(&v),
            },
        );
    }
    Ok(token)
}

/// The hosted app's bot login (`coderhelm[bot]`), once a token was minted.
pub fn bot_login() -> Option<String> {
    BOT_LOGIN.read().ok().and_then(|g| g.clone())
}

/// Whether GitHub goes through the hosted broker: registered, and no GitHub
/// App key of its own.
pub fn github_via_broker(own_private_key: &str) -> bool {
    own_private_key.trim().is_empty() && credentials().is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_brokers_answer_says_what_the_token_carries_and_lacks() {
        let g = TokenGrant::from_answer(&serde_json::json!({
            "token": "t",
            "permissions": {"contents": "write", "metadata": "read"},
            "withheld": ["vulnerability_alerts"],
            "installation_permissions_known": true,
        }));
        assert_eq!(
            g.permissions.get("contents").map(String::as_str),
            Some("write")
        );
        assert_eq!(g.withheld, vec!["vulnerability_alerts"]);
        assert!(g.installation_known);
        // An older broker says neither.
        let old = TokenGrant::from_answer(&serde_json::json!({"token": "t"}));
        assert!(old.withheld.is_empty() && !old.installation_known);
    }

    /// 11/11: CoderHelm's hosted gateway couldn't start for five and a half
    /// hours, and its API gateway answered every call `502
    /// {"message":"Internal Server Error"}`. That read as "CoderHelm's servers
    /// refused the request (broker_refused)": a refusal of this install. It
    /// is an outage, named as one. Later the same gateway answered a bare
    /// `404` for an address it no longer routed, which was still read as a
    /// refusal: any answer without CoderHelm's own reason is an outage,
    /// whatever its status.
    #[test]
    fn an_answer_without_coderhelms_reason_is_an_outage_whatever_its_status() {
        let gw = serde_json::json!({"message": "Internal Server Error"});
        for status in [500, 502, 503, 504, 429, 404, 403, 401, 400, 301] {
            for body in [
                &gw,
                &serde_json::json!({"message": "Not Found"}),
                &Value::Null,
            ] {
                let e = answer_error(status, body);
                assert_eq!(e.code, UNAVAILABLE, "{status}");
                assert!(e.is_outage());
                assert!(
                    e.message.contains(&format!("HTTP {status}")),
                    "{}",
                    e.message
                );
                assert!(!e.message.contains("refused"), "{}", e.message);
                // An outage waits from 30 seconds, never a refusal's minutes.
                assert_eq!(retry_after_secs(&e, 1), 30, "{status}");
            }
        }
        // CoderHelm's own refusal keeps its code and sentence, whatever the status.
        let own = answer_error(
            403,
            &serde_json::json!({"code": "broker_not_linked", "error": "That GitHub installation isn't linked to this install."}),
        );
        assert_eq!(own.code, "broker_not_linked");
        assert_eq!(
            own.message,
            "That GitHub installation isn't linked to this install."
        );
        let mint = answer_error(
            502,
            &serde_json::json!({"code": "broker_refused", "error": "GitHub refused the token: 422"}),
        );
        assert_eq!(mint.code, "broker_refused");
        assert!(!mint.is_outage());
        assert!(CallError {
            status: None,
            code: UNREACHABLE.into(),
            message: String::new(),
            retry_at: None,
        }
        .is_outage());
    }

    /// An answer CoderHelm didn't sign is an outage outside 2xx (a gateway
    /// in front answered), and refused as unsigned when it claims success.
    #[test]
    fn an_unsigned_answer_is_an_outage_unless_it_claims_success() {
        let refused = CallError {
            status: Some(200),
            code: "not_signed_by_coderhelm".into(),
            message: "Refused: not signed by CoderHelm.".into(),
            retry_at: None,
        };
        for status in [200, 201, 204] {
            assert_eq!(
                unsigned_error(status, refused.clone()).code,
                "not_signed_by_coderhelm"
            );
        }
        for status in [404, 403, 500, 502, 429] {
            let e = unsigned_error(status, refused.clone());
            assert!(e.is_outage(), "{status}");
            assert!(e.message.contains(&format!("HTTP {status}")));
        }
    }

    /// The error says when the broker is asked again, on the first failure
    /// and on every held copy: a caller that tries again sooner gets the
    /// same error back and nobody is asked.
    #[tokio::test]
    async fn a_failed_token_says_when_the_broker_is_asked_again() {
        use std::sync::atomic::{AtomicU32, Ordering};
        let iid = 9_100_044;
        let asked = AtomicU32::new(0);
        let down = || async {
            asked.fetch_add(1, Ordering::SeqCst);
            Err::<Value, _>(answer_error(404, &Value::Null))
        };
        let e = github_token_with(iid, 5_000, down).await.unwrap_err();
        assert_eq!(e.retry_at, Some(5_030));
        assert_eq!(e.retry_in(5_000), Some(30));
        assert_eq!(e.retry_in(5_030), None, "the time has come");
        // Inside the hold nobody is asked, and the held copy says the same.
        let held = github_token_with(iid, 5_010, down).await.unwrap_err();
        assert_eq!(asked.load(Ordering::SeqCst), 1);
        assert_eq!(held.retry_at, Some(5_030));
        assert!(held.message.contains("asks again at"), "{}", held.message);
        // At the time the broker is asked again; a token ends the wait.
        let up = || async {
            asked.fetch_add(1, Ordering::SeqCst);
            Ok(serde_json::json!({"token": "t-1", "expires_at": "2030-01-01T00:00:00Z"}))
        };
        assert_eq!(github_token_with(iid, 5_030, up).await.unwrap(), "t-1");
        assert_eq!(asked.load(Ordering::SeqCst), 2);
        assert!(token_backoff_at(iid, 5_031).is_none());
        // The cached token serves without an ask.
        assert_eq!(github_token_with(iid, 5_040, down).await.unwrap(), "t-1");
        assert_eq!(asked.load(Ordering::SeqCst), 2);
    }

    /// A call left in flight when the instance froze fails when it thaws,
    /// long after it started: that starts no wait, so Chat and every other
    /// caller get GitHub again on the very next call.
    #[tokio::test]
    async fn a_call_that_outlived_a_frozen_instance_starts_no_wait() {
        let iid = 9_100_077;
        assert!(!thawed(1_000, 1_000 + CALL_TIMEOUT_SECS));
        assert!(!thawed(1_000, 1_000 + 3 * CALL_TIMEOUT_SECS));
        assert!(thawed(1_000, 1_000 + 3 * CALL_TIMEOUT_SECS + 1));
        let timed_out = || async {
            Err::<Value, _>(CallError {
                status: None,
                code: UNREACHABLE.into(),
                message: "CoderHelm's servers didn't answer: operation timed out".into(),
                retry_at: None,
            })
        };
        // Frozen for forty minutes between the ask and its failure.
        let e = github_token_timed(iid, 10_000, || 12_400, timed_out)
            .await
            .unwrap_err();
        assert_eq!(e.retry_at, None, "no wait was started");
        assert!(token_backoff_at(iid, 10_001).is_none());
        // A refusal read on a thawed instance (its signature now too old)
        // starts none either.
        let refused = || async { Err::<Value, _>(answer_error(401, &Value::Null)) };
        github_token_timed(iid, 20_000, || 23_000, refused)
            .await
            .unwrap_err();
        assert!(token_backoff_at(iid, 20_001).is_none());
        // The same timeout inside the call's own time is an outage: waited.
        let e = github_token_timed(iid, 30_000, || 30_008, timed_out)
            .await
            .unwrap_err();
        assert_eq!(e.retry_at, Some(30_030));
        assert!(token_backoff_at(iid, 30_001).is_some());
        forget_token_backoff(iid);
    }

    /// One installation the broker can't serve is asked once, then again
    /// after a wait that grows, not once a repository each sweep: the
    /// sweeps' 282 failed asks in a day and a half become a handful.
    #[test]
    fn a_failed_token_is_asked_for_again_only_after_a_growing_wait() {
        let iid = 9_100_001;
        let down = answer_error(502, &Value::Null);
        assert!(token_backoff_at(iid, 1_000).is_none());
        note_token_answer(iid, Err(&down), 1_000);
        let e = token_backoff_at(iid, 1_000).expect("waits");
        assert_eq!(e.code, UNAVAILABLE);
        assert!(e.message.contains("asks again at"), "{}", e.message);
        assert!(token_backoff_at(iid, 1_029).is_some());
        assert!(
            token_backoff_at(iid, 1_030).is_none(),
            "30 s after the first outage"
        );
        note_token_answer(iid, Err(&down), 1_030);
        assert!(token_backoff_at(iid, 1_089).is_some(), "then 60 s");
        assert!(token_backoff_at(iid, 1_090).is_none());
        // Outages wait at most 10 minutes; refusals 5 minutes to an hour.
        assert_eq!(retry_after_secs(&down, 1), 30);
        assert_eq!(retry_after_secs(&down, 30), 600);
        assert_eq!(e.retry_at, Some(1_030), "the held error says when");
        let refused = answer_error(
            403,
            &serde_json::json!({"code": "broker_not_linked", "error": "x"}),
        );
        assert_eq!(retry_after_secs(&refused, 1), 300);
        assert_eq!(retry_after_secs(&refused, 2), 600);
        assert_eq!(retry_after_secs(&refused, 30), 3600);
        // Another reason starts its own wait; a token ends it.
        note_token_answer(iid, Err(&refused), 1_090);
        assert_eq!(
            token_backoff_at(iid, 1_100).unwrap().code,
            "broker_not_linked"
        );
        assert!(token_backoff_at(iid, 1_389).is_some() && token_backoff_at(iid, 1_390).is_none());
        note_token_answer(iid, Ok(()), 1_400);
        assert!(token_backoff_at(iid, 1_400).is_none());
        // Other installations are not held by this one.
        note_token_answer(iid, Err(&refused), 2_000);
        assert!(token_backoff_at(iid + 1, 2_000).is_none());
        forget_token_backoff(iid);
        assert!(token_backoff_at(iid, 2_000).is_none());
    }

    #[test]
    fn credentials_need_all_three_parts_and_a_real_id() {
        let id = "ins_abcdefghijklmnopqrstuvwx";
        assert!(Credentials::from_parts(Some(id), Some("s"), Some("r")).is_some());
        assert!(Credentials::from_parts(Some(id), Some(" "), Some("r")).is_none());
        assert!(Credentials::from_parts(Some("nope"), Some("s"), Some("r")).is_none());
        assert!(Credentials::from_parts(None, Some("s"), Some("r")).is_none());
        let c = Credentials::from_parts(Some(id), Some("secret-value"), Some("r")).unwrap();
        assert!(!format!("{c:?}").contains("secret-value"));
    }

    fn signed_answer(
        install: &str,
        request_id: &str,
        status: u16,
        path: &str,
        body: &[u8],
    ) -> (hosted_sig::TrustedKeys, reqwest::header::HeaderMap) {
        use base64::Engine;
        use ed25519_dalek::{Signer, SigningKey};
        let k = SigningKey::from_bytes(&[5; 32]);
        let pub_b64 =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(k.verifying_key().to_bytes());
        let kid = hosted_sig::kid_of(&k.verifying_key().to_bytes());
        let event = hosted_sig::response_event(status, "POST", path);
        let m = hosted_sig::Message {
            install_id: install,
            ts: 1_000,
            delivery_id: request_id,
            source: hosted_sig::RESPONSE_SOURCE,
            event: &event,
            body,
        };
        let sig = k.sign(&hosted_sig::canonical(&kid, &m).unwrap());
        let mut h = reqwest::header::HeaderMap::new();
        h.insert(
            hosted_sig::HOSTED_HEADER,
            hosted_sig::header(&kid, &m, &sig.to_bytes())
                .parse()
                .unwrap(),
        );
        (hosted_sig::TrustedKeys::parse(&pub_b64).unwrap(), h)
    }

    #[test]
    fn a_signed_answer_to_this_call_is_accepted() {
        let id = "ins_abcdefghijklmnopqrstuvwx";
        let (keys, h) = signed_answer(
            id,
            "req_1",
            200,
            "/hybrid/github/token",
            b"{\"token\":\"t\"}",
        );
        assert!(check_answer(
            &keys,
            id,
            "req_1",
            200,
            "POST",
            "/hybrid/github/token",
            &h,
            b"{\"token\":\"t\"}",
            1_000
        )
        .is_ok());
    }

    #[test]
    fn an_unsigned_or_altered_answer_is_refused_once_keys_are_pinned() {
        let id = "ins_abcdefghijklmnopqrstuvwx";
        let (keys, h) = signed_answer(
            id,
            "req_1",
            200,
            "/hybrid/github/token",
            b"{\"token\":\"t\"}",
        );
        let none = reqwest::header::HeaderMap::new();
        let e = check_answer(
            &keys,
            id,
            "req_1",
            200,
            "POST",
            "/hybrid/github/token",
            &none,
            b"{}",
            1_000,
        )
        .unwrap_err();
        assert_eq!(e.code, "not_signed_by_coderhelm");
        // Another token in the body, another call's id, another path, another status.
        assert!(check_answer(
            &keys,
            id,
            "req_1",
            200,
            "POST",
            "/hybrid/github/token",
            &h,
            b"{\"token\":\"evil\"}",
            1_000
        )
        .is_err());
        assert!(check_answer(
            &keys,
            id,
            "req_2",
            200,
            "POST",
            "/hybrid/github/token",
            &h,
            b"{\"token\":\"t\"}",
            1_000
        )
        .is_err());
        assert!(check_answer(
            &keys,
            id,
            "req_1",
            200,
            "POST",
            "/hybrid/names",
            &h,
            b"{\"token\":\"t\"}",
            1_000
        )
        .is_err());
        assert!(check_answer(
            &keys,
            id,
            "req_1",
            500,
            "POST",
            "/hybrid/github/token",
            &h,
            b"{\"token\":\"t\"}",
            1_000
        )
        .is_err());
        // Without pinned keys the answer passes (TLS is the check then).
        assert!(check_answer(
            &hosted_sig::TrustedKeys::default(),
            id,
            "req_1",
            200,
            "POST",
            "/x",
            &none,
            b"{}",
            1_000
        )
        .is_ok());
    }

    #[test]
    fn the_broker_is_used_only_without_an_own_app_key() {
        set_credentials(None);
        assert!(!github_via_broker(""));
        set_credentials(Credentials::from_parts(
            Some("ins_abcdefghijklmnopqrstuvwx"),
            Some("s"),
            Some("r"),
        ));
        assert!(github_via_broker(""));
        assert!(!github_via_broker("-----BEGIN RSA PRIVATE KEY-----"));
        set_credentials(None);
    }
}

#[cfg(test)]
mod relay_unpaid_tests {
    use super::*;

    #[test]
    fn an_unpaid_relay_is_held_not_an_outage_and_not_a_refusal_that_ends_work() {
        let e = answer_error(
            402,
            &serde_json::json!({"code": "relay_unpaid", "error": "paused", "since": "2026-12-01T00:00:00Z"}),
        );
        assert!(e.is_held());
        assert!(e.parks());
        assert!(!e.is_outage());
        assert_eq!(e.status, Some(402));
        assert_eq!(e.message, RELAY_UNPAID_MESSAGE);
        // Asked again at the refusal's pace: 5 minutes doubling to an hour.
        assert_eq!(retry_after_secs(&e, 1), 300);
        assert_eq!(retry_after_secs(&e, 2), 600);
        assert_eq!(retry_after_secs(&e, 9), 3600);
        // A plain refusal neither parks nor holds.
        let refusal = answer_error(403, &serde_json::json!({"code": "revoked", "error": "no"}));
        assert!(!refusal.parks() && !refusal.is_held());
        // An outage parks as before.
        assert!(answer_error(502, &serde_json::Value::Null).parks());
    }
}
