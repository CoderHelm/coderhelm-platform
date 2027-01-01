//! The runner's calls to its CoderHelm server, with the wire types of
//! `runner_api` exactly. Every runner route takes the access token
//! (`Authorization: Bearer`) and the runner's version header. The access
//! token and the refresh token are in the keystore (`crate::renew`).

use std::sync::Mutex;
use std::time::{Duration, Instant};

use reqwest::blocking::{Client, Response};
use runner_api::enrol::{EnrolStart, EnrolStarted, EnrolToken, Refresh, Tokens};
use runner_api::goes_on::{SentPost, SentWork};
use runner_api::poll::{PollRequest, PollResponse, WipeReason};
use runner_api::progress::{EventsAck, EventsPost};
use runner_api::run::{ClaimRequest, Claimed, FinishRequest, Finished};
use runner_api::upload::{UploadAnswer, UploadRequest};
use runner_api::{ErrorBody, ErrorCode, VERSION_HEADER};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::renew::{self, Access};
use crate::{home, keystore, log, signin};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApiError {
    /// The server answered with a refusal.
    Refused { status: u16, body: ErrorBody },
    /// An answer that wasn't the contract's.
    Bad(u16),
    /// The network or TLS failed.
    Net(String),
    /// The machine must wipe (`device_revoked`, `member_removed`,
    /// `local_runs_off`).
    Wipe(WipeReason),
    /// The run's lease moved.
    EpochMoved,
    /// Not set up on this machine.
    NotEnrolled,
    /// Refused on the machine: the upload would carry a value from the
    /// run's local files or environment (`crate::secrets`). Where, never
    /// the value.
    SecretInChange(String),
}

impl ApiError {
    pub fn code(&self) -> String {
        match self {
            ApiError::Refused { body, .. } => serde_json::to_value(body.code)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_default(),
            ApiError::Bad(s) => format!("http_{s}"),
            ApiError::Net(_) => "network".into(),
            ApiError::Wipe(_) => "wipe".into(),
            ApiError::EpochMoved => "epoch_moved".into(),
            ApiError::NotEnrolled => "not_enrolled".into(),
            ApiError::SecretInChange(_) => "secret_in_change".into(),
        }
    }

    pub fn is(&self, c: ErrorCode) -> bool {
        matches!(self, ApiError::Refused { body, .. } if body.code == c)
    }

    /// Worth trying again later (network, 5xx, rate limits).
    pub fn transient(&self) -> bool {
        match self {
            ApiError::Net(_) => true,
            ApiError::Bad(s) => *s >= 500,
            ApiError::Refused { status, body } => {
                *status >= 500
                    || matches!(body.code, ErrorCode::Unavailable | ErrorCode::RateLimited)
            }
            _ => false,
        }
    }
}

impl ApiError {
    /// Whether work kept here waits for another try: the network, or a
    /// sign-in that is missing now. A machine that was removed says so
    /// ([`ApiError::Wipe`]).
    pub fn keeps_work(&self) -> bool {
        self.transient() || *self == ApiError::NotEnrolled
    }
}

/// What a refusal means for the machine, by code.
pub fn classify(status: u16, body: ErrorBody) -> ApiError {
    match body.code {
        ErrorCode::DeviceRevoked if body.reason == runner_api::REFRESH_REUSED => {
            ApiError::Wipe(WipeReason::SignInReused)
        }
        ErrorCode::DeviceRevoked => ApiError::Wipe(WipeReason::DeviceRevoked),
        ErrorCode::MemberRemoved => ApiError::Wipe(WipeReason::MemberRemoved),
        ErrorCode::LocalRunsOff if status == 403 => ApiError::Wipe(WipeReason::LocalRunsOff),
        ErrorCode::EpochMoved => ApiError::EpochMoved,
        _ => ApiError::Refused { status, body },
    }
}

pub struct Api {
    pub server: String,
    http: Client,
    access: Mutex<Option<Access>>,
}

/// The HTTP client, with the proxy and CA `coderhelm setup` was given.
pub fn http_client(cfg: &home::Config, timeout: Duration) -> Result<Client, String> {
    let mut b = Client::builder()
        .timeout(timeout)
        .connect_timeout(Duration::from_secs(15))
        .user_agent(format!("coderhelm-runner/{}", home::VERSION))
        .redirect(reqwest::redirect::Policy::limited(3));
    let proxy = if cfg.proxy.is_empty() {
        std::env::var("HTTPS_PROXY")
            .or_else(|_| std::env::var("https_proxy"))
            .unwrap_or_default()
    } else {
        cfg.proxy.clone()
    };
    if !proxy.is_empty() {
        b = b.proxy(reqwest::Proxy::all(&proxy).map_err(|e| e.to_string())?);
    }
    if !cfg.ca.is_empty() {
        let pem = std::fs::read(&cfg.ca).map_err(|e| format!("can't read the CA file: {e}"))?;
        let cert = reqwest::Certificate::from_pem(&pem).map_err(|e| e.to_string())?;
        b = b.add_root_certificate(cert);
    }
    b.build().map_err(|e| e.to_string())
}

impl Api {
    pub fn new(cfg: &home::Config) -> Result<Api, String> {
        Ok(Api {
            server: cfg.server(),
            http: http_client(cfg, Duration::from_secs(45))?,
            access: Mutex::new(None),
        })
    }

    /// Signed in at a test's own server.
    #[cfg(test)]
    pub(crate) fn signed_in(server: &str) -> Api {
        Api {
            server: server.to_string(),
            http: Client::builder().no_proxy().build().unwrap(),
            access: Mutex::new(Some(Access {
                token: "tok".into(),
                until: i64::MAX,
            })),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.server, path)
    }

    fn read<T: DeserializeOwned>(r: Response) -> Result<T, ApiError> {
        let status = r.status().as_u16();
        let bytes = r.bytes().map_err(|e| ApiError::Net(e.to_string()))?;
        if (200..300).contains(&status) {
            // A success with no body (204, as signout answers) reads as
            // JSON null: a route whose answer is `serde_json::Value`, an
            // `Option` or `()` takes it; one that needs a body still fails.
            let body: &[u8] = if bytes.iter().all(u8::is_ascii_whitespace) {
                b"null"
            } else {
                &bytes
            };
            return serde_json::from_slice(body).map_err(|_| ApiError::Bad(status));
        }
        match serde_json::from_slice::<ErrorBody>(&bytes) {
            Ok(body) => Err(classify(status, body)),
            Err(_) => Err(ApiError::Bad(status)),
        }
    }

    fn post_open<B: Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T, ApiError> {
        let r = self
            .http
            .post(self.url(path))
            .header(VERSION_HEADER, home::VERSION)
            .json(body)
            .send()
            .map_err(|e| ApiError::Net(e.without_url().to_string()))?;
        Self::read(r)
    }

    pub fn enrol_start(&self, b: &EnrolStart) -> Result<EnrolStarted, ApiError> {
        self.post_open("/api/runner/enrol/start", b)
    }

    pub fn enrol_token(&self, b: &EnrolToken) -> Result<Tokens, ApiError> {
        self.post_open("/api/runner/enrol/token", b)
    }

    /// Keeps the tokens of a new sign-in (`coderhelm setup`), in turn with
    /// any refresh another program is still making.
    /// `and` runs in the same turn: the settings that go with the sign-in.
    pub fn keep(&self, t: &Tokens, and: impl FnOnce() -> Result<(), String>) -> Result<(), String> {
        let _turn = signin::take(signin::WAIT)
            .map_err(|e| format!("CoderHelm's folder can't be written: {e}"))?
            .ok_or(signin::BUSY)?;
        self.keep_in_turn(t)?;
        and()
    }

    /// Both tokens in the keystore, the refresh token first: it can't be
    /// had again.
    fn keep_in_turn(&self, t: &Tokens) -> Result<Access, String> {
        keystore::set(keystore::REFRESH, &t.refresh_token)?;
        let access = Access::of(t);
        access.keep(&t.device_id, &self.server);
        self.hold(Some(access.clone()));
        Ok(access)
    }

    fn hold(&self, a: Option<Access>) {
        *self.access.lock().unwrap_or_else(|e| e.into_inner()) = a;
    }

    /// `r`, after forgetting the access token when the machine was removed.
    fn heard<T>(&self, r: Result<T, ApiError>) -> Result<T, ApiError> {
        if matches!(r, Err(ApiError::Wipe(_))) {
            self.hold(None);
            keystore::delete(keystore::ACCESS);
        }
        r
    }

    /// A new access token, in turn with every other CoderHelm program and
    /// thread on the machine. `stale` is the access token just refused.
    fn refresh(&self, device_id: &str, stale: Option<&str>) -> Result<String, ApiError> {
        let new =
            renew::ask(device_id, stale).unwrap_or_else(|| self.renew(device_id, stale, &|| true));
        let access = self.heard(new)?;
        let token = access.token.clone();
        self.hold(Some(access));
        Ok(token)
    }

    /// [`Api::refresh`] in this process. `wanted`: whether somebody still
    /// waits for it, asked before anything is sent.
    pub(crate) fn renew(
        &self,
        device_id: &str,
        stale: Option<&str>,
        wanted: &dyn Fn() -> bool,
    ) -> Result<Access, ApiError> {
        let _turn = match signin::take(signin::WAIT) {
            Ok(Some(t)) => t,
            Ok(None) => {
                return Err(ApiError::Refused {
                    status: 503,
                    body: ErrorBody::new(ErrorCode::Unavailable, signin::BUSY),
                })
            }
            Err(e) => {
                return Err(ApiError::Refused {
                    status: 503,
                    body: ErrorBody::new(
                        ErrorCode::Unavailable,
                        format!("CoderHelm's folder can't be written: {e}"),
                    ),
                })
            }
        };
        // Until something is sent the store's tools can be ended, and all of
        // them together have this long. From the server's answer on nothing
        // ends them: the new token is saved.
        let until = Instant::now() + signin::KEYCHAIN;
        let left = || until.saturating_duration_since(Instant::now());
        // Another program or thread renewed it while this one waited.
        if let Some(a) = self.held(device_id, stale, left()) {
            return Ok(a);
        }
        // Read only now: the program ahead saved a new one.
        let mut sent = self.refresh_token(left())?;
        // Refused or run out: no command takes it again.
        keystore::delete_within(keystore::ACCESS, left());
        if !wanted() {
            return Err(ApiError::Net("nobody waits for it any more".into()));
        }
        // A renewal goes on only for the machine this Mac is connected as.
        match still(device_id) {
            Ok(true) => {}
            Ok(false) => return Err(ApiError::NotEnrolled),
            Err(why) => return Err(ApiError::Net(why)),
        }
        let mut tries = 0;
        let t: Tokens = loop {
            let r = self.post_open(
                "/api/runner/token/refresh",
                &Refresh {
                    device_id: device_id.to_string(),
                    refresh_token: sent.clone(),
                },
            );
            match r {
                // Refused for now: an older CoderHelm program, which takes
                // no turns, was first. Go on with the token it saves.
                Err(e) if e.is(ErrorCode::Unavailable) && tries < 3 => {
                    tries += 1;
                    let saved = (0..4).find_map(|_| {
                        std::thread::sleep(Duration::from_millis(250));
                        let again = left().max(Duration::from_secs(2));
                        self.refresh_token(again).ok().filter(|t| *t != sent)
                    });
                    match saved {
                        Some(t) => sent = t,
                        None => return Err(e),
                    }
                }
                r => break r?,
            }
        };
        // Settings that can't be read name no other machine: the token that
        // can't be had again is saved.
        if still(device_id) == Ok(false) {
            return Err(ApiError::NotEnrolled);
        }
        let access = self.keep_in_turn(&t).map_err(ApiError::Net)?;
        crate::home::Config::remember_person(device_id, &t.person_id);
        log::event("token_refreshed", &[]);
        Ok(access)
    }

    /// The access token in memory or, when that one ran out or is `stale`,
    /// the one another command saved.
    fn held(&self, device_id: &str, stale: Option<&str>, limit: Duration) -> Option<Access> {
        let mine = self.access.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(a) = mine.as_ref().filter(|a| a.good(stale)) {
            return Some(a.clone());
        }
        drop(mine);
        let a = Access::kept(device_id, &self.server, limit).filter(|a| a.good(stale))?;
        self.hold(Some(a.clone()));
        Some(a)
    }

    /// The refresh token as saved, when the store says it within `limit`.
    fn refresh_token(&self, limit: Duration) -> Result<String, ApiError> {
        // A keychain that can't be read now (locked after a restart) isn't
        // "not enrolled": the poll fails and is tried again, and says why.
        match keystore::try_get_within(keystore::REFRESH, limit) {
            Ok(Some(rt)) => {
                crate::unknown::set(crate::unknown::Check::Keychain, "", None);
                Ok(rt)
            }
            Ok(None) => Err(ApiError::NotEnrolled),
            Err(why) => {
                crate::unknown::set(crate::unknown::Check::Keychain, "", Some(&why));
                Err(ApiError::Net(format!(
                    "CoderHelm's sign-in couldn't be read: {why}"
                )))
            }
        }
    }

    /// Whether the server no longer takes this machine's sign-in, though the
    /// machine wasn't removed (it ran out, or its last answer was lost).
    pub fn signed_out(&self, device_id: &str) -> bool {
        matches!(
            self.token(device_id, None),
            Err(ApiError::Refused { status: 401, .. })
        )
    }

    /// An access token; a new one when there is none, or only `stale`.
    fn token(&self, device_id: &str, stale: Option<&str>) -> Result<String, ApiError> {
        if let Some(a) = self.held(device_id, stale, signin::KEYCHAIN) {
            return Ok(a.token);
        }
        if device_id.is_empty() {
            return Err(ApiError::NotEnrolled);
        }
        self.refresh(device_id, stale)
    }

    /// A runner route with the access token; refreshes once on 401. Every
    /// value a running round holds back is hidden from the body first
    /// (`crate::secrets`).
    pub fn call<B: Serialize, T: DeserializeOwned>(
        &self,
        device_id: &str,
        path: &str,
        body: &B,
    ) -> Result<T, ApiError> {
        let body = crate::secrets::scrub_outgoing(
            serde_json::to_value(body).map_err(|_| ApiError::Bad(0))?,
        );
        self.call_as_is(device_id, path, &body)
    }

    /// [`Api::call`] without hiding values: only for a body checked
    /// whole, an upload, whose file contents can't be edited.
    fn call_as_is<B: Serialize, T: DeserializeOwned>(
        &self,
        device_id: &str,
        path: &str,
        body: &B,
    ) -> Result<T, ApiError> {
        let mut stale: Option<String> = None;
        loop {
            let tok = self.token(device_id, stale.as_deref())?;
            let r = self
                .http
                .post(self.url(path))
                .bearer_auth(&tok)
                .header(VERSION_HEADER, home::VERSION)
                .json(body)
                .send()
                .map_err(|e| ApiError::Net(e.without_url().to_string()))?;
            match self.heard(Self::read::<T>(r)) {
                Err(ApiError::Refused { status: 401, body })
                    if body.code == ErrorCode::Unauthorized && stale.is_none() =>
                {
                    stale = Some(tok);
                }
                other => return other,
            }
        }
    }

    /// A runner route read with GET and the access token; refreshes once
    /// on 401.
    pub fn get<T: DeserializeOwned>(&self, device_id: &str, path: &str) -> Result<T, ApiError> {
        let mut stale: Option<String> = None;
        loop {
            let tok = self.token(device_id, stale.as_deref())?;
            let r = self
                .http
                .get(self.url(path))
                .bearer_auth(&tok)
                .header(VERSION_HEADER, home::VERSION)
                .send()
                .map_err(|e| ApiError::Net(e.without_url().to_string()))?;
            match self.heard(Self::read::<T>(r)) {
                Err(ApiError::Refused { status: 401, body })
                    if body.code == ErrorCode::Unauthorized && stale.is_none() =>
                {
                    stale = Some(tok);
                }
                other => return other,
            }
        }
    }

    pub fn poll(&self, dev: &str, b: &PollRequest) -> Result<PollResponse, ApiError> {
        self.call(dev, "/api/runner/poll", b)
    }

    pub fn claim(&self, dev: &str, run_id: &str, offer_id: &str) -> Result<Claimed, ApiError> {
        self.call(
            dev,
            &format!("/api/runner/runs/{}/claim", seg(run_id)),
            &ClaimRequest {
                offer_id: offer_id.to_string(),
            },
        )
    }

    /// The work a claimed round goes on from.
    pub fn sent(&self, dev: &str, run_id: &str, b: &SentPost) -> Result<SentWork, ApiError> {
        self.call(dev, &format!("/api/runner/runs/{}/sent", seg(run_id)), b)
    }

    pub fn events(&self, dev: &str, run_id: &str, b: &EventsPost) -> Result<EventsAck, ApiError> {
        self.call(dev, &format!("/api/runner/runs/{}/events", seg(run_id)), b)
    }

    pub fn upload(
        &self,
        dev: &str,
        run_id: &str,
        b: &UploadRequest,
    ) -> Result<UploadAnswer, ApiError> {
        // A change that holds a value from the run's local files never
        // leaves the machine: hiding it would change the code, so the
        // upload is refused here and the person told where.
        if let Some(hit) = crate::secrets::upload_hit(&b.commits) {
            return Err(ApiError::SecretInChange(hit.said()));
        }
        self.call_as_is(dev, &format!("/api/runner/runs/{}/upload", seg(run_id)), b)
    }

    /// Typed evidence for the round, as multipart: one `meta` JSON part
    /// (no file parts: the server doesn't take them yet).
    pub fn evidence(
        &self,
        dev: &str,
        run_id: &str,
        b: &runner_api::evidence::EvidencePost,
    ) -> Result<runner_api::evidence::EvidenceAnswer, ApiError> {
        let (content_type, body) = evidence_body(b);
        let body = match String::from_utf8(body) {
            Ok(text) => crate::secrets::scrub_text(&text).into_bytes(),
            Err(e) => e.into_bytes(),
        };
        let path = format!("/api/runner/runs/{}/evidence", seg(run_id));
        let mut stale: Option<String> = None;
        loop {
            let tok = self.token(dev, stale.as_deref())?;
            let r = self
                .http
                .post(self.url(&path))
                .bearer_auth(&tok)
                .header(VERSION_HEADER, home::VERSION)
                .header("content-type", content_type.clone())
                .body(body.clone())
                .send()
                .map_err(|e| ApiError::Net(e.without_url().to_string()))?;
            match self.heard(Self::read(r)) {
                Err(ApiError::Refused { status: 401, body })
                    if body.code == ErrorCode::Unauthorized && stale.is_none() =>
                {
                    stale = Some(tok);
                }
                other => return other,
            }
        }
    }

    /// A plan round's plan (`runner_api::plan_here`): every held value is
    /// hidden from it first, as from any body.
    pub fn plan(
        &self,
        dev: &str,
        run_id: &str,
        b: &runner_api::plan_here::PlanSubmit,
    ) -> Result<runner_api::plan_here::PlanTaken, ApiError> {
        self.call(dev, &format!("/api/runner/runs/{}/plan", seg(run_id)), b)
    }

    pub fn finish(&self, dev: &str, run_id: &str, b: &FinishRequest) -> Result<Finished, ApiError> {
        self.call(dev, &format!("/api/runner/runs/{}/finish", seg(run_id)), b)
    }

    /// `coderhelm project use`: saves one repo's choices for this machine.
    pub fn save_project(
        &self,
        dev: &str,
        b: &runner_api::project::ProjectSave,
    ) -> Result<runner_api::project::RepoProject, ApiError> {
        self.call(dev, "/api/runner/project", b)
    }

    /// `coderhelm setup` and `coderhelm settings`: the person's choices,
    /// after `patch` (an empty patch only reads them).
    pub fn settings(
        &self,
        dev: &str,
        patch: &runner_api::choices::ChoicesPatch,
    ) -> Result<runner_api::choices::RunnerSettings, ApiError> {
        self.call(dev, "/api/runner/settings", patch)
    }

    /// `coderhelm uninstall`: the machine is removed on the server, which
    /// answers 204 with no body.
    pub fn signout(&self, dev: &str) -> Result<(), ApiError> {
        self.call::<_, serde_json::Value>(dev, "/api/runner/signout", &serde_json::json!({}))
            .map(|_| ())
    }

    /// One JSON-RPC call to CoderHelm's MCP server with a run token. The
    /// server is stateless and answers JSON.
    pub fn mcp(
        &self,
        run_token: &str,
        msg: &serde_json::Value,
    ) -> Result<serde_json::Value, ApiError> {
        let msg = &crate::secrets::scrub_outgoing(msg.clone());
        let r = self
            .http
            .post(self.url("/mcp"))
            .bearer_auth(run_token)
            .header(VERSION_HEADER, home::VERSION)
            .header("Accept", "application/json, text/event-stream")
            .json(msg)
            .send()
            .map_err(|e| ApiError::Net(e.without_url().to_string()))?;
        let status = r.status().as_u16();
        let text = r.text().map_err(|e| ApiError::Net(e.to_string()))?;
        if !(200..300).contains(&status) {
            return match serde_json::from_str::<ErrorBody>(&text) {
                Ok(b) => Err(classify(status, b)),
                Err(_) => Err(ApiError::Bad(status)),
            };
        }
        // A JSON body, or (if a server streams) the first SSE data line.
        let body = if text.trim_start().starts_with('{') {
            text
        } else {
            text.lines()
                .find_map(|l| l.strip_prefix("data:"))
                .unwrap_or("")
                .trim()
                .to_string()
        };
        serde_json::from_str(&body).map_err(|_| ApiError::Bad(status))
    }
}

/// Whether the settings name `device` as this machine now.
fn still(device: &str) -> Result<bool, String> {
    home::Config::try_load().map(|c| c.device_id == device)
}

/// A run id as one URL path segment.
fn seg(id: &str) -> String {
    id.chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        .collect()
}

/// The multipart body of an evidence post: its content type and bytes.
pub fn evidence_body(b: &runner_api::evidence::EvidencePost) -> (String, Vec<u8>) {
    let boundary = format!("coderhelm-{}", hex::encode(rand::random::<[u8; 12]>()));
    let meta = serde_json::to_vec(b).unwrap_or_default();
    let mut body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"meta\"\r\nContent-Type: application/json\r\n\r\n"
    )
    .into_bytes();
    body.extend_from_slice(&meta);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    (format!("multipart/form-data; boundary={boundary}"), body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refusals_that_mean_wipe() {
        let b = |c| ErrorBody::new(c, "x");
        assert_eq!(
            classify(401, b(ErrorCode::DeviceRevoked)),
            ApiError::Wipe(WipeReason::DeviceRevoked)
        );
        // Ended by the server on its own: the person is told why. A server
        // that says nothing more is read as before.
        let ended: ErrorBody = serde_json::from_str(
            r#"{"code":"device_revoked","message":"x","reason":"refresh_reused"}"#,
        )
        .unwrap();
        assert_eq!(
            classify(401, ended),
            ApiError::Wipe(WipeReason::SignInReused)
        );
        assert_eq!(
            classify(403, b(ErrorCode::MemberRemoved)),
            ApiError::Wipe(WipeReason::MemberRemoved)
        );
        assert_eq!(
            classify(403, b(ErrorCode::LocalRunsOff)),
            ApiError::Wipe(WipeReason::LocalRunsOff)
        );
        assert_eq!(
            classify(409, b(ErrorCode::EpochMoved)),
            ApiError::EpochMoved
        );
        assert!(classify(503, b(ErrorCode::Unavailable)).transient());
        assert_eq!(seg("run_1/../x"), "run_1..x");
    }

    /// A server on a free local port that answers each of `answers` (raw
    /// HTTP) to one request, in turn.
    fn server(answers: Vec<&'static str>) -> String {
        use std::io::{Read, Write};
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let at = format!("http://{}", l.local_addr().unwrap());
        std::thread::spawn(move || {
            for a in answers {
                let Ok((mut c, _)) = l.accept() else { return };
                let mut buf = [0u8; 8192];
                let mut got = Vec::new();
                // Headers, then the body's Content-Length bytes.
                loop {
                    let n = c.read(&mut buf).unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    got.extend_from_slice(&buf[..n]);
                    let text = String::from_utf8_lossy(&got).to_string();
                    if let Some(h) = text.find("\r\n\r\n") {
                        let len = text[..h]
                            .lines()
                            .find_map(|l| {
                                l.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .and_then(|v| v.trim().parse::<usize>().ok())
                            })
                            .unwrap_or(0);
                        if got.len() >= h + 4 + len {
                            break;
                        }
                    }
                }
                let _ = c.write_all(a.as_bytes());
            }
        });
        at
    }

    #[test]
    fn a_signout_answered_204_with_no_body_is_done() {
        let at = server(vec!["HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n"]);
        assert_eq!(Api::signed_in(&at).signout("dev_maple"), Ok(()));
        // A 200 with a body, as an older server might answer, too.
        let at = server(vec![
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
        ]);
        assert_eq!(Api::signed_in(&at).signout("dev_maple"), Ok(()));
        // A refusal is still one.
        let at = server(vec![
            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        ]);
        assert_eq!(
            Api::signed_in(&at).signout("dev_maple"),
            Err(ApiError::Bad(503))
        );
        // A route that needs a body still says a bodiless 204 is wrong.
        let at = server(vec!["HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n"]);
        let r: Result<runner_api::run::Finished, _> = Api::signed_in(&at).call(
            "dev_maple",
            "/api/runner/runs/r1/finish",
            &serde_json::json!({}),
        );
        assert_eq!(r, Err(ApiError::Bad(204)));
    }
}
