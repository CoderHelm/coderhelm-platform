//! The runner API: what a machine calls, with its own token.
//!
//! Enrolment (`enrol/start`, `enrol/token`) and refresh take no session:
//! the device code and the refresh token are the proof. Every other call
//! takes the runner's access token ([`token::read_runner`]) and is checked
//! on every call against the device record (a removed machine is answered
//! `device_revoked`) and the member record (someone no longer on the team
//! is answered `member_removed`, their machines are removed and wiped), as
//! a session is.

use crate::behind::on_heap;
use std::collections::{BTreeSet, HashMap};

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::Json;
use common::local_runs::gate;
use common::local_runs::lease::local_holder;
use common::local_runs::sent;
use common::local_runs::store::{
    action, Accepted, AcceptedCommit, Device, Enrol, PartUpload, RunRecord, Tables, Work, Write,
    BEGAN_WITHOUT, INTERRUPTED_AT, SENT_MACHINE, WORK_WENT,
};
use runner_api::enrol::{EnrolStart, EnrolStarted, EnrolToken, Refresh, Tokens};
use runner_api::machines::{LocalState, Notice};
use runner_api::poll::{
    Command, LeaseAnswer, LeaseVerdict, Offer, PersonState, PollRequest, PollResponse, WipeReason,
};
use runner_api::progress::{EventsAck, EventsPost, Summary};
use runner_api::run::{
    Brief, ClaimRequest, Claimed, CloneGrant, FinishRequest, Finished, Outcome, RoundKind,
};
use runner_api::upload::{UploadAnswer, UploadKind, UploadRequest, Verdict};
use runner_api::{ErrorBody, ErrorCode};
use serde_json::json;
use tracing::{info, warn};

use super::{fail, goes_on, now, ok, rfc, signin, tables, token, unavailable, Shared};
use crate::models::Claims;
use crate::AppState;

/// A runner call's caller.
pub struct Caller {
    pub device: Device,
    pub member: Claims,
}

impl Caller {
    pub fn holder(&self) -> String {
        local_holder(&self.device.device_id)
    }
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}
fn n(v: impl ToString) -> AttributeValue {
    AttributeValue::N(v.to_string())
}

/// Read and check the runner's token, the device and the member.
pub async fn caller(state: &AppState, headers: &HeaderMap) -> Result<Caller, Response> {
    let Some(tok) = super::bearer(headers) else {
        return Err(fail(
            StatusCode::UNAUTHORIZED,
            ErrorCode::Unauthorized,
            "Sign this machine in: coderhelm setup",
        ));
    };
    let Some(c) = token::read_runner(tok, &state.secrets.jwt_secret, now() as u64) else {
        return Err(fail(
            StatusCode::UNAUTHORIZED,
            ErrorCode::Unauthorized,
            "The token isn't valid or has expired.",
        ));
    };
    let t = tables(state);
    let device = match t.device(&c.team_id, &c.device).await {
        Ok(Some(d)) => d,
        Ok(None) => return Err(revoked("")),
        Err(e) => return Err(unavailable("Runner device not read", e)),
    };
    if !device.active() || device.person_id != c.sub {
        return Err(revoked(&device.removed_reason));
    }
    in_use(&t, &device, &c.refresh).await?;
    // The member record and the session checks of the consent: removed
    // from the team, sessions ended since, an SSO cut-off or an unlinked
    // Okta or Microsoft identity all end the machine.
    match super::live_member(state, &c.team_id, &c.sub, &device.session).await? {
        Some(member) => Ok(Caller { device, member }),
        None => {
            remove_device(state, &device, "member_removed", "system").await;
            Err(member_gone())
        }
    }
}

/// Note the first use of the current refresh token, before the call is
/// answered, and refuse the access token of one that never arrived and was
/// given out again (`signin`).
async fn in_use(t: &Tables, d: &Device, mark: &str) -> Result<(), Response> {
    let lost = || {
        fail(
            StatusCode::UNAUTHORIZED,
            ErrorCode::Unauthorized,
            "The token isn't valid any more.",
        )
    };
    if signin::never_arrived(d, mark) {
        return Err(lost());
    }
    if !signin::first_use(d, mark) {
        return Ok(());
    }
    match t
        .refresh_in_use(&d.team_id, &d.device_id, &d.refresh_hash, mark)
        .await
    {
        Ok(Write::Done) => Ok(()),
        // Replaced since it was read: by its own next refresh, or because
        // its answer seemed lost.
        Ok(Write::Refused) => match t.device(&d.team_id, &d.device_id).await {
            Ok(Some(d)) if !d.active() => Err(revoked(&d.removed_reason)),
            Ok(Some(d)) if signin::never_arrived(&d, mark) => Err(lost()),
            Ok(Some(_)) => Ok(()),
            Ok(None) => Err(revoked("")),
            Err(e) => Err(unavailable("Runner device not read", e)),
        },
        Err(e) => Err(unavailable("Refresh token's first use not noted", e)),
    }
}

fn member_gone() -> Response {
    fail(
        StatusCode::FORBIDDEN,
        ErrorCode::MemberRemoved,
        "Your CoderHelm access ended. This machine deletes CoderHelm's copies now.",
    )
}

/// `why`: the device's `removed_reason`. A removal nobody asked for says so.
fn revoked(why: &str) -> Response {
    let body = if why == runner_api::REFRESH_REUSED {
        ErrorBody {
            reason: runner_api::REFRESH_REUSED.into(),
            ..ErrorBody::new(
                ErrorCode::DeviceRevoked,
                "CoderHelm disconnected this machine: an old copy of its sign-in was used again.",
            )
        }
    } else {
        ErrorBody::new(
            ErrorCode::DeviceRevoked,
            "This machine was removed. CoderHelm's copies on it are deleted now.",
        )
    };
    axum::response::IntoResponse::into_response((StatusCode::UNAUTHORIZED, Json(body)))
}

/// Another refresh came first: nothing is given out and nothing removed.
fn being_refreshed() -> Response {
    fail(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::Unavailable,
        "Another command on this machine is signing in. Try again in a minute.",
    )
}

/// Remove a machine: its grant ends, every run it holds moves to the cloud
/// (the worker takes the next epoch), and its next contact wipes it.
pub async fn remove_device(state: &AppState, d: &Device, reason: &str, actor: &str) {
    let t = tables(state);
    if let Err(e) = t.remove_device(&d.team_id, &d.device_id, reason).await {
        warn!(error = %e, "Runner device not removed");
        return;
    }
    if let Ok(works) = t.works(&d.team_id, &d.person_id).await {
        for w in works
            .iter()
            .filter(|w| w.device == d.device_id || w.offer_device == d.device_id)
        {
            if let Err(e) =
                super::send_to_cloud(state, &d.team_id, &w.run_id, w.round, reason).await
            {
                warn!(error = %e, run = %w.run_id, "Run not moved to the cloud after a removal");
            }
        }
    }
    t.audit(
        &d.team_id,
        actor,
        action::RUNNER_REVOKED,
        "",
        &format!("{} ({reason})", d.machine_name),
    )
    .await;
}

/// The runner routes' per-address limit: generous for long polls and
/// heartbeats, counted per instance (enrolment has its own shared limit).
pub async fn rate_limit_runner(
    ip: crate::middleware::rate_limit::ClientIp,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if crate::middleware::rate_limit::allow(&ip, "runner", 600, 60).is_err() {
        return fail(
            StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::RateLimited,
            "Too many calls from here. Wait a minute.",
        );
    }
    next.run(req).await
}

/// Where every install serves the runner's install script (`install_script`).
pub const INSTALL_PATH: &str = "/api/runner/install.sh";

/// `GET /api/runner/install.sh`: the runner's install script, for a
/// self-hosted install's `curl ... | sh -s -- --server <url>`.
pub async fn install_script() -> Response {
    axum::response::IntoResponse::into_response((
        [(
            axum::http::header::CONTENT_TYPE,
            "text/x-shellscript; charset=utf-8",
        )],
        INSTALL_SH,
    ))
}

pub const INSTALL_SH: &str = include_str!("../../../../../scripts/runner/install.sh");

/// Remove every active machine of a person (they left the team).
pub async fn remove_person_devices(state: &AppState, team: &str, person: &str, actor: &str) {
    match tables(state).devices(team).await {
        Ok(devices) => {
            for d in devices
                .iter()
                .filter(|d| d.person_id == person && d.active())
            {
                remove_device(state, d, "member_removed", actor).await;
            }
        }
        Err(e) => warn!(error = %e, "Machines not read after a member was removed"),
    }
    // Rounds still waiting for a machine of theirs go to the cloud too.
    if let Ok(works) = tables(state).works(team, person).await {
        for w in works.iter().filter(|w| w.state != "claimed") {
            if let Err(e) =
                super::send_to_cloud(state, team, &w.run_id, w.round, "member_removed").await
            {
                warn!(error = %e, run = %w.run_id, "Run not moved to the cloud after a removal");
            }
        }
    }
}

// ── Enrolment ───────────────────────────────────────────────────────────

fn clean(v: &str, max: usize) -> String {
    v.chars()
        .filter(|c| !c.is_control())
        .take(max)
        .collect::<String>()
        .trim()
        .to_string()
}

/// A machine asks to be connected: a device code for it, a consent link
/// and 4 digits for the person.
#[utoipa::path(post, path = "/api/runner/enrol/start", tag = "Runner", request_body = EnrolStart,
    responses((status = 200, body = EnrolStarted), (status = 400, body = ErrorBody), (status = 429, body = ErrorBody)))]
pub async fn enrol_start(
    State(state): State<Shared>,
    ip: crate::middleware::rate_limit::ClientIp,
    Json(req): Json<EnrolStart>,
) -> Response {
    if crate::middleware::rate_limit::allow_shared(&state, "runner_enrol", &ip.0, 20, 3600)
        .await
        .is_err()
    {
        return fail(
            StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::RateLimited,
            "Too many machines asked to connect from here. Try again in an hour.",
        );
    }
    let machine = clean(&req.machine_name, 80);
    let user = clean(&req.os_user, 64);
    if machine.is_empty() || user.is_empty() {
        return fail(
            StatusCode::BAD_REQUEST,
            ErrorCode::Invalid,
            "Name the machine and its user.",
        );
    }
    if user == "root" {
        return fail(
            StatusCode::BAD_REQUEST,
            ErrorCode::Invalid,
            "Run CoderHelm as your own user, not root.",
        );
    }
    let request_id = ulid::Ulid::new().to_string();
    let secret = token::secret(token::DEVICE_CODE_PREFIX);
    let e = Enrol {
        request_id: request_id.clone(),
        secret_hash: token::hash(&secret),
        match_code: token::match_code(),
        machine_name: machine,
        os: req.os,
        os_user: user,
        arch: clean(&req.arch, 16),
        runner_version: clean(&req.runner_version, 32),
        state: "pending".into(),
        expires: now() + runner_api::enrol::CODE_SECS,
        ..Default::default()
    };
    if let Err(err) = tables(&state).put_enrol(&e).await {
        return unavailable("Consent request not saved", err);
    }
    let app = common::public_urls::app_url_from_env()
        .trim_end_matches('/')
        .to_string();
    let uri = format!("{app}/machine/connect");
    ok(EnrolStarted {
        device_code: format!("{secret}.{request_id}"),
        request_id: request_id.clone(),
        match_code: e.match_code,
        verification_uri_complete: format!("{uri}?request={request_id}"),
        verification_uri: uri,
        interval_secs: runner_api::enrol::POLL_INTERVAL_SECS,
        expires_in_secs: runner_api::enrol::CODE_SECS as u64,
    })
}

/// The request id in a device code, and its secret.
fn split_code(code: &str) -> Option<(&str, &str)> {
    let (secret, id) = code.rsplit_once('.')?;
    (secret.starts_with(token::DEVICE_CODE_PREFIX) && !id.is_empty()).then_some((secret, id))
}

fn pending(code: ErrorCode, msg: &str) -> Response {
    fail(StatusCode::BAD_REQUEST, code, msg)
}

/// The machine swaps its device code for tokens once the person allowed it.
#[utoipa::path(post, path = "/api/runner/enrol/token", tag = "Runner", request_body = EnrolToken,
    responses((status = 200, body = Tokens), (status = 400, body = ErrorBody, description = "authorization_pending, slow_down, expired_token or access_denied")))]
pub async fn enrol_token(State(state): State<Shared>, Json(req): Json<EnrolToken>) -> Response {
    let Some((secret, id)) = split_code(&req.device_code) else {
        return pending(ErrorCode::ExpiredToken, "Start again: coderhelm setup");
    };
    let t = tables(&state);
    let mut e = match t.enrol(id).await {
        Ok(Some(e)) => e,
        Ok(None) => return pending(ErrorCode::ExpiredToken, "Start again: coderhelm setup"),
        Err(err) => return unavailable("Consent request not read", err),
    };
    use subtle::ConstantTimeEq;
    if !bool::from(
        token::hash(secret)
            .as_bytes()
            .ct_eq(e.secret_hash.as_bytes()),
    ) {
        return pending(ErrorCode::ExpiredToken, "Start again: coderhelm setup");
    }
    let t_now = now();
    if e.expires < t_now && e.state != "allowed" {
        return pending(
            ErrorCode::ExpiredToken,
            "The request expired. Start again: coderhelm setup",
        );
    }
    match e.state.as_str() {
        "denied" => return pending(ErrorCode::AccessDenied, "The connection was declined."),
        "taken" => {
            return pending(
                ErrorCode::ExpiredToken,
                "This request was already used. Start again: coderhelm setup",
            )
        }
        "allowed" => {}
        _ => {
            let fast = t_now - e.last_poll < runner_api::enrol::POLL_INTERVAL_SECS as i64 - 1;
            let mut next = e.clone();
            next.last_poll = t_now;
            let _ = t.update_enrol(&next, "pending").await;
            return if fast {
                pending(ErrorCode::SlowDown, "Poll more slowly.")
            } else {
                pending(
                    ErrorCode::AuthorizationPending,
                    "Waiting for you to allow it in the browser.",
                )
            };
        }
    }
    // Hand out the tokens once.
    let device_id = ulid::Ulid::new().to_string();
    let refresh = token::refresh_for(&device_id, &state.secrets.jwt_secret);
    let device = Device {
        device_id,
        team_id: e.team_id.clone(),
        person_id: e.person_id.clone(),
        person_name: e.person_name.clone(),
        machine_name: e.machine_name.clone(),
        os: e.os,
        os_user: e.os_user.clone(),
        arch: e.arch.clone(),
        created_at: rfc(t_now),
        state: "active".into(),
        refresh_hash: token::hash(&refresh),
        refresh_until: t_now + runner_api::enrol::REFRESH_DAYS * 86_400,
        last_seen: t_now,
        session: e.session.clone(),
        ..Default::default()
    };
    let mut taken = e.clone();
    taken.state = "taken".into();
    taken.device_id = device.device_id.clone();
    match t.update_enrol(&taken, "allowed").await {
        Ok(Write::Done) => {}
        Ok(Write::Refused) => {
            return pending(ErrorCode::ExpiredToken, "This request was already used.")
        }
        Err(err) => return unavailable("Consent request not updated", err),
    }
    if let Err(err) = t.put_device(&device).await {
        return unavailable("Runner device not saved", err);
    }
    e.device_id = device.device_id.clone();
    t.audit(
        &e.team_id,
        &format!("runner:{}", device.device_id),
        action::RUNNER_REGISTERED,
        "",
        &format!("{} ({})", e.machine_name, e.person_name),
    )
    .await;
    info!(team = %e.team_id, device = %device.device_id, "Runner connected");
    ok(Tokens {
        access_token: token::issue_runner(
            &e.person_id,
            &e.team_id,
            &device.device_id,
            &device.refresh_hash,
            &state.secrets.jwt_secret,
            t_now as u64,
        ),
        expires_in: runner_api::enrol::ACCESS_SECS,
        refresh_token: refresh,
        device_id: device.device_id,
        team_id: e.team_id,
        team_name: e.team_name,
        person_name: e.person_name,
        person_id: e.person_id,
        scope: runner_api::SCOPE.into(),
    })
}

/// A new access token, and a new refresh token in place of the one given.
/// One already replaced is refused, and removes the machine when it can only
/// be a copy; an unknown one is only refused. The rule is in `signin.rs`.
#[utoipa::path(post, path = "/api/runner/token/refresh", tag = "Runner", request_body = Refresh,
    responses((status = 200, body = Tokens), (status = 401, body = ErrorBody)))]
pub async fn refresh(State(state): State<Shared>, Json(req): Json<Refresh>) -> Response {
    let t = tables(&state);
    let team = match t.device_team(&req.device_id).await {
        Ok(Some(t)) => t,
        Ok(None) => return revoked(""),
        Err(e) => return unavailable("Runner device not read", e),
    };
    let d = match t.device(&team, &req.device_id).await {
        Ok(Some(d)) if d.active() => d,
        Ok(d) => return revoked(&d.unwrap_or_default().removed_reason),
        Err(e) => return unavailable("Runner device not read", e),
    };
    let given = token::hash(&req.refresh_token);
    let t_now = now();
    let signed = token::given_to(&req.refresh_token, &d.device_id, &state.secrets.jwt_secret);
    let until = match signin::judge(&d, &given, signed, t_now) {
        signin::Given::Good { until } => until,
        signin::Given::JustReplaced => {
            info!(device = %d.device_id, "Two refreshes at once: the second was refused");
            return being_refreshed();
        }
        signin::Given::Unknown => {
            // Counted per machine and only for tokens like this one, so the
            // machine's own refreshes are never held up.
            if crate::middleware::rate_limit::allow_shared(
                &state,
                "runner_unknown_token",
                &d.device_id,
                20,
                3600,
            )
            .await
            .is_err()
            {
                return fail(
                    StatusCode::TOO_MANY_REQUESTS,
                    ErrorCode::RateLimited,
                    "Too many tries with a sign-in CoderHelm doesn't know. Wait an hour.",
                );
            }
            warn!(device = %d.device_id, "A refresh token that isn't known to be this machine's was refused");
            return fail(
                StatusCode::UNAUTHORIZED,
                ErrorCode::Unauthorized,
                "CoderHelm doesn't know this sign-in. Connect the machine again: coderhelm setup",
            );
        }
        signin::Given::LostTwice => {
            return fail(
                StatusCode::UNAUTHORIZED,
                ErrorCode::Unauthorized,
                "This machine's sign-in was renewed, but it never got the new one. Connect it again: coderhelm setup",
            )
        }
        signin::Given::Reused => {
            remove_device(&state, &d, runner_api::REFRESH_REUSED, "system").await;
            return revoked(runner_api::REFRESH_REUSED);
        }
    };
    if until < t_now {
        return fail(
            StatusCode::UNAUTHORIZED,
            ErrorCode::Unauthorized,
            "This machine hasn't checked in for 7 days. Connect it again: coderhelm setup",
        );
    }
    match super::live_member(&state, &team, &d.person_id, &d.session).await {
        Ok(Some(_)) => {}
        Ok(None) => {
            remove_device(&state, &d, "member_removed", "system").await;
            return member_gone();
        }
        Err(r) => return r,
    }
    let next = token::refresh_for(&d.device_id, &state.secrets.jwt_secret);
    let next_hash = token::hash(&next);
    let lost_answer = given != d.refresh_hash;
    match t
        .rotate_refresh(
            &team,
            &d.device_id,
            &d.refresh_hash,
            &next_hash,
            t_now + runner_api::enrol::REFRESH_DAYS * 86_400,
            &signin::replaced(&d, &given, &next_hash, until, t_now),
            lost_answer,
        )
        .await
    {
        Ok(Write::Done) => {}
        // Another refresh, or a removal, came between: the machine's next
        // try reads which.
        Ok(Write::Refused) => return being_refreshed(),
        Err(e) => return unavailable("Refresh token not rotated", e),
    }
    if lost_answer {
        t.audit(
            &team,
            &format!("runner:{}", d.device_id),
            action::RUNNER_SIGNIN_RENEWED,
            "",
            &format!("{} (its last answer never arrived)", d.machine_name),
        )
        .await;
        common::local_runs::send::signin_renewed(
            &super::dash::send_ctx(&state),
            &team,
            &d.person_id,
            &d.device_id,
        )
        .await;
    }
    let team_name = String::new();
    ok(Tokens {
        access_token: token::issue_runner(
            &d.person_id,
            &team,
            &d.device_id,
            &next_hash,
            &state.secrets.jwt_secret,
            t_now as u64,
        ),
        expires_in: runner_api::enrol::ACCESS_SECS,
        refresh_token: next,
        device_id: d.device_id,
        team_id: team,
        team_name,
        person_name: d.person_name,
        person_id: d.person_id,
        scope: runner_api::SCOPE.into(),
    })
}

/// The machine signs itself out (`coderhelm uninstall`): removed, its runs
/// go to the cloud.
#[utoipa::path(post, path = "/api/runner/signout", tag = "Runner",
    responses((status = 204), (status = 401, body = ErrorBody)))]
pub async fn signout(State(state): State<Shared>, headers: HeaderMap) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    remove_device(
        &state,
        &c.device,
        "signed_out",
        &format!("runner:{}", c.device.device_id),
    )
    .await;
    axum::response::IntoResponse::into_response(StatusCode::NO_CONTENT)
}

// ── The poll ───────────────────────────────────────────────────────────

/// The person's settings as this machine follows them.
pub fn person_state(
    set: &runner_api::machines::PersonSettings,
    device: &Device,
    team: &super::Team,
) -> PersonState {
    let allowable = &team.policy.local_runs.allowable_commands;
    PersonState {
        on: set.on,
        team_work: set
            .team_work
            .get(&device.device_id)
            .cloned()
            .unwrap_or_default(),
        paused: set.paused || device.paused,
        repos: set.repos.clone(),
        slots: set.slots.clamp(1, 3),
        pause_on_low_battery: set.pause_on_low_battery,
        ask_before_start: set.ask_before_start,
        allowed_commands: set
            .allowed_commands
            .get(&device.device_id)
            .map(|v| {
                v.iter()
                    .filter(|c| c.on && runner_api::commands::person_may_allow(allowable, &c.shape))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default(),
        removed_commands: set
            .allowed_commands
            .get(&device.device_id)
            .map(|v| {
                v.iter()
                    .filter(|c| {
                        !c.on && runner_api::commands::denied_first_word(&c.shape).is_none()
                    })
                    .cloned()
                    .collect()
            })
            .unwrap_or_default(),
        allowed_domains: set
            .allowed_domains
            .get(&device.device_id)
            .map(|v| {
                v.iter()
                    .filter(|d| d.on && runner_api::asks::domain_refusal(&d.host).is_none())
                    .cloned()
                    .collect()
            })
            .unwrap_or_default(),
        // Filled in by the poll from the person's notification choices.
        notify: Default::default(),
        services: services_grants(set, device, team),
        local_review: set.local_review && team.policy.local_runs.local_review,
        setup: own_setup_for(set, device, team),
        setup_off: team.policy.local_runs.own_setup.on.then(|| {
            set.setup_off
                .get(&device.device_id)
                .cloned()
                .unwrap_or_default()
        }),
        list_again: device.looked_at,
        owner_answers: true,
        shows_mcp: true,
        mcp_were_on: set
            .mcp_were_on
            .get(&device.device_id)
            .cloned()
            .unwrap_or_default(),
        mcp: if team.policy.local_runs.own_mcp.on {
            set.mcp.get(&device.device_id).cloned().unwrap_or_default()
        } else {
            Vec::new()
        },
        allowed_tools: if team.policy.local_runs.own_mcp.on {
            set.allowed_tools
                .get(&device.device_id)
                .map(|v| {
                    v.iter()
                        .filter(|t| {
                            t.on && team.policy.local_runs.own_mcp.refuses(&t.server).is_none()
                        })
                        .cloned()
                        .collect()
                })
                .unwrap_or_default()
        } else {
            Vec::new()
        },
        projects: projects_for(set, device, team),
        keep_awake: set.keep_awake,
        open_window: set.open_window,
        low_priority: set.low_priority,
        // Filled in by the poll from the team's repositories.
        team_repos: Vec::new(),
        plan_folder: set
            .plan_folder
            .get(&device.device_id)
            .cloned()
            .unwrap_or_default(),
    }
}

/// This machine's "How this repo runs on your machine" choices, per
/// repository: only those the person saved, and only for repositories the
/// team allows on local runs.
pub fn projects_for(
    set: &runner_api::machines::PersonSettings,
    device: &Device,
    team: &super::Team,
) -> std::collections::BTreeMap<String, runner_api::project::RepoProject> {
    set.projects
        .get(&device.device_id)
        .map(|by_repo| {
            by_repo
                .iter()
                .filter(|(r, p)| {
                    p.confirmed && p.invalid().is_none() && team.policy.local_runs.repo_allowed(r)
                })
                .map(|(r, p)| (r.clone(), p.clone()))
                .collect()
        })
        .unwrap_or_default()
}

/// This machine's "Use my setup" picks, per repository, within the team's
/// bounds and the machine's own list (only tools it says are read only),
/// without what the person turned off everywhere. An entry with nothing on
/// is kept: it says the person wants none of it there.
pub fn own_setup_for(
    set: &runner_api::machines::PersonSettings,
    device: &Device,
    team: &super::Team,
) -> std::collections::BTreeMap<String, runner_api::setup::RepoSetup> {
    let policy = &team.policy.local_runs.own_setup;
    let inv = device.beat.as_ref().and_then(|b| b.setup.as_ref());
    let off = set
        .setup_off
        .get(&device.device_id)
        .cloned()
        .unwrap_or_default();
    set.setup
        .get(&device.device_id)
        .map(|by_repo| {
            by_repo
                .iter()
                .map(|(repo, pick)| (repo.clone(), off.cut(&pick.within(policy, inv))))
                .collect()
        })
        .unwrap_or_default()
}

/// The machine's setup list, cut to what a heartbeat keeps.
pub fn trim_inventory(inv: &mut runner_api::setup::SetupInventory) {
    let cut = |s: &mut String, n: usize| {
        if s.chars().count() > n {
            *s = s.chars().take(n).collect();
        }
    };
    inv.skills.truncate(50);
    inv.agents.truncate(50);
    inv.mcp.truncate(30);
    inv.toolchains.truncate(20);
    for i in inv.skills.iter_mut().chain(inv.agents.iter_mut()) {
        cut(&mut i.description, 200);
        cut(&mut i.source, 100);
        cut(&mut i.refused, 120);
        i.description = runner_api::scan::scrub(&i.description);
    }
    for m in &mut inv.mcp {
        m.tools.truncate(50);
    }
}

/// Local services this machine may start: the team's block and the
/// person's choice for each repository on this machine, the person's
/// numbers clamped to the team's. A repository the machine reports with no
/// choice is on (`RepoServices::unset`). Empty when either side is off.
pub fn services_grants(
    set: &runner_api::machines::PersonSettings,
    device: &Device,
    team: &super::Team,
) -> Vec<runner_api::services::Grant> {
    let policy = &team.policy.local_runs;
    let mut mine: Vec<runner_api::services::RepoServices> = set
        .services
        .get(&device.device_id)
        .cloned()
        .unwrap_or_default();
    for r in device.beat.iter().flat_map(|b| b.repos.iter()) {
        if !mine.iter().any(|c| c.repo.eq_ignore_ascii_case(&r.repo)) {
            mine.push(runner_api::services::RepoServices::unset(&r.repo));
        }
    }
    mine.iter()
        .filter(|c| policy.repo_allowed(&c.repo))
        .filter_map(|c| runner_api::services::grant(&policy.services, c))
        .take(200)
        .collect()
}

/// Takes an ended run's round off the person's queue. What it was for stays
/// on the run while Retry goes on with it, and one that a review began in its
/// place meanwhile stays where it is.
async fn forget_work(t: &Tables, w: &Work, run: &RunRecord) {
    let gone = match run.keeps_round(w) {
        true => t.end_work(w).await,
        false => t.drop_work(w).await,
    };
    if let Err(e) = gone {
        warn!(error = %e, run = %w.run_id, "Round of an ended run not removed");
    }
}

/// A run its person ended: the machine's lease and its round go.
/// A person ended the run this machine held: its lease is given back at
/// the record's own epoch (the cancel moved it past the machine's, so the
/// machine's epoch would be refused), only while this machine still holds
/// it, and the run leaves the person's queue. Nothing the machine sends
/// for it lands after this, so the cancel's work counts as stopped.
///
/// The cancel moves the epoch right after the status, so `lease` may be from
/// before that. This is the machine's last beat for the run: a refused
/// release reads the run again, or the lease would stay until it runs out.
pub(super) async fn give_up(
    state: &AppState,
    t: &Tables,
    c: &Caller,
    run: &str,
    lease: &common::local_runs::lease::Lease,
) {
    let (team, person) = (&c.device.team_id, &c.device.person_id);
    let mut lease = lease.clone();
    for _ in 0..3 {
        if lease.holder != c.holder() {
            break;
        }
        let gave = t.release(team, run, &c.holder(), lease.epoch, &[]).await;
        let read = match gave {
            Ok(Write::Done) => break,
            Ok(Write::Refused) => t.run_local(team, run).await,
            Err(e) => Err(e),
        };
        match read {
            Ok(Some(rec)) if common::run_status::ended_by_person(&rec.status) => lease = rec.lease,
            // It goes on meanwhile: the lease is that round's.
            Ok(_) => break,
            Err(e) => {
                warn!(error = %e, run, "Lease of a cancelled run not released");
                break;
            }
        }
    }
    if let Err(e) = t.delete_work(team, person, run).await {
        warn!(error = %e, run, "Round of a cancelled run not removed");
    }
    common::run_cancel::settle_if_idle(
        &state.dynamo,
        &state.config.runs_table_name,
        &c.device.team_id,
        run,
        now(),
    )
    .await;
}

/// The waiting round's run when it ended with it (one that can't be read
/// didn't).
async fn ended(t: &Tables, w: &Work) -> Option<RunRecord> {
    let run = t.run_local(&w.team_id, &w.run_id).await.ok().flatten()?;
    run.round_over(w).then_some(run)
}

async fn renew_held(
    state: &AppState,
    c: &Caller,
    team: &super::Team,
    req: &PollRequest,
) -> Vec<LeaseAnswer> {
    let t = tables(state);
    let holder = c.holder();
    let t_now = now();
    let mut out = Vec::new();
    for h in req.held.iter().take(10) {
        let rec = match t.run_local(&c.device.team_id, &h.run_id).await {
            Ok(Some(r)) => r,
            Ok(None) => {
                out.push(moved(h, "The run no longer exists."));
                continue;
            }
            Err(e) => {
                warn!(error = %e, "Run not read for a heartbeat");
                continue;
            }
        };
        // A person cancelled or closed the run: Stop, which every runner
        // knows, on this beat, before whose lease it is (an upload may have
        // given it back). The round is over: the lease is given back and
        // the run leaves the person's queue (`give_up`).
        if common::run_status::ended_by_person(&rec.status) {
            give_up(state, &t, c, &h.run_id, &rec.lease).await;
            out.push(LeaseAnswer {
                verdict: LeaseVerdict::Stop,
                cancelled: true,
                ..moved(h, CANCELLED_REASON)
            });
            continue;
        }
        if !rec.lease.is(&holder, h.epoch) {
            // The person took the run over: a runner that keeps the copy
            // for them is told so (`runner_api::handed`).
            if hands_over(&rec, &c.device.person_id, req) {
                out.push(LeaseAnswer {
                    verdict: LeaseVerdict::HandedOver,
                    ..moved(h, "You took the run over; its copy stays on this machine.")
                });
            } else {
                out.push(moved(h, "The run moved on."));
            }
            continue;
        }
        if team.paused() || !team.on() {
            out.push(LeaseAnswer {
                run_id: h.run_id.clone(),
                verdict: LeaseVerdict::Stop,
                epoch: h.epoch,
                lease_until: String::new(),
                run_token: String::new(),
                reason: "Your team paused runs on people's machines.".into(),
                cancelled: false,
                steer: Vec::new(),
            });
            continue;
        }
        // A held run beats every few seconds (`HELD_POLL_MS`): the lease is
        // written again only once it has run a while, not on every beat.
        let fresh = renew_due(rec.lease.until, t_now);
        let renewed = if fresh {
            t.renew(&c.device.team_id, &h.run_id, &holder, h.epoch, t_now)
                .await
        } else {
            Ok(Write::Done)
        };
        match renewed {
            Ok(Write::Done) => {
                let until = if fresh {
                    t_now + runner_api::LEASE_SECS
                } else {
                    rec.lease.until
                };
                // Interrupted at the machine, or going on again: the run's
                // page says so.
                let shown = match (h.interrupted, rec.state) {
                    (true, st) if st != Some(LocalState::Interrupted) => {
                        Some(LocalState::Interrupted)
                    }
                    (false, Some(LocalState::Interrupted)) => Some(LocalState::Running),
                    _ => None,
                };
                let mut set = Vec::new();
                if let Some(st) = shown {
                    let word = common::local_runs::store::state_str(st);
                    set.push(("local_state", s(word)));
                }
                // Since when: what else is written meanwhile (work it sends)
                // doesn't start the wait again, and going on ends it.
                match (h.interrupted, rec.interrupted_at) {
                    (true, 0) => set.push((INTERRUPTED_AT, n(t_now))),
                    (false, at) if at != 0 => set.push((INTERRUPTED_AT, n(0))),
                    _ => {}
                }
                if !set.is_empty() {
                    // Only while this machine still holds the round: a
                    // person may have taken it over since it was read, and
                    // "taken over" is what keeps their copy.
                    match t
                        .fenced(&c.device.team_id, &h.run_id, &holder, h.epoch, &set, None)
                        .await
                    {
                        Ok(Write::Done) => {}
                        // The next beat says whose it is now.
                        Ok(Write::Refused) => continue,
                        Err(e) => {
                            warn!(error = %e, run = %h.run_id, "Interrupted state not kept")
                        }
                    }
                }
                // Its person left it for as long as a run waits: the machine
                // sends what it has and gives the round back (`finish`). Not
                // while something said to it is still on its way.
                if h.interrupted && rec.interrupted_too_long(t_now) {
                    let runs = &state.config.runs_table_name;
                    let team_id = &c.device.team_id;
                    let said = common::steer::read(&state.dynamo, runs, team_id, &h.run_id).await;
                    if said.is_ok_and(|all| !all.iter().flatten().any(|m| m.waiting())) {
                        out.push(LeaseAnswer {
                            verdict: LeaseVerdict::Stop,
                            ..moved(h, "Nobody went on with it for 3 days.")
                        });
                        continue;
                    }
                }
                // The data claims are worked out again: an admin who turned
                // a source off, or a person who lost access, is seen here.
                // A failed read renews with no data claims for this lease
                // only (said in the log); the next renewal reads again.
                let (data, _) =
                    super::data::scope(state, &team.policy.local_runs.data, &rec.repo, &c.member)
                        .await
                        .unwrap_or_else(|e| {
                            tracing::warn!(error = %e, run = %h.run_id, "Data claims not read at a renewal");
                            Default::default()
                        });
                out.push(LeaseAnswer {
                    run_id: h.run_id.clone(),
                    verdict: LeaseVerdict::Held,
                    epoch: h.epoch,
                    lease_until: rfc(until),
                    run_token: run_token(state, c, &rec, team, &data, until, &rec.repos),
                    reason: String::new(),
                    cancelled: false,
                    // What people told the run since, for a runner that
                    // puts it into its session (`runner_api::steer`).
                    steer: if req.can.iter().any(|w| w == runner_api::steer::CAN_STEER) {
                        super::steer::waiting_for(state, &c.device.team_id, &h.run_id).await
                    } else {
                        Vec::new()
                    },
                });
            }
            // Someone took it since it was read: the next look says who, and
            // whether this machine keeps the copy.
            Ok(Write::Refused) => {}
            Err(e) => warn!(error = %e, "Lease not renewed"),
        }
    }
    out
}

/// Whether a held round the person took over is answered `handed_over`:
/// the run is taken over by this machine's person, and the runner said it
/// keeps the copy.
pub fn hands_over(rec: &RunRecord, person: &str, req: &PollRequest) -> bool {
    theirs_now(rec, person)
        && req
            .can
            .iter()
            .any(|c| c == runner_api::handed::CAN_HAND_OVER)
}

/// Whether this person holds the run after taking it over.
fn theirs_now(rec: &RunRecord, person: &str) -> bool {
    rec.state == Some(LocalState::TakenOver)
        && rec.lease.holder == super::session::person_holder(person)
}

/// Whether a held lease is written again on this beat: once it has used 30
/// seconds of its time.
pub fn renew_due(until: i64, now: i64) -> bool {
    until - now <= runner_api::LEASE_SECS - 30
}

/// What a runner is told when a person cancelled its run.
pub const CANCELLED_REASON: &str = "The run was cancelled.";

/// How often a runner holding a run beats: often enough that a Cancel
/// reaches it within about five seconds. Older runners take the smaller of
/// this and their own 30 seconds, so they beat this often too.
pub const HELD_POLL_MS: u64 = 4_000;

fn moved(h: &runner_api::poll::HeldRun, why: &str) -> LeaseAnswer {
    LeaseAnswer {
        run_id: h.run_id.clone(),
        verdict: LeaseVerdict::EpochMoved,
        epoch: h.epoch,
        lease_until: String::new(),
        run_token: String::new(),
        reason: why.into(),
        cancelled: false,
        steer: Vec::new(),
    }
}

fn run_token(
    state: &AppState,
    c: &Caller,
    rec: &RunRecord,
    team: &super::Team,
    data: &super::token::DataClaims,
    until: i64,
    repos: &[String],
) -> String {
    token::issue_run_with_repos(
        &c.device.person_id,
        &c.device.team_id,
        &c.device.device_id,
        &rec.run_id,
        rec.round,
        rec.lease.epoch,
        &rec.repo,
        &rec.ticket_key,
        &team.policy.local_runs.knowledge_bases,
        data,
        repos,
        until,
        &state.secrets.jwt_secret,
        now() as u64,
    )
}

/// Whether this machine can take the waiting round `w` now, its room aside.
fn may_take(
    w: &Work,
    run: Option<&RunRecord>,
    person: &PersonState,
    goes_on: bool,
    machine: &common::local_runs::route::Machine,
    team: &super::Team,
    t_now: i64,
) -> bool {
    let roomy = common::local_runs::route::Machine {
        busy: 0,
        free_slots: 1,
        ..machine.clone()
    };
    w.not_before() <= t_now
        && offer_of(w).allowed_by(person)
        && goes_on::may_have(run, w, goes_on)
        // A follow-up goes only to the machine its run started on.
        && common::local_runs::follow::offer_to(&w.target_device, &machine.device_id)
        && common::local_runs::route::ready_for(&roomy, &w.repo, &team.policy.local_runs, t_now)
}

/// The person's waiting rounds by run: since when each waits, and its place
/// among those this machine takes next, in the order [`make_offers`] goes (0
/// for one it can't take now).
pub(super) async fn line_of(
    state: &AppState,
    c: &Caller,
) -> Result<HashMap<String, (String, u32)>, String> {
    let t = tables(state);
    let (id, t_now) = (&c.device, now());
    let mut works = t.works(&id.team_id, &id.person_id).await?;
    works.retain(|w| w.state != "claimed");
    if works.is_empty() {
        return Ok(HashMap::new());
    }
    works.sort_by_key(|w| common::local_runs::follow::queue_order(w.follow_up, &w.created_at));
    let team = super::team(state, &id.team_id).await?;
    let settings = t.settings_of(&id.team_id, &id.person_id).await?;
    let person = person_state(&settings, id, &team);
    let takes = !person.paused && !team.paused() && team.on();
    let (goes_on, machine) = (goes_on::can(id), id.for_route(0));
    let mut out = HashMap::new();
    let mut place = 0;
    let runs = works.iter().map(|w| t.run_local(&w.team_id, &w.run_id));
    let runs = futures::future::join_all(runs).await;
    for (w, run) in works.into_iter().zip(runs) {
        let run = run?;
        // A run that ended while it waited is offered to nobody.
        if run.as_ref().is_some_and(|r| r.round_over(&w)) {
            continue;
        }
        let waits = w.state == "queued" || (w.state == "offered" && w.offer_until < t_now);
        let next =
            takes && waits && may_take(&w, run.as_ref(), &person, goes_on, &machine, &team, t_now);
        place += u32::from(next);
        out.insert(w.run_id, (w.created_at, if next { place } else { 0 }));
    }
    Ok(out)
}

/// Offers for this machine: the person's waiting rounds it can take now.
async fn make_offers(
    state: &AppState,
    c: &Caller,
    team: &super::Team,
    req: &PollRequest,
    person: &PersonState,
) -> Vec<Offer> {
    let t = tables(state);
    let t_now = now();
    let mut works = match t.works(&c.device.team_id, &c.device.person_id).await {
        Ok(w) => w,
        Err(e) => {
            warn!(error = %e, "Waiting rounds not read");
            return Vec::new();
        }
    };
    // A run that ended while it waited isn't offered to anyone.
    let mut gone = Vec::new();
    let mut runs = HashMap::new();
    for w in works.iter().filter(|w| w.state != "claimed") {
        let Ok(Some(run)) = t.run_local(&w.team_id, &w.run_id).await else {
            continue;
        };
        if run.round_over(w) {
            forget_work(&t, w, &run).await;
            gone.push(w.run_id.clone());
        }
        runs.insert(w.run_id.clone(), run);
    }
    let goes_on = goes_on::can(&Device {
        beat: Some(req.clone()),
        ..c.device.clone()
    });
    works.retain(|w| !gone.contains(&w.run_id));
    // Follow-ups on open pull requests first, then new tickets, oldest
    // first in each (`follow::queue_order`).
    works.sort_by_key(|w| common::local_runs::follow::queue_order(w.follow_up, &w.created_at));
    let busy = works
        .iter()
        .filter(|w| {
            (w.state == "claimed" && w.device == c.device.device_id)
                || (w.state == "offered"
                    && w.offer_device == c.device.device_id
                    && w.offer_until >= t_now)
        })
        .count() as u32;
    let mut offers = Vec::new();
    // Offers still open for this machine are said again.
    for w in works.iter().filter(|w| {
        w.state == "offered" && w.offer_device == c.device.device_id && w.offer_until >= t_now
    }) {
        offers.push(offer_of(w));
    }
    // Team work routed here still comes with the person's own tickets off;
    // only the kinds they allow on this machine (`Offer::allowed_by`).
    if person.paused || req.paused || team.paused() || !team.on() {
        return offers;
    }
    if !person.on && person.team_work.is_empty() {
        return offers;
    }
    // As this poll says it is now (the record holds the previous beat).
    let mut now_dev = c.device.clone();
    now_dev.beat = Some(req.clone());
    let mut machine = now_dev.for_route(busy);
    machine.last_seen = t_now;
    machine.free_slots = req.free_slots.min(person.slots);
    for w in works
        .iter()
        .filter(|w| w.state == "queued" || (w.state == "offered" && w.offer_until < t_now))
    {
        if machine.busy >= machine.free_slots {
            break;
        }
        if !may_take(
            w,
            runs.get(&w.run_id),
            person,
            goes_on,
            &machine,
            team,
            t_now,
        ) {
            continue;
        }
        let offer_id = ulid::Ulid::new().to_string();
        let until = t_now + runner_api::OFFER_SECS;
        match t
            .offer(w, &c.device.device_id, &offer_id, until, t_now)
            .await
        {
            Ok(Write::Done) => {
                machine.busy += 1;
                let mut w2 = w.clone();
                w2.offer_id = offer_id;
                w2.offer_device = c.device.device_id.clone();
                w2.offer_until = until;
                // Held for the person's yes when they ask before each start.
                let shown = if (person.ask_before_start || w.ask) && !w.start_approved {
                    "awaiting_start"
                } else {
                    "offered"
                };
                let said = t
                    .set_run_unless_taken(
                        &w.team_id,
                        &w.run_id,
                        &[
                            ("local_state", s(shown)),
                            ("runner_device", s(&c.device.device_id)),
                            ("runner_machine", s(&c.device.machine_name)),
                        ],
                    )
                    .await;
                if let Ok(Write::Refused) = said {
                    // Its person took it over just now: nothing waits for a
                    // machine any more.
                    if let Err(e) = t.delete_work(&w.team_id, &w.person_id, &w.run_id).await {
                        warn!(error = %e, run = %w.run_id, "A taken over run's round not removed");
                    }
                    continue;
                }
                t.audit(
                    &w.team_id,
                    &format!("runner:{}", c.device.device_id),
                    action::LOCAL_RUN_OFFERED,
                    &w.run_id,
                    &w.ticket_key,
                )
                .await;
                offers.push(offer_of(&w2));
            }
            Ok(Write::Refused) => {}
            Err(e) => warn!(error = %e, "Offer not made"),
        }
    }
    offers
}

fn offer_of(w: &Work) -> Offer {
    Offer {
        offer_id: w.offer_id.clone(),
        run_id: w.run_id.clone(),
        round: w.round,
        round_kind: w.kind(),
        ticket_key: w.ticket_key.clone(),
        repo: w.repo.clone(),
        expires_at: rfc(w.offer_until),
        approved: w.start_approved,
        ask: w.ask,
        link: common::local_runs::links::Page::Run(&w.run_id).url(),
        team_kind: w.team_kind,
    }
}

/// Notices for the person's machines this machine hasn't acknowledged
/// yet, after recording the ones it acknowledged
/// (`common::local_runs::send::offer`). A notice stays for the person's
/// other machines, and is offered again until acknowledged.
async fn take_notices(
    state: &AppState,
    c: &Caller,
    acks: &[runner_api::notify::NoticeAck],
    desktop: Option<&runner_api::notify::DesktopHealth>,
    runner_version: &str,
) -> Vec<Notice> {
    common::local_runs::send::offer(
        &state.dynamo,
        &state.config.settings_table_name,
        &c.device.team_id,
        &c.device.person_id,
        &common::local_runs::send::Answering {
            device: &c.device.device_id,
            machine_name: &c.device.machine_name,
            tool: desktop.map_or("", |d| d.tool.as_str()),
            runner_version,
            mac: c.device.os == runner_api::Os::Macos,
        },
        acks,
        desktop.is_some(),
    )
    .await
}

/// An offer waits for the person's yes, and none of their machines can
/// show the question (notifications are off on every one): it is emailed
/// now, as every other moment those machines would show
/// (`common::local_runs::send::tell`). Once per offer round.
async fn ask_start_by_email(
    state: &AppState,
    c: &Caller,
    req: &PollRequest,
    person: &runner_api::poll::PersonState,
    offers: &[runner_api::poll::Offer],
) {
    if !person.ask_before_start
        || !req.desktop.as_ref().is_some_and(|d| !d.ok)
        || offers.iter().all(|o| o.approved)
    {
        return;
    }
    let devices = tables(state)
        .devices(&c.device.team_id)
        .await
        .unwrap_or_default();
    if !common::local_runs::send::desktop_off(&devices, &c.device.person_id) {
        return;
    }
    for o in offers.iter().filter(|o| !o.approved) {
        super::dash::notify(
            state,
            &c.device.team_id,
            &c.device.person_id,
            runner_api::notify::Moment::AskStart,
            "ask_start",
            &o.ticket_key,
            &o.run_id,
            o.round,
            0,
        )
        .await;
    }
}

/// Whether a runner of this version handles "Use my MCP servers" safely:
/// it approves a repository's own server only from the person's own files,
/// never from one inside the checkout, and never starts a repository's
/// program from a background listing. Older runners don't, so the server
/// turns the feature off for them until the machine updates. An unreadable
/// version is treated as old.
fn own_mcp_safe_runner(runner_version: &str) -> bool {
    runner_api::at_least(runner_version, runner_api::own_mcp::MIN_SAFE_VERSION)
}

/// The version of the `coderhelm` that asks, as it names itself; empty when
/// it doesn't, which reads as old.
fn asking_version(headers: &HeaderMap) -> &str {
    headers
        .get(axum::http::header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("coderhelm-runner/"))
        .unwrap_or_default()
}

/// Whether a runner of this version may start local services. An unreadable
/// version is treated as old.
pub fn services_runner(runner_version: &str) -> bool {
    runner_api::at_least(runner_version, runner_api::services::MIN_RUNNER)
}

/// The long poll and heartbeat.
#[utoipa::path(post, path = "/api/runner/poll", tag = "Runner", request_body = PollRequest,
    responses((status = 200, body = PollResponse), (status = 401, body = ErrorBody), (status = 403, body = ErrorBody)))]
pub async fn poll(
    State(state): State<Shared>,
    headers: HeaderMap,
    Json(req): Json<PollRequest>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    if req.protocol != runner_api::PROTOCOL {
        return fail(StatusCode::UPGRADE_REQUIRED, ErrorCode::RunnerTooOld, "This CoderHelm app is too old for this server. It updates by itself between runs: coderhelm update");
    }
    let t = tables(&state);
    let mut beat = req.clone();
    beat.toolchain.truncate(20);
    beat.repos.truncate(100);
    beat.held.truncate(10);
    beat.copies.truncate(10);
    for c in &mut beat.copies {
        c.back_failed = c.back_failed.chars().take(500).collect();
        c.failed = c.failed.chars().take(500).collect();
        c.no_copy = c.no_copy.chars().take(40).collect();
    }
    beat.suggestions.truncate(100);
    for sug in beat.suggestions.iter_mut() {
        sug.shape = sug.shape.chars().take(200).collect();
        sug.from = sug.from.chars().take(60).collect();
    }
    beat.notes.truncate(16);
    for n in beat.notes.iter_mut() {
        // Words are the server's; a machine sends kinds and short details.
        n.detail = n.detail.chars().take(80).collect();
        n.line.clear();
        n.fix.clear();
    }
    beat.unchecked.truncate(16);
    for u in beat.unchecked.iter_mut() {
        *u = runner_api::unchecked::Unchecked::new(u.check, &u.detail, &u.reason);
    }
    beat.docker = beat
        .docker
        .take()
        .map(runner_api::services::DockerFound::fit);
    if let Some(inv) = beat.setup.as_mut() {
        trim_inventory(inv);
    }
    beat.own_mcp = beat
        .own_mcp
        .take()
        .map(runner_api::own_mcp::OwnMcpInventory::fit);
    beat.projects = beat.projects.take().map(|p| p.fit());
    if let Ok(Write::Refused) = t
        .beat(&c.device.team_id, &c.device.device_id, &beat, now())
        .await
    {
        // Removed since the call was checked: say why, as any call does.
        let d = t.device(&c.device.team_id, &c.device.device_id).await;
        return revoked(&d.ok().flatten().unwrap_or_default().removed_reason);
    }
    let mut team = match super::team(&state, &c.device.team_id).await {
        Ok(t) => t,
        Err(e) => return unavailable("Team policy not read for a poll", e),
    };
    // Older runners approved a repository's own MCP server from a file inside
    // the checkout and started its program from a background listing. Until
    // such a machine updates, turn "Use my MCP servers" off for it, whatever
    // the team's policy says: the runner's TeamState and this person's served
    // servers and tools all follow from `own_mcp.on`.
    if !own_mcp_safe_runner(&req.runner_version) {
        team.policy.local_runs.own_mcp.on = false;
    }
    // Local services need a runner that checks the merged file: an older one
    // gets none until it updates, and its rounds go on without them.
    if !services_runner(&req.runner_version) {
        team.policy.local_runs.services.on = false;
    }
    if !team.on() {
        // Turned off for the team: the machine wipes.
        return ok(PollResponse {
            command: Some(Command::Wipe {
                reason: WipeReason::LocalRunsOff,
            }),
            team: team.state(),
            next_poll_ms: 300_000,
            ..Default::default()
        });
    }
    // A failed read never sends the machine empty choices (team work off,
    // MCP servers and allowed commands gone): the poll fails and the
    // runner keeps what it last had.
    let settings = match t.settings_of(&c.device.team_id, &c.device.person_id).await {
        Ok(s) => s,
        Err(e) => return unavailable("Person settings not read for a poll", e),
    };
    let mut person = person_state(&settings, &c.device, &team);
    person.mcp = runner_api::own_mcp::choices_for(&person.mcp, &req.runner_version);
    person.team_repos = match team_repos(&state, &c.device.team_id, &team).await {
        Ok(r) => r,
        Err(e) => return unavailable("Team repositories not read for a poll", e),
    };
    let choices = match super::dash::notify_of(&state, &c.device.team_id, &c.device.person_id).await
    {
        Ok(n) => n,
        Err(e) => return unavailable("Notification choices not read for a poll", e),
    };
    person.notify = common::local_runs::notify::for_runner(&choices, chrono::Utc::now());
    if let Some(h) = &req.desktop {
        common::local_runs::send::desktop_health(
            &state.dynamo,
            &state.config.settings_table_name,
            &c.device.team_id,
            &c.device.person_id,
            &c.device.machine_name,
            h,
        )
        .await;
    }
    // Can this machine run tickets: the same answer Your machine shows.
    let verdict = {
        let member = super::member(&state, &c.device.team_id, &c.device.person_id)
            .await
            .ok()
            .flatten()
            .map(|m| super::dash::Person {
                id: m.sub.clone(),
                role: m.role.clone(),
                email: String::new(),
                name: String::new(),
                github_login: m.github_login.clone().unwrap_or_default(),
            });
        let mut d = c.device.clone();
        d.beat = Some(req.clone());
        d.last_seen = now();
        super::dash::verdict_of(&d, &team, member.as_ref(), &settings, now())
    };
    let wait = req.wait_secs.min(runner_api::LONG_POLL_SECS);
    let started = std::time::Instant::now();
    let mut first = true;
    let mut handed = req.handed.clone();
    // What it says to a give-back it was asked to look for.
    {
        let mut device = c.device.clone();
        device.beat = Some(beat.clone());
        device.last_seen = now();
        let member = c.member.clone();
        let c = Caller { device, member };
        super::handed::back_without_a_copy(&state, &c).await;
    }
    let mut unnamed = super::open_here::asked_there(&state, &c.device, &req).await;
    loop {
        let leases = renew_held(&state, &c, &team, &req).await;
        let offers = make_offers(&state, &c, &team, &req, &person).await;
        ask_start_by_email(&state, &c, &req, &person, &offers).await;
        // Acknowledgements are recorded once, on the first pass.
        let acks: &[runner_api::notify::NoticeAck] = if first { &req.acks } else { &[] };
        first = false;
        let notices =
            take_notices(&state, &c, acks, req.desktop.as_ref(), &req.runner_version).await;
        let command = team.paused().then_some(Command::StopAll);
        let give_back =
            super::handed::asked_back(&state, &c.device.team_id, &c.device.device_id, &mut handed)
                .await;
        let mut open = if req
            .can
            .iter()
            .any(|c| c == runner_api::open_here::CAN_OPEN_CLAUDE)
        {
            super::open_here::asked_open(&state, &c.device, &req.copies).await
        } else {
            Vec::new()
        };
        open.append(&mut unnamed);
        let done = !leases.is_empty()
            || !offers.is_empty()
            || !notices.is_empty()
            || command.is_some()
            || !give_back.is_empty()
            || !open.is_empty();
        if done || started.elapsed().as_secs() >= wait {
            return ok(PollResponse {
                offers,
                leases,
                command,
                team: team.state(),
                person: person.clone(),
                notices,
                give_back,
                open,
                verdict: Some(verdict.clone()),
                next_poll_ms: if req.held.is_empty() {
                    1000
                } else {
                    HELD_POLL_MS
                },
            });
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

// ── Claim ──────────────────────────────────────────────────────────────

/// The lease on the round `w`, with it in the run's list of rounds: written
/// only over the list as it was read, which another round of the run may
/// have changed since `before`.
pub(super) async fn claim_round(
    t: &Tables,
    w: &Work,
    holder: &str,
    at: i64,
    before: &RunRecord,
    extra: Vec<(&'static str, AttributeValue)>,
) -> Result<Option<common::local_runs::lease::Lease>, String> {
    use common::local_runs::rounds::began;
    let (team, run, kind) = (w.team_id.as_str(), w.run_id.as_str(), w.kind());
    let mut now = before.clone();
    for _ in 0..5 {
        let mut sets = extra.clone();
        sets.push(began(&now, w.round, kind, w.checks, at));
        let read = now.rounds_read.as_str();
        let lease = t.claim_over(team, run, holder, w.round, kind, at, &sets, Some(read));
        if let Some(lease) = lease.await? {
            return Ok(Some(lease));
        }
        let Some(newer) = t.run_local(team, run).await? else {
            return Ok(None);
        };
        if newer.rounds_read == now.rounds_read {
            return Ok(None);
        }
        now = newer;
    }
    Err("the run's rounds changed at every try".into())
}

/// What people wrote before this run started is in the brief, and the machine
/// has it from here. A round that starts once more says so.
async fn words_given(
    state: &AppState,
    (team, run_id): (&str, &str),
    brief: &mut runner_api::run::Brief,
    device: &str,
) {
    let runs = state.config.runs_table_name.as_str();
    let had = common::steer::read(&state.dynamo, runs, team, run_id).await;
    let had = had.ok().flatten().unwrap_or_default();
    let again = |m: &common::steer::Message| m.is_carried() && !m.picked_at.is_empty();
    if had.iter().any(again) {
        for a in brief.answers.iter_mut() {
            if let Some(q) = common::steer::given_again(&a.question) {
                a.question = q;
            }
        }
    }
    let by = format!("local:{device}");
    let db = (&state.dynamo, runs);
    if let Err(e) = common::steer::mark_given(db, (team, run_id), &by).await {
        warn!(run_id, error = %e, "Not noted that the machine has what was written to the run");
    }
}

/// Claim an offer: a new lease (epoch), a run token, a read-only clone
/// token for the one repository, and the brief.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/claim", tag = "Runner", request_body = ClaimRequest,
    params(("run_id" = String, Path)),
    responses((status = 200, body = Claimed), (status = 409, body = ErrorBody, description = "offer_gone or epoch_moved"), (status = 403, body = ErrorBody)))]
pub async fn claim(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(req): Json<ClaimRequest>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let t = tables(&state);
    let team_id = c.device.team_id.clone();
    let team = match super::team(&state, &team_id).await {
        Ok(t) => t,
        Err(e) => return unavailable("Team policy not read for a claim", e),
    };
    if !team.on() || team.paused() {
        return fail(
            StatusCode::FORBIDDEN,
            ErrorCode::Paused,
            "Runs on people's machines are paused for your team.",
        );
    }
    let w = match t.work(&team_id, &c.device.person_id, &run_id).await {
        Ok(Some(w)) => w,
        Ok(None) => {
            return fail(
                StatusCode::CONFLICT,
                ErrorCode::OfferGone,
                "That offer is gone.",
            )
        }
        Err(e) => return unavailable("Waiting round not read", e),
    };
    if let Some(run) = ended(&t, &w).await {
        forget_work(&t, &w, &run).await;
        return fail(
            StatusCode::CONFLICT,
            ErrorCode::OfferGone,
            "That run ended.",
        );
    }
    // Where the round goes on from work sent before.
    let before = match t.run_local(&team_id, &run_id).await {
        Ok(Some(r)) => r,
        Ok(None) => RunRecord::default(),
        Err(e) => return unavailable("Run not read for a claim", e),
    };
    if !goes_on::may_have(Some(&before), &w, goes_on::can(&c.device)) {
        return fail(StatusCode::CONFLICT, ErrorCode::OfferGone, goes_on::TOO_OLD);
    }
    let t_now = now();
    match t
        .take_offer(&w, &c.device.device_id, &req.offer_id, t_now)
        .await
    {
        Ok(Write::Done) => {}
        Ok(Write::Refused) => {
            return fail(
                StatusCode::CONFLICT,
                ErrorCode::OfferGone,
                "That offer is gone.",
            )
        }
        Err(e) => return unavailable("Offer not taken", e),
    }
    let brief_key = Tables::blob_key(&team_id, &run_id, w.round, "brief");
    let mut brief: Brief = match t.blob(&brief_key).await {
        Ok(Some(b)) => b,
        Ok(None) => {
            let _ = super::send_to_cloud(&state, &team_id, &run_id, w.round, "no_brief").await;
            return fail(
                StatusCode::CONFLICT,
                ErrorCode::OfferGone,
                "That run went to the cloud.",
            );
        }
        Err(e) => return unavailable("Run brief not read", e),
    };
    // Team work: its owner still allows the kind on this machine (they may
    // have turned it off since the offer).
    if let Some(kind) = w.team_kind {
        // A failed read isn't a withdrawn yes: the claim fails and is tried
        // again; only a read that says no sends the round to the cloud.
        let allowed = match t.settings_of(&team_id, &c.device.person_id).await {
            Ok(set) => runner_api::team_work::allows(&set.team_work, &c.device.device_id, kind),
            Err(e) => return unavailable("Person settings not read for a claim", e),
        };
        if !allowed {
            let _ = super::send_to_cloud(
                &state,
                &team_id,
                &run_id,
                w.round,
                runner_api::machines::RouteReason::TeamMachineNoConsent.as_str(),
            )
            .await;
            return fail(
                StatusCode::FORBIDDEN,
                ErrorCode::NotYours,
                "You don't run this kind of team work on this machine any more, so it runs in CoderHelm's cloud.",
            );
        }
    }
    // The person still reads the repository (their GitHub access now).
    let login = c.member.github_login.clone().unwrap_or_default();
    match super::github_permission(&state, w.installation_id, &w.repo, &login).await {
        Ok(p) if super::can_read(&p) => {}
        Ok(_) => {
            let _ = super::send_to_cloud(&state, &team_id, &run_id, w.round, "policy_denied").await;
            return fail(StatusCode::FORBIDDEN, ErrorCode::NotYours, "You can't read this repository on GitHub any more, so it runs in CoderHelm's cloud.");
        }
        Err(e) => return unavailable("GitHub access not checked", e),
    }
    // The team's data block: the run token's data claims, and the rules
    // for the person's own dev database when the team allows it and the
    // person turned it on for this machine.
    // Never a claim with an empty list of fields to hide: a failed read
    // fails the claim and it is tried again.
    let (data, hidden) = match on_heap(|| {
        super::data::scope(&state, &team.policy.local_runs.data, &w.repo, &c.member)
    })
    .await
    {
        Ok(s) => s,
        Err(e) => return unavailable("Data scope not read for a claim", e),
    };
    let person_set = match t.settings_of(&team_id, &c.device.person_id).await {
        Ok(s) => s,
        Err(e) => return unavailable("Person settings not read for a claim", e),
    };
    let my_db_on = person_set.my_db_on(&c.device.device_id);
    // The models the round runs on: the team's (its planning model for a
    // plan, its coding model otherwise) unless the person chose their own,
    // with what to try when their Claude plan can't use it
    // (`runner_api::plan_here`).
    let (team_plan, team_code) = super::plan_on::team_models(&state, &team_id).await;
    let (team_model, mine) = if w.kind() == RoundKind::Plan {
        (team_plan, person_set.plan_model.as_str())
    } else {
        (team_code, person_set.code_model.as_str())
    };
    brief.limits.model = runner_api::plan_here::round_model(&team_model, mine);
    brief.limits.fallback_models = common::plan_model::local_fallbacks(&brief.limits.model);
    brief.my_db = if my_db_on {
        team.policy.local_runs.data.my_db_rules(hidden)
    } else {
        None
    };
    let start = match on_heap(|| goes_on::at_claim(&t, &w, &before)).await {
        Ok(v) => v,
        Err(e) => return unavailable("Work sent before not set aside", e),
    };
    let holder = c.holder();
    let mut extra = vec![
        ("executor", s("local")),
        ("local_state", s("running")),
        ("runner_device", s(&c.device.device_id)),
        ("runner_person", s(&c.device.person_id)),
        ("runner_person_name", s(&c.device.person_name)),
        ("runner_machine", s(&c.device.machine_name)),
        ("local_base_sha", s(&brief.base_sha)),
        ("local_repos", s(&brief.brain.repos.join(","))),
        (INTERRUPTED_AT, n(0)),
    ];
    extra.extend(start.iter().map(|(k, v)| (*k, s(v))));
    let lease = match claim_round(&t, &w, &holder, t_now, &before, extra).await {
        Ok(Some(l)) => l,
        Ok(None) => {
            return fail(
                StatusCode::CONFLICT,
                ErrorCode::EpochMoved,
                "Someone else holds this run.",
            )
        }
        Err(e) => return unavailable("Lease not claimed", e),
    };
    on_heap(|| goes_on::say(&t, &w, &before, !brief.parts.is_empty(), &c)).await;
    // A plan round: the run page says where the plan is being written.
    if w.kind() == RoundKind::Plan {
        let _ = t
            .set_run(
                &team_id,
                &run_id,
                &[
                    ("plan_state", s("running")),
                    ("plan_machine", s(&c.device.machine_name)),
                ],
            )
            .await;
    }
    // The run started here unless it started somewhere before: follow-ups
    // come back to this machine (sticky follow-through). A plan written
    // here is not where the run's code started.
    if w.kind() != RoundKind::Plan {
        if let Err(e) = t
            .set_origin(
                &team_id,
                &run_id,
                common::local_runs::api::machines::Executor::Local,
                &c.device.device_id,
            )
            .await
        {
            warn!(error = %e, "Where the run started wasn't kept");
        }
    }
    // A repo-scoped, read-only token for the runner's own git.
    let (owner, name) = w.repo.split_once('/').unwrap_or(("", &w.repo));
    // A round across several repositories reads each of them: one token
    // for all of them (one installation), a clone credential per part.
    let mut names = vec![name.to_string()];
    for p in &brief.parts {
        if let Some((_, n)) = p.repo.split_once('/') {
            if !names.iter().any(|x| x.eq_ignore_ascii_case(n)) {
                names.push(n.to_string());
            }
        }
    }
    let body = common::hybrid::broker::MintBody {
        repositories: names,
        permissions: [
            ("contents".to_string(), "read".to_string()),
            ("metadata".to_string(), "read".to_string()),
        ]
        .into_iter()
        .collect(),
        withheld: Vec::new(),
    };
    let (clone_token, expires_at) = match mint_read_token(&state, w.installation_id, &body).await {
        Ok(v) => v,
        Err(e) => {
            let _ = t
                .release(&team_id, &run_id, &holder, lease.epoch, &[])
                .await;
            return unavailable("Clone token not minted", e);
        }
    };
    if matches!(w.kind(), RoundKind::Initial | RoundKind::Answer) {
        let run = (team_id.as_str(), run_id.as_str());
        on_heap(|| words_given(&state, run, &mut brief, &c.device.device_id)).await;
    }
    let rec = RunRecord {
        run_id: run_id.clone(),
        round: w.round,
        lease: lease.clone(),
        repo: w.repo.clone(),
        ticket_key: w.ticket_key.clone(),
        ..Default::default()
    };
    t.audit(
        &team_id,
        &format!("runner:{}", c.device.device_id),
        action::LOCAL_RUN_CLAIMED,
        &run_id,
        &format!("round {} epoch {}", w.round, lease.epoch),
    )
    .await;
    schedule_check(&state, &team_id, &run_id, w.round, lease.epoch).await;
    // The person's other machines hear it too; this one showed its own,
    // with the same key.
    on_heap(|| {
        super::dash::notify(
            &state,
            &team_id,
            &c.device.person_id,
            runner_api::machines::Moment::Started,
            "started",
            &w.ticket_key,
            &run_id,
            w.round,
            lease.epoch,
        )
    })
    .await;
    // The memories in the brief reach the coder now: their use is counted
    // here, when the machine takes the brief, never when it is written.
    if let Some((owner, name)) = w.repo.split_once('/') {
        let memories = brief.brain.memory_ids();
        on_heap(|| {
            common::memory_meta::record_use(
                &state.dynamo,
                &state.config.settings_table_name,
                "coder",
                &team_id,
                owner,
                name,
                &run_id,
                &brief.ticket_title,
                &memories,
            )
        })
        .await;
    }
    // Whose ticket it is, for what the person's own servers may do unasked.
    // Not known is not theirs.
    let owners_ticket = match t.run_local(&team_id, &run_id).await {
        Ok(Some(r)) => {
            w.team_kind.is_none()
                && r.team_kind.is_none()
                && !r.assignee_id.is_empty()
                && r.assignee_id == c.device.person_id
        }
        _ => false,
    };
    ok(Claimed {
        owners_ticket,
        run_id: run_id.clone(),
        round: w.round,
        epoch: lease.epoch,
        lease_until: rfc(lease.until),
        run_token: run_token(
            &state,
            &c,
            &rec,
            &team,
            &data,
            lease.until,
            &brief.brain.repos,
        ),
        clone: CloneGrant {
            url: format!("https://github.com/{owner}/{name}.git"),
            username: "x-access-token".into(),
            token: clone_token.clone(),
            expires_at: expires_at.clone(),
        },
        part_clones: brief
            .parts
            .iter()
            .map(|p| CloneGrant {
                url: format!("https://github.com/{}.git", p.repo),
                username: "x-access-token".into(),
                token: clone_token.clone(),
                expires_at: expires_at.clone(),
            })
            .collect(),
        brief,
        sent: before
            .sent_for(&w)
            .filter(|_| !w.begin_again)
            .map(|_| before.sent_before()),
    })
}

pub(super) async fn mint_read_token(
    state: &AppState,
    installation_id: u64,
    body: &common::hybrid::broker::MintBody,
) -> Result<(String, String), String> {
    if let Ok(fixed) = std::env::var("CODERHELM_TEST_CLONE_TOKEN") {
        if cfg!(test) || std::env::var("CODERHELM_LOCAL_TEST").is_ok() {
            return Ok((fixed, rfc(now() + 3600)));
        }
    }
    if common::hybrid::client::github_via_broker(&state.secrets.github_private_key) {
        let tok = common::hybrid::client::github_token(&state.http, installation_id)
            .await
            .map_err(|e| e.to_string())?;
        return Ok((tok, rfc(now() + 3600)));
    }
    crate::auth::github_app::mint_scoped(state, installation_id, body)
        .await
        .map_err(|(_, m)| m)
}

/// The worker checks the lease after it should have been renewed: a lapsed
/// lease waits for the team's fallback, then the cloud takes the run.
pub async fn schedule_check(state: &AppState, team: &str, run: &str, round: u32, epoch: u64) {
    let msg = common::messages::WorkerMessage::LocalTick(common::local_runs::TickMessage {
        team_id: team.to_string(),
        run_id: run.to_string(),
        round,
        tick: common::local_runs::Tick::Check { epoch },
    });
    let Ok(body) = serde_json::to_string(&msg) else {
        return;
    };
    if let Err(e) = state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .delay_seconds((runner_api::LEASE_SECS + 30) as i32)
        .send()
        .await
    {
        warn!(error = %aws_sdk_sqs::error::DisplayErrorContext(&e), "Lease check not scheduled");
    }
}

// ── Progress ───────────────────────────────────────────────────────────

/// The answer to a round whose lease isn't this machine's any more. While
/// its own person holds the run after a takeover it is "try again": the next
/// heartbeat says `handed_over` and the machine keeps the copy for them.
/// `epoch_moved` would make it delete the copy they just took.
async fn moved_on(state: &AppState, c: &Caller, run_id: &str) -> Response {
    match tables(state).run_local(&c.device.team_id, run_id).await {
        Ok(Some(r)) if theirs_now(&r, &c.device.person_id) => fail(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::Unavailable,
            "You took this run over; its copy stays on this machine.",
        ),
        Ok(_) => fail(
            StatusCode::CONFLICT,
            ErrorCode::EpochMoved,
            "This run moved on.",
        ),
        Err(e) => unavailable("Run not read", e),
    }
}

pub(crate) async fn held_run(
    state: &AppState,
    c: &Caller,
    run_id: &str,
    round: u32,
    epoch: u64,
) -> Result<RunRecord, Response> {
    let t = tables(state);
    match t.run_local(&c.device.team_id, run_id).await {
        Ok(Some(r))
            if r.lease.is(&c.holder(), epoch)
                && r.round == round
                && !common::run_status::ended_by_person(&r.status) =>
        {
            Ok(r)
        }
        Ok(r) => {
            if let Some(r) = r.filter(|r| common::run_status::ended_by_person(&r.status)) {
                give_up(state, &t, c, run_id, &r.lease).await;
            }
            Err(moved_on(state, c, run_id).await)
        }
        Err(e) => Err(unavailable("Run not read", e)),
    }
}

/// Progress summaries, fenced by the lease.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/events", tag = "Runner", request_body = EventsPost,
    params(("run_id" = String, Path)),
    responses((status = 200, body = EventsAck), (status = 400, body = ErrorBody), (status = 409, body = ErrorBody, description = "epoch_moved")))]
pub async fn events(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(req): Json<EventsPost>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    if req.events.len() > runner_api::progress::MAX_EVENTS {
        return fail(
            StatusCode::BAD_REQUEST,
            ErrorCode::Invalid,
            "At most 50 summaries a post.",
        );
    }
    for e in &req.events {
        if let Some(why) = runner_api::progress::check(e) {
            return fail(StatusCode::BAD_REQUEST, ErrorCode::Invalid, why);
        }
    }
    let rec = match held_run(&state, &c, &run_id, req.round, req.epoch).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    let seqs: Vec<u64> = req.events.iter().map(|e| e.seq).collect();
    let (keep, last) = common::local_runs::lease::take_seqs(rec.seq, &seqs);
    let t = tables(&state);
    let mut sets: Vec<(&str, AttributeValue)> = vec![("local_seq", n(last))];
    let mut diff = None;
    let mut limit = None;
    let mut started = None;
    // The machine's tokens, taken in the same write as the `seq` that says
    // this summary was taken: a post sent twice adds nothing.
    let mut used = rec.machine_usage.clone();
    let mut taken = 0u32;
    for e in req.events.iter().filter(|e| keep.contains(&e.seq)) {
        if let Err(err) = t.put_event(&c.device.team_id, &run_id, req.round, e).await {
            return unavailable("Progress not saved", err);
        }
        taken += 1;
        match &e.summary {
            Summary::Diff { hash, .. } => diff = Some(hash.clone()),
            Summary::Limit { status, resets_at } if status == "rejected" => {
                limit = Some(resets_at.clone())
            }
            Summary::Started {
                model, model_note, ..
            } => {
                used.started(req.round, rec.kind, model);
                started = Some((model.clone(), model_note.clone()))
            }
            Summary::Usage {
                input_tokens,
                output_tokens,
                cache_read_tokens,
                ..
            } => used.take(
                req.round,
                rec.kind,
                &runner_api::usage::Report {
                    input_tokens: *input_tokens,
                    cache_read_tokens: *cache_read_tokens,
                    output_tokens: *output_tokens,
                    model: String::new(),
                },
            ),
            _ => {}
        }
    }
    // Which model the round runs on, as the plan's or the code's, for the
    // run page ("Planned with", "Coded with").
    if let Some((model, note)) = &started {
        super::plan_on::record_round_model(&t, &c.device.team_id, &run_id, rec.kind, model, note)
            .await;
    }
    if let Some(h) = &diff {
        sets.push(("local_diff_hash", s(h)));
    }
    if let Some(r) = &limit {
        sets.push(("local_resets_at", s(r)));
    }
    if used != rec.machine_usage {
        sets.extend(common::local_runs::store::machine_usage_sets(&used));
    }
    match t
        .fenced(
            &c.device.team_id,
            &run_id,
            &c.holder(),
            req.epoch,
            &sets,
            None,
        )
        .await
    {
        Ok(Write::Done) => ok(EventsAck {
            acked_seq: last,
            taken,
        }),
        Ok(Write::Refused) => moved_on(&state, &c, &run_id).await,
        Err(e) => unavailable("Progress fence not written", e),
    }
}

// ── Upload ─────────────────────────────────────────────────────────────

/// The text of the changed files at `base_sha`, from GitHub, for the secret
/// scan's "new lines only".
pub(super) async fn before_texts(
    state: &AppState,
    installation_id: u64,
    repo: &str,
    base: &str,
    paths: &BTreeSet<String>,
) -> Result<HashMap<String, String>, String> {
    let mut out = HashMap::new();
    if paths.is_empty() {
        return Ok(out);
    }
    let token = super::installation_token(state, installation_id).await?;
    for p in paths.iter().take(runner_api::upload::MAX_FILES) {
        let url = format!(
            "{}/repos/{repo}/contents/{}?ref={base}",
            super::github_api(),
            p.split('/')
                .map(|x| urlencoding::encode(x).into_owned())
                .collect::<Vec<_>>()
                .join("/")
        );
        let r = state
            .http
            .get(url)
            .bearer_auth(&token)
            .header("Accept", "application/vnd.github.raw+json")
            .header("User-Agent", "Coderhelm-bot")
            .send()
            .await
            .map_err(|e| e.without_url().to_string())?;
        match r.status().as_u16() {
            200 => {
                let b = r.bytes().await.map_err(|e| e.without_url().to_string())?;
                if b.len() <= runner_api::upload::MAX_FILE_BYTES && !runner_api::upload::binary(&b)
                {
                    out.insert(p.clone(), String::from_utf8_lossy(&b).into_owned());
                }
            }
            404 => {}
            code => return Err(format!("GitHub answered {code} for a file at the base")),
        }
    }
    Ok(out)
}

pub(super) fn to_accepted(o: &gate::Outcome) -> Vec<AcceptedCommit> {
    o.commits
        .iter()
        .map(|(m, tree)| AcceptedCommit {
            message: m.clone(),
            files: tree
                .iter()
                .map(|(p, e)| match e {
                    gate::Entry::Write { mode, bytes } => runner_api::upload::FileChange {
                        path: p.clone(),
                        mode: mode.clone(),
                        content_b64: Some(runner_api::upload::encode(bytes)),
                    },
                    gate::Entry::Delete => runner_api::upload::FileChange {
                        path: p.clone(),
                        mode: String::new(),
                        content_b64: None,
                    },
                })
                .collect(),
        })
        .collect()
}

/// A round's work: the gate, then (final) the worker's rebuild, check and
/// push, or (checkpoint) kept for whoever goes on.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/upload", tag = "Runner", request_body = UploadRequest,
    params(("run_id" = String, Path)),
    responses((status = 200, body = UploadAnswer), (status = 403, body = ErrorBody), (status = 409, body = ErrorBody, description = "epoch_moved")))]
pub async fn upload(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(req): Json<UploadRequest>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let team_id = c.device.team_id.clone();
    let team = match super::team(&state, &team_id).await {
        Ok(t) => t,
        Err(e) => return unavailable("Team policy not read for an upload", e),
    };
    if !team.on() || team.paused() {
        return fail(
            StatusCode::FORBIDDEN,
            ErrorCode::Paused,
            "Runs on people's machines are paused for your team; the upload wasn't taken.",
        );
    }
    let rec = match held_run(&state, &c, &run_id, req.round, req.epoch).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    let t = tables(&state);
    let w = match t.work(&team_id, &c.device.person_id, &run_id).await {
        Ok(Some(w)) => w,
        Ok(None) => return moved_on(&state, &c, &run_id).await,
        Err(e) => return unavailable("Waiting round not read", e),
    };
    let brief: Option<Brief> = t
        .blob(&Tables::blob_key(&team_id, &run_id, req.round, "brief"))
        .await
        .unwrap_or(None);
    let brief = match brief {
        Some(b) => b,
        None => return unavailable("Run brief not read", "missing"),
    };
    // A round across several repositories uploads each part on its own
    // (`req.repo`), then its own repository's.
    let part = match req.repo.trim() {
        "" => None,
        r if r.eq_ignore_ascii_case(&w.repo) => None,
        r => match brief.part(r) {
            Some(p) => Some(p.clone()),
            None => {
                return fail(
                    StatusCode::BAD_REQUEST,
                    ErrorCode::Invalid,
                    "That repository isn't part of this round.",
                )
            }
        },
    };
    let repo = part
        .as_ref()
        .map(|p| p.repo.clone())
        .unwrap_or_else(|| w.repo.clone());
    let login = c.member.github_login.clone().unwrap_or_default();
    match super::github_permission(&state, w.installation_id, &repo, &login).await {
        Ok(p) if super::can_read(&p) => {}
        Ok(_) => {
            return fail(
                StatusCode::FORBIDDEN,
                ErrorCode::NotYours,
                "You can't read this repository on GitHub any more; the upload wasn't taken.",
            )
        }
        Err(e) => return unavailable("GitHub access not checked", e),
    }
    // The round's own final upload with nothing in its own repository,
    // after its parts were kept: it lands the parts.
    if part.is_none()
        && !brief.parts.is_empty()
        && req.kind == UploadKind::Final
        && req.commits.is_empty()
    {
        return parts_only(&state, &c, &t, &run_id, &req, &brief, &w).await;
    }
    let (base_sha, plan, scope) = match &part {
        Some(p) => (p.base_sha.clone(), p.plan.clone(), p.scope.clone()),
        None => (
            brief.base_sha.clone(),
            brief.plan.clone(),
            brief.scope.clone(),
        ),
    };
    let plan_files: Vec<String> = plan.iter().flat_map(|p| p.files.clone()).collect();
    let changed: BTreeSet<String> = req
        .commits
        .iter()
        .flat_map(|c| c.files.iter().map(|f| f.path.clone()))
        .filter_map(|p| runner_api::paths::normal(&p))
        .collect();
    let before = match before_texts(&state, w.installation_id, &repo, &base_sha, &changed).await {
        Ok(b) => b,
        Err(e) => return unavailable("Base files not read for the gate", e),
    };
    let posted = (!rec.diff_hash.is_empty()).then_some(rec.diff_hash.as_str());
    let outcome = gate::check(
        &req,
        &gate::Context {
            repo: &repo,
            base_sha: &base_sha,
            posted_hash: posted,
            plan_files: &plan_files,
            scope: &scope,
            policy: &team.policy.local_runs,
            before: &before,
        },
    );
    let holder = c.holder();
    let gate_json = serde_json::to_string(
        &outcome
            .notes
            .iter()
            .chain(&outcome.flags)
            .collect::<Vec<_>>(),
    )
    .unwrap_or_default();
    if outcome.verdict == Verdict::Refused {
        let _ = t
            .fenced(
                &team_id,
                &run_id,
                &holder,
                req.epoch,
                &[("local_state", s("refused")), ("local_gate", s(&gate_json))],
                None,
            )
            .await;
        let detail = outcome
            .notes
            .iter()
            .map(|n| format!("{}:{}", n.code, n.path))
            .collect::<Vec<_>>()
            .join(", ");
        t.audit(
            &team_id,
            &format!("runner:{}", c.device.device_id),
            action::UPLOAD_REFUSED,
            &run_id,
            &detail,
        )
        .await;
        if outcome.notes.iter().any(|n| n.code == "secret") {
            super::dash::notify(
                &state,
                &team_id,
                &c.device.person_id,
                runner_api::machines::Moment::Failed,
                "upload_refused",
                &w.ticket_key,
                &run_id,
                req.round,
                req.epoch,
            )
            .await;
        }
        return ok(UploadAnswer {
            verdict: Verdict::Refused,
            upload_id: String::new(),
            notes: outcome.notes,
            flags: outcome.flags,
        });
    }
    let upload_id = ulid::Ulid::new().to_string();
    let kept = Accepted {
        base_sha: base_sha.to_string(),
        repo: repo.clone(),
        installation_id: w.installation_id,
        person_id: c.device.person_id.clone(),
        commits: to_accepted(&outcome),
        recheck: req
            .recheck
            .clone()
            .filter(|_| req.kind == UploadKind::Final)
            .map(runner_api::recheck::Recheck::clean),
        // Only the lockfile of a changed manifest is of use.
        lockfiles: outcome
            .lockfiles
            .iter()
            .filter(|(p, _)| {
                brief.kind == RoundKind::Conflict
                    || outcome
                        .regenerate
                        .iter()
                        .any(|f| common::local_runs::lock_check::covers(p, f))
            })
            .map(|(p, t)| (p.clone(), t.clone()))
            .collect(),
    };
    // A part: its final upload is kept for the round's own landing; a
    // checkpoint of a part is never kept (the round's own carries the
    // run on).
    if let Some(p) = &part {
        if req.kind == UploadKind::Final {
            let key = Tables::part_key(&team_id, &run_id, req.round, &p.repo);
            let up = PartUpload {
                accepted: kept,
                regenerate: outcome.regenerate.iter().cloned().collect(),
                flags: outcome.flags.clone(),
            };
            if let Err(e) = t.put_blob(&key, &up).await {
                return unavailable("Upload not kept", e);
            }
        }
        return ok(UploadAnswer {
            verdict: outcome.verdict,
            upload_id,
            notes: outcome.notes,
            flags: outcome.flags,
        });
    }
    let name = match req.kind {
        UploadKind::Checkpoint => sent::checkpoint(req.epoch),
        UploadKind::Final => format!("upload-{upload_id}"),
    };
    let key = Tables::blob_key(&team_id, &run_id, req.round, &name);
    if let Err(e) = t.put_blob(&key, &kept).await {
        return unavailable("Upload not kept", e);
    }
    let state_word = match (req.kind, outcome.verdict) {
        (UploadKind::Final, Verdict::Held) => "held_files",
        (UploadKind::Final, _) => "uploading",
        (UploadKind::Checkpoint, _) => "running",
    };
    let mut sets = vec![
        ("local_gate", s(&gate_json)),
        ("local_state", s(state_word)),
    ];
    if req.kind == UploadKind::Final && outcome.verdict == Verdict::Held {
        sets.push(("local_held_upload", s(&key)));
    }
    let goes_on = sent::goes_on(brief.kind);
    if req.kind == UploadKind::Checkpoint && goes_on {
        sets.extend(sent::goes_on_from(&rec, &key));
        sets.push(sent::sent_now(now()));
        sets.push((SENT_MACHINE, s(&c.device.machine_name)));
        // It may be the same name again, with more in it.
        sets.push((WORK_WENT, s("")));
        sets.push((BEGAN_WITHOUT, s("")));
    }
    // Finished work is kept on the run until it is on its branch, in the
    // write that takes it: a lost message or a landing that stops halfway
    // is picked up again from there.
    let landing =
        (req.kind == UploadKind::Final && outcome.verdict == Verdict::Accepted).then(|| {
            common::local_runs::LandMessage {
                team_id: team_id.clone(),
                run_id: run_id.clone(),
                round: req.round,
                epoch: req.epoch,
                upload_key: key.clone(),
                regenerate: outcome.regenerate.iter().cloned().collect(),
                flags: outcome.flags.clone(),
                cloud: String::new(),
                tries: 0,
            }
        });
    if let Some(m) = &landing {
        sets.extend(common::local_runs::landing::keep(m, now()));
        // Until it landed, whatever becomes of its landing.
        if goes_on {
            sets.push(sent::opened(&[&key]));
        }
    }
    match t
        .fenced(&team_id, &run_id, &holder, req.epoch, &sets, None)
        .await
    {
        Ok(Write::Done) => {}
        Ok(Write::Refused) => return moved_on(&state, &c, &run_id).await,
        Err(e) => return unavailable("Upload state not written", e),
    }
    // What this work has in it needs no branch of its own. Left there by a
    // failed write, it only gets one.
    if goes_on && outcome.verdict != Verdict::Held {
        let mut older = rec.work_in(&key);
        older.retain(|k| *k != key);
        if let Err(e) = t.work_ends(&team_id, &run_id, &older, "").await {
            tracing::warn!(run_id, error = %e, "Work of a machine stays open beside newer work that has it");
        }
    }
    if let Some(m) = landing {
        let msg = common::messages::WorkerMessage::LocalLand(m);
        if let Err(e) = super::to_worker(&state, &msg).await {
            return unavailable("Landing not queued", e);
        }
    }
    ok(UploadAnswer {
        verdict: outcome.verdict,
        upload_id,
        notes: outcome.notes,
        flags: outcome.flags,
    })
}

/// The round's own final upload with no commit in its own repository, in
/// a round across several repositories: taken when at least one part's
/// final upload was kept, and the landing lands the parts.
async fn parts_only(
    state: &AppState,
    c: &Caller,
    t: &Tables,
    run_id: &str,
    req: &UploadRequest,
    brief: &Brief,
    w: &common::local_runs::store::Work,
) -> Response {
    let team_id = c.device.team_id.clone();
    let mut kept = 0;
    for p in &brief.parts {
        let key = Tables::part_key(&team_id, run_id, req.round, &p.repo);
        if matches!(t.blob::<PartUpload>(&key).await, Ok(Some(_))) {
            kept += 1;
        }
    }
    if kept == 0 || req.base_sha != brief.base_sha {
        return ok(UploadAnswer {
            verdict: Verdict::Refused,
            upload_id: String::new(),
            notes: vec![runner_api::upload::GateNote {
                code: "too_many".into(),
                path: String::new(),
                line: 0,
                message: "The round changed nothing in any of its repositories.".into(),
            }],
            flags: Vec::new(),
        });
    }
    let upload_id = ulid::Ulid::new().to_string();
    let key = Tables::blob_key(&team_id, run_id, req.round, &format!("upload-{upload_id}"));
    let own = Accepted {
        base_sha: brief.base_sha.clone(),
        repo: w.repo.clone(),
        installation_id: w.installation_id,
        person_id: c.device.person_id.clone(),
        commits: Vec::new(),
        recheck: None,
        lockfiles: Default::default(),
    };
    if let Err(e) = t.put_blob(&key, &own).await {
        return unavailable("Upload not kept", e);
    }
    let landing = common::local_runs::LandMessage {
        team_id: team_id.clone(),
        run_id: run_id.to_string(),
        round: req.round,
        epoch: req.epoch,
        upload_key: key,
        regenerate: Vec::new(),
        flags: Vec::new(),
        cloud: String::new(),
        tries: 0,
    };
    let mut sets = vec![("local_state", s("uploading"))];
    sets.extend(common::local_runs::landing::keep(&landing, now()));
    match t
        .fenced(&team_id, run_id, &c.holder(), req.epoch, &sets, None)
        .await
    {
        Ok(Write::Done) => {}
        Ok(Write::Refused) => return moved_on(state, c, run_id).await,
        Err(e) => return unavailable("Upload state not written", e),
    }
    let msg = common::messages::WorkerMessage::LocalLand(landing);
    if let Err(e) = super::to_worker(state, &msg).await {
        return unavailable("Landing not queued", e);
    }
    ok(UploadAnswer {
        verdict: Verdict::Accepted,
        upload_id,
        notes: Vec::new(),
        flags: Vec::new(),
    })
}

// ── Finish ─────────────────────────────────────────────────────────────

/// End the round and give the lease back.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/finish", tag = "Runner", request_body = FinishRequest,
    params(("run_id" = String, Path)),
    responses((status = 200, body = Finished), (status = 409, body = ErrorBody, description = "epoch_moved")))]
pub async fn finish(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(req): Json<FinishRequest>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let rec = match held_run(&state, &c, &run_id, req.round, req.epoch).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    let team_id = c.device.team_id.clone();
    let t = tables(&state);
    let person = c.device.person_id.clone();
    let ticket = rec.ticket_key.clone();
    // Stopped by the server because its person left it interrupted
    // (`renew_held`): it is still theirs, and the cloud doesn't take it.
    let left = req.code == STOPPED && rec.interrupted_too_long(now());
    let interrupted = left || req.code == INTERRUPTED;
    let not_put = match req.outcome {
        Outcome::NotReady => on_heap(|| goes_on::not_put(&state, &c, &rec, &req.code)).await,
        _ => None,
    };
    let (next, local_state, to_cloud): (&str, LocalState, Option<&str>) = match req.outcome {
        // A plan round's plan was taken (`plan_on::plan`): CoderHelm checks
        // it as any plan and the run goes on from it.
        Outcome::Done if rec.kind == RoundKind::Plan => {
            ("checking", LocalState::Checking, Some("plan_done"))
        }
        Outcome::Done => match rec.state {
            Some(LocalState::HeldFiles) => ("waiting", LocalState::HeldFiles, None),
            Some(LocalState::Uploading) | Some(LocalState::Checking) => {
                ("checking", LocalState::Checking, None)
            }
            // Done without an accepted final upload: nothing to push.
            _ => ("cloud", LocalState::MovedToCloud, Some("no_upload")),
        },
        Outcome::Parked => ("waiting", LocalState::NeedsAnswer, None),
        Outcome::Limit => {
            // A failed read keeps the round waiting (nothing is lost), and
            // says so, rather than reading the person's choice as unset.
            let set = t
                .settings_of(&team_id, &person)
                .await
                .inspect_err(|e| {
                    tracing::warn!(error = %e, "Person settings not read at a plan limit: the round waits")
                })
                .unwrap_or_default();
            match set.limit {
                runner_api::machines::LimitChoice::Cloud => {
                    ("cloud", LocalState::MovedToCloud, Some("plan_limit"))
                }
                _ => ("waiting", LocalState::Limit, None),
            }
        }
        // Interrupted, and its session is gone (the machine started again):
        // it stays the person's, on that machine, until they say go on.
        Outcome::Stopped if interrupted => ("waiting", LocalState::AwaitingStart, None),
        Outcome::Stopped => ("cloud", LocalState::MovedToCloud, Some("stopped")),
        Outcome::NotReady if not_put.as_ref().is_some_and(|n| n.because.is_some()) => {
            ("waiting", LocalState::AwaitingStart, None)
        }
        Outcome::NotReady => ("cloud", LocalState::MovedToCloud, Some("runner_not_ready")),
        Outcome::Failed => ("cloud", LocalState::MovedToCloud, Some("failed")),
    };
    // Parked on its question: it waits as any run that asks does, so it can be
    // answered. Before the lease goes, so a failure here is tried again.
    if req.outcome == Outcome::Parked {
        if let Err(e) = super::mcp::wait_for_answer(&state, &c, &rec).await {
            return unavailable("The wait for an answer not kept", e);
        }
    }
    let mut sets = vec![(
        "local_state",
        s(common::local_runs::store::state_str(local_state)),
    )];
    if next == "waiting" {
        // The wait counts from now (`store::waits_until`), or from when its
        // person interrupted it.
        let since = Some(rec.interrupted_at)
            .filter(|at| *at > 0 && local_state == LocalState::AwaitingStart)
            .and_then(|at| chrono::DateTime::from_timestamp(at, 0))
            .unwrap_or_else(chrono::Utc::now);
        sets.push(("updated_at", s(&since.to_rfc3339())));
    }
    sets.push((INTERRUPTED_AT, n(0)));
    if to_cloud == Some("plan_done") {
        sets.extend(common::local_runs::rounds::done(&rec, rec.round));
    }
    let because = not_put.as_ref().and_then(|n| n.because.as_deref());
    sets.push((goes_on::STAYS, s(because.unwrap_or_default())));
    let until = not_put.as_ref().and_then(|n| n.until).unwrap_or(0);
    sets.push((goes_on::STAYS_UNTIL, n(until)));
    sets.push((BEGAN_WITHOUT, s("")));
    // A plan's limit: until the reset, and then as long as the team waits for
    // a machine.
    let reset = plan_reset(&req.resets_at, now());
    let mut to_cloud_at = 0;
    match local_state {
        LocalState::Limit => {
            let wait = match super::team_policy(&state, &team_id).await {
                Ok(p) => common::local_runs::store::lapse_wait_secs(&p.local_runs),
                Err(e) => {
                    warn!(error = %e, "Team policy not read at a plan limit");
                    600
                }
            };
            // They chose to wait for it, so a machine gets a moment to take
            // it, also where the team waits for none.
            to_cloud_at = reset + wait.max(AFTER_RESET_SECS);
            sets.push(("local_fallback_at", n(to_cloud_at)));
        }
        // Nothing moves it: its person starts it, or sends it to the cloud.
        LocalState::AwaitingStart => sets.push(("local_fallback_at", n(0))),
        _ => {}
    }
    if !req.resets_at.is_empty() {
        sets.push((
            "local_resets_at",
            s(common::truncate_str(&req.resets_at, 40)),
        ));
    }
    // The runner's stable code, for the run page's words (`R-` and capitals
    // only: never free text from a machine).
    let code = if left { INTERRUPTED } else { &req.code };
    if let Some(code) = end_code(code) {
        sets.push(("local_end_code", s(code)));
    }
    match t
        .release(&team_id, &run_id, &c.holder(), req.epoch, &sets)
        .await
    {
        Ok(Write::Done) => {}
        Ok(Write::Refused) => return moved_on(&state, &c, &run_id).await,
        Err(e) => return unavailable("Lease not released", e),
    }
    match req.outcome {
        _ if local_state == LocalState::AwaitingStart => {
            match t.work(&team_id, &person, &run_id).await {
                Ok(Some(mut w)) => {
                    w.state = "queued".into();
                    w.device.clear();
                    w.target_device = c.device.device_id.clone();
                    w.start_approved = false;
                    w.ask = true;
                    w.fallback_at = 0;
                    w.hold_until = 0;
                    if let Err(e) = t.put_work(&w).await {
                        return unavailable("Interrupted round not kept", e);
                    }
                    let on = match c.device.machine_name.trim() {
                        "" => "the machine",
                        name => name,
                    };
                    let sent = common::local_runs::store::RunRecord {
                        state: Some(local_state),
                        ..rec.clone()
                    };
                    let how = match sent.sent_for(&w).is_some() {
                    true if goes_on::can(&c.device) => "Started again there or in CoderHelm's cloud, it goes on from the work it sent, if that still fits.",
                    true => "In CoderHelm's cloud it goes on from the work it sent, if that still fits. So it does on the machine once CoderHelm is updated there.",
                    false => "Start it again there, or run it in the cloud.",
                };
                    let said = match (&not_put, left) {
                    (Some(n), _) => n.said.clone(),
                    (_, true) => format!("Nobody went on with it for 3 days after it was interrupted on {on}, so it stopped there. {how}"),
                    (_, false) => format!("Interrupted on {on}. It waits up to 3 days for someone to go on with it, and then it ends. {how}"),
                };
                    let _ = t.note(&team_id, &run_id, &said).await;
                }
                Ok(None) => {}
                Err(e) => return unavailable("Interrupted round not read", e),
            }
        }
        Outcome::Limit if to_cloud.is_none() => {
            // The round waits for the reset, then is offered again.
            if let Ok(Some(mut w)) = t.work(&team_id, &person, &run_id).await {
                w.state = "queued".into();
                w.device.clear();
                w.hold_until = reset;
                w.fallback_at = to_cloud_at;
                let _ = t.put_work(&w).await;
            }
            on_heap(|| {
                super::dash::notify(
                    &state,
                    &team_id,
                    &person,
                    runner_api::machines::Moment::Limit,
                    "limit",
                    &ticket,
                    &run_id,
                    req.round,
                    req.epoch,
                )
            })
            .await;
        }
        _ => {
            if let Some(n) = &not_put {
                let _ = t.note(&team_id, &run_id, &n.said).await;
            }
            let _ = t.delete_work(&team_id, &person, &run_id).await;
        }
    }
    if req.outcome == Outcome::Parked {
        on_heap(|| {
            super::dash::notify(
                &state,
                &team_id,
                &person,
                runner_api::machines::Moment::NeedsAnswer,
                "needs_answer",
                &ticket,
                &run_id,
                req.round,
                req.epoch,
            )
        })
        .await;
    }
    if let Some(reason) = to_cloud {
        if let Err(e) = super::send_to_cloud(&state, &team_id, &run_id, req.round, reason).await {
            warn!(error = %e, "Run not sent to the cloud after finish");
        }
    }
    t.audit(
        &team_id,
        &format!("runner:{}", c.device.device_id),
        action::LOCAL_RUN_FINISHED,
        &run_id,
        &format!("{:?} {}", req.outcome, req.code),
    )
    .await;
    ok(Finished { next: next.into() })
}

/// When a round stopped by its person's Claude plan goes on: two minutes
/// after the reset the machine named, at most 8 days from now.
fn plan_reset(resets_at: &str, now: i64) -> i64 {
    chrono::DateTime::parse_from_rfc3339(resets_at)
        .map_or(now + 3600, |d| d.timestamp() + 120)
        .clamp(now, now + 8 * 86_400)
}

/// The finish code of a round the person interrupted.
const INTERRUPTED: &str = "R-INTERRUPTED";
/// The finish code of a round the server stopped (`LeaseVerdict::Stop`).
const STOPPED: &str = "R-STOPPED";

/// The shortest a machine has to take a round again once its person's Claude
/// plan reset.
const AFTER_RESET_SECS: i64 = 600;

/// A finish code worth keeping: the runner's `R-` codes, capitals, digits
/// and dashes, at most 40 characters.
pub(crate) fn end_code(code: &str) -> Option<&str> {
    (code.starts_with("R-")
        && code.len() <= 40
        && code
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '-'))
    .then_some(code)
}

// ── A problem report ───────────────────────────────────────────────────

/// The largest report taken.
pub const REPORT_MAX: usize = 256 * 1024;

/// What the support ticket's body holds of a report (the rest is kept with
/// the team's files).
const REPORT_IN_TICKET: usize = 7_000;

/// `coderhelm project use`: one repo's "How this repo runs on your
/// machine" for the calling machine, saved as the person's choice (the
/// same settings the dashboard saves), with its check commands added to
/// the machine's allowed commands. Only for the caller's own machine.
#[utoipa::path(post, path = "/api/runner/project", tag = "Runner", request_body = runner_api::project::ProjectSave,
    responses((status = 200, body = runner_api::project::RepoProject), (status = 400, body = ErrorBody), (status = 409, body = ErrorBody)))]
pub async fn save_project(
    State(state): State<Shared>,
    headers: HeaderMap,
    Json(req): Json<runner_api::project::ProjectSave>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let bad = |why: &str| fail(StatusCode::BAD_REQUEST, ErrorCode::Invalid, why);
    if req.repo.split('/').count() != 2 || req.repo.len() > 200 || req.repo.contains("..") {
        return bad("Repositories are written as owner/name.");
    }
    if req.checks.len() > 10 {
        return bad("At most 10 check commands.");
    }
    let mut project = req.project.clone();
    project.confirmed = true;
    if let Some(why) = project.invalid() {
        return bad(why);
    }
    for cmd in &req.checks {
        if cmd.len() > 200 || runner_api::commands::denied_first_word(cmd).is_some() {
            return bad("A check starts with a word runs never get, or is too long.");
        }
    }
    let t = tables(&state);
    let team_id = c.device.team_id.clone();
    let person = c.device.person_id.clone();
    for _ in 0..3 {
        let mut set = match t.settings_of(&team_id, &person).await {
            Ok(s) => s,
            Err(e) => return unavailable("Settings not read", e),
        };
        let expect = set.version;
        let dev = c.device.device_id.clone();
        set.projects
            .entry(dev.clone())
            .or_default()
            .insert(req.repo.clone(), project.clone());
        let mut shapes: Vec<String> = req.checks.clone();
        if !project.setup.is_empty() {
            shapes.push(project.setup.clone());
        }
        let allowed = set.allowed_commands.entry(dev).or_default();
        for shape in shapes {
            let shape = shape.split_whitespace().collect::<Vec<_>>().join(" ");
            if !allowed
                .iter()
                .any(|a| a.repo == req.repo && a.shape == shape)
            {
                allowed.push(runner_api::machines::AllowedCommand {
                    shape,
                    repo: req.repo.clone(),
                    note: "Added with coderhelm project use".into(),
                    on: true,
                });
            }
        }
        if let Some(why) = super::dash::settings_invalid(&set) {
            return bad(why);
        }
        match t.save_settings(&team_id, &person, &set, expect).await {
            Ok(common::local_runs::store::Write::Done) => return ok(project),
            Ok(_) => continue,
            Err(e) => return unavailable("Settings not saved", e),
        }
    }
    fail(
        StatusCode::CONFLICT,
        ErrorCode::Invalid,
        "Your settings kept changing somewhere else. Try again.",
    )
}

/// The team's repositories the person may run on a machine: the enabled
/// ones the local runs policy allows, sorted, names only.
/// The team's repositories a machine may pick, or why they couldn't be
/// read (never "none" from a failed read).
pub async fn team_repos(
    state: &AppState,
    team_id: &str,
    team: &super::Team,
) -> Result<Vec<String>, String> {
    let out = match state
        .dynamo
        .query()
        .table_name(&state.config.repos_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
        .expression_attribute_values(":pk", AttributeValue::S(team_id.to_string()))
        .expression_attribute_values(":p", AttributeValue::S("REPO#".into()))
        .send()
        .await
    {
        Ok(o) => o,
        Err(e) => {
            return Err(format!(
                "team repos not read: {}",
                aws_sdk_dynamodb::error::DisplayErrorContext(&e)
            ))
        }
    };
    let mut repos: Vec<String> = out
        .items()
        .iter()
        .filter(|it| it.get("enabled").and_then(|v| v.as_bool().ok()) != Some(&false))
        .filter_map(|it| it.get("repo_name").and_then(|v| v.as_s().ok()).cloned())
        .filter(|r| runner_api::choices::repo_ok(r) && team.policy.local_runs.repo_allowed(r))
        .collect();
    repos.sort_by_key(|r| r.to_ascii_lowercase());
    repos.dedup_by(|a, b| a.eq_ignore_ascii_case(b));
    repos.truncate(500);
    Ok(repos)
}

/// The desktop column of the person's notification choices has a moment
/// on.
pub fn desktop_on(n: &runner_api::notify::LocalNotify) -> bool {
    n.grid
        .values()
        .any(|row| row.get(&runner_api::notify::Channel::Desktop) == Some(&true))
}

/// Turns the desktop column off, or back to its defaults.
pub fn set_desktop(n: &mut runner_api::notify::LocalNotify, on: bool) {
    use runner_api::notify::Channel;
    for (m, row) in n.grid.iter_mut() {
        if row.contains_key(&Channel::Desktop) {
            row.insert(Channel::Desktop, on && m.default_on(Channel::Desktop));
        }
    }
}

/// `coderhelm setup` and `coderhelm settings`: reads the person's choices
/// (an empty patch) or changes some, on the same record the dashboard
/// saves, with the same checks.
#[utoipa::path(post, path = "/api/runner/settings", tag = "Runner", request_body = runner_api::choices::ChoicesPatch,
    responses((status = 200, body = runner_api::choices::RunnerSettings), (status = 400, body = ErrorBody), (status = 409, body = ErrorBody)))]
pub async fn settings(
    State(state): State<Shared>,
    headers: HeaderMap,
    Json(patch): Json<runner_api::choices::ChoicesPatch>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    super::dash::by_hand(&state, &c.device.team_id, &c.device.person_id).await;
    let bad = |why: &str| fail(StatusCode::BAD_REQUEST, ErrorCode::Invalid, why);
    if let Some(why) = patch.invalid() {
        return bad(why);
    }
    let team = match super::team(&state, &c.device.team_id).await {
        Ok(t) => t,
        Err(e) => return unavailable("Team policy not read", e),
    };
    // A failed read is never "not one of your team's repos".
    let repos = match team_repos(&state, &c.device.team_id, &team).await {
        Ok(r) => r,
        Err(e) => return unavailable("Team repositories not read", e),
    };
    if let Some(r) = patch
        .add_repos
        .iter()
        .find(|r| !repos.iter().any(|t| t.eq_ignore_ascii_case(r)))
    {
        return bad(&format!(
            "{r} isn't one of your team's repos on CoderHelm, or your team keeps it in the cloud. An admin adds it in Settings, Repositories; see yours with: coderhelm repos"
        ));
    }
    // Names as the team writes them.
    let mut patch = patch;
    for r in patch.add_repos.iter_mut() {
        if let Some(t) = repos.iter().find(|t| t.eq_ignore_ascii_case(r)) {
            *r = t.clone();
        }
    }
    let t = tables(&state);
    let (team_id, person) = (c.device.team_id.clone(), c.device.person_id.clone());
    let only_notifications = runner_api::choices::ChoicesPatch {
        notifications: None,
        ..patch.clone()
    }
    .is_empty();
    let mut saved = None;
    for _ in 0..3 {
        let mut set = match t.settings_of(&team_id, &person).await {
            Ok(s) => s,
            Err(e) => return unavailable("Settings not read", e),
        };
        if only_notifications {
            saved = Some(set);
            break;
        }
        let expect = set.version;
        // The plan folder and "Run team work here" are this machine's own.
        patch.apply_on(&mut set, &c.device.device_id);
        if let Some(why) = super::dash::settings_invalid(&set) {
            return bad(why);
        }
        match t.save_settings(&team_id, &person, &set, expect).await {
            Ok(common::local_runs::store::Write::Done) => {
                set.version = expect + 1;
                saved = Some(set);
                break;
            }
            Ok(_) => continue,
            Err(e) => return unavailable("Settings not saved", e),
        }
    }
    let Some(set) = saved else {
        return fail(
            StatusCode::CONFLICT,
            ErrorCode::Invalid,
            "Your settings kept changing somewhere else. Try again.",
        );
    };
    let mut n = match super::dash::notify_of(&state, &team_id, &person).await {
        Ok(n) => n,
        Err(e) => return unavailable("Notification choices not read", e),
    };
    if let Some(on) = patch.notifications {
        let mut done = false;
        for _ in 0..3 {
            let mut next = n.clone();
            set_desktop(&mut next, on);
            let expect = n.version;
            match super::dash::write_notify(&state, &team_id, &person, next, expect).await {
                Ok(w) => {
                    n = w;
                    done = true;
                    break;
                }
                Err(None) => match super::dash::notify_of(&state, &team_id, &person).await {
                    Ok(again) => n = again,
                    Err(e) => return unavailable("Notification choices not read", e),
                },
                Err(Some(e)) => return unavailable("Notification choices not saved", e),
            }
        }
        if !done {
            return fail(
                StatusCode::CONFLICT,
                ErrorCode::Invalid,
                "Your notification choices kept changing somewhere else. Try again.",
            );
        }
    }
    let app = common::public_urls::app_url_from_env()
        .trim_end_matches('/')
        .to_string();
    ok(runner_api::choices::RunnerSettings {
        choices: runner_api::choices::Choices::on_machine(
            &set,
            desktop_on(&n),
            &c.device.device_id,
        ),
        version: set.version,
        team_repos: repos,
        link: format!(
            "{app}/machine/settings?id={}",
            urlencoding::encode(&c.device.device_id)
        ),
        mcp: runner_api::own_mcp::choices_for(
            set.mcp
                .get(&c.device.device_id)
                .map(Vec::as_slice)
                .unwrap_or_default(),
            asking_version(&headers),
        ),
        own_mcp: team.policy.local_runs.own_mcp.clone(),
        own_setup: Some(team.policy.local_runs.own_setup.clone()),
        setup_off: set
            .setup_off
            .get(&c.device.device_id)
            .cloned()
            .unwrap_or_default(),
        owner_answers: true,
        shows_mcp: true,
        mcp_were_on: set
            .mcp_were_on
            .get(&c.device.device_id)
            .cloned()
            .unwrap_or_default(),
    })
}

/// A problem report from `coderhelm report`, sent after the person read the
/// preview and said yes: scrubbed of secrets, kept for the team's admins,
/// and filed with CoderHelm support only when they asked for that.
#[utoipa::path(post, path = "/api/runner/report", tag = "Runner", request_body = runner_api::Report,
    responses((status = 200, description = "{sent: true}"), (status = 400, body = ErrorBody), (status = 429, body = ErrorBody)))]
pub async fn report(
    State(state): State<Shared>,
    headers: HeaderMap,
    Json(req): Json<runner_api::Report>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    if req.report.len() > REPORT_MAX {
        return fail(
            StatusCode::BAD_REQUEST,
            ErrorCode::Invalid,
            "The report is larger than 256 KB.",
        );
    }
    if req.report.trim().is_empty() {
        return fail(
            StatusCode::BAD_REQUEST,
            ErrorCode::Invalid,
            "The report is empty.",
        );
    }
    if crate::middleware::rate_limit::allow_shared(
        &state,
        "runner_report",
        &c.device.device_id,
        5,
        3600,
    )
    .await
    .is_err()
    {
        return fail(
            StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::RateLimited,
            "Five reports an hour at most from one machine.",
        );
    }
    let text = runner_api::scan::scrub(&req.report);
    let team_id = c.device.team_id.clone();
    let id = ulid::Ulid::new().to_string();
    let t = tables(&state);
    let key = format!(
        "local-runs/{}/reports/{id}.json",
        team_id.trim_start_matches("TEAM#")
    );
    let kept = json!({
        "device_id": c.device.device_id,
        "machine_name": c.device.machine_name,
        "person_id": c.device.person_id,
        "at": rfc(now()),
        "forwarded": req.forward_to_coderhelm,
        "report": text,
    });
    if let Err(e) = t.put_blob(&key, &kept).await {
        return unavailable("Report not kept", e);
    }
    if req.forward_to_coderhelm {
        let mut body: String = text.chars().take(REPORT_IN_TICKET).collect();
        if body.len() < text.len() {
            body.push_str("\n\n[The report is longer; the rest is kept with the team's files.]");
        }
        let ticket = crate::routes::support::NewTicket {
            subject: format!(
                "Runner report from {}",
                common::truncate_str(&c.device.machine_name, 80)
            ),
            body,
            priority: None,
            page: Some(common::local_runs::links::Page::TeamSettings.path()),
            item: None,
            items: Vec::new(),
            people: Vec::new(),
        };
        if let Err(e) = crate::routes::support::open_as(&state, &c.member, &ticket).await {
            warn!(error = %e, "Runner report not filed with support");
            return unavailable("Report not filed", e);
        }
    }
    t.audit(
        &team_id,
        &format!("runner:{}", c.device.device_id),
        action::RUNNER_REPORT,
        "",
        if req.forward_to_coderhelm {
            "sent to CoderHelm support"
        } else {
            "kept for the team"
        },
    )
    .await;
    ok(json!({ "sent": true }))
}

#[cfg(test)]
mod services_tests {
    use super::*;
    use runner_api::machines::PersonSettings;
    use runner_api::services::{RepoServices, ServicesPolicy};

    fn mine(repo: &str, on: bool, cpus: u32) -> RepoServices {
        RepoServices {
            repo: repo.into(),
            on,
            engine: Default::default(),
            cpus,
            memory_gb: 2,
            disk_gb: 5,
            pull: Default::default(),
        }
    }

    #[test]
    fn a_machine_gets_services_only_where_both_sides_said_yes_clamped() {
        let device = Device {
            device_id: "dev_mac".into(),
            ..Default::default()
        };
        let mut set = PersonSettings::default();
        set.services.insert(
            "dev_mac".into(),
            vec![
                mine("acme/web", true, 8),
                mine("acme/api", false, 2),
                mine("acme/other", true, 2),
            ],
        );
        set.services
            .insert("dev_other".into(), vec![mine("acme/web", true, 2)]);
        let mut team = super::super::Team {
            policy: Default::default(),
        };
        team.policy.local_runs.repos = vec!["acme/web".into(), "acme/api".into()];
        // An admin turned services off: nothing.
        team.policy.local_runs.services.on = false;
        assert!(services_grants(&set, &device, &team).is_empty());
        team.policy.local_runs.services = ServicesPolicy {
            on: true,
            max_cpus: 4,
            ..Default::default()
        };
        let g = services_grants(&set, &device, &team);
        assert_eq!(g.len(), 1);
        assert_eq!(g[0].repo, "acme/web");
        assert_eq!(g[0].cpus, 4);
        assert_eq!(person_state(&set, &device, &team).services, g);
    }

    #[test]
    fn local_services_wait_for_a_runner_that_checks_the_merged_file() {
        for old in ["", "not a version", "0.1.0", "0.1.14", "0.1.16"] {
            assert!(!services_runner(old), "{old}");
        }
        for new in ["0.1.17", "0.1.20", "0.2.0"] {
            assert!(services_runner(new), "{new}");
        }
        // The poll turns them off before the person's choices are read.
        let src = include_str!("runner.rs");
        let poll = src.split("pub async fn poll(").nth(1).unwrap();
        let gate = poll
            .find("if !services_runner(&req.runner_version)")
            .unwrap();
        assert!(gate < poll.find("person_state(&settings").unwrap());
    }

    #[test]
    fn old_runners_lose_own_mcp_until_they_update() {
        // The version gate the poll applies before serving the team state
        // and this person's servers.
        assert!(!own_mcp_safe_runner("0.1.12"));
        assert!(!own_mcp_safe_runner("0.1.13"));
        assert!(!own_mcp_safe_runner(""));
        assert!(!own_mcp_safe_runner("not a version"));
        assert!(own_mcp_safe_runner("0.1.14"));
        assert!(own_mcp_safe_runner("0.2.0"));

        // Off for an old runner means the person is served no servers or
        // tools, so its background listing and runs get nothing.
        let device = Device {
            device_id: "dev_mac".into(),
            ..Default::default()
        };
        let mut set = PersonSettings::default();
        set.mcp.insert(
            "dev_mac".into(),
            vec![runner_api::own_mcp::McpChoice {
                server: "aws-readonly".into(),
                on: true,
                ..Default::default()
            }],
        );
        let mut team = super::super::Team {
            policy: Default::default(),
        };
        team.policy.local_runs.own_mcp.on = true;
        // New runner: the person's choice is served.
        assert!(!person_state(&set, &device, &team).mcp.is_empty());
        // Old runner: the gate turns it off, and nothing is served.
        team.policy.local_runs.own_mcp.on = false;
        assert!(person_state(&set, &device, &team).mcp.is_empty());
    }

    #[test]
    fn a_repository_saved_as_off_stays_off_and_one_never_saved_gets_the_default() {
        use runner_api::setup::{RepoSetup, SetupOff};
        let device = Device {
            device_id: "dev_mac".into(),
            ..Default::default()
        };
        let mut set = PersonSettings::default();
        let steps = RepoSetup {
            skills: vec!["user:steps".into(), "user:release-notes".into()],
            ..Default::default()
        };
        set.setup.insert(
            "dev_mac".into(),
            [
                ("acme/web".to_string(), RepoSetup::default()),
                ("acme/api".to_string(), steps),
            ]
            .into(),
        );
        let off = SetupOff {
            skill_ids: vec!["user:steps".into()],
            ..Default::default()
        };
        set.setup_off.insert("dev_mac".into(), off.clone());
        let mut team = super::super::Team {
            policy: Default::default(),
        };
        let p = person_state(&set, &device, &team);
        // Saved with nothing on: the runner is told, so it doesn't use the
        // default there.
        assert_eq!(p.setup["acme/web"], RepoSetup::default());
        assert_eq!(p.setup["acme/api"].skills, ["user:release-notes"]);
        assert_eq!(p.setup_off, Some(off));
        // The runner may turn live systems on: only the owner answers.
        assert!(p.owner_answers && p.shows_mcp);
        // An admin turned people's own setup off: no default at all.
        team.policy.local_runs.own_setup.on = false;
        let p = person_state(&set, &device, &team);
        assert_eq!(p.setup_off, None);
        assert!(p.setup.values().all(RepoSetup::is_empty));
    }

    #[test]
    fn the_persons_services_are_checked_on_save() {
        let mut set = PersonSettings::default();
        set.services
            .insert("dev_mac".into(), vec![mine("acme/web", true, 0)]);
        assert!(super::super::dash::settings_invalid(&set).is_some());
        set.services
            .insert("dev_mac".into(), vec![mine("acme/web", true, 2)]);
        assert_eq!(super::super::dash::settings_invalid(&set), None);
    }
}

#[cfg(test)]
mod projects_tests {
    use super::*;
    use runner_api::machines::PersonSettings;
    use runner_api::project::RepoProject;

    fn web() -> RepoProject {
        RepoProject {
            confirmed: true,
            clone: "~/code/web".into(),
            files: vec![".env.local".into()],
            setup: "pnpm install".into(),
            port_var: "PORT".into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_machine_gets_only_its_own_confirmed_projects_in_allowed_repos() {
        let device = Device {
            device_id: "dev_mac".into(),
            ..Default::default()
        };
        let mut set = PersonSettings::default();
        let mut mine = std::collections::BTreeMap::new();
        mine.insert("acme/web".to_string(), web());
        mine.insert(
            "acme/api".to_string(),
            RepoProject {
                confirmed: false,
                ..web()
            },
        );
        mine.insert("acme/other".to_string(), web());
        set.projects.insert("dev_mac".into(), mine);
        let mut theirs = std::collections::BTreeMap::new();
        theirs.insert("acme/web".to_string(), RepoProject::default());
        set.projects.insert("dev_other".into(), theirs);
        let mut team = super::super::Team {
            policy: Default::default(),
        };
        team.policy.local_runs.repos = vec!["acme/web".into(), "acme/api".into()];
        let got = person_state(&set, &device, &team).projects;
        assert_eq!(got.len(), 1);
        assert_eq!(got["acme/web"], web());
    }

    #[test]
    fn a_project_is_checked_on_save() {
        let mut set = PersonSettings::default();
        let mut bad = web();
        bad.files = vec!["../../.ssh/id_ed25519".into()];
        set.projects.insert(
            "dev_mac".into(),
            [("acme/web".to_string(), bad)].into_iter().collect(),
        );
        assert!(super::super::dash::settings_invalid(&set).is_some());
        set.projects.insert(
            "dev_mac".into(),
            [("acme/web".to_string(), web())].into_iter().collect(),
        );
        assert_eq!(super::super::dash::settings_invalid(&set), None);
    }

    #[test]
    fn a_heartbeat_keeps_names_only_and_cut() {
        let inv = runner_api::project::ProjectInventory {
            repos: vec![runner_api::project::ProjectFound {
                repo: "acme/web".into(),
                files: vec![
                    runner_api::project::LocalFile {
                        path: ".env.local".into(),
                        kind: runner_api::project::FileKind::Env,
                        bytes: 120,
                        dir: false,
                        too_big: false,
                    },
                    runner_api::project::LocalFile {
                        path: "../outside".into(),
                        kind: runner_api::project::FileKind::Env,
                        bytes: 1,
                        dir: false,
                        too_big: false,
                    },
                ],
                port_var: "SECRET_TOKEN".into(),
                ..Default::default()
            }],
            ..Default::default()
        }
        .fit();
        assert_eq!(inv.repos[0].files.len(), 1);
        assert!(inv.repos[0].port_var.is_empty());
    }
}

#[cfg(test)]
mod end_code_tests {
    use super::end_code;

    #[test]
    fn only_runner_codes_are_kept() {
        assert_eq!(end_code("R-CLAUDE-SIGNED-OUT"), Some("R-CLAUDE-SIGNED-OUT"));
        assert_eq!(end_code("R-SECRET-IN-CHANGE"), Some("R-SECRET-IN-CHANGE"));
        assert_eq!(end_code(""), None);
        assert_eq!(end_code("R-<script>"), None);
        assert_eq!(end_code("hello"), None);
        assert_eq!(end_code(&format!("R-{}", "A".repeat(50))), None);
    }
}

#[cfg(test)]
mod cancel_tests {
    use super::*;

    /// A Cancel reaches a machine on its next beat, within about five
    /// seconds: a held run beats every `HELD_POLL_MS` (an older runner takes
    /// the smaller of that and its own 30 seconds), and the beat answers
    /// Stop, which every runner knows, before anything about the lease.
    const _: () = assert!(HELD_POLL_MS <= 5_000);
    const _: () = assert!(HELD_POLL_MS <= runner_api::HEARTBEAT_SECS * 1000);

    #[test]
    fn a_cancelled_run_is_answered_stop_on_a_beat_a_few_seconds_apart() {
        let src = include_str!("runner.rs");
        let body = &src[src.find("async fn renew_held(").unwrap()..];
        let body = &body[..body.find("\n}\n").unwrap()];
        let stop = body
            .find("ended_by_person(&rec.status)")
            .expect("the status is read");
        let lease = body.find("rec.lease.is(&holder, h.epoch)").unwrap();
        assert!(
            stop < lease,
            "a cancel is answered before the lease is looked at"
        );
        assert!(body[stop..lease].contains("LeaseVerdict::Stop"));
    }

    /// Beating often costs one read per beat: the lease is written again
    /// only once 30 seconds of it are used.
    #[test]
    fn a_lease_is_written_again_only_once_it_has_run_a_while() {
        let now = 1_000;
        assert!(!renew_due(now + runner_api::LEASE_SECS, now));
        assert!(!renew_due(now + runner_api::LEASE_SECS - 29, now));
        assert!(renew_due(now + runner_api::LEASE_SECS - 30, now));
        assert!(renew_due(0, now));
    }
}
