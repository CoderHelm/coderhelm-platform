//! POST /api/runs/start: a person, a script or a connected app starts
//! CoderHelm on a task in plain words, or on a ticket.
//!
//! - A task: the words are the source of truth (`common::start_work`); no
//!   issue is opened anywhere.
//! - A GitHub issue (its URL or `owner/name#N`): read from GitHub with the
//!   team's app, and queued exactly as labeling it `coderhelm` would queue
//!   it, with the person as the one who asked.
//! - A Jira key or link: Jira sends CoderHelm its tickets (CoderHelm can't
//!   read Jira itself), so a key CoderHelm has seen starts again from its
//!   latest run, as Retry does; one it hasn't seen is refused with how to
//!   start it.
//!
//! Every start is a member's: the person asking, or the one who made the API
//! key. Their role, their GitHub access, the team's limits and one hour's
//! starts are checked here. A run already working on the ticket, or its open
//! pull request, comes back in place of a second run, and an
//! `Idempotency-Key` sent twice is one run.

use crate::models::{TicketMessage, TicketSource, WorkerMessage};
use aws_sdk_dynamodb::types::AttributeValue;
use axum::{
    extract::{Extension, State},
    http::{HeaderMap, StatusCode},
    Json,
};
use common::plugins::kv::{self, Expect, Kv, KvError};
use common::start_work::{self as sw, Ask, Origin, Outcome, Place, World};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;
use tracing::{error, info};

use super::trigger_gate::{self, TicketGate};
use crate::models::Claims;
use crate::AppState;

type ApiError = (StatusCode, Json<Value>);

fn fail(code: StatusCode, msg: &str) -> ApiError {
    (code, Json(json!({ "error": msg })))
}

/// The header that makes a start happen once.
pub const IDEMPOTENCY_KEY: &str = "idempotency-key";
/// A ticket start's record, before the hash of the caller's key.
const TICKET_START: &str = "STARTTICKET#";

fn internal(context: &str, e: impl std::fmt::Display) -> ApiError {
    error!("{context}: {e}");
    fail(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Something went wrong on our side. Try again.",
    )
}

/// A ticket, as a person names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TicketRef {
    Github { repo: String, number: u64 },
    Jira(String),
}

/// A Jira key: a project key (a letter, then letters, digits or `_`) and a
/// number, `WEB-42`.
fn jira_key(raw: &str) -> Option<String> {
    let key = raw.trim().to_ascii_uppercase();
    let (project, number) = key.rsplit_once('-')?;
    let mut chars = project.chars();
    let project_ok = chars.next().is_some_and(|c| c.is_ascii_uppercase())
        && project.len() <= 20
        && chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_');
    let number_ok =
        !number.is_empty() && number.len() <= 9 && number.chars().all(|c| c.is_ascii_digit());
    (project_ok && number_ok).then_some(key)
}

pub fn parse_ticket(raw: &str) -> Option<TicketRef> {
    if let Some((repo, number)) = crate::mcp_server::parse_github_ref(raw, "issues") {
        return Some(TicketRef::Github { repo, number });
    }
    jira_key(raw)
        .or_else(|| jira_link(raw))
        .map(TicketRef::Jira)
}

/// The key in a Jira ticket's own address
/// (`https://<site>.atlassian.net/browse/WEB-42`).
fn jira_link(raw: &str) -> Option<String> {
    let u = url::Url::parse(raw.trim()).ok()?;
    if u.scheme() != "https" || !u.host_str()?.ends_with(".atlassian.net") {
        return None;
    }
    let mut parts = u.path_segments()?;
    (parts.next()? == "browse").then_some(())?;
    jira_key(parts.next()?)
}

/// What to start: a task in words, or a ticket.
#[derive(Debug, Default, Deserialize, utoipa::ToSchema)]
#[serde(default)]
pub struct StartRunBody {
    /// What to do, in plain words. Give this or `ticket`. A task that is
    /// only a ticket's address starts that ticket.
    #[schema(
        example = "Show the delivery date on the order page. It is in the order's `eta` field."
    )]
    pub task: String,
    /// A GitHub issue (its address, or `owner/name#42`) or a Jira ticket
    /// CoderHelm has seen (its address, or `WEB-42`).
    #[schema(example = "https://github.com/fernway/storefront/issues/42")]
    pub ticket: String,
    /// The repository for a task, `owner/name`. Leave it out to let
    /// CoderHelm choose: when the task doesn't make it plain, nothing starts
    /// and the answer is a `409` listing the ones to pick from.
    #[schema(example = "fernway/storefront")]
    pub repo: String,
    /// A short title for a task. Default: its first line.
    #[schema(example = "Delivery date on the order page")]
    pub title: String,
    /// For a task: write the plan and wait for the member's yes before any
    /// code.
    #[schema(example = false)]
    pub plan_first: bool,
    /// Where it runs. Leave it out for the usual place: the member's own
    /// machine when it is ready for the repository, as the team set it up.
    /// `cloud` always runs in the cloud; `machine:<id>` on one machine the
    /// member may use.
    #[serde(rename = "where")]
    #[schema(example = "cloud")]
    pub run_where: String,
    /// For a ticket: start again although its earlier run's pull request is
    /// still open.
    #[schema(example = false)]
    pub again: bool,
}

/// What came of a start.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, utoipa::ToSchema)]
pub struct StartRunResult {
    /// `queued`: a run was started (now, or by the first call with this
    /// `Idempotency-Key`). `already_running`: the ticket already has a run
    /// that is working; it is the one given here. `pr_open`: the ticket's
    /// last run has a pull request still open; it is the one given here.
    #[schema(example = "queued")]
    pub status: String,
    /// Whether this call started it.
    #[schema(example = true)]
    pub created: bool,
    /// The run's id, for `GET /api/runs/{run_id}`.
    #[schema(example = "01JB8X6F4M2C9QZ3T7V5W1K0HA")]
    pub run_id: String,
    /// The run's page in the dashboard.
    #[schema(example = "https://coderhelm.example.com/runs/detail?id=01JB8X6F4M2C9QZ3T7V5W1K0HA")]
    pub url: String,
    /// The ticket's key; a task gets one of its own (`ASK-12`).
    #[schema(example = "ASK-12")]
    pub ticket_id: String,
    /// `owner/name`; empty while a ticket's repository isn't picked yet.
    #[schema(example = "fernway/storefront")]
    pub repo: String,
    /// The run's title.
    #[schema(example = "Delivery date on the order page")]
    pub title: String,
    /// Why this repository, when CoderHelm chose it.
    #[schema(example = "The task names it.")]
    pub repo_why: String,
    /// A sentence to show a person.
    #[schema(example = "CoderHelm started ASK-12 in fernway/storefront.")]
    pub message: String,
}

/// The gate's refusals that no run stands behind.
fn gate_refusal(gate: &TicketGate) -> Option<ApiError> {
    match gate {
        TicketGate::Enqueue | TicketGate::SkipInFlight | TicketGate::OpenPr(_) => None,
        TicketGate::WithPerson(why) => Some(fail(StatusCode::CONFLICT, why)),
        TicketGate::SkipUnchanged => Some(fail(
            StatusCode::CONFLICT,
            "CoderHelm already finished this ticket and it hasn't changed since.",
        )),
    }
}

/// What a ticket turned out to be: a message to queue, or the run it has.
enum Ticket {
    Start(Box<TicketMessage>),
    Has(StartRunResult),
}

/// The ticket's run that a start shows in place of a second one.
async fn run_it_has(
    state: &AppState,
    team: &str,
    ticket: &str,
    repo: Option<&str>,
    again: bool,
) -> Option<Ticket> {
    let runs = common::log_findings::runs_for_ticket(
        &state.dynamo,
        &state.config.runs_table_name,
        team,
        ticket,
    )
    .await
    .ok()?;
    let now = chrono::Utc::now();
    let r = shown_run(&runs, repo, again, now)?;
    let open = !trigger_gate::in_flight(&r.0.status, r.1);
    let (status, message) = if open {
        (
            "pr_open",
            format!(
                "{ticket} already has a pull request open, #{}. Comment there to change it.",
                r.0.pr_number
            ),
        )
    } else {
        let said = match r.0.waits_for {
            Some(w) => format!("{ticket} already has a run. {}", w.said()),
            None => format!("CoderHelm is already working on {ticket}."),
        };
        ("already_running", said)
    };
    Some(Ticket::Has(StartRunResult {
        status: status.into(),
        created: false,
        run_id: r.0.run_id.clone(),
        url: sw::run_url(&r.0.run_id),
        ticket_id: ticket.to_string(),
        repo: r.0.repo.clone(),
        message,
        ..Default::default()
    }))
}

/// The newest run still working on the ticket, else its newest run when that
/// one's pull request is open and nobody asked for another. With the hours
/// since it last changed.
fn shown_run<'a>(
    runs: &'a [common::log_findings::RunRef],
    repo: Option<&str>,
    again: bool,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<(&'a common::log_findings::RunRef, i64)> {
    let idle = |r: &common::log_findings::RunRef| r.idle_hours(now);
    let mut own: Vec<_> = runs
        .iter()
        .filter(|r| repo.is_none_or(|x| r.repo.eq_ignore_ascii_case(x)))
        .collect();
    own.sort_by(|a, b| b.run_id.cmp(&a.run_id));
    if let Some(r) = own
        .iter()
        .find(|r| trigger_gate::in_flight(&r.status, idle(r)))
    {
        return Some((r, idle(r)));
    }
    let last = own.first()?;
    let open = last.status == "completed" && last.pr_number > 0 && last.pr_outcome.is_empty();
    (open && !again).then(|| (*last, idle(last)))
}

/// Where the words came from, for the run's page.
fn origin_of(claims: &Claims) -> Origin {
    let (source, label) = match &claims.api_key {
        Some(k) => ("api", k.name.clone()),
        None if claims.aud == crate::mcp_oauth::ACCESS_AUDIENCE => ("mcp", String::new()),
        None => ("dashboard", String::new()),
    };
    Origin {
        source: source.into(),
        label,
        ..Default::default()
    }
}

/// The caller's key, apart for each door; a call without one is its own.
fn key_of(claims: &Claims, headers: &HeaderMap) -> Result<String, ApiError> {
    let Some(v) = headers.get(IDEMPOTENCY_KEY) else {
        return Ok(format!("once:{}", ulid::Ulid::new()));
    };
    let v = v.to_str().unwrap_or("").trim();
    if v.is_empty() || v.len() > 128 || !v.chars().all(|c| c.is_ascii_graphic() || c == ' ') {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "Idempotency-Key is 1 to 128 plain characters.",
        ));
    }
    Ok(format!("{}:{v}", origin_of(claims).source))
}

/// POST /api/runs/start
#[utoipa::path(
    post,
    path = "/api/runs/start",
    tag = "Runs",
    operation_id = "startRun",
    summary = "Start a run",
    description = "Starts CoderHelm on a task in plain words, or on a ticket, and answers with the \
        run's id and link. No issue is opened for a task: your words are kept with the run.\n\n\
        The run is the work of the member who made the key, with that member's permissions as they \
        are now: they must still be on the team, and able to write to the repository on GitHub.\n\n\
        Send an `Idempotency-Key` header (any text of up to 128 characters that names this start, \
        such as your job's id). The same key again answers with the same run and starts nothing, \
        so a call that timed out is safe to repeat.\n\n\
        A ticket that already has a run working on it, or a pull request still open, answers with \
        that run and `created: false`.\n\n\
        A key made for chosen repositories works in those only (`repo_not_allowed`). The key \
        of a member with no GitHub account linked needs its repositories chosen \
        (`key_needs_repositories`).\n\n\
        When no repository is given and the task doesn't make it plain, nothing starts: the answer \
        is a `409` with code `choose_repo` and `candidates`, the repositories to pick from.",
    params(("Idempotency-Key" = Option<String>, Header, description = "Names this start: the same key is the same run.", example = "nightly-2026-12-22")),
    request_body(content = StartRunBody,
        example = json!({ "task": "Show the delivery date on the order page. It is in the order's `eta` field.", "repo": "fernway/storefront" })),
    responses(
        (status = 200, description = "The run: started now, or the one that was already there.", body = StartRunResult),
        (status = 400, description = "Neither a task nor a ticket, or one that can't be read.", body = crate::openapi::ErrorBody),
        (status = 403, description = "The member can't start runs, or can't write to the repository.", body = crate::openapi::ErrorBody),
        (status = 404, description = "No such repository or ticket for this team.", body = crate::openapi::ErrorBody),
        (status = 409, description = "A repository has to be picked (`choose_repo`), it is off for runs (`repo_off`), or GitHub isn't connected.", body = crate::openapi::ErrorBody),
        (status = 429, description = "The team's token or plan limit is reached, or the member started too many runs this hour.", body = crate::openapi::ErrorBody),
    ),
    security(("api_key" = ["start_runs"])),
)]
pub async fn start_run(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
    Json(body): Json<StartRunBody>,
) -> Result<Json<StartRunResult>, ApiError> {
    // member+
    if claims.require_role(1).is_err() {
        return Err(fail(
            StatusCode::FORBIDDEN,
            "Your role doesn't allow starting runs.",
        ));
    }
    let key = key_of(&claims, &headers)?;
    start(&state, &claims, &body, &key).await.map(Json)
}

/// A start by the person `claims` names, once per `key`.
pub async fn start(
    state: &AppState,
    claims: &Claims,
    body: &StartRunBody,
    key: &str,
) -> Result<StartRunResult, ApiError> {
    let (task, ticket) = (body.task.trim(), body.ticket.trim());
    if !task.is_empty() && !ticket.is_empty() {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "Give a task or a ticket, not both.",
        ));
    }
    let kit = super::start_work::kit(state, &claims.team_id).await;
    let w = kit.world();
    // A task that is only a ticket's address means that ticket.
    let named = if ticket.is_empty() {
        parse_ticket(task)
    } else {
        Some(parse_ticket(ticket).ok_or_else(|| {
            fail(
                StatusCode::BAD_REQUEST,
                "Give a GitHub issue (https://github.com/owner/name/issues/42 or owner/name#42) or a Jira ticket such as WEB-42.",
            )
        })?)
    };
    match named {
        Some(t) => start_ticket(state, claims, &w, t, body, key).await,
        None => start_task(state, claims, &w, body, key).await,
    }
}

async fn start_task(
    state: &AppState,
    claims: &Claims,
    w: &dyn World,
    body: &StartRunBody,
    key: &str,
) -> Result<StartRunResult, ApiError> {
    let member = super::start_work::member_of(claims).to_string();
    let place = match body.run_where.trim() {
        "" => Place::Usual,
        "cloud" => Place::Cloud,
        w if w.starts_with("machine:") => {
            let kind = common::local_runs::team_route::kind_of_fields(
                &TicketSource::Task,
                false,
                &member,
                "",
                "",
            );
            super::local_runs::where_for(state, claims, w, kind)
                .await
                .map(Place::Checked)
                .map_err(|why| fail(StatusCode::BAD_REQUEST, &why))?
        }
        _ => return Err(bad_where()),
    };
    let ask = Ask {
        team: claims.team_id.clone(),
        member,
        text: body.task.clone(),
        title: body.title.clone(),
        repo: Some(body.repo.trim().to_string()).filter(|r| !r.is_empty()),
        plan_first: body.plan_first,
        place,
        origin: origin_of(claims),
        reach: super::start_work::reach_of(claims),
        key: key.to_string(),
        ..Default::default()
    };
    match sw::start(w, ask, chrono::Utc::now())
        .await
        .map_err(super::start_work::refused)?
    {
        Outcome::Started(s) => {
            info!(team_id = %claims.team_id, run_id = %s.run_id, "Run started from a task in words");
            Ok(StartRunResult {
                status: "queued".into(),
                message: format!("CoderHelm started {} in {}.", s.ticket_id, s.repo),
                created: s.created,
                run_id: s.run_id,
                url: s.url,
                ticket_id: s.ticket_id,
                repo: s.repo,
                title: s.title,
                repo_why: s.repo_why,
            })
        }
        Outcome::ChooseRepo(c) => {
            let names: Vec<&str> = c.candidates.iter().map(|r| r.repo.as_str()).collect();
            Err((
                StatusCode::CONFLICT,
                Json(json!({
                    "error": format!("Say which repository this is for: {}.", names.join(", ")),
                    "code": "choose_repo",
                    "why": c.why,
                    "likely": c.repo,
                    "candidates": c.candidates,
                })),
            ))
        }
    }
}

fn bad_where() -> ApiError {
    fail(
        StatusCode::BAD_REQUEST,
        "Where is cloud, or machine:<machine id>.",
    )
}

/// A ticket start as kept under its caller's key.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct TicketStart {
    run_id: String,
    ticket_id: String,
    repo: String,
    title: String,
    member: String,
    sent: bool,
}

impl TicketStart {
    fn result(&self, created: bool) -> StartRunResult {
        StartRunResult {
            status: "queued".into(),
            created,
            run_id: self.run_id.clone(),
            url: sw::run_url(&self.run_id),
            ticket_id: self.ticket_id.clone(),
            repo: self.repo.clone(),
            title: self.title.clone(),
            repo_why: String::new(),
            message: format!("CoderHelm started {}.", self.ticket_id),
        }
    }
}

async fn read_start(
    kv: &dyn Kv,
    team: &str,
    sk: &str,
) -> Result<Option<(TicketStart, u64)>, ApiError> {
    kv::get_as::<TicketStart>(kv, team, sk)
        .await
        .map_err(|e| internal("A ticket start wasn't read", e))
}

async fn start_ticket(
    state: &AppState,
    claims: &Claims,
    w: &dyn World,
    ticket: TicketRef,
    body: &StartRunBody,
    key: &str,
) -> Result<StartRunResult, ApiError> {
    let team = claims.team_id.as_str();
    let refused = super::start_work::refused;
    let me = super::start_work::member_of(claims);
    let member = sw::member_who_may(w, team, me).await.map_err(refused)?;
    let sk = format!(
        "{TICKET_START}{}",
        sw::task_sk(team, key).trim_start_matches(sw::TASK_PREFIX)
    );
    let mut before = read_start(w.kv(), team, &sk).await?;
    if let Some((r, _)) = &before {
        if r.member != member.id {
            return Err(fail(
                StatusCode::BAD_REQUEST,
                "That idempotency key was already used by someone else on the team.",
            ));
        }
        if r.sent {
            return Ok(r.result(false));
        }
    }
    let reach = super::start_work::reach_of(claims);
    let held = reach.only(&member).map_err(refused)?.is_some();
    sw::limits(w, team).await.map_err(refused)?;
    let found = match ticket {
        TicketRef::Github { repo, number } => {
            reach.allows(&member, &repo).map_err(refused)?;
            sw::may_start(w, team, me, &repo).await.map_err(refused)?;
            github_ticket(state, claims, &repo, number, body.again).await?
        }
        TicketRef::Jira(k) => jira_ticket(state, claims, &k, body.again).await?,
    };
    let mut message = match found {
        Ticket::Start(m) => *m,
        Ticket::Has(r) => return Ok(r),
    };
    // A Jira ticket's repository is known only now, from its last run: the
    // member must be able to write to it, as for a GitHub issue. One the worker
    // still has to pick has none yet.
    if matches!(message.source, TicketSource::Jira) && !message.repo_owner.is_empty() {
        let repo = format!("{}/{}", message.repo_owner, message.repo_name);
        reach.allows(&member, &repo).map_err(refused)?;
        sw::may_start(w, team, me, &repo).await.map_err(refused)?;
    } else if held && message.repo_owner.is_empty() {
        return Err(fail(
            StatusCode::FORBIDDEN,
            "This API key is for chosen repositories, and this ticket's repository isn't known yet. Start it once from the dashboard.",
        ));
    }
    match body.run_where.trim() {
        "" => {}
        "cloud" => message.route_override = Some("cloud".into()),
        w if w.starts_with("machine:") => {
            let kind = common::local_runs::team_route::kind_of_fields(
                &message.source,
                message.voyage_item.is_some(),
                message.assignee_id.as_deref().unwrap_or(""),
                &message.ticket_id,
                &message.title,
            );
            let route = super::local_runs::where_for(state, claims, w, kind)
                .await
                .map_err(|why| fail(StatusCode::BAD_REQUEST, &why))?;
            message.route_override = Some(route);
        }
        _ => return Err(bad_where()),
    }
    sw::count_start(w.kv(), team, &member.id, chrono::Utc::now())
        .await
        .map_err(refused)?;
    // The record first, so the same key at the same moment is one run.
    if before.is_none() {
        let rec = TicketStart {
            run_id: ulid::Ulid::new().to_string(),
            ticket_id: message.ticket_id.clone(),
            repo: match message.repo_owner.as_str() {
                "" => String::new(),
                o => format!("{o}/{}", message.repo_name),
            },
            title: message.title.clone(),
            member: member.id.clone(),
            sent: false,
        };
        match kv::put_as(w.kv(), team, &sk, &rec, Expect::Absent).await {
            Ok(rev) => before = Some((rec, rev)),
            Err(KvError::Conflict) => {
                let (r, _) = read_start(w.kv(), team, &sk)
                    .await?
                    .ok_or_else(|| internal("A ticket start wasn't kept", "it went away"))?;
                if r.member != member.id {
                    return Err(fail(
                        StatusCode::BAD_REQUEST,
                        "That idempotency key was already used by someone else on the team.",
                    ));
                }
                return Ok(r.result(false));
            }
            Err(e) => return Err(internal("A ticket start wasn't kept", e)),
        }
    }
    let Some((rec, rev)) = before else {
        return Err(internal("A ticket start wasn't kept", "no record"));
    };
    message.new_run_id = Some(rec.run_id.clone());
    message.recorded = true;
    w.send(&WorkerMessage::Ticket(message.clone()))
        .await
        .map_err(|e| internal("A run wasn't queued", e))?;
    // The run's page opens at once; the worker writes the record anyway.
    if let Err(e) = w.write_queued(&message, &rec.run_id).await {
        tracing::warn!(run_id = %rec.run_id, error = %e, "Queued run record not written");
    }
    let sent = TicketStart {
        sent: true,
        ..rec.clone()
    };
    if let Err(e) = kv::put_as(w.kv(), team, &sk, &sent, Expect::Rev(rev)).await {
        tracing::warn!(run_id = %rec.run_id, error = %e, "Ticket start not marked sent");
    }
    let mut e = common::agent_policy::audit::Event::new(
        &member.email,
        common::agent_policy::audit::ActorKind::Person,
        "run.started",
        "ok",
    )
    .run(&rec.run_id);
    e.detail = format!("{}, from {}", rec.ticket_id, origin_of(claims).source);
    w.audit(team, e).await;
    info!(team_id = %team, ticket_id = %rec.ticket_id, run_id = %rec.run_id, "Run started by a person from outside the tracker");
    Ok(rec.result(true))
}

async fn github_ticket(
    state: &AppState,
    claims: &Claims,
    repo: &str,
    number: u64,
    again: bool,
) -> Result<Ticket, ApiError> {
    let installation_id = super::api::get_team_installation_id(state, &claims.team_id)
        .await
        .map_err(|_| {
            fail(
                StatusCode::BAD_REQUEST,
                "Connect GitHub to CoderHelm first (Settings, GitHub).",
            )
        })?;
    let token = crate::auth::github_app::get_installation_token(state, installation_id)
        .await
        .map_err(|e| internal("GitHub token for a start", e))?;
    let res = state
        .http
        .get(format!(
            "https://api.github.com/repos/{repo}/issues/{number}"
        ))
        .bearer_auth(token)
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "coderhelm")
        .header("X-GitHub-Api-Version", "2022-11-28")
        .send()
        .await
        .map_err(|e| internal("GitHub issue not read", e))?;
    if matches!(res.status().as_u16(), 403 | 404 | 410) {
        return Err(fail(
            StatusCode::NOT_FOUND,
            "CoderHelm can't see that issue. Check the address, and that the repository is connected to CoderHelm.",
        ));
    }
    if !res.status().is_success() {
        return Err(internal("GitHub issue not read", res.status()));
    }
    let issue: Value = res
        .json()
        .await
        .map_err(|e| internal("GitHub issue not readable", e))?;
    if issue["pull_request"].is_object() {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "That's a pull request, not an issue. Ask for a review of it instead.",
        ));
    }
    let (owner, name) = repo.split_once('/').unwrap_or((repo, ""));
    let ticket_id = format!("GH-{number}");
    let title = issue["title"].as_str().unwrap_or("");
    let body = issue["body"].as_str().unwrap_or("");
    if let Some(has) = run_it_has(state, &claims.team_id, &ticket_id, Some(repo), again).await {
        return Ok(has);
    }
    let hash = common::ticket_context_hash(title, body, &[]);
    let gate = trigger_gate::gate_ticket_trigger(
        state,
        &claims.team_id,
        &ticket_id,
        Some(&hash),
        true,
        false,
        Some(repo),
        false,
    )
    .await;
    if let Some(refused) = gate_refusal(&gate) {
        return Err(refused);
    }
    // Starting the issue from the dashboard after its run ended on a merge
    // (it merged, or the merged-ticket check ended it) asks for the work
    // anyway, as Retry on that run does (`common::merged_ticket`).
    let after_merge =
        trigger_gate::github_issue_ended_on_merge(state, &claims.team_id, &ticket_id, repo).await;
    // The issue's assignees as they are now, as the label's event reads
    // them; the person's own issue goes to their Mac.
    let assignee_id =
        super::local_runs::member_of_github_issue(state, &claims.team_id, &issue).await;
    let mut message = TicketMessage {
        team_id: claims.team_id.clone(),
        installation_id,
        source: TicketSource::Github,
        ticket_id: ticket_id.clone(),
        title: title.to_string(),
        body: body.to_string(),
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        issue_number: number,
        sender: claims
            .github_login
            .clone()
            .unwrap_or_else(|| claims.email.clone()),
        requester: common::requester::Requester::member(
            claims.github_login.as_deref(),
            &claims.email,
        ),
        image_attachments: vec![],
        ticket_type: common::messages::ticket_type_of_github(&issue),
        after_merge,
        assignee_id,
        ..Default::default()
    };
    // The issue's assignees were read just now: settled by the tracker,
    // and the person's own issue goes to their Mac.
    message.started_by = Some(super::start_work::member_of(claims).to_string());
    let now = common::local_runs::assignee::Now::Github(message.assignee_id.clone());
    super::local_runs::settle(state, &mut message, now).await;
    Ok(Ticket::Start(Box::new(message)))
}

async fn jira_ticket(
    state: &AppState,
    claims: &Claims,
    key: &str,
    again: bool,
) -> Result<Ticket, ApiError> {
    // A follow-up another one of its family already covers is not started:
    // the duplicates of the family close themselves first.
    if let Some(root) = super::followup_dedupe::root_of(state, &claims.team_id, key).await {
        let report = super::followup_dedupe::sweep(state, &claims.team_id, &root, true).await;
        if let Some(c) = report.plan.covering(key) {
            return Err(fail(
                StatusCode::CONFLICT,
                &format!(
                    "{key} is a duplicate of {} ({}). CoderHelm didn't start it; the work continues there.",
                    c.keep, c.topic
                ),
            ));
        }
    }
    if let Some(has) = run_it_has(state, &claims.team_id, key, None, again).await {
        return Ok(has);
    }
    let runs = common::log_findings::runs_for_ticket(
        &state.dynamo,
        &state.config.runs_table_name,
        &claims.team_id,
        key,
    )
    .await
    .map_err(|e| internal("Runs of a ticket not read", e))?;
    let Some(latest) = runs.iter().max_by(|a, b| a.run_id.cmp(&b.run_id)) else {
        // A follow-up CoderHelm filed: its label and assignee start no run
        // (`jira_webhook`), so a person starts it here, from CoderHelm's
        // record of it.
        if let Some(record) =
            super::jira_webhook::followup_record(state, &claims.team_id, key).await
        {
            if let Some(message) = followup_message(state, claims, key, &record).await? {
                return Ok(Ticket::Start(Box::new(message)));
            }
        }
        return Err(fail(
            StatusCode::NOT_FOUND,
            &format!("CoderHelm hasn't received {key} from Jira yet. Start it from Jira the way your team does, or give a task and a repository instead."),
        ));
    };
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(claims.team_id.clone()))
        .key("run_id", AttributeValue::S(latest.run_id.clone()))
        .send()
        .await
        .map_err(|e| internal("Run not read", e))?
        .item
        .ok_or_else(|| fail(StatusCode::NOT_FOUND, "That ticket's last run is gone."))?;
    let gate = trigger_gate::gate_ticket_trigger(
        state,
        &claims.team_id,
        key,
        None,
        true,
        false,
        None,
        false,
    )
    .await;
    if let Some(refused) = gate_refusal(&gate) {
        return Err(refused);
    }
    let message = super::api::retry_message(state, claims, &item)
        .await
        .map_err(|s| fail(s, "CoderHelm couldn't start that ticket again."))?;
    // A person asked: a stale lock from an earlier run never holds it back.
    super::api::delete_ticket_lock(state, &claims.team_id, key).await;
    Ok(Ticket::Start(Box::new(message)))
}

/// What CoderHelm's record of a follow-up keeps of the ticket: the text the
/// last event sent (`held_*`), else what CoderHelm filed. `None` when it
/// keeps no title.
pub(crate) fn followup_ticket(
    record: &std::collections::HashMap<String, AttributeValue>,
) -> Option<(String, String, String, String, Option<String>)> {
    let s = |k: &str| {
        record
            .get(k)
            .and_then(|v| v.as_s().ok())
            .map(|v| v.trim().to_string())
            .unwrap_or_default()
    };
    let pick = |a: &str, b: &str| Some(s(a)).filter(|v| !v.is_empty()).unwrap_or_else(|| s(b));
    let title = pick("held_title", "title");
    if title.is_empty() {
        return None;
    }
    Some((
        title,
        pick("held_body", "body"),
        s("repo"),
        s("source"),
        Some(s("held_type")).filter(|t| !t.is_empty()),
    ))
}

/// A person's start of a follow-up no run has worked yet.
async fn followup_message(
    state: &AppState,
    claims: &Claims,
    key: &str,
    record: &std::collections::HashMap<String, AttributeValue>,
) -> Result<Option<TicketMessage>, ApiError> {
    let Some((title, body, repo, source, ticket_type)) = followup_ticket(record) else {
        return Ok(None);
    };
    let installation_id = super::api::get_team_installation_id(state, &claims.team_id)
        .await
        .map_err(|_| {
            fail(
                StatusCode::BAD_REQUEST,
                "Connect GitHub to CoderHelm first (Settings, GitHub).",
            )
        })?;
    let hash = common::ticket_context_hash(&title, &body, &[]);
    let gate = trigger_gate::gate_ticket_trigger(
        state,
        &claims.team_id,
        key,
        Some(&hash),
        true,
        false,
        None,
        false,
    )
    .await;
    if let Some(refused) = gate_refusal(&gate) {
        return Err(refused);
    }
    let (owner, name) = repo.split_once('/').unwrap_or(("", ""));
    Ok(Some(TicketMessage {
        team_id: claims.team_id.clone(),
        installation_id,
        source: TicketSource::Jira,
        ticket_id: key.to_string(),
        title,
        body,
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        issue_number: 0,
        sender: claims
            .github_login
            .clone()
            .unwrap_or_else(|| claims.email.clone()),
        requester: common::requester::Requester::member(
            claims.github_login.as_deref(),
            &claims.email,
        ),
        image_attachments: vec![],
        ticket_type,
        // Depth one: this run files no follow-ups of its own.
        followup_of: Some(source),
        ..Default::default()
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_held_followup_starts_from_coderhelms_record() {
        let a = |v: &str| AttributeValue::S(v.into());
        let mut r = std::collections::HashMap::new();
        r.insert("title".to_string(), a("Fix alt"));
        r.insert("body".to_string(), a("Add alt text."));
        r.insert("repo".to_string(), a("acme/web"));
        r.insert("source".to_string(), a("ABC-1"));
        let (t, b, repo, src, ty) = followup_ticket(&r).unwrap();
        assert_eq!(
            (t.as_str(), b.as_str(), repo.as_str(), src.as_str(), ty),
            ("Fix alt", "Add alt text.", "acme/web", "ABC-1", None)
        );
        // What the last event sent wins over what CoderHelm filed.
        r.insert("held_title".to_string(), a("Fix alt on cards"));
        r.insert("held_type".to_string(), a("Bug"));
        let (t, _, _, _, ty) = followup_ticket(&r).unwrap();
        assert_eq!(
            (t.as_str(), ty.as_deref()),
            ("Fix alt on cards", Some("Bug"))
        );
        assert!(followup_ticket(&std::collections::HashMap::new()).is_none());
    }

    #[test]
    fn tickets_are_github_issues_or_jira_keys() {
        assert_eq!(
            parse_ticket("https://github.com/acme/web/issues/42"),
            Some(TicketRef::Github {
                repo: "acme/web".into(),
                number: 42
            })
        );
        assert_eq!(
            parse_ticket("acme/web#42"),
            Some(TicketRef::Github {
                repo: "acme/web".into(),
                number: 42
            })
        );
        assert_eq!(
            parse_ticket("web-42"),
            Some(TicketRef::Jira("WEB-42".into()))
        );
        assert_eq!(
            parse_ticket("OPS_2-7"),
            Some(TicketRef::Jira("OPS_2-7".into()))
        );
        for bad in [
            "",
            "42",
            "WEB-",
            "-42",
            "2WEB-4",
            "WEB-4x",
            "https://github.com/acme/web/pull/42",
            "https://gitlab.com/acme/web/issues/42",
        ] {
            assert_eq!(parse_ticket(bad), None, "{bad}");
        }
    }

    #[test]
    fn a_jira_address_is_its_ticket() {
        assert_eq!(
            parse_ticket("https://fernway.atlassian.net/browse/WEB-42?focusedId=1"),
            Some(TicketRef::Jira("WEB-42".into()))
        );
        for bad in [
            "http://fernway.atlassian.net/browse/WEB-42",
            "https://fernway.atlassian.net/jira/WEB-42",
            "https://atlassian.net.example.com/browse/WEB-42",
        ] {
            assert_eq!(parse_ticket(bad), None, "{bad}");
        }
        // Words around a ticket are a task that mentions it.
        assert_eq!(parse_ticket("Finish what WEB-42 started"), None);
    }

    fn run(
        id: &str,
        status: &str,
        pr: u64,
        outcome: &str,
        repo: &str,
    ) -> common::log_findings::RunRef {
        common::log_findings::RunRef {
            run_id: id.into(),
            status: status.into(),
            pr_number: pr,
            pr_url: String::new(),
            pr_outcome: outcome.into(),
            updated_at: "2026-12-22T09:00:00Z".into(),
            repo: repo.into(),
            waits_until: 0,
            waits_for: None,
        }
    }

    #[test]
    fn a_ticket_with_a_run_shows_it() {
        let now = "2026-12-22T09:30:00Z".parse().unwrap();
        let web = "fernway/storefront";
        let id = |runs: &[_], repo, again| {
            shown_run(runs, repo, again, now).map(|(r, _)| r.run_id.clone())
        };
        let working = [
            run("01B", "failed", 0, "", web),
            run("01A", "running", 0, "", web),
        ];
        assert_eq!(id(&working, Some(web), false).as_deref(), Some("01A"));
        // Asking again never doubles a run that is still working.
        assert_eq!(id(&working, Some(web), true).as_deref(), Some("01A"));
        // Another repository's issue with the same number is another issue.
        assert_eq!(id(&working, Some("fernway/api"), false), None);
        let open = [run("01B", "completed", 7, "", web)];
        assert_eq!(id(&open, None, false).as_deref(), Some("01B"));
        assert_eq!(id(&open, None, true), None);
        let merged = [run("01B", "completed", 7, "merged", web)];
        assert_eq!(id(&merged, None, false), None);
        // A run that died long ago holds nothing.
        let later = "2026-12-23T09:30:00Z".parse().unwrap();
        assert!(shown_run(&working, None, false, later).is_none());
        // One that waits for a machine holds it for as long as it may wait.
        let mut waits = working;
        waits[1].waits_until = later.timestamp() + 1;
        let shown = shown_run(&waits, None, true, later);
        assert_eq!(shown.map(|(r, h)| (r.run_id.as_str(), h)), Some(("01A", 0)));
    }
}
