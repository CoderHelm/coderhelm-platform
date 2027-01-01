//! Permission asks (`runner_api::asks`): a run on a person's machine asks
//! for something its rules don't allow, the person answers on the run page,
//! from a notification or with `coderhelm allow`, and the runner reads the
//! answer. A run's asks are one small JSON blob next to its uploads
//! (`local-runs/<team>/<run>/0/asks.json`), written by one runner and read
//! by the person: never more than [`runner_api::asks::MAX_ASKS`].
//!
//! "Always in this repo" writes the person's own settings: a command
//! becomes an `AllowedCommand` for that machine and repository (the same
//! list the settings page edits; the team's allowable shapes still bound
//! it), a host an `AllowedDomain`, a tool of the person's own MCP server an
//! `AllowedTool`. A production-looking host or a command that can't be a
//! rule is allowed once instead, and the ask says so.

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::{Extension, Json};
use common::local_runs::store::{RunRecord, Tables, Write};
use runner_api::asks::{
    domain_can_always, Ask, AskAnswer, AskAnswerBody, AskKind, AskList, AskPost, ASK_WAIT_SECS,
    MAX_ASKS,
};
use runner_api::machines::{AllowedCommand, Moment, PersonSettings};
use runner_api::ErrorCode;

use super::runner::{caller, Caller};
use super::{fail, now, ok, rfc, tables, unavailable, Shared};
use crate::models::Claims;
use crate::AppState;

fn key(team: &str, run: &str) -> String {
    Tables::blob_key(team, run, 0, "asks")
}

async fn read(t: &Tables, team: &str, run: &str) -> Result<Vec<Ask>, String> {
    Ok(t.blob::<AskList>(&key(team, run))
        .await?
        .map(|l| l.asks)
        .unwrap_or_default())
}

/// What a change made of a run's asks.
enum Did<T> {
    /// It changed them: they are to be kept.
    Changed(T),
    /// They stay as they are.
    Nothing(T),
}

/// How often a change is tried while others write the same run's asks.
const TRIES: u32 = 6;

/// Changes a run's asks. Every write of them goes through here: `f` gets
/// them as they are now, and what it makes of them is kept only when nobody
/// wrote in between. Else it gets the new ones and decides again.
async fn change<T>(
    t: &Tables,
    team: &str,
    run: &str,
    mut f: impl FnMut(&mut Vec<Ask>) -> Result<Did<T>, Response>,
) -> Result<T, Response> {
    let key = key(team, run);
    for i in 0..TRIES {
        let (list, tag) = match t.blob_at::<AskList>(&key).await {
            Ok(l) => l,
            Err(e) => return Err(unavailable("Asks not read", e)),
        };
        let mut asks = list.map(|l| l.asks).unwrap_or_default();
        let done = match f(&mut asks)? {
            Did::Nothing(v) => return Ok(v),
            Did::Changed(v) => v,
        };
        match t.put_blob_if(&key, &AskList { asks }, tag.as_deref()).await {
            Ok(Write::Done) => return Ok(done),
            Ok(Write::Refused) => {
                tokio::time::sleep(std::time::Duration::from_millis(40 * u64::from(i + 1))).await;
            }
            Err(e) => return Err(unavailable("Asks not kept", e)),
        }
    }
    Err(unavailable("Asks not kept", "they changed each time"))
}

/// Each ask with its answer as of now (a pending one past its deadline
/// reads expired).
fn as_of(mut asks: Vec<Ask>) -> Vec<Ask> {
    let n = rfc(now());
    for a in asks.iter_mut() {
        a.answer = a.answer_at(&n);
    }
    asks
}

fn invalid(m: &str) -> Response {
    fail(StatusCode::BAD_REQUEST, ErrorCode::Invalid, m)
}

fn not_found(m: &str) -> Response {
    fail(StatusCode::NOT_FOUND, ErrorCode::Invalid, m)
}

/// Whether "Always in this repo" may be offered for this ask.
pub fn can_always(kind: AskKind, subject: &str) -> bool {
    match kind {
        AskKind::Command => {
            // A rule is only for what was read whole, and only one that the
            // runner takes holds.
            runner_api::asks::shown_whole(subject)
                && runner_api::commands::hard_denied(subject).is_none()
        }
        AskKind::Domain => domain_can_always(subject),
        // A tool of the person's own MCP server: "Always" lets runs of this
        // repository call it on this machine without asking again.
        AskKind::Tool => runner_api::own_mcp::split_subject(subject).is_some(),
        // For one commit only.
        AskKind::Setup => false,
    }
}

/// The shape "Always" saves for a command: the command itself, with any
/// arguments after it.
pub fn shape_of(command: &str) -> String {
    let c = command.split_whitespace().collect::<Vec<_>>().join(" ");
    format!("{c} *")
}

// ── The runner's routes ───────────────────────────────────────────────

/// A round asks the person (fenced by its lease).
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/asks", tag = "Runner", request_body = AskPost,
    params(("run_id" = String, Path)),
    responses((status = 200, body = Ask), (status = 400, body = runner_api::ErrorBody), (status = 409, body = runner_api::ErrorBody, description = "epoch_moved")))]
pub async fn ask(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(req): Json<AskPost>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let subject = runner_api::asks::subject(&req.subject);
    if subject.is_empty() {
        return invalid("Say what the run wants.");
    }
    if runner_api::scan::text_hit(&subject).is_some() {
        return invalid("The ask carries what looks like a secret; it wasn't kept.");
    }
    if req.kind == AskKind::Domain && runner_api::asks::domain_refusal(&subject).is_some() {
        return invalid("That host can't be asked about.");
    }
    if req.kind == AskKind::Tool && runner_api::own_mcp::split_subject(&subject).is_none() {
        return invalid("Say the server and the tool, as server/tool.");
    }
    let rec = match held(&state, &c, &run_id, req.round, req.epoch).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    let team = c.device.team_id.clone();
    let t = tables(&state);
    let at = now();
    let a = Ask {
        ask_id: ulid::Ulid::new().to_string(),
        run_id: run_id.clone(),
        ticket_key: rec.ticket_key.clone(),
        repo: rec.repo.clone(),
        device_id: c.device.device_id.clone(),
        machine_name: c.device.machine_name.clone(),
        round: req.round,
        kind: req.kind,
        learned: req.learned,
        can_always: can_always(req.kind, &subject),
        subject,
        asked_at: rfc(at),
        deadline: rfc(at
            + if req.learned {
                runner_api::asks::LEARNED_SECS
            } else {
                ASK_WAIT_SECS
            }),
        answer: AskAnswer::Pending,
        answered_at: String::new(),
        answered_in: String::new(),
        note: String::new(),
    };
    let kept = change(&t, &team, &run_id, |asks| {
        // The answer to an earlier try got lost: it is there.
        if asks.iter().any(|x| x.ask_id == a.ask_id) {
            return Ok(Did::Nothing(None));
        }
        if a.learned {
            if let Some(same) = as_of(asks.clone()).into_iter().find(|x| {
                x.learned
                    && x.subject == a.subject
                    && !x.answer.settled()
                    && x.device_id == a.device_id
            }) {
                return Ok(Did::Nothing(Some(same)));
            }
        }
        asks.push(a.clone());
        let cut = asks.len().saturating_sub(MAX_ASKS);
        asks.drain(..cut);
        Ok(Did::Changed(None))
    });
    match kept.await {
        Ok(None) => {}
        Ok(Some(same)) => return ok(same),
        Err(r) => return r,
    }
    super::dash::notify(
        &state,
        &team,
        &c.device.person_id,
        Moment::NeedsAnswer,
        "needs_answer",
        &rec.ticket_key,
        &run_id,
        req.round,
        rec.lease.epoch,
    )
    .await;
    // Team work: the admin who routed it hears it asked (its owner answers).
    if let Some(admin) = team_admin_to_tell(&rec, &c.device.person_id) {
        super::dash::notify(
            &state,
            &team,
            admin,
            Moment::NeedsAnswer,
            "team_asked",
            &rec.ticket_key,
            &run_id,
            req.round,
            rec.lease.epoch,
        )
        .await;
    }
    ok(a)
}

/// The admin to tell when team work asks: the one who routed it, unless
/// they are the machine's owner (who is asked already).
pub(crate) fn team_admin_to_tell<'a>(rec: &'a RunRecord, owner: &str) -> Option<&'a str> {
    (rec.team_kind.is_some() && !rec.team_by_id.is_empty() && rec.team_by_id != owner)
        .then_some(rec.team_by_id.as_str())
}

async fn held(
    state: &AppState,
    c: &Caller,
    run_id: &str,
    round: u32,
    epoch: u64,
) -> Result<RunRecord, Response> {
    match tables(state).run_local(&c.device.team_id, run_id).await {
        Ok(Some(r)) if r.lease.is(&c.holder(), epoch) && r.round == round => Ok(r),
        Ok(Some(_)) | Ok(None) => Err(fail(
            StatusCode::CONFLICT,
            ErrorCode::EpochMoved,
            "This run moved on.",
        )),
        Err(e) => Err(unavailable("Run not read", e)),
    }
}

/// One ask's answer, for the round waiting on it.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/asks/{ask_id}", tag = "Runner",
    params(("run_id" = String, Path), ("ask_id" = String, Path)),
    responses((status = 200, body = Ask), (status = 404, body = runner_api::ErrorBody)))]
pub async fn ask_status(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path((run_id, ask_id)): Path<(String, String)>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let asks = match read(&tables(&state), &c.device.team_id, &run_id).await {
        Ok(a) => as_of(a),
        Err(e) => return unavailable("Asks not read", e),
    };
    match asks
        .into_iter()
        .find(|a| a.ask_id == ask_id && a.device_id == c.device.device_id)
    {
        Some(a) => ok(a),
        None => not_found("There's no such ask on this run."),
    }
}

/// `?id=`: one ask that is there when it is over too, so that who names it
/// hears what became of it.
#[derive(Debug, Default, serde::Deserialize)]
pub struct Named {
    #[serde(default)]
    pub id: Option<String>,
}

/// The asks waiting on the person, for `coderhelm asks`.
#[utoipa::path(post, path = "/api/runner/asks", tag = "Runner",
    params(("id" = Option<String>, Query, description = "An ask of the person's: it is in the list when it is over too, with its answer.")),
    responses((status = 200, body = AskList)))]
pub async fn machine_asks(
    State(state): State<Shared>,
    headers: HeaderMap,
    Query(named): Query<Named>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    match person_asks(&state, &c.device.team_id, &c.device.person_id).await {
        Ok(asks) => ok(AskList {
            asks: asks
                .into_iter()
                .filter(|a| a.answer == AskAnswer::Pending || named.id.as_ref() == Some(&a.ask_id))
                .collect(),
        }),
        Err(r) => r,
    }
}

/// The person answers from their machine (`coderhelm allow`).
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/asks/{ask_id}/answer", tag = "Runner",
    request_body = AskAnswerBody,
    params(("run_id" = String, Path), ("ask_id" = String, Path)),
    responses((status = 200, body = Ask), (status = 404, body = runner_api::ErrorBody), (status = 409, body = runner_api::ErrorBody)))]
pub async fn machine_answer(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path((run_id, ask_id)): Path<(String, String)>,
    Json(body): Json<AskAnswerBody>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    super::dash::by_hand(&state, &c.device.team_id, &c.device.person_id).await;
    answer(
        &state,
        &c.device.team_id,
        &c.device.person_id,
        &run_id,
        &ask_id,
        body.answer,
        "cli",
    )
    .await
}

// ── The dashboard's routes ────────────────────────────────────────────

/// `GET /api/runs/{run_id}/local/asks`: the run's asks, newest first.
#[utoipa::path(get, path = "/api/runs/{run_id}/local/asks", tag = "Local runs",
    params(("run_id" = String, Path)),
    responses((status = 200, body = AskList), (status = 403, body = runner_api::ErrorBody)))]
pub async fn run_asks(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
) -> Response {
    let mut asks = match read(&tables(&state), &claims.team_id, &run_id).await {
        Ok(a) => as_of(a),
        Err(e) => return unavailable("Asks not read", e),
    };
    asks.reverse();
    ok(AskList { asks })
}

/// `GET /api/local-runs/asks`: the person's recent asks across their runs,
/// newest first (Your machine).
#[utoipa::path(get, path = "/api/local-runs/asks", tag = "Local runs",
    responses((status = 200, body = AskList)))]
pub async fn my_asks(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
) -> Response {
    match person_asks(&state, &claims.team_id, &claims.sub).await {
        Ok(mut asks) => {
            asks.truncate(20);
            ok(AskList { asks })
        }
        Err(r) => r,
    }
}

/// `POST /api/runs/{run_id}/local/asks/{ask_id}`: the person answers.
#[utoipa::path(post, path = "/api/runs/{run_id}/local/asks/{ask_id}", tag = "Local runs",
    request_body = AskAnswerBody,
    params(("run_id" = String, Path), ("ask_id" = String, Path)),
    responses((status = 200, body = Ask), (status = 400, body = runner_api::ErrorBody), (status = 403, body = runner_api::ErrorBody), (status = 409, body = runner_api::ErrorBody)))]
pub async fn run_answer(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path((run_id, ask_id)): Path<(String, String)>,
    Json(body): Json<AskAnswerBody>,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(|_| {
        fail(
            StatusCode::FORBIDDEN,
            ErrorCode::NotYours,
            "Your role can't answer for a run.",
        )
    }) {
        return r;
    }
    answer(
        &state,
        &claims.team_id,
        &claims.sub,
        &run_id,
        &ask_id,
        body.answer,
        "dashboard",
    )
    .await
}

/// Every ask on the person's runs now, newest first.
async fn person_asks(state: &AppState, team: &str, person: &str) -> Result<Vec<Ask>, Response> {
    let t = tables(state);
    let works = t
        .works(team, person)
        .await
        .map_err(|e| unavailable("Runs not read", e))?;
    let mut runs: Vec<String> = works.into_iter().map(|w| w.run_id).collect();
    runs.sort();
    runs.dedup();
    let mut out = Vec::new();
    for run in runs.iter().take(30) {
        match read(&t, team, run).await {
            Ok(a) => out.extend(as_of(a)),
            Err(e) => return Err(unavailable("Asks not read", e)),
        }
    }
    out.sort_by(|a, b| b.asked_at.cmp(&a.asked_at));
    Ok(out)
}

/// Records the person's answer; "always" writes their settings. An ask gets
/// one answer: the first to arrive counts, and only that one makes a rule.
async fn answer(
    state: &AppState,
    team: &str,
    person: &str,
    run_id: &str,
    ask_id: &str,
    choice: AskAnswer,
    from: &str,
) -> Response {
    if !matches!(
        choice,
        AskAnswer::Once | AskAnswer::Always | AskAnswer::Deny
    ) {
        return invalid("Answer once, always or deny.");
    }
    let t = tables(state);
    let rec = match t.run_local(team, run_id).await {
        Ok(Some(r)) => r,
        Ok(None) => return not_found("There's no such run on your team."),
        Err(e) => return unavailable("Run not read", e),
    };
    let owner = if rec.assignee_id.is_empty() {
        &rec.person
    } else {
        &rec.assignee_id
    };
    if owner != person && rec.person != person {
        return fail(
            StatusCode::FORBIDDEN,
            ErrorCode::NotYours,
            "Only the person whose machine runs it answers its asks.",
        );
    }
    let asks = match read(&t, team, run_id).await {
        Ok(a) => as_of(a),
        Err(e) => return unavailable("Asks not read", e),
    };
    let Some(asked) = asks.into_iter().find(|a| a.ask_id == ask_id) else {
        return not_found("There's no such ask on this run.");
    };
    // It runs with the machine owner's own access: only they answer.
    let machines = match t.device(team, &asked.device_id).await {
        Ok(d) => d.map(|d| d.person_id).unwrap_or_default(),
        Err(e) => return unavailable("Machine not read", e),
    };
    if machines != person {
        return fail(
            StatusCode::FORBIDDEN,
            ErrorCode::NotYours,
            "Only the machine's owner can answer this.",
        );
    }
    // What it comes to, before it counts: "always" may be "once" only.
    let (mut settled, mut note) = (choice, String::new());
    if choice == AskAnswer::Always && !asked.answer.settled() {
        // One kept by an older version is looked at as today's are.
        if !asked.can_always || !can_always(asked.kind, &asked.subject) {
            settled = AskAnswer::Once;
            note = match asked.kind {
                AskKind::Domain => {
                    "Allowed once: a host that looks like production is never added for good."
                        .into()
                }
                AskKind::Command => "Allowed once: this command can't be a rule.".into(),
                AskKind::Tool => "Allowed once: that tool can't be kept for good.".into(),
                AskKind::Setup => "Allowed once, for this commit.".into(),
            };
        } else if asked.kind == AskKind::Command {
            if let Some(only) = team_narrows(state, team, &shape_of(&asked.subject)).await {
                settled = AskAnswer::Once;
                note = narrowed_note(&only);
            }
        }
    }
    // To the microsecond, so that this answer is known from another one.
    let at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
    let ours = |a: &Ask| a.answered_at == at && a.answered_in == from;
    let won = change(&t, team, run_id, |asks| {
        let Some(a) = asks.iter_mut().find(|a| a.ask_id == ask_id) else {
            return Err(not_found("There's no such ask on this run."));
        };
        // The answer to an earlier try got lost: this one counts.
        if ours(a) {
            return Ok(Did::Nothing(a.clone()));
        }
        match a.answer_at(&rfc(now())) {
            AskAnswer::Pending => {}
            AskAnswer::Expired => {
                return Err(fail(
                    StatusCode::CONFLICT,
                    ErrorCode::Invalid,
                    "No answer came in time, so the run went on without it.",
                ))
            }
            _ => {
                return Err(fail(
                    StatusCode::CONFLICT,
                    ErrorCode::Invalid,
                    "This ask is already answered.",
                ))
            }
        }
        if choice == AskAnswer::Once && a.learned {
            return Err(invalid(
                "The run already went on without it: allow it in this repo, or keep it blocked.",
            ));
        }
        a.answer = settled;
        a.note.clone_from(&note);
        a.answered_at.clone_from(&at);
        a.answered_in = from.into();
        Ok(Did::Changed(a.clone()))
    });
    let mut a = match won.await {
        Ok(a) => a,
        Err(r) => return r,
    };
    if a.answer != AskAnswer::Always {
        return ok(a);
    }
    let Err(no) = remember(state, team, person, &a).await else {
        return ok(a);
    };
    // The rule wasn't kept. The run goes on with this one; a question that
    // nothing waits for is open again.
    if a.learned {
        (a.answer, a.answered_at, a.answered_in) = Default::default();
    } else {
        a.answer = AskAnswer::Once;
        a.note = NOT_KEPT.into();
    }
    let mended = change(&t, team, run_id, |asks| {
        match asks.iter_mut().find(|x| x.ask_id == ask_id && ours(x)) {
            Some(x) => {
                x.clone_from(&a);
                Ok(Did::Changed(()))
            }
            None => Ok(Did::Nothing(())),
        }
    });
    if mended.await.is_err() {
        // The run reads "always" and goes on; the person hears what holds.
        tracing::warn!(
            run_id,
            ask_id,
            "An answer's rule wasn't saved, and neither was the note about it"
        );
    }
    match a.learned {
        true => no,
        false => ok(a),
    }
}

/// The note on an "Always" whose rule couldn't be saved.
const NOT_KEPT: &str =
    "Allowed once: it couldn't be kept for good right now. Try Always again on the next ask.";

/// When the team's list of commands people may allow leaves `shape` out,
/// the list in words ("your team allows only ..."); `None` when the shape
/// may be allowed. A list only narrows: an empty one allows anything that
/// isn't hard-denied (`runner_api::commands::person_may_allow`). A team
/// that can't be read narrows to nothing allowed for good.
async fn team_narrows(state: &AppState, team: &str, shape: &str) -> Option<String> {
    match super::team(state, team).await {
        Ok(t) => {
            let list = &t.policy.local_runs.allowable_commands;
            (!runner_api::commands::person_may_allow(list, shape))
                .then(|| runner_api::commands::team_allows_only(list))
        }
        Err(_) => Some(String::new()),
    }
}

/// The note on an "Always" that the team's list turned into "once".
pub fn narrowed_note(only: &str) -> String {
    if only.is_empty() {
        "Allowed once: this command couldn't be kept for good right now. Try Always again on the next ask.".into()
    } else {
        format!("Allowed once: {only}. An admin can change that in Settings, Local runs.")
    }
}

/// Adds an ask's command or host to the person's own list for its machine
/// and repository (retried on a concurrent save).
async fn remember(state: &AppState, team: &str, person: &str, a: &Ask) -> Result<(), Response> {
    let t = tables(state);
    // The day in the person's own time zone, from their notification settings.
    // A failed read only moves the day's edge to UTC.
    let zone = super::dash::notify_of(state, team, person)
        .await
        .map(|n| n.time_zone)
        .unwrap_or_default();
    let day = common::local_runs::notify::local_day(&zone, chrono::Utc::now());
    for _ in 0..3 {
        let mut set: PersonSettings = t
            .settings_of(team, person)
            .await
            .map_err(|e| unavailable("Settings not read", e))?;
        let version = set.version;
        add_to(&mut set, a, &day);
        match t.save_settings(team, person, &set, version).await {
            Ok(Write::Done) => return Ok(()),
            Ok(_) => continue,
            Err(e) => return Err(unavailable("Settings not saved", e)),
        }
    }
    Err(fail(
        StatusCode::CONFLICT,
        ErrorCode::Invalid,
        "Your settings changed somewhere else. Try again.",
    ))
}

/// The ask's rule, added once to the machine's list for its repository.
/// Why a rule is on the person's list, for Your machine: "You said Always
/// on Dec 16, from SHOP-412".
pub fn always_note(ticket: &str, day: &str) -> String {
    format!("You said Always on {day}, from {ticket}")
}

/// `day` is the person's day ("Dec 16"), for the note.
pub fn add_to(set: &mut PersonSettings, a: &Ask, day: &str) {
    match a.kind {
        AskKind::Command => {
            let shape = shape_of(&a.subject);
            let list = set.allowed_commands.entry(a.device_id.clone()).or_default();
            if let Some(c) = list
                .iter_mut()
                .find(|c| c.shape == shape && c.repo == a.repo)
            {
                c.on = true;
            } else {
                list.push(AllowedCommand {
                    shape,
                    repo: a.repo.clone(),
                    note: always_note(&a.ticket_key, day),
                    on: true,
                });
            }
        }
        AskKind::Setup => {}
        AskKind::Tool => {
            let Some((server, tool, _)) = runner_api::own_mcp::split_subject(&a.subject) else {
                return;
            };
            let list = set.allowed_tools.entry(a.device_id.clone()).or_default();
            if let Some(t) = list
                .iter_mut()
                .find(|t| t.server == server && t.tool == tool && t.repo == a.repo)
            {
                t.on = true;
            } else {
                list.push(runner_api::own_mcp::AllowedTool {
                    server: server.to_string(),
                    tool: tool.to_string(),
                    repo: a.repo.clone(),
                    note: always_note(&a.ticket_key, day),
                    on: true,
                });
            }
        }
        AskKind::Domain => {
            let host = a.subject.trim().to_ascii_lowercase();
            let list = set.allowed_domains.entry(a.device_id.clone()).or_default();
            if let Some(d) = list.iter_mut().find(|d| d.host == host && d.repo == a.repo) {
                d.on = true;
            } else {
                list.push(runner_api::asks::AllowedDomain {
                    host,
                    repo: a.repo.clone(),
                    note: always_note(&a.ticket_key, day),
                    on: true,
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ask(kind: AskKind, subject: &str) -> Ask {
        Ask {
            ask_id: "01JASK".into(),
            run_id: "run_1".into(),
            ticket_key: "SHOP-412".into(),
            repo: "larkspur/checkout".into(),
            device_id: "dev_mac".into(),
            machine_name: "Priya's MacBook".into(),
            round: 1,
            kind,
            subject: subject.into(),
            learned: false,
            can_always: can_always(kind, subject),
            asked_at: "2026-12-16T10:00:00Z".into(),
            deadline: "2026-12-16T10:10:00Z".into(),
            answer: AskAnswer::Pending,
            answered_at: String::new(),
            answered_in: String::new(),
            note: String::new(),
        }
    }

    #[test]
    fn an_always_note_says_when_and_from_which_ticket() {
        // 21:30 in New York is already Dec 17 in UTC; the note says the
        // person's own day.
        let at = chrono::DateTime::parse_from_rfc3339("2026-12-17T02:30:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let ny = common::local_runs::notify::local_day("America/New_York", at);
        assert_eq!(
            always_note("SHOP-412", &ny),
            "You said Always on Dec 16, from SHOP-412"
        );
        assert_eq!(common::local_runs::notify::local_day("", at), "Dec 17");
    }

    #[test]
    fn a_narrowed_always_says_what_the_team_allows() {
        let n = narrowed_note(&runner_api::commands::team_allows_only(&[
            "make test *".into()
        ]));
        assert_eq!(
            n,
            "Allowed once: your team allows only `make test *`. An admin can change that in Settings, Local runs."
        );
        assert!(narrowed_note("").starts_with("Allowed once:"));
    }

    #[test]
    fn always_writes_the_existing_lists_once() {
        let mut set = PersonSettings::default();
        let a = ask(AskKind::Command, "pnpm test:e2e");
        add_to(&mut set, &a, "Dec 16");
        add_to(&mut set, &a, "Dec 16");
        assert_eq!(
            set.allowed_commands["dev_mac"],
            vec![AllowedCommand {
                shape: "pnpm test:e2e *".into(),
                repo: "larkspur/checkout".into(),
                note: always_note("SHOP-412", "Dec 16"),
                on: true,
            }]
        );
        let d = ask(AskKind::Domain, "Registry.Larkspur.example");
        add_to(&mut set, &d, "Dec 16");
        assert_eq!(set.allowed_domains["dev_mac"].len(), 1);
        assert_eq!(
            set.allowed_domains["dev_mac"][0].host,
            "registry.larkspur.example"
        );
    }

    #[test]
    fn what_can_be_always() {
        assert!(can_always(AskKind::Command, "pnpm test:e2e"));
        assert!(!can_always(AskKind::Command, "curl https://x.example"));
        assert!(!can_always(AskKind::Command, "FOO=1 npm test"));
        assert!(!can_always(AskKind::Command, "npm test | tee out"));
        // The runner would drop these.
        for c in [
            "bash -lc ls",
            "node -pe x",
            "./gradlew test",
            "npm run 'a b'",
            "sh -c 'docker ps'",
            "bash <<'EOF' [new line] docker ps [new line] EOF",
        ] {
            assert!(!can_always(AskKind::Command, c), "{c}");
        }
        // Only a command that was read whole becomes a rule.
        let two = runner_api::asks::subject("npm test # quick\nnode clean.js");
        assert!(!can_always(AskKind::Command, &two));
        let long = runner_api::asks::subject(&format!("npm test {}", "a ".repeat(400)));
        assert!(!can_always(AskKind::Command, &long));
        let left_out = runner_api::asks::subject("npm test \u{202e}x");
        assert!(!can_always(AskKind::Command, &left_out));
        assert!(can_always(AskKind::Domain, "registry.larkspur.example"));
        assert!(!can_always(AskKind::Domain, "db.prod.larkspur.example"));
    }
}
