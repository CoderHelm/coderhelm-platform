//! Handing a run between CoderHelm and the person, both ways
//! (`runner_api::handed`).
//!
//! - `POST /api/runner/runs/{run_id}/takeover`: the machine's person takes
//!   their run over from the terminal (`coderhelm takeover`), as their own
//!   click would (`session::takeover_as`). A `GET` there says whose the
//!   run is now and changes nothing.
//! - `POST /api/runner/runs/{run_id}/handed`: the copy a machine kept at a
//!   takeover ([`HandedKind::Copy`]), or the person's changes given back
//!   ([`HandedKind::GiveBack`]). Only while the run is taken over by the
//!   machine's own person; the gate checks it like any upload (secrets and
//!   refused paths refuse it; the person's own files are never held as out
//!   of the plan). A give-back that changed nothing ends the takeover and
//!   the run goes on from its branch. One with changes, or of a run across
//!   several repositories, is refused with how to push the work
//!   ([`push_yourself`]): the run stays the person's and the machine keeps
//!   its copy. One whose work the person pushed to the run's branch is
//!   taken back from there (`by_branch`).
//! - `POST /api/runs/{run_id}/local/giveback`: "Give it back" on the run
//!   page. When a machine keeps the copy, it is told in its next poll
//!   (`give_back`) and sends it; with no copy anywhere, and no work kept
//!   from it, the run goes on from its branch as it is.

use std::collections::{BTreeSet, HashMap};

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::{Extension, Json};
use common::local_runs::gate;
use common::local_runs::sent;
use common::local_runs::store::{Accepted, Device, RunRecord, Tables, BEGAN_WITHOUT};
use common::run_status::EndedValues;
use runner_api::handed::{HandedAnswer, HandedKind, HandedPost, TakeoverPost, TakeoverStatus};
use runner_api::machines::LocalState;
use runner_api::run::{part_folder, Brief, RoundKind};
use runner_api::upload::{GateNote, UploadKind, UploadRequest, Verdict};
use runner_api::{ErrorBody, ErrorCode};
use serde_json::json;

use super::open_here::NoCopy;
use super::runner::{caller, to_accepted, Caller};
use super::{fail, ok, tables, unavailable, Shared};
use crate::models::Claims;
use crate::AppState;

/// The audit log's words.
pub const HANDED_COPY: &str = "local_run_copy_kept";
pub const GIVEN_BACK: &str = "local_run_given_back";

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// A run's own text field; empty when unset or not read.
async fn field(state: &AppState, team: &str, run: &str, k: &str) -> String {
    try_field(state, team, run, k).await.unwrap_or_default()
}

/// A run's own text field, empty when unset, or the read's error (a failed
/// read is never "no machine keeps a copy" or "nothing kept").
pub(super) async fn try_field(
    state: &AppState,
    team: &str,
    run: &str,
    k: &str,
) -> Result<String, String> {
    let item = item(state, team, run).await?;
    Ok(item
        .get(k)
        .and_then(|v| v.as_s().ok().cloned())
        .unwrap_or_default())
}

/// The run as it is stored, empty when there is none.
async fn item(
    state: &AppState,
    team: &str,
    run: &str,
) -> Result<HashMap<String, AttributeValue>, String> {
    let o = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(run))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    Ok(o.item().cloned().unwrap_or_default())
}

/// Whether `rec` is taken over by `person`, read with the takeover's own
/// fields.
async fn taken_by(state: &AppState, team: &str, rec: &RunRecord, person: &str) -> bool {
    rec.state == Some(LocalState::TakenOver)
        && field(state, team, &rec.run_id, "local_taken_over_by").await == person
}

/// `POST /api/runner/runs/{run_id}/takeover`.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/takeover", tag = "Runner",
    request_body = TakeoverPost, params(("run_id" = String, Path)),
    responses((status = 200, body = runner_api::handed::TakeoverAnswer),
        (status = 403, body = ErrorBody), (status = 404, body = ErrorBody), (status = 409, body = ErrorBody)))]
pub async fn runner_takeover(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    body: Option<Json<TakeoverPost>>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    // Runners from before the body send none.
    let post = body.map(|Json(b)| b).unwrap_or_default();
    super::dash::by_hand(&state, &c.device.team_id, &c.device.person_id).await;
    let on = super::session::On {
        device: Some(&c.device.device_id),
        keeps_copy: post.keeps_copy,
        from_branch: post.from_branch,
        ..Default::default()
    };
    super::session::takeover_as(&state, &c.member, &run_id, on).await
}

/// `GET /api/runner/runs/{run_id}/takeover`.
#[utoipa::path(get, path = "/api/runner/runs/{run_id}/takeover", tag = "Runner",
    params(("run_id" = String, Path)),
    responses((status = 200, body = TakeoverStatus), (status = 403, body = ErrorBody),
        (status = 404, body = ErrorBody)))]
pub async fn runner_whose(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let team = c.device.team_id.as_str();
    let item = match item(&state, team, &run_id).await {
        Ok(i) if i.is_empty() => {
            return fail(
                StatusCode::NOT_FOUND,
                ErrorCode::Invalid,
                "There's no such run on your team.",
            )
        }
        Ok(i) => i,
        Err(e) => return unavailable("Run not read", e),
    };
    let rec = RunRecord::from_item(&item);
    let text = |k: &str| {
        let v = item.get(k).and_then(|v| v.as_s().ok());
        v.map_or("", |v| v.as_str())
    };
    let by = text("local_taken_over_by");
    let mine = by == c.device.person_id;
    let taken = rec.state == Some(LocalState::TakenOver);
    let (whose, message) = if over(&rec.status) {
        ("ended", over_words(&rec.status))
    } else if taken && mine {
        ("yours", "You have this run.")
    } else if taken {
        ("someone_else", "Someone else took this run over.")
    } else if mine {
        (
            "given_back",
            "You gave this run back, and it went on. Take it over again to work on it.",
        )
    } else {
        ("not_taken", "Nobody took this run over.")
    };
    let mut answer = TakeoverStatus {
        whose: whose.into(),
        message: message.into(),
        ..Default::default()
    };
    if mine && matches!(whose, "yours" | "ended") {
        answer.taken_at = text("local_taken_over_at").into();
    }
    if whose == "yours" {
        let device = Some(c.device.device_id.as_str());
        (answer.push_to, answer.no_push) =
            super::by_branch::named(&state, team, &rec, &item, device).await;
    }
    ok(answer)
}

/// The words a give-back answers.
const NOTHING_CHANGED: &str =
    "Nothing changed in the copy; CoderHelm goes on from the run's branch.";

/// Whether `kept` (the run's `local_checkpoint`) is work of `round`: what an
/// earlier round kept went on with the run long ago.
fn kept_in(kept: &str, team: &str, run: &str, round: u32) -> bool {
    Tables::blob_key(team, run, round, "")
        .strip_suffix(".json")
        .is_some_and(|dir| kept.starts_with(dir))
}

/// Whether the server keeps work of this round that isn't on the branch.
pub(super) fn kept_here(
    item: &HashMap<String, AttributeValue>,
    team: &str,
    rec: &RunRecord,
) -> bool {
    let text = |k: &str| item.get(k).and_then(|v| v.as_s().ok());
    text("local_checkpoint").is_some_and(|k| {
        // What the round began without is no work of its copy.
        text(BEGAN_WITHOUT) != Some(k) && kept_in(k, team, &rec.run_id, rec.round)
    })
}

/// Whether the brief's round has a copy of more than one repository.
pub(super) fn several(brief: &Brief) -> bool {
    brief.kind != RoundKind::Plan && !brief.parts.is_empty()
}

/// A branch of the person's own to push to: the same one each time, and
/// never one of CoderHelm's.
fn own_branch(ticket: &str, run: &str) -> String {
    let plain = |v: &str| -> String {
        let v: String = v
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
            .collect();
        v.trim_matches('-').to_ascii_lowercase()
    };
    let run = plain(run);
    let tail = &run[run.len().saturating_sub(6)..];
    let ticket = plain(ticket);
    if ticket.is_empty() {
        format!("my-changes-{tail}")
    } else {
        format!("{ticket}-my-changes-{tail}")
    }
}

/// Whether a branch name can stand in a command as it is.
pub(super) fn plain_ref(b: &str) -> bool {
    !b.is_empty()
        && !b.starts_with(['-', '/', '.'])
        && !b.contains("..")
        && b.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '/' | '-'))
}

/// Why changes aren't taken back, and the commands that push them from the
/// copies. The copies have no place `git push` goes to by itself, so each
/// line names the repository in full; none of them forces, so newer commits
/// on a branch are never written over. `pr_branch`: a fix round's pull
/// request's branch.
fn push_yourself(brief: &Brief, ticket: &str, run: &str, pr_branch: &str) -> String {
    let on_pull = matches!(
        brief.kind,
        RoundKind::ReviewFix | RoundKind::HumanReview | RoundKind::CiFix
    );
    let mine = own_branch(ticket, run);
    let push = |repo: &str, branch: &str| {
        format!("  git push https://github.com/{repo}.git HEAD:refs/heads/{branch}")
    };
    // Its branch as it is written, or a new one beside it.
    let fixes = on_pull && plain_ref(pr_branch);
    let mut lines = vec![push(&brief.repo, if fixes { pr_branch } else { &mine })];
    let repos = brief.repos();
    if several(brief) {
        for p in brief.parts.iter().filter(|p| p.repo != brief.repo) {
            let folder = part_folder(&repos, &p.repo);
            lines.push(format!(
                "  cd ../{folder} && git add -A && git commit -m \"My changes\""
            ));
            lines.push(push(&p.repo, &mine));
        }
    }
    let then = if fixes {
        format!(
            "If GitHub refuses the first one because the branch has newer commits, nothing is lost; use this instead:\n\n{}\n\nThen close this run and keep its pull request open",
            push(&brief.repo, &mine)
        )
    } else if on_pull {
        "Then merge that branch into the run's pull request, close this run and keep the pull request open".to_string()
    } else {
        "Then open a pull request from there and close this run".to_string()
    };
    format!(
        "CoderHelm can't take changes back from a machine yet. Nothing was removed: your work is still in the copy. `coderhelm giveback {ticket}` shows this again. Push your work now, so it isn't only on this machine. In the copy's folder, run:\n\n{}\n\nIf you use GitHub over SSH, write git@github.com: in place of https://github.com/ there. {then}",
        lines.join("\n")
    )
}

/// When the machine was told of the run page's request.
pub const ASKED: &str = "local_give_back_asked";

/// When the machine was told of it. What the machine said before that isn't
/// its answer.
pub const TOLD: &str = "local_give_back_told";

/// The run page's line: its activity shows one, cut at 240 characters, so
/// the commands are for the terminal.
fn page_line(ticket: &str) -> String {
    format!("CoderHelm can't take changes back from a machine yet. Your work is still in the copy. On that machine, run `coderhelm giveback {ticket}` and answer y to see how to push it.")
}

/// A give-back that wasn't taken. When the run page asked for it, the page
/// says so too.
pub(super) async fn not_taken(
    state: &AppState,
    team: &str,
    rec: &RunRecord,
    page: &str,
    notes: Vec<GateNote>,
) -> Response {
    not_taken_yet(state, team, rec, page, notes, String::new()).await
}

/// The same, to ask the person something first: `question` marks it
/// (`HandedAnswer::question`).
pub(super) async fn not_taken_yet(
    state: &AppState,
    team: &str,
    rec: &RunRecord,
    page: &str,
    notes: Vec<GateNote>,
    question: String,
) -> Response {
    let run = &rec.run_id;
    if !field(state, team, run, ASKED).await.is_empty() {
        crate::routes::ticket_comments::note(state, team, run, page).await;
        if let Err(e) = tables(state).set_run(team, run, &[(ASKED, s(""))]).await {
            tracing::warn!(run, error = %e, "A refused give-back's request wasn't cleared");
        }
    }
    ok(HandedAnswer {
        verdict: Verdict::Refused,
        notes,
        message: "CoderHelm didn't take the copy; nothing changed on the run.".into(),
        question,
    })
}

/// Whether nothing goes on with the run, whoever gives it back: it ended, or
/// its ticket went on in another run.
pub(super) fn over(status: &str) -> bool {
    use common::local_runs::store::{with_person, TAKEN};
    !with_person(status, TAKEN)
}

/// Whether the run is over because its ticket was started again.
fn started_again(status: &str) -> bool {
    status == common::run_status::RETRIED
}

/// What a machine is told of a run that is [`over`].
pub(super) fn over_words(status: &str) -> &'static str {
    if started_again(status) {
        "This ticket was started again in a new run, so this one is over."
    } else {
        "This run has ended. Its branch is yours to use."
    }
}

/// Why a run that is [`over`] isn't given back.
fn not_back(status: &str) -> &'static str {
    if started_again(status) {
        "This ticket was started again in a new run, so this one can't be given back."
    } else {
        "This run has ended, so there is nothing to give back."
    }
}

/// The same to the machine `d`, which has the copy.
pub(super) fn nothing_to_give(status: &str, d: &Device) -> String {
    let at = match d.machine_name.trim() {
        "" => String::new(),
        name => format!(" on {name}"),
    };
    format!(
        "{} Nothing was removed: your work is still in the copy{at}.",
        not_back(status)
    )
}

/// `POST /api/runner/runs/{run_id}/handed`.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/handed", tag = "Runner", request_body = HandedPost,
    params(("run_id" = String, Path)),
    responses((status = 200, body = HandedAnswer), (status = 403, body = ErrorBody), (status = 409, body = ErrorBody)))]
pub async fn handed(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(req): Json<HandedPost>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let team_id = c.device.team_id.clone();
    let person = c.device.person_id.clone();
    let t = tables(&state);
    let rec = match t.run_local(&team_id, &run_id).await {
        Ok(Some(r)) => r,
        Ok(None) => {
            return fail(
                StatusCode::NOT_FOUND,
                ErrorCode::Invalid,
                "There's no such run on your team.",
            )
        }
        Err(e) => return unavailable("Run not read for a hand-off", e),
    };
    if let (HandedKind::GiveBack, Some(pushed)) = (req.kind, &req.pushed) {
        let item = match item(&state, &team_id, &run_id).await {
            Ok(i) => i,
            Err(e) => return unavailable("Run not read for a give-back", e),
        };
        let rec = RunRecord::from_item(&item);
        return super::by_branch::give_back(&state, &c, &rec, &item, &req, pushed).await;
    }
    if !taken_by(&state, &team_id, &rec, &person).await {
        return fail(
            StatusCode::CONFLICT,
            ErrorCode::EpochMoved,
            "This run isn't taken over by you now, so there is nothing to hand back.",
        );
    }
    if req.kind == HandedKind::Stays {
        // The machine's words, on one line, as long as the page shows.
        let why = req.note.split_whitespace().collect::<Vec<_>>().join(" ");
        let why: String = why.chars().filter(|c| !c.is_control()).take(240).collect();
        return not_taken(&state, &team_id, &rec, &why, Vec::new()).await;
    }
    if req.kind == HandedKind::Copy
        && field(&state, &team_id, &run_id, "local_handed_device").await != c.device.device_id
    {
        return fail(
            StatusCode::CONFLICT,
            ErrorCode::EpochMoved,
            "This machine wasn't working the run when it was taken over.",
        );
    }
    let brief: Option<Brief> = match t
        .blob(&Tables::blob_key(&team_id, &run_id, req.round, "brief"))
        .await
    {
        Ok(b) => b,
        Err(e) => return unavailable("Round not read for a hand-off", e),
    };
    // A copy made from the run's branch has no round of its own, and with
    // nothing changed in it there is nothing to hold against one.
    if req.kind == HandedKind::GiveBack
        && req.commits.is_empty()
        && req.diff_hash == runner_api::upload::diff_hash(&[])
    {
        return give_back_unchanged(&state, &c, &rec, req.round, brief.as_ref()).await;
    }
    let Some(brief) = brief else {
        return fail(
            StatusCode::CONFLICT,
            ErrorCode::Invalid,
            "That round isn't this run's.",
        );
    };
    let push = |message: String| GateNote {
        code: "push_yourself".into(),
        path: String::new(),
        line: 0,
        message,
    };
    let pr = field(&state, &team_id, &run_id, "local_pr_branch").await;
    let yours = push_yourself(&brief, &rec.ticket_key, &run_id, &pr);
    if brief.base_sha != req.base_sha
        || req.diff_hash != runner_api::upload::diff_hash(&req.commits)
    {
        return fail(
            StatusCode::BAD_REQUEST,
            ErrorCode::Invalid,
            "The copy doesn't match its round's start.",
        );
    }
    let changed: BTreeSet<String> = req
        .commits
        .iter()
        .flat_map(|c| c.files.iter().map(|f| f.path.clone()))
        .filter_map(|p| runner_api::paths::normal(&p))
        .collect();
    let mut key = String::new();
    if !req.commits.is_empty() {
        let team = match super::team(&state, &team_id).await {
            Ok(t) => t,
            Err(e) => return unavailable("Team policy not read for a hand-off", e),
        };
        let Some(installation) = super::session::team_installation(&state, &team_id).await else {
            return unavailable("GitHub installation not read for a hand-off", "missing");
        };
        let login = c.member.github_login.clone().unwrap_or_default();
        match super::github_permission(&state, installation, &rec.repo, &login).await {
            Ok(p) if super::can_read(&p) => {}
            Ok(_) => {
                return fail(
                    StatusCode::FORBIDDEN,
                    ErrorCode::NotYours,
                    "You can't read this repository on GitHub any more.",
                )
            }
            Err(e) => return unavailable("GitHub access not checked", e),
        }
        let before = match super::runner::before_texts(
            &state,
            installation,
            &rec.repo,
            &brief.base_sha,
            &changed,
        )
        .await
        {
            Ok(b) => b,
            Err(e) => return unavailable("Base files not read for a hand-off", e),
        };
        let up = UploadRequest {
            round: req.round,
            epoch: rec.lease.epoch,
            kind: UploadKind::Checkpoint,
            base_sha: req.base_sha.clone(),
            diff_hash: req.diff_hash.clone(),
            commits: req.commits.clone(),
            repo: String::new(),
            recheck: None,
        };
        // The person's own changes: every file they touched is in scope.
        let scope: Vec<String> = changed.iter().cloned().collect();
        let outcome = gate::check(
            &up,
            &gate::Context {
                repo: &rec.repo,
                base_sha: &brief.base_sha,
                posted_hash: None,
                plan_files: &scope,
                scope: &scope,
                policy: &team.policy.local_runs,
                before: &before,
            },
        );
        if outcome.verdict == Verdict::Refused {
            if req.kind == HandedKind::GiveBack {
                // What CoderHelm never writes is the person's to push; a
                // secret is nobody's.
                let mut notes = outcome.notes;
                let secret = notes.iter().any(|n| n.code == "secret");
                let page = if secret {
                    "CoderHelm didn't take the changes: they hold what looks like a secret. Your work is still in the copy. Take it out before you push.".to_string()
                } else {
                    notes.push(push(yours));
                    page_line(&rec.ticket_key)
                };
                return not_taken(&state, &team_id, &rec, &page, notes).await;
            }
            return ok(HandedAnswer {
                verdict: Verdict::Refused,
                notes: outcome.notes,
                message: "CoderHelm didn't take the copy; nothing changed on the run.".into(),
                question: String::new(),
            });
        }
        let name = match req.kind {
            HandedKind::Copy => common::local_runs::landing::HANDED_COPY,
            HandedKind::GiveBack | HandedKind::Stays => common::local_runs::landing::GIVEN_BACK,
        };
        key = Tables::blob_key(&team_id, &run_id, req.round, name);
        let kept = Accepted {
            base_sha: brief.base_sha.clone(),
            repo: rec.repo.clone(),
            installation_id: installation,
            person_id: person.clone(),
            commits: to_accepted(&outcome),
            recheck: None,
            lockfiles: Default::default(),
        };
        if let Err(e) = t.put_blob(&key, &kept).await {
            return unavailable("Hand-off copy not kept", e);
        }
    }
    match req.kind {
        HandedKind::Copy => {
            if !key.is_empty() {
                if let Err(e) = t
                    .set_run(&team_id, &run_id, &sent::copied(&rec, &key))
                    .await
                {
                    return unavailable("Hand-off copy not named on the run", e);
                }
                in_the_copy(&t, &team_id, &rec).await;
            }
            t.audit(
                &team_id,
                &format!("runner:{}", c.device.device_id),
                HANDED_COPY,
                &run_id,
                &format!("{} files", changed.len()),
            )
            .await;
            ok(HandedAnswer {
                verdict: Verdict::Accepted,
                notes: Vec::new(),
                message: "CoderHelm has the work so far; the copy is yours.".into(),
                question: String::new(),
            })
        }
        HandedKind::GiveBack | HandedKind::Stays => {
            if over(&rec.status) {
                let why = nothing_to_give(&rec.status, &c.device);
                return not_taken(&state, &team_id, &rec, &why, vec![push(why.clone())]).await;
            }
            let page = page_line(&rec.ticket_key);
            not_taken(&state, &team_id, &rec, &page, vec![push(yours)]).await
        }
    }
}

/// A give-back that says nothing changed in the copy. Taken only when the
/// server has nothing from the copy either, and it is the copy the run was
/// taken over with, or no machine kept one. `brief`: the round's, when it
/// has one.
async fn give_back_unchanged(
    state: &AppState,
    c: &Caller,
    rec: &RunRecord,
    round: u32,
    brief: Option<&Brief>,
) -> Response {
    let (team, run) = (c.device.team_id.as_str(), rec.run_id.as_str());
    let refuse = |code: &str, note: String, page: String| {
        let note = GateNote {
            code: code.into(),
            path: String::new(),
            line: 0,
            message: note,
        };
        async move { not_taken(state, team, rec, &page, vec![note]).await }
    };
    if over(&rec.status) {
        let why = nothing_to_give(&rec.status, &c.device);
        return refuse("push_yourself", why.clone(), why).await;
    }
    let item = match item(state, team, run).await {
        Ok(i) => i,
        Err(e) => return unavailable("Run not read for a give-back", e),
    };
    let text = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .map_or("", |v| v.as_str())
    };
    let kept = kept_here(&item, team, rec);
    let device = text("local_handed_device");
    let another = !device.is_empty() && (device != c.device.device_id || round != rec.round);
    let more = match brief {
        Some(b) => several(b),
        None => rec.kind != RoundKind::Plan && text("run_repos").contains(','),
    };
    if kept || another || more {
        let page = page_line(&rec.ticket_key);
        let yours = match brief {
            Some(b) => push_yourself(b, &rec.ticket_key, run, text("local_pr_branch")),
            None => page.clone(),
        };
        return refuse("push_yourself", yours, page).await;
    }
    let checked = text("local_checkpoint");
    match go_on_as_it_is(state, team, run, rec, &c.member, checked, None).await {
        Ok(message) => ok(HandedAnswer {
            verdict: Verdict::Accepted,
            notes: Vec::new(),
            message,
            question: String::new(),
        }),
        Err(NotOn::Updating) => {
            let why = super::by_branch::UPDATING;
            refuse("updating", why.into(), why.into()).await
        }
        Err(NotOn::Said(r)) => r,
    }
}

/// Why a run wasn't given back as it is.
pub(super) enum NotOn {
    /// The worker that runs now doesn't go on from a branch.
    Updating,
    Said(Response),
}

impl From<Response> for NotOn {
    fn from(r: Response) -> Self {
        NotOn::Said(r)
    }
}

/// Finished work whose files nobody had decided on when the run was taken over.
const LEFT_OUT: &str = "This run was taken over while finished work still waited for a word on files outside the plan. CoderHelm didn't put that work on the branch itself. If something is missing in the end, ask for it on the pull request.";

/// Ends the takeover, with the branch the work was pushed to kept on the run
/// in the same write (none of it for a run that goes on as it is). What goes
/// on with the run is the caller's to send.
///
/// `no_copy`: the press its machine answered with "nothing of it is here"
/// ([`super::open_here::no_copy_there`]). The run goes back only while that
/// is still the last press.
pub(super) async fn resume(
    state: &AppState,
    team: &str,
    rec: &RunRecord,
    given: &super::by_branch::Given<'_>,
    no_copy: Option<&NoCopy>,
) -> Result<(), Response> {
    let run_id = rec.run_id.as_str();
    let same_press = if no_copy.is_some() {
        "local_open_told = :told AND local_open_at = :e AND local_handed_device = :dev"
    } else {
        "attribute_exists(run_id)"
    };
    let as_seen = if given.seen.is_some() {
        "(attribute_not_exists(local_checkpoint) OR local_checkpoint = :seen)"
    } else {
        "attribute_exists(run_id)"
    };
    // Their changes may be in what goes on from here.
    let theirs = [given.by, rec.taken_by.as_str()];
    let theirs = theirs.into_iter().find(|p| !p.is_empty());
    let theirs = theirs.map(common::local_runs::wrote::by);
    let wrote = theirs
        .as_ref()
        .map(|(field, _)| format!(" ADD {field} :wrote"));
    let wrote = wrote.unwrap_or_default();
    // Only while still taken over: a second give-back finds it done.
    let q = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(run_id))
        .update_expression(
            format!("SET local_state = :running, {}, local_give_back_at = :e, local_handed_device = :e, local_landing = :e, local_landing_built = :e, local_held_upload = :e, local_given_branch = :gb, local_given_head = :gh, local_given_by = :gp, local_given_sent_at = :gt, local_given_sends = :zero, local_given_start_at = :zero, #s = :st, status_run_id = :sri, updated_at = :t REMOVE waiting_on{wrote}", sent::EMPTIED),
        )
        .condition_expression(format!(
            "local_state = :taken AND NOT (#s IN (:merged, :retried, :archived)) AND {} AND {same_press} AND {as_seen}",
            common::run_status::not_ended("#s")
        ))
        .ended_values()
        .expression_attribute_values(":merged", s(common::run_status::MERGED))
        .expression_attribute_values(":retried", s(common::run_status::RETRIED))
        .expression_attribute_values(":archived", s(common::run_status::ARCHIVED))
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":running", s("running"))
        .expression_attribute_values(":taken", s("taken_over"))
        .expression_attribute_values(":e", s(""))
        .expression_attribute_values(":st", s(common::run_status::RUNNING))
        .expression_attribute_values(
            ":sri",
            common::run_ending::restored_sri(common::run_status::RUNNING, run_id),
        )
        .expression_attribute_values(":t", s(&chrono::Utc::now().to_rfc3339()))
        .expression_attribute_values(":gb", s(given.branch))
        .expression_attribute_values(":gh", s(given.head))
        .expression_attribute_values(":gp", s(given.by))
        .expression_attribute_values(":gt", AttributeValue::N(super::now().to_string()))
        .expression_attribute_values(":zero", AttributeValue::N("0".into()));
    let q = match theirs {
        Some((_, person)) => q.expression_attribute_values(":wrote", person),
        None => q,
    };
    let q = match no_copy {
        Some(n) => q
            .expression_attribute_values(":told", s(&n.told))
            .expression_attribute_values(":dev", s(&n.device)),
        None => q,
    };
    let q = match given.seen {
        Some(kept) => q.expression_attribute_values(":seen", s(kept)),
        None => q,
    };
    if let Err(e) = q.send().await {
        let done = matches!(
            e.as_service_error(),
            Some(aws_sdk_dynamodb::operation::update_item::UpdateItemError::ConditionalCheckFailedException(_))
        );
        if done && no_copy.is_some() {
            // A newer press, another machine that keeps the copy, newer kept
            // work, or a run that went back or ended: the machine's answer
            // is about none of them.
            let why = "The run moved on just now. Look at it again and try once more.";
            return Err(fail(StatusCode::CONFLICT, ErrorCode::EpochMoved, why));
        }
        return Err(if done {
            // What happened since the look: the ticket was started again, or
            // the run is still theirs and only the kept work changed.
            const AGAIN: &str = "Something changed just now. Give it back again.";
            let why = match item(state, team, run_id).await {
                Err(_) => AGAIN.to_string(),
                Ok(now) => {
                    let now = RunRecord::from_item(&now);
                    if started_again(&now.status) {
                        format!(
                            "{} Nothing was removed: your copy stays where it is.",
                            not_back(&now.status)
                        )
                    } else if now.state == Some(LocalState::TakenOver) && !over(&now.status) {
                        AGAIN.to_string()
                    } else {
                        "This run was already given back, or it has ended.".to_string()
                    }
                }
            };
            // The runner has words of its own for `EpochMoved` and drops these.
            fail(StatusCode::CONFLICT, ErrorCode::Invalid, &why)
        } else {
            unavailable(
                "Run not given back",
                aws_sdk_dynamodb::error::DisplayErrorContext(&e),
            )
        });
    }
    say_left_out(state, team, rec).await;
    in_the_copy(&tables(state), team, rec).await;
    Ok(())
}

/// A person's copy has the work the round's machine sent. When that can't be
/// written, the work only gets a branch too.
async fn in_the_copy(t: &Tables, team: &str, rec: &RunRecord) {
    let theirs = rec.work_in_the_copy();
    let ends = t.work_ends(team, &rec.run_id, &theirs, "");
    if let Err(e) = ends.await {
        tracing::warn!(run = %rec.run_id, error = %e, "Work of a machine stays open beside a person's copy");
    }
}

/// The run's pull request was merged or closed: work that is kept of it gets
/// a branch, as no round goes on from it any more.
pub(crate) async fn pull_closed(state: &AppState, team: &str, run: &str) {
    let asked = async {
        let rec = tables(state).run_local(team, run).await?;
        let Some(rec) = rec.filter(|r| !r.kept.open().is_empty()) else {
            return Ok(());
        };
        let tick = common::local_runs::TickMessage {
            team_id: team.to_string(),
            run_id: run.to_string(),
            round: rec.round,
            tick: common::local_runs::Tick::PullClosed,
        };
        super::to_worker(state, &common::messages::WorkerMessage::LocalTick(tick)).await
    };
    let asked: Result<(), String> = asked.await;
    if let Err(e) = asked {
        tracing::warn!(run, error = %e, "Kept work of a closed pull request got no branch");
    }
}

/// Says on a run given back which finished work isn't part of it.
async fn say_left_out(state: &AppState, team: &str, rec: &RunRecord) {
    if kept_in(&rec.held_upload, team, &rec.run_id, rec.round) {
        crate::routes::ticket_comments::note(state, team, &rec.run_id, LEFT_OUT).await;
    }
}

/// Ends the takeover and moves the run on from its branch as it is: with
/// whatever is on it by now. `kept`: the run's `local_checkpoint` as the
/// caller judged it; other work kept since stops the give-back. The words for
/// the person.
async fn go_on_as_it_is(
    state: &AppState,
    team: &str,
    run_id: &str,
    rec: &RunRecord,
    member: &Claims,
    kept: &str,
    no_copy: Option<&NoCopy>,
) -> Result<String, NotOn> {
    let actor = member.email.as_str();
    let stored = item(state, team, run_id)
        .await
        .map_err(|e| unavailable("Run not read for a give-back", e))?;
    if let Some(branch) =
        super::by_branch::as_it_is(state, team, rec, &stored, &member.sub, kept, no_copy).await?
    {
        tables(state)
            .audit(team, actor, GIVEN_BACK, run_id, "from_branch")
            .await;
        return Ok(format!(
            "Nothing changed in the copy; CoderHelm goes on from what is on `{branch}`."
        ));
    }
    let given = super::by_branch::Given {
        seen: Some(kept),
        ..Default::default()
    };
    resume(state, team, rec, &given, no_copy).await?;
    if let Err(e) = super::send_to_cloud(
        state,
        team,
        run_id,
        rec.round,
        runner_api::machines::RouteReason::HandedBack.as_str(),
    )
    .await
    {
        return Err(unavailable("Given-back run not moved on", e).into());
    }
    tables(state)
        .audit(team, actor, GIVEN_BACK, run_id, "from_branch")
        .await;
    Ok(NOTHING_CHANGED.into())
}

/// `POST /api/runs/{run_id}/local/giveback`.
#[utoipa::path(post, path = "/api/runs/{run_id}/local/giveback", tag = "Local runs",
    params(("run_id" = String, Path)),
    responses((status = 200, description = "`waiting_for` names the machine that sends the copy; empty when the run already went on", body = Object),
        (status = 403, body = ErrorBody), (status = 409, body = ErrorBody)))]
pub async fn give_back(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
) -> Response {
    if claims.require_role(1).is_err() {
        return fail(
            StatusCode::FORBIDDEN,
            ErrorCode::NotYours,
            "Your role can't do that.",
        );
    }
    let team = claims.team_id.clone();
    let t = tables(&state);
    let rec = match t.run_local(&team, &run_id).await {
        Ok(Some(r)) => r,
        Ok(None) => {
            return fail(
                StatusCode::NOT_FOUND,
                ErrorCode::Invalid,
                "There's no such run on your team.",
            )
        }
        Err(e) => return unavailable("Run not read", e),
    };
    if !taken_by(&state, &team, &rec, &claims.sub).await {
        return fail(
            StatusCode::CONFLICT,
            ErrorCode::Invalid,
            "Only the person who took this run over can give it back.",
        );
    }
    if over(&rec.status) {
        let why = format!("{} A copy on a machine stays there.", not_back(&rec.status));
        return fail(StatusCode::CONFLICT, ErrorCode::Invalid, &why);
    }
    let device = match try_field(&state, &team, &run_id, "local_handed_device").await {
        Ok(d) => d,
        Err(e) => return unavailable("Run's machine not read for a give-back", e),
    };
    let mut had_copy = !device.is_empty();
    let mut machine = if device.is_empty() {
        None
    } else {
        match t.device(&team, &device).await {
            Ok(d) => d,
            Err(e) => return unavailable("Machine not read for a give-back", e),
        }
    };
    // Its own answer to the last press: nothing of the run is on its disk,
    // so nothing waits for it.
    let no_copy = match &machine {
        Some(d) => match item(&state, &team, &run_id).await {
            Ok(i) => super::open_here::no_copy_there(&i, d),
            Err(e) => return unavailable("Run not read for a give-back", e),
        },
        None => None,
    };
    if no_copy.is_some() {
        (had_copy, machine) = (false, None);
    }
    match machine.filter(|d| d.state == "active") {
        Some(d) => {
            // The machine keeps the copy: it sends it at its next poll.
            let at = chrono::Utc::now().to_rfc3339();
            if let Err(e) = t
                .set_run(&team, &run_id, &[("local_give_back_at", s(&at))])
                .await
            {
                return unavailable("Give-back not recorded", e);
            }
            if let Err(e) = super::open_here::look_there(&t, &d, &run_id).await {
                return unavailable("Give-back not asked of the machine", e);
            }
            ok(json!({
                "waiting_for": d.machine_name,
                "message": format!("{} answers when it's next online. If no code changed in this round, the run goes on. If something did, your work stays there and you get the commands to push it.", d.machine_name),
            }))
        }
        None => {
            let no_copy = no_copy.as_ref();
            match without_a_machine(&state, &run_id, &rec, &claims, had_copy, no_copy).await {
                Ok(message) => ok(json!({ "waiting_for": "", "message": message })),
                Err(r) => r,
            }
        }
    }
}

/// No machine keeps a copy: the run goes on from its branch, unless there is
/// work of it that isn't there. The words for the person.
async fn without_a_machine(
    state: &AppState,
    run_id: &str,
    rec: &RunRecord,
    claims: &Claims,
    had_copy: bool,
    no_copy: Option<&NoCopy>,
) -> Result<String, Response> {
    let (t, team) = (tables(state), claims.team_id.as_str());
    let run = match item(state, team, run_id).await {
        Ok(i) => i,
        Err(e) => return Err(unavailable("Kept work not read for a give-back", e)),
    };
    let checked = run.get("local_checkpoint").and_then(|v| v.as_s().ok());
    let checked = checked.cloned().unwrap_or_default();
    let kept = kept_here(&run, team, rec);
    let brief: Option<Brief> = match t
        .blob(&Tables::blob_key(team, run_id, rec.round, "brief"))
        .await
    {
        Ok(b) => b,
        Err(e) => return Err(unavailable("Round not read for a give-back", e)),
    };
    let more = brief.as_ref().is_some_and(several);
    if had_copy || kept || more {
        let why = if more {
            "No machine can send this run's work now, and it is in several repositories, so CoderHelm can't go on from it. Nothing was removed. Close this run and start the ticket again."
        } else if no_copy.is_some() {
            super::open_here::KEPT_WORK
        } else {
            "No machine can send this run's work now, so CoderHelm doesn't go on without it. The run stays yours. Take it over on another machine of yours and give it back from there: it goes on from what is on its branch."
        };
        crate::routes::ticket_comments::note(state, team, run_id, why).await;
        return Err(fail(StatusCode::CONFLICT, ErrorCode::Invalid, why));
    }
    match go_on_as_it_is(state, team, run_id, rec, claims, &checked, no_copy).await {
        Ok(_) if no_copy.is_some() => Ok("CoderHelm goes on from the run's branch.".into()),
        Ok(message) => Ok(message),
        Err(NotOn::Updating) => {
            let why = super::by_branch::UPDATING;
            crate::routes::ticket_comments::note(state, team, run_id, why).await;
            Err(fail(StatusCode::CONFLICT, ErrorCode::Invalid, why))
        }
        Err(NotOn::Said(r)) => Err(r),
    }
}

/// What a machine says to "Give it back" for a run it keeps no copy of
/// ([`super::open_here::look_there`]). Nothing of it is there: the run goes
/// on by itself. Something that isn't a copy: the page says so, and nothing
/// goes on. `c` with the poll that brings the answer.
pub async fn back_without_a_copy(state: &AppState, c: &Caller) {
    let d = &c.device;
    let copies = d.beat.as_ref().map_or(&[][..], |b| &b.copies);
    let there =
        |c: &&runner_api::open_here::CopyHere| c.step == runner_api::open_here::CopyStep::NotOpened;
    for run in copies.iter().filter(there).map(|c| c.run_id.as_str()) {
        let Ok(stored) = item(state, &d.team_id, run).await else {
            continue;
        };
        let pressed = stored.get("local_give_back_at").and_then(|v| v.as_s().ok());
        if pressed.is_none_or(|p| p.is_empty()) {
            continue;
        }
        let answered = match super::open_here::no_copy_there(&stored, d) {
            Some(none) => {
                let rec = RunRecord::from_item(&stored);
                let went = without_a_machine(state, run, &rec, &c.member, false, Some(&none));
                // Not read or not written: the next poll says it again.
                Box::pin(went)
                    .await
                    .is_err_and(|r| !r.status().is_server_error())
            }
            None => super::open_here::cant_send(&stored, d),
        };
        if !answered {
            continue;
        }
        let over = [("local_give_back_at", s(""))];
        if let Err(e) = tables(state).set_run(&d.team_id, run, &over).await {
            tracing::warn!(run, error = %e, "A give-back's answer wasn't kept");
        }
    }
}

/// The runs among `handed` (the copies a machine keeps) the person gave
/// back on the run page: the poll's `give_back`. Each request is told once,
/// so a machine that can't answer it isn't asked at every poll. Leaves in
/// `handed` the runs that can still be given back to this machine: the poll
/// looks at the others only once.
pub async fn asked_back(
    state: &AppState,
    team: &str,
    device: &str,
    handed: &mut Vec<String>,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut left = Vec::new();
    for run in handed.drain(..).take(10) {
        let Ok(item) = item(state, team, &run).await else {
            left.push(run);
            continue;
        };
        let text = |k: &str| item.get(k).and_then(|v| v.as_s().ok().cloned());
        if text("local_handed_device").as_deref() != Some(device) {
            continue;
        }
        let at = text("local_give_back_at").unwrap_or_default();
        if !at.is_empty() {
            let told = [
                ("local_give_back_at", s("")),
                (ASKED, s(&at)),
                (TOLD, s(&chrono::Utc::now().to_rfc3339())),
            ];
            match tables(state).set_run(team, &run, &told).await {
                Ok(()) => out.push(run.clone()),
                Err(e) => {
                    tracing::warn!(run, error = %e, "A give-back's request wasn't kept as told")
                }
            }
        }
        let rec = RunRecord::from_item(&item);
        if rec.state == Some(LocalState::TakenOver) && !over(&rec.status) {
            left.push(run);
        }
    }
    *handed = left;
    out
}
