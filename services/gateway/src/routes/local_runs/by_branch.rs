//! Giving a run back by its branch (`runner_api::handed::Pushed`).
//!
//! The person's own git pushes their work to the run's branch, the one the
//! takeover named ([`push_to`]), and the give-back says what was pushed.
//! The server reads the branch on GitHub and takes the run back only when
//! that work is on it. In that same write it keeps the branch as the one to
//! go on from (`common::local_runs::given::BRANCH`), until the worker has
//! started: the message that starts it can be lost, and is sent again (by
//! the same give-back, or by the stuck run sweep). Whatever can't be read,
//! or isn't as the give-back says, leaves the run with the person.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::http::StatusCode;
use axum::response::Response;
use common::local_runs::given;
use common::local_runs::store::{RunRecord, Tables};
use common::local_runs::{Tick, TickMessage};
use common::messages::WorkerMessage;
use common::steer::{self, Message, Route, Source};
use runner_api::handed::{HandedAnswer, HandedPost, Pushed};
use runner_api::machines::LocalState;
use runner_api::run::{Brief, RoundKind};
use runner_api::upload::{GateNote, Verdict};
use runner_api::ErrorCode;

use super::handed::{not_taken, over, plain_ref, resume, several};
use super::runner::Caller;
use super::{fail, ok, tables, unavailable};
use crate::AppState;

/// What the last give-back by branch pushed, and who gave it.
const HEAD: &str = "local_given_head";
const BY: &str = "local_given_by";

/// How long the worker has to say what it can.
const WORKER_ANSWERS: std::time::Duration = std::time::Duration::from_secs(8);

type Item = HashMap<String, AttributeValue>;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn text<'a>(item: &'a Item, k: &str) -> &'a str {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .map_or("", |v| v.as_str())
}

/// The branch the person's work goes on before they give the run back;
/// empty when the run can't be given back that way.
pub(super) async fn push_to(
    state: &AppState,
    team: &str,
    rec: &RunRecord,
    item: &Item,
) -> Result<String, String> {
    let branch = branch_of(&tables(state), team, rec, item).await?;
    if branch.is_empty() || !worker_takes_it(state).await {
        return Ok(String::new());
    }
    Ok(branch)
}

/// Whether the run page may offer to give the run back by its branch. The
/// page is read every few seconds, so the worker's word is kept a while; the
/// give-back itself always asks anew.
pub(super) async fn page_offers(
    state: &AppState,
    team: &str,
    rec: &RunRecord,
    item: &Item,
) -> bool {
    use std::sync::Mutex;
    use std::time::{Duration, Instant};
    static SAID: Mutex<Option<(Instant, bool)>> = Mutex::new(None);
    match branch_of(&tables(state), team, rec, item).await {
        Ok(b) if !b.is_empty() => {}
        Ok(_) => return false,
        Err(e) => {
            tracing::warn!(run_id = %rec.run_id, error = %e, "A run's branch wasn't read for its page");
            return false;
        }
    }
    let kept = *SAID.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((at, takes)) = kept.filter(|_| !cfg!(test)) {
        let good_for = Duration::from_secs(if takes { 300 } else { 30 });
        if at.elapsed() < good_for {
            return takes;
        }
    }
    let takes = worker_takes_it(state).await;
    *SAID.lock().unwrap_or_else(|e| e.into_inner()) = Some((Instant::now(), takes));
    takes
}

/// The one branch the run's work is on, or goes on first.
async fn branch_of(t: &Tables, team: &str, rec: &RunRecord, item: &Item) -> Result<String, String> {
    let run = &rec.run_id;
    // One branch says nothing of the others.
    if text(item, "run_repos").contains(',') {
        return Ok(String::new());
    }
    if rec.round > 0 {
        let key = Tables::blob_key(team, run, rec.round, "brief");
        if t.blob::<Brief>(&key).await?.is_some_and(|b| several(&b)) {
            return Ok(String::new());
        }
    }
    let branch = match rec.kind {
        // Its code has no branch yet.
        RoundKind::Plan => "",
        RoundKind::ReviewFix | RoundKind::HumanReview | RoundKind::CiFix | RoundKind::Conflict => {
            text(item, "local_pr_branch")
        }
        _ => {
            // The cloud goes on from the run's ticket.
            let key = Tables::blob_key(team, run, 0, "ticket");
            match t.blob::<serde_json::Value>(&key).await? {
                Some(_) => text(item, "local_branch"),
                None => "",
            }
        }
    };
    if !plain_ref(branch) || branch == text(item, "base_branch") {
        return Ok(String::new());
    }
    Ok(branch.to_string())
}

/// Whether the worker that runs now goes on from a given-back branch. It
/// says so itself: during an update the two can be of different versions.
async fn worker_takes_it(state: &AppState) -> bool {
    let name = &state.config.worker_function_name;
    if name.is_empty() {
        return false;
    }
    let asked = state
        .lambda
        .invoke()
        .function_name(name)
        .payload(aws_sdk_lambda::primitives::Blob::new(
            br#"{"health":{}}"#.to_vec(),
        ))
        .send();
    let answer = match tokio::time::timeout(WORKER_ANSWERS, asked).await {
        Ok(Ok(a)) if a.function_error().is_none() => a,
        Ok(Ok(_)) => return false,
        Ok(Err(e)) => {
            tracing::warn!(error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "The worker didn't say whether it takes given-back runs");
            return false;
        }
        Err(_) => {
            tracing::warn!("The worker didn't say in time whether it takes given-back runs");
            return false;
        }
    };
    let v: serde_json::Value = answer
        .payload()
        .and_then(|p| serde_json::from_slice(p.as_ref()).ok())
        .unwrap_or_default();
    v["takes"]
        .as_array()
        .is_some_and(|t| t.iter().any(|w| w == given::TAKES))
}

/// Where the branch is on GitHub, `None` when there is no such branch.
async fn read_branch(
    state: &AppState,
    token: &str,
    repo: &str,
    branch: &str,
) -> Result<Option<String>, String> {
    let path = format!("/repos/{repo}/git/ref/heads/{branch}");
    match super::session::gh_get(state, token, &path, false).await? {
        (200, v) => match v["object"]["sha"].as_str() {
            Some(sha) if !sha.is_empty() => Ok(Some(sha.to_string())),
            _ => Err("GitHub named no commit for the branch".into()),
        },
        (404, _) => Ok(None),
        (status, _) => Err(format!("GitHub answered {status}")),
    }
}

/// Whether the branch, now at `at`, still holds `head`: it is there, or
/// newer commits are on top of it.
async fn holds(
    state: &AppState,
    token: &str,
    repo: &str,
    head: &str,
    at: &str,
) -> Result<bool, String> {
    if head == at {
        return Ok(true);
    }
    let path = format!("/repos/{repo}/compare/{head}...{at}?per_page=1");
    match super::session::gh_get(state, token, &path, false).await? {
        (200, v) => Ok(matches!(v["status"].as_str(), Some("ahead" | "identical"))),
        // GitHub doesn't know the commit: it was never pushed there.
        (404, _) => Ok(false),
        (status, _) => Err(format!("GitHub answered {status}")),
    }
}

/// Tells the worker that the run goes on. Sent twice, it starts once.
async fn go_on(state: &AppState, team: &str, rec: &RunRecord) -> Result<(), String> {
    let tick = TickMessage {
        team_id: team.to_string(),
        run_id: rec.run_id.clone(),
        round: rec.round,
        tick: Tick::GivenBack,
    };
    super::to_worker(state, &WorkerMessage::LocalTick(tick)).await
}

fn taken(branch: &str) -> Response {
    ok(HandedAnswer {
        verdict: Verdict::Accepted,
        notes: Vec::new(),
        message: format!("CoderHelm goes on from your work on `{branch}`."),
    })
}

fn conflict(why: &str) -> Response {
    fail(StatusCode::CONFLICT, ErrorCode::EpochMoved, why)
}

/// `handed` for a give-back that names what was pushed.
pub(super) async fn give_back(
    state: &AppState,
    c: &Caller,
    rec: &RunRecord,
    item: &Item,
    req: &HandedPost,
    pushed: &Pushed,
) -> Response {
    let (team, person) = (c.device.team_id.as_str(), c.device.person_id.as_str());
    let run = rec.run_id.as_str();
    if !(rec.state == Some(LocalState::TakenOver) && text(item, "local_taken_over_by") == person) {
        let theirs = text(item, BY) == person;
        // The answer to an earlier one may have been lost.
        if theirs && text(item, HEAD) == pushed.head {
            if !text(item, given::BRANCH).is_empty() && !over(&rec.status) {
                if let Err(e) = go_on(state, team, rec).await {
                    return unavailable("Given-back run not moved on", e);
                }
            }
            return taken(&pushed.branch);
        }
        return conflict(if theirs {
            "This run already went on from what you gave back before. Nothing was removed: your work is still in the copy."
        } else {
            "This run isn't taken over by you now, so there is nothing to hand back."
        });
    }
    let refuse = |why: String| async move {
        let note = GateNote {
            code: "not_on_branch".into(),
            path: String::new(),
            line: 0,
            message: why.clone(),
        };
        not_taken(state, team, rec, &why, vec![note]).await
    };
    if over(&rec.status) {
        return refuse("This run has ended, so there is nothing to give back. Nothing was removed: your work is still in the copy.".into()).await;
    }
    let sha = |v: &str| v.len() == 40 && v.bytes().all(|b| b.is_ascii_hexdigit());
    if !req.commits.is_empty() || !sha(&pushed.head) {
        return fail(
            StatusCode::BAD_REQUEST,
            ErrorCode::Invalid,
            "A give-back by branch names the last commit pushed and carries no changes.",
        );
    }
    let note = req.note.trim();
    if !note.is_empty() {
        if let Err(why) = steer::check_text(note) {
            return fail(StatusCode::BAD_REQUEST, ErrorCode::Invalid, &why);
        }
    }
    let branch = match push_to(state, team, rec, item).await {
        Ok(b) => b,
        Err(e) => return unavailable("Run's branch not read for a give-back", e),
    };
    if branch.is_empty() {
        return refuse("CoderHelm can't take this run back from a branch now. Nothing was removed: your work is still in the copy.".into()).await;
    }
    if pushed.branch != branch || !pushed.repo.eq_ignore_ascii_case(&rec.repo) {
        return refuse(format!("This run's branch is `{branch}` in {}, and your work went somewhere else. Nothing was removed: your work is still in the copy.", rec.repo)).await;
    }
    // Another machine's copy may hold work that isn't on the branch.
    let device = text(item, "local_handed_device");
    if !device.is_empty() && device != c.device.device_id {
        return refuse(
            "Another machine of yours keeps this run's copy. Give the run back from there.".into(),
        )
        .await;
    }
    let Some(installation) = super::session::team_installation(state, team).await else {
        return unavailable("GitHub installation not read for a give-back", "missing");
    };
    let token = match super::installation_token(state, installation).await {
        Ok(t) => t,
        Err(e) => return unavailable("GitHub not asked for a give-back", e),
    };
    let on_it = match read_branch(state, &token, &rec.repo, &branch).await {
        Ok(Some(at)) => holds(state, &token, &rec.repo, &pushed.head, &at).await,
        Ok(None) => Ok(false),
        Err(e) => return unavailable("Branch not read for a give-back", e),
    };
    match on_it {
        Ok(true) => {}
        Ok(false) => {
            return refuse(format!("Your last commit isn't on `{branch}` on GitHub. Nothing was removed: your work is still in the copy. Push it, then give the run back again.")).await
        }
        Err(e) => return unavailable("Branch not compared for a give-back", e),
    }
    let zero = AttributeValue::N("0".into());
    let sets = [
        (HEAD, s(&pushed.head)),
        (BY, s(person)),
        (given::BRANCH, s(&branch)),
        (given::SENT_AT, AttributeValue::N(super::now().to_string())),
        (given::SENDS, zero.clone()),
        (given::START_AT, zero),
    ];
    if let Err(r) = resume(state, team, run, &sets).await {
        return r;
    }
    // Before the run goes on, so whatever writes next reads it.
    if !note.is_empty() {
        let name = c.member.display_name();
        let m = Message::new(person, &name, Source::Cli, note, Route::Live);
        let table = &state.config.runs_table_name;
        if let Err(e) = steer::append(&state.dynamo, table, team, run, &m).await {
            tracing::warn!(run, error = ?e, "The note given back with a run wasn't kept");
            let line = "The note you gave back with the run couldn't be kept. Send it again from the run page.";
            crate::routes::ticket_comments::note(state, team, run, line).await;
        }
    }
    tables(state)
        .audit(
            team,
            &c.member.email,
            super::handed::GIVEN_BACK,
            run,
            "from_push",
        )
        .await;
    // Kept on the run: the sweep sends it when this one is lost.
    if let Err(e) = go_on(state, team, rec).await {
        tracing::warn!(run, error = %e, "A given-back run waits for the sweep to go on");
    }
    taken(&branch)
}
