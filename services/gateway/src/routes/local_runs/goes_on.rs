//! A round that starts again on a machine goes on from the work a machine
//! sent of it before (`runner_api::goes_on`).
//!
//! - `POST /api/runner/runs/{run_id}/sent`: that work, for the machine that
//!   claimed the round.
//! - A runner that can't go on from it isn't offered the round. Its person
//!   updates it, sends the run to the cloud, or says that the round begins
//!   again without that work, which is kept all the same.

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::Json;
use common::local_runs::store::{
    Accepted, Device, RunRecord, Tables, Work, BEGAN_WITHOUT, GOES_ON_FROM,
};
use runner_api::goes_on::{SentPost, SentWork, CAN_GO_ON, CLASHES, KEPT_CLASHES, NOT_GOT};
use runner_api::machines::LocalState;
use runner_api::policy::Fallback;
use runner_api::upload::UploadCommit;
use runner_api::{ErrorBody, ErrorCode};

use super::runner::{caller, held_run, Caller};
use super::{fail, ok, tables, unavailable, Shared};
use crate::AppState;

/// The run's field for [`NotPut::because`].
pub(super) const STAYS: &str = "local_stays_because";

/// What a person is told whose machine would begin the round from nothing.
pub(super) const TOO_OLD: &str = "CoderHelm has the work this run sent from a machine, and the CoderHelm on your machine is too old to go on from it. Update it (coderhelm update), run it in the cloud, or begin again without that work.";

/// The same where that work clashes with what came since.
const DOESNT_FIT: &str = "Newer commits change the same lines as the work this run sent before. Run it in the cloud, which goes on from that work, or begin again without it.";

pub(super) fn can(d: &Device) -> bool {
    let has = |b: &runner_api::poll::PollRequest| b.can.iter().any(|c| c == CAN_GO_ON);
    d.beat.as_ref().is_some_and(has)
}

/// Whether the round `w` may be offered to a machine: not when it would lose
/// work that was sent before without its person's word.
pub(super) fn may_have(rec: Option<&RunRecord>, w: &Work, can: bool) -> bool {
    can || w.begin_again || rec.is_none_or(|r| r.sent_for(w).is_none())
}

/// Why a round that waits for its person's start can't go on from the work
/// CoderHelm has of it on its machine: it starts there only without that
/// work, when its person says so. What can't be read says nothing.
pub(super) async fn begins_again(t: &Tables, team: &str, rec: &RunRecord) -> Option<&'static str> {
    if rec.state != Some(LocalState::AwaitingStart) || rec.checkpoint.is_empty() {
        return None;
    }
    let (work, on) = tokio::join!(
        t.work(team, &rec.person, &rec.run_id),
        t.device(team, &rec.device)
    );
    match (work, on) {
        (Ok(Some(w)), Ok(Some(d))) if rec.sent_for(&w).is_some() => {
            if !can(&d) {
                Some(TOO_OLD)
            } else if rec.end_code == CLASHES {
                Some(DOESNT_FIT)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// What came of a round whose machine couldn't go on from the work sent
/// before: the run's line about it.
pub(super) struct NotPut {
    /// Why it waits for its person instead of moving to the cloud; `None`
    /// when it moves.
    pub because: Option<String>,
    pub said: String,
}

/// The cloud goes on from that work, unless its person keeps their runs on
/// their machine or the team's tokens for the cloud are used up. Then the
/// round waits, also when that can't be read. `None` for any other end.
pub(super) async fn not_put(
    state: &AppState,
    c: &Caller,
    rec: &RunRecord,
    code: &str,
) -> Option<NotPut> {
    if code == KEPT_CLASHES {
        // Its person picked those changes: only they pick something else.
        return Some(NotPut {
            because: Some("its person picked the changes kept on the machine, and newer commits change the same lines".into()),
            said: "Waiting for its person: newer commits change the same lines as the changes kept on the machine, which they picked. Those stay there. Started again there, it asks once more which work to go on from. The cloud goes on from the work sent before.".into(),
        });
    }
    if rec.goes_on_from.is_empty() {
        return None;
    }
    let why = match code {
        CLASHES => "newer commits change the same lines as the work sent before",
        NOT_GOT => "the machine couldn't fetch the work sent before",
        _ => return None,
    };
    let waits = match (rec.follow_choice.as_str(), rec.route_choice.as_str()) {
        ("cloud", _) | (_, "cloud") => None,
        _ => stays(state, c).await,
    };
    let waits = match waits {
        Some(w) => Some(w),
        None => no_tokens(state, &c.device.team_id).await,
    };
    Some(match waits {
        Some(because) => NotPut {
            said: format!("Waiting for its person: {why}. It didn't move to CoderHelm's cloud, because {because}. Run it in the cloud, or begin again without that work. CoderHelm keeps it either way."),
            because: Some(because),
        },
        None => NotPut {
            because: None,
            said: format!("Moved to CoderHelm's cloud, because {why}. The cloud goes on from that work and uses the team's tokens."),
        },
    })
}

/// Why the machine's person keeps their runs there, when they do.
async fn stays(state: &AppState, c: &Caller) -> Option<String> {
    const UNREAD: &str = "where its person wants it couldn't be read";
    let t = tables(state);
    let own = t.settings_of(&c.device.team_id, &c.device.person_id).await;
    let own = match own {
        Ok(s) => s.machine_offline.get(&c.device.device_id).copied(),
        Err(_) => return Some(UNREAD.into()),
    };
    let choice = match own {
        Some(f) => f,
        None => match super::team_policy(state, &c.device.team_id).await {
            Ok(p) => p.local_runs.fallback,
            Err(_) => return Some(UNREAD.into()),
        },
    };
    (choice == Fallback::Wait).then(|| "its runs stay on the machine".into())
}

/// Why the team's cloud can't take the run now, when it can't.
async fn no_tokens(state: &AppState, team: &str) -> Option<String> {
    use common::token_limits::{load, load_month_usage, LimitKind};
    let (db, cfg) = (&state.dynamo, &state.config);
    let Ok(limits) = load(db, &cfg.settings_table_name, team).await else {
        return Some("the team's token limit couldn't be read".into());
    };
    if limits.is_empty() {
        return None;
    }
    let month = chrono::Utc::now().format("%Y-%m").to_string();
    match load_month_usage(db, &cfg.analytics_table_name, team, &month).await {
        Ok(used) => limits.reached(&used).map(|l| {
            let what = match l.kind {
                LimitKind::Legacy { .. } => "tokens",
                kind => kind.label(),
            };
            let next = common::knowledge::sources::next_month_start(super::now());
            let until = chrono::DateTime::from_timestamp(next, 0)
                .map(|d| format!(" until {}", d.format("%B %-d, %H:%M UTC")))
                .unwrap_or_default();
            format!("the team's monthly limit for {what} is reached{until}")
        }),
        Err(_) => Some("the team's tokens couldn't be read".into()),
    }
}

/// What the claimed round `w` starts with: the run's fields for that. A round
/// that begins again leaves the work where it was, under a name of its own,
/// so no later checkpoint is written over it.
pub(super) async fn at_claim(
    t: &Tables,
    w: &Work,
    rec: &RunRecord,
) -> Result<Vec<(&'static str, String)>, String> {
    let Some(sent) = rec.sent_for(w) else {
        return Ok(vec![
            (GOES_ON_FROM, String::new()),
            (BEGAN_WITHOUT, String::new()),
        ]);
    };
    if !w.begin_again {
        return Ok(vec![
            (GOES_ON_FROM, sent.to_string()),
            (BEGAN_WITHOUT, String::new()),
        ]);
    }
    if let Some(work) = t.blob::<Accepted>(sent).await? {
        let name = format!("set-aside-{}", ulid::Ulid::new());
        let key = Tables::blob_key(&w.team_id, &w.run_id, w.round, &name);
        t.put_blob(&key, &work).await?;
    }
    Ok(vec![
        (GOES_ON_FROM, String::new()),
        (BEGAN_WITHOUT, sent.to_string()),
        ("local_checkpoint", String::new()),
    ])
}

/// Says on the run what the claimed round starts with.
pub(super) async fn say(t: &Tables, w: &Work, rec: &RunRecord, several: bool, c: &Caller) {
    let Some(_) = rec.sent_for(w) else {
        return;
    };
    let on = match c.device.machine_name.trim() {
        "" => "the machine",
        name => name,
    };
    let said = match (w.begin_again, several) {
        (true, _) => format!("Begun again on {on}, without the work sent before, as its person chose."),
        (false, false) => format!("Going on from the work sent before, on {on}."),
        (false, true) => format!("Going on from the work sent before in {}, on {on}. What was done in the other repositories hadn't been sent, so that begins again.", w.repo),
    };
    if let Err(e) = t.note(&w.team_id, &w.run_id, &said).await {
        tracing::warn!(run = %w.run_id, error = %e, "What a round starts with wasn't noted");
    }
}

/// The work the machine's claimed round goes on from.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/sent", tag = "Runner", request_body = SentPost,
    params(("run_id" = String, Path)),
    responses((status = 200, body = SentWork), (status = 409, body = ErrorBody)))]
pub async fn sent(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(req): Json<SentPost>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let rec = match held_run(&state, &c, &run_id, req.round, req.epoch).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    let gone = || {
        fail(
            StatusCode::CONFLICT,
            ErrorCode::Invalid,
            "CoderHelm has no work that this round goes on from.",
        )
    };
    if rec.goes_on_from.is_empty() {
        return gone();
    }
    let t = tables(&state);
    let work: Accepted = match t.blob(&rec.goes_on_from).await {
        Ok(Some(w)) => w,
        Ok(None) => return gone(),
        Err(e) => return unavailable("Work sent before not read", e),
    };
    // The person still reads the repository.
    let login = c.member.github_login.clone().unwrap_or_default();
    match super::github_permission(&state, work.installation_id, &work.repo, &login).await {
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
    let commits = work.commits.into_iter().map(|c| UploadCommit {
        message: c.message,
        files: c.files,
    });
    ok(SentWork {
        base_sha: work.base_sha,
        commits: commits.collect(),
    })
}
