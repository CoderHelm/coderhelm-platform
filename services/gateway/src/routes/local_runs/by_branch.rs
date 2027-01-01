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
use runner_api::handed::{HandedAnswer, HandedPost, NoPush, Pushed};
use runner_api::machines::LocalState;
use runner_api::run::{Brief, RoundKind};
use runner_api::upload::{GateNote, Verdict};
use runner_api::ErrorCode;

use super::handed::{
    not_taken, not_taken_yet, nothing_to_give, over, plain_ref, resume, several, NotOn,
};
use super::runner::Caller;
use super::{fail, ok, tables, unavailable};
use crate::AppState;

/// What the last give-back by branch pushed, and who gave it.
const HEAD: &str = "local_given_head";
const BY: &str = "local_given_by";

/// How long the worker has to say what it can.
const WORKER_ANSWERS: std::time::Duration = std::time::Duration::from_secs(8);

/// What a give-back by branch leaves on the run
/// (`common::local_runs::given`).
#[derive(Default)]
pub(super) struct Given<'a> {
    pub branch: &'a str,
    pub head: &'a str,
    pub by: &'a str,
    /// The kept work the give-back was judged with: the run goes on only
    /// while it is still that, since nothing is kept after it.
    pub seen: Option<&'a str>,
}

type Item = HashMap<String, AttributeValue>;

fn text<'a>(item: &'a Item, k: &str) -> &'a str {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .map_or("", |v| v.as_str())
}

/// A branch, or why there is none.
type Branch = Result<String, NoPush>;

fn none(code: &str, message: &str) -> NoPush {
    NoPush {
        code: code.into(),
        message: message.into(),
    }
}

pub(super) const UPDATING: &str =
    "CoderHelm is being updated and can't take a run back from its branch now. Try again in a few minutes.";

/// The answer while the worker that runs now doesn't take runs back this way.
pub(super) fn updating() -> NoPush {
    none("updating", UPDATING)
}

fn unread(rec: &RunRecord, e: String) -> NoPush {
    tracing::warn!(run_id = %rec.run_id, error = %e, "A taken-over run's branch wasn't read");
    none(
        "unknown",
        "CoderHelm couldn't read this run's branch just now. Try again in a minute.",
    )
}

/// The run's branch, or why it has none to give it back by, for a page that
/// is read often: nothing is asked of the worker or of GitHub, only the
/// round's brief and the run's ticket are read, and those only for a run
/// that is taken over. A takeover and a give-back ask the live worker too
/// ([`push_to`]).
pub(super) async fn branch_or_why(
    state: &AppState,
    team: &str,
    rec: &RunRecord,
    item: &Item,
) -> Branch {
    if rec.state != Some(LocalState::TakenOver) {
        return Err(none("not_taken", "Nobody took this run over."));
    }
    let t = tables(state);
    let read: Result<Branch, String> = async {
        match branch_of(&t, team, rec, item).await? {
            Ok(b) => Ok(match keeper(&t, team, item, None).await? {
                Some(on) => Err(elsewhere(&on)),
                None => Ok(b),
            }),
            why => Ok(why),
        }
    }
    .await;
    read.unwrap_or_else(|e| Err(unread(rec, e)))
}

/// The active machine other than `asks` that keeps the run's copy, by name:
/// that copy may hold work that isn't on the branch. One that was removed or
/// replaced sends nothing any more.
async fn keeper(
    t: &Tables,
    team: &str,
    item: &Item,
    asks: Option<&str>,
) -> Result<Option<String>, String> {
    let keeps = text(item, "local_handed_device");
    if keeps.is_empty() || asks == Some(keeps) {
        return Ok(None);
    }
    let on = t.device(team, keeps).await?.filter(|d| d.state == "active");
    Ok(on.map(|d| match d.machine_name.as_str() {
        "" => "Another machine of yours".to_string(),
        name => name.to_string(),
    }))
}

fn elsewhere(on: &str) -> NoPush {
    let why = format!("{on} keeps this run's copy. Give the run back from there.");
    none("other_machine", &why)
}

/// The branch the person's work goes on before they give the run back, or
/// why it can't be given back that way. `device` asks, when a machine does.
pub(super) async fn push_to(
    state: &AppState,
    team: &str,
    rec: &RunRecord,
    item: &Item,
    device: Option<&str>,
) -> Result<Branch, String> {
    let branch = match branch_of(&tables(state), team, rec, item).await? {
        Ok(b) => b,
        Err(why) => return Ok(Err(why)),
    };
    if device.is_some() {
        if let Some(on) = keeper(&tables(state), team, item, device).await? {
            return Ok(Err(elsewhere(&on)));
        }
    }
    if !worker_takes_it(state).await {
        return Ok(Err(updating()));
    }
    Ok(Ok(branch))
}

/// The branch and the reason as the takeover's answer carries them.
pub(super) async fn named(
    state: &AppState,
    team: &str,
    rec: &RunRecord,
    item: &Item,
    device: Option<&str>,
) -> (String, Option<NoPush>) {
    match push_to(state, team, rec, item, device).await {
        Ok(Ok(branch)) => (branch, None),
        Ok(Err(why)) => (String::new(), Some(why)),
        Err(e) => (String::new(), Some(unread(rec, e))),
    }
}

/// What the page goes on saying when a read failed: what it said before.
fn last_good(before: Option<Option<NoPush>>, read: Option<NoPush>) -> Option<NoPush> {
    match before {
        Some(b) if read.as_ref().is_some_and(|w| w.code == "unknown") => b,
        _ => read,
    }
}

/// What the run page says about giving the run back by its branch: `Err` is
/// why it can't be. The page is read every few seconds, so both the branch
/// (per run and round) and the worker's word are kept a while. It decides
/// nothing: the give-back asks for itself.
pub(super) async fn page_says(
    state: &AppState,
    team: &str,
    rec: &RunRecord,
    item: &Item,
) -> Result<(), NoPush> {
    use std::sync::Mutex;
    use std::time::{Duration, Instant};
    type Kept = Option<HashMap<(String, String, u32), (Instant, Option<NoPush>)>>;
    static BRANCHES: Mutex<Kept> = Mutex::new(None);
    static WORKER: Mutex<Option<(Instant, bool)>> = Mutex::new(None);
    const LONG: Duration = Duration::from_secs(300);
    const SHORT: Duration = Duration::from_secs(10);
    let good_for = |why: Option<&NoPush>| {
        if why.is_some_and(|w| w.code == "unknown") {
            SHORT
        } else {
            LONG
        }
    };
    // Tests share a process and use the same ids.
    let keeps = !cfg!(test);

    let key = (team.to_string(), rec.run_id.clone(), rec.round);
    let kept = {
        let mut m = BRANCHES.lock().unwrap_or_else(|e| e.into_inner());
        let m = m.get_or_insert_with(HashMap::new);
        // Longer than an answer is good for: see `last_good`.
        m.retain(|_, (at, _)| at.elapsed() < LONG * 4);
        m.get(&key).cloned().filter(|_| keeps)
    };
    let why = match kept {
        Some((at, why)) if at.elapsed() < good_for(why.as_ref()) => why,
        before => {
            // The page asks the machine that keeps the copy, so that one is no
            // reason here.
            let read = branch_or_why(state, team, rec, item)
                .await
                .err()
                .filter(|w| w.code != "other_machine");
            let why = last_good(before.map(|(_, why)| why), read);
            let mut m = BRANCHES.lock().unwrap_or_else(|e| e.into_inner());
            m.get_or_insert_with(HashMap::new)
                .insert(key, (Instant::now(), why.clone()));
            why
        }
    };
    if let Some(why) = why {
        return Err(why);
    }
    let said = *WORKER.lock().unwrap_or_else(|e| e.into_inner());
    let fresh =
        |(at, takes): &(Instant, bool)| keeps && at.elapsed() < if *takes { LONG } else { SHORT };
    let takes = match said.filter(fresh) {
        Some((_, takes)) => takes,
        None => {
            let takes = worker_takes_it(state).await;
            *WORKER.lock().unwrap_or_else(|e| e.into_inner()) = Some((Instant::now(), takes));
            takes
        }
    };
    if takes {
        Ok(())
    } else {
        Err(updating())
    }
}

/// Whether a run that is still planned takes changes back, or why not, from
/// its record alone: said before the person takes it over. `None` when it
/// isn't being planned.
pub(super) fn says_first(rec: &RunRecord, item: &Item) -> Option<Result<(), NoPush>> {
    let planned = plan_open(item) || (rec.kind == RoundKind::Plan && !waits(rec));
    planned.then(|| plan_says(item).map_or(Ok(()), Err))
}

/// Whether the run's round waits for a machine to claim it. The run's kind of
/// round is still the one before it: only the plan's state says whether a
/// plan or the code waits.
fn waits(rec: &RunRecord) -> bool {
    use LocalState::{AwaitingStart, Offered, Queued, WaitingForMachine};
    let unclaimed = [Queued, AwaitingStart, Offered, WaitingForMachine];
    rec.state.is_some_and(|s| unclaimed.contains(&s))
}

/// The plan waits for a machine, or one had it: a plan that was interrupted
/// waits for its person, and once more for the machine, as "running".
fn plan_open(item: &Item) -> bool {
    ["waiting", "running"].contains(&text(item, "plan_state"))
}

/// The plan is there and a coding round waits for a machine.
pub(super) fn code_waits(rec: &RunRecord, item: &Item) -> bool {
    waits(rec) && !plan_open(item)
}

fn plan_says(item: &Item) -> Option<NoPush> {
    if text(item, "run_repos").contains(',') {
        return Some(several_repositories());
    }
    let why = "This run is still being planned, and CoderHelm can't take changes back for it.";
    text(item, given::PLAN_BRANCH)
        .is_empty()
        .then(|| none("planning", why))
}

/// One branch says nothing of the others.
fn several_repositories() -> NoPush {
    let why =
        "This run changes several repositories, and CoderHelm can only take back a run in one.";
    none("several_repositories", why)
}

/// The one branch the run's work is on, or goes on first.
pub(super) async fn branch_of(
    t: &Tables,
    team: &str,
    rec: &RunRecord,
    item: &Item,
) -> Result<Branch, String> {
    let run = &rec.run_id;
    if rec.kind == RoundKind::Plan {
        if let Some(why) = plan_says(item) {
            return Ok(Err(why));
        }
    }
    if text(item, "run_repos").contains(',') {
        return Ok(Err(several_repositories()));
    }
    if rec.round > 0 {
        let key = Tables::blob_key(team, run, rec.round, "brief");
        if t.blob::<Brief>(&key).await?.is_some_and(|b| several(&b)) {
            return Ok(Err(several_repositories()));
        }
    }
    let branch = match rec.kind {
        RoundKind::ReviewFix | RoundKind::HumanReview | RoundKind::CiFix | RoundKind::Conflict => {
            text(item, "local_pr_branch")
        }
        _ => {
            // The cloud goes on from the run's ticket.
            let key = Tables::blob_key(team, run, 0, "ticket");
            match t.blob::<serde_json::Value>(&key).await? {
                Some(_) if rec.kind == RoundKind::Plan => text(item, given::PLAN_BRANCH),
                Some(_) => text(item, "local_branch"),
                None => {
                    let why = "CoderHelm no longer has the ticket this run started from, so it can't go on with it.";
                    return Ok(Err(none("no_ticket", why)));
                }
            }
        }
    };
    if !plain_ref(branch) || branch == text(item, "base_branch") {
        let why = "This run has no branch of its own to give it back by.";
        return Ok(Err(none("no_branch", why)));
    }
    Ok(Ok(branch.to_string()))
}

/// Whether the worker that runs now goes on from a given-back branch. It
/// says so itself: during an update the two can be of different versions.
async fn worker_takes_it(state: &AppState) -> bool {
    worker_says(state, given::TAKES).await
}

/// Whether `word` is in what the worker that runs now says it takes. No
/// answer is a no.
pub(super) async fn worker_says(state: &AppState, word: &str) -> bool {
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
        .is_some_and(|t| t.iter().any(|w| w == word))
}

async fn token(state: &AppState, team: &str) -> Result<String, String> {
    let installation = super::session::team_installation(state, team)
        .await
        .ok_or("the team's GitHub installation wasn't read")?;
    super::installation_token(state, installation)
        .await
        .map_err(|e| e.to_string())
}

/// A give-back that says nothing changed in the copy: what is on the run's
/// branch by now, whoever pushed it, is still what the run goes on from.
/// `None` when the run has no branch on GitHub. `seen`: the run's
/// `local_checkpoint` as the caller judged it.
pub(super) async fn as_it_is(
    state: &AppState,
    team: &str,
    rec: &RunRecord,
    item: &Item,
    person: &str,
    seen: &str,
    no_copy: Option<&super::open_here::NoCopy>,
) -> Result<Option<String>, NotOn> {
    let failed = |e: String| NotOn::Said(unavailable("Branch not read for a give-back", e));
    let branch = match branch_of(&tables(state), team, rec, item).await {
        Ok(Ok(b)) => b,
        Ok(Err(_)) => return Ok(None),
        Err(e) => return Err(failed(e)),
    };
    let token = token(state, team).await.map_err(failed)?;
    let Some(at) = read_branch(state, &token, &rec.repo, &branch)
        .await
        .map_err(failed)?
    else {
        return Ok(None);
    };
    if !worker_takes_it(state).await {
        return Err(NotOn::Updating);
    }
    let kept = Given {
        branch: &branch,
        head: &at,
        by: person,
        seen: Some(seen),
    };
    resume(state, team, rec, &kept, no_copy).await?;
    // Kept on the run: the sweep sends it when this one is lost.
    if let Err(e) = go_on(state, team, rec).await {
        tracing::warn!(run = %rec.run_id, error = %e, "A given-back run waits for the sweep to go on");
    }
    Ok(Some(branch))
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

/// How long to wait before each further look for a commit GitHub doesn't
/// show on its branch yet: a read right after a push may be from before it.
#[cfg(not(test))]
const LOOK_AGAIN_MS: [u64; 3] = [1000, 1000, 2000];
#[cfg(test)]
const LOOK_AGAIN_MS: [u64; 3] = [5, 5, 5];

/// The person waits for the answer: no further look after this long.
const LOOKS_END: std::time::Duration = std::time::Duration::from_secs(5);

/// Whether `branch` holds `head` on GitHub, asked again a few times before
/// the answer is no.
async fn has_pushed(
    state: &AppState,
    token: &str,
    repo: &str,
    branch: &str,
    head: &str,
) -> Result<bool, String> {
    let began = std::time::Instant::now();
    let mut waits = LOOK_AGAIN_MS
        .map(std::time::Duration::from_millis)
        .into_iter();
    loop {
        if let Some(at) = read_branch(state, token, repo, branch).await? {
            if holds(state, token, repo, head, &at).await? {
                return Ok(true);
            }
        }
        let Some(wait) = waits.next().filter(|w| began.elapsed() + *w < LOOKS_END) else {
            return Ok(false);
        };
        tokio::time::sleep(wait).await;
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
        question: String::new(),
    })
}

/// Not `EpochMoved`: the runner has words of its own for that and drops these.
fn conflict(why: &str) -> Response {
    fail(StatusCode::CONFLICT, ErrorCode::Invalid, why)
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
        return refuse(nothing_to_give(&rec.status, &c.device)).await;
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
    let device = Some(c.device.device_id.as_str());
    let branch = match push_to(state, team, rec, item, device).await {
        Ok(Ok(b)) => b,
        Ok(Err(why)) => {
            return refuse(format!(
                "{} Nothing was removed: your work is still in the copy.",
                why.message
            ))
            .await
        }
        Err(e) => return unavailable("Run's branch not read for a give-back", e),
    };
    if pushed.branch != branch || !pushed.repo.eq_ignore_ascii_case(&rec.repo) {
        return refuse(format!("This run's branch is `{branch}` in {}, and your work went somewhere else. Nothing was removed: your work is still in the copy.", rec.repo)).await;
    }
    let token = match token(state, team).await {
        Ok(t) => t,
        Err(e) => return unavailable("GitHub not asked for a give-back", e),
    };
    match has_pushed(state, &token, &rec.repo, &branch, &pushed.head).await {
        Ok(true) => {}
        Ok(false) => {
            return refuse(format!("GitHub doesn't show your last commit on `{branch}`. Nothing was removed: your work is still in the copy. If you pushed it just now, give the run back again in a minute. If not, push it first.")).await
        }
        Err(e) => return unavailable("Branch not read for a give-back", e),
    }
    match super::kept::ask_first(state, team, rec, item, req, &branch).await {
        Ok(None) => {}
        Ok(Some((ask, mark))) => {
            let note = GateNote {
                code: "kept_work".into(),
                path: String::new(),
                line: 0,
                message: ask.clone(),
            };
            return not_taken_yet(state, team, rec, &ask, vec![note], mark).await;
        }
        Err(e) => return unavailable("Kept work not read for a give-back", e),
    }
    let kept = Given {
        branch: &branch,
        head: &pushed.head,
        by: person,
        seen: Some(text(item, "local_checkpoint")),
    };
    if let Err(r) = resume(state, team, rec, &kept, None).await {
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

#[cfg(test)]
mod page_tests {
    use super::*;

    #[test]
    fn a_failed_read_leaves_the_page_as_it_was() {
        let un = Some(none("unknown", "Try again."));
        let several = Some(none("several_repositories", "Several."));
        assert_eq!(last_good(Some(None), un.clone()), None);
        assert_eq!(last_good(Some(several.clone()), un.clone()), several);
        assert_eq!(last_good(None, un.clone()), un, "nothing known yet");
        assert_eq!(last_good(Some(un), several.clone()), several);
        assert_eq!(last_good(Some(several), None), None);
    }
}
