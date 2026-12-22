//! The worker's side of a person holding a cloud run (`common::hold`):
//!
//! 1. the run's step stopped for it ([`cloud_stopped`]): everything it wrote
//!    is on the branch, and the branch's commit is where the machine starts;
//! 2. `Tick::Hold` starts the machine, then looks once a minute whether the
//!    person still uses it;
//! 3. given back or out of time, what changed in the machine becomes one
//!    commit of theirs on the branch, through the same checks as a machine's
//!    upload (`local_run::land::rebuild`): no secrets, no guarded paths;
//! 4. the machine ends and the run goes on.
//!
//! The machine ends only after its changes are on the branch, or kept as a
//! patch the person can download when they can't be committed.

use common::hold::{Due, Ending, Hold, Limits, Refused, Stage, Store};
use common::local_runs::store::{AcceptedCommit, Tables};
use common::local_runs::{Tick, TickMessage};
use common::machine::{Fault, Machines, Purpose, Size, Start, State as Up, LIVE_PORT};
use runner_api::upload::FileChange;
use serde::Deserialize;
use tracing::{info, warn};

use super::local_run::{self, land, now, tables};
use crate::clients::github::GitHubClient;
use crate::models::TicketMessage;
use crate::WorkerState;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Seconds between looks at a held machine, and at one that starts.
const LOOK: i64 = 60;
const LOOK_STARTING: i64 = 5;
/// What the machine answers for the changes: the program inside it is not
/// trusted, so its answer has a limit of its own.
const MAX_ANSWER: usize = 48 * 1024 * 1024;

pub(crate) fn store(state: &WorkerState) -> Store {
    Store {
        dynamo: state.dynamo.clone(),
        runs_table: state.config.runs_table_name.clone(),
    }
}

/// Where the ticket the run goes on from is kept.
fn ticket_key(team: &str, run: &str) -> String {
    Tables::blob_key(team, run, 0, "hold-ticket")
}

fn next_tick(team: &str, run: &str) -> TickMessage {
    TickMessage {
        team_id: team.into(),
        run_id: run.into(),
        round: 0,
        tick: Tick::Hold,
    }
}

/// The run's step stopped because a person took it over.
pub(crate) async fn cloud_stopped(state: &WorkerState, msg: &TicketMessage, run_id: &str) {
    let t = tables(state);
    let team = &msg.team_id;
    if let Err(e) = t.put_blob(&ticket_key(team, run_id), msg).await {
        warn!(run_id, error = %e, "Takeover: the ticket to go on from wasn't kept");
    }
    agent_stopped(state, team, run_id, false).await;
}

/// The hold hears that the agent stopped. One given back in the meantime
/// had left the run to an agent that no longer works: it goes on now.
async fn agent_stopped(state: &WorkerState, team: &str, run_id: &str, in_round: bool) {
    let told = store(state)
        .change(team, run_id, |h| {
            h.agent_stopped = true;
            h.in_round = in_round;
            h.active()
        })
        .await;
    if let Err(Refused::Not(h)) = told {
        if h.stage == Stage::Back && !h.agent_stopped {
            let h = Hold { in_round, ..*h };
            if let Err(e) = carry_on(state, &h, team, run_id).await {
                warn!(run_id, error = %e, "Takeover: the run didn't go on");
            }
            return;
        }
    }
    local_run::send_tick(state, &next_tick(team, run_id), 0).await;
}

/// A round on the run's pull request stopped because a person took it over.
pub(crate) async fn round_stopped(state: &WorkerState, team: &str, run_id: &str) {
    agent_stopped(state, team, run_id, true).await;
}

/// What a tick does next, from the record alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Next {
    Drop,
    /// The agent may have stopped: find the branch's commit.
    Settle,
    Start,
    Watch,
    Save,
}

pub(crate) fn next(h: &Hold) -> Next {
    if !h.active() {
        return Next::Drop;
    }
    match h.stage {
        Stage::Stopping => Next::Settle,
        Stage::Starting => Next::Start,
        Stage::Held => Next::Watch,
        Stage::Saving => Next::Save,
        Stage::Back => Next::Drop,
    }
}

struct Run {
    owner: String,
    repo: String,
    branch: String,
    installation: u64,
    pr_number: u64,
    working: bool,
}

async fn run_of(state: &WorkerState, team: &str, run_id: &str) -> Result<Run, BoxError> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", crate::passes::attr_s(team))
        .key("run_id", crate::passes::attr_s(run_id))
        .consistent_read(true)
        .send()
        .await?
        .item
        .ok_or("the run is gone")?;
    let s = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
    let n = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0)
    };
    let repo = s("repo").unwrap_or_default();
    let (owner, name) = repo.split_once('/').ok_or("the run has no repository")?;
    Ok(Run {
        owner: owner.into(),
        repo: name.into(),
        branch: s("branch").unwrap_or_default(),
        installation: n("installation_id"),
        pr_number: n("pr_number"),
        working: matches!(
            common::steer::route_for(&s("status").unwrap_or_default(), n("pr_number")),
            Ok(common::steer::Route::Live)
        ),
    })
}

/// `Tick::Hold`.
pub(crate) async fn tick(state: &WorkerState, team: &str, run_id: &str) -> Result<(), BoxError> {
    match common::hold::machines() {
        Some(m) => run(state, m, team, run_id).await,
        None => over(state, None, &store(state), team, run_id, Ending::NoMachine).await,
    }
}

pub(crate) async fn run(
    state: &WorkerState,
    machines: &dyn Machines,
    team: &str,
    run_id: &str,
) -> Result<(), BoxError> {
    let holds = store(state);
    let Some((h, _)) = holds.read(team, run_id).await? else {
        return Ok(());
    };
    let limits = limits_of(state, team).await;
    match next(&h) {
        Next::Drop => Ok(()),
        Next::Settle => settle(state, machines, &holds, &h, limits, team, run_id).await,
        Next::Start => start(state, machines, &holds, &h, limits, team, run_id).await,
        Next::Watch => watch(state, machines, &holds, &h, limits, team, run_id).await,
        Next::Save => save(state, machines, &holds, &h, limits, team, run_id).await,
    }
}

/// The team's times, or the defaults when they can't be read. Taken over
/// while the switch is off means it was turned off since: time is up.
async fn limits_of(state: &WorkerState, team: &str) -> Limits {
    match common::hold::policy(&state.dynamo, &state.config.settings_table_name, team).await {
        Ok(p) if !p.on => Limits {
            warn_min: 0,
            stop_min: 0,
            max_min: 0,
        },
        Ok(p) => p.limits.within(),
        Err(e) => {
            warn!(team_id = team, error = %e, "Takeover: the team's times weren't read");
            Limits::default()
        }
    }
}

async fn settle(
    state: &WorkerState,
    machines: &dyn Machines,
    holds: &Store,
    h: &Hold,
    limits: Limits,
    team: &str,
    run_id: &str,
) -> Result<(), BoxError> {
    if let Due::End(why) = h.due(limits, now()) {
        return over(state, Some(machines), holds, team, run_id, why).await;
    }
    let r = run_of(state, team, run_id).await?;
    if r.working && !h.agent_stopped {
        // Its step is still going: it says so when it stops.
        local_run::send_tick(state, &next_tick(team, run_id), LOOK).await;
        return Ok(());
    }
    let github = github(state, r.installation)?;
    let tip = github.get_ref(&r.owner, &r.repo, &r.branch).await?;
    // What a stopped round wrote so far, on the branch it keeps it on.
    let base = if h.in_round {
        github
            .get_ref(&r.owner, &r.repo, &common::run_round::wip_branch(&r.branch))
            .await
            .unwrap_or_else(|_| tip.clone())
    } else {
        tip.clone()
    };
    let id = h.id.clone();
    let changed = holds
        .change(team, run_id, |h| {
            h.id == id && h.stopped(&r.branch, &tip, &base, now())
        })
        .await;
    if changed.is_ok() {
        local_run::send_tick(state, &next_tick(team, run_id), 0).await;
    }
    Ok(())
}

async fn start(
    state: &WorkerState,
    machines: &dyn Machines,
    holds: &Store,
    h: &Hold,
    limits: Limits,
    team: &str,
    run_id: &str,
) -> Result<(), BoxError> {
    if let Due::End(why) = h.due(limits, now()) {
        return over(state, Some(machines), holds, team, run_id, why).await;
    }
    if h.machine.is_empty() {
        let r = run_of(state, team, run_id).await?;
        let github = github(state, r.installation)?;
        let sandbox = crate::clients::sandbox::SandboxClient::new(
            &state.codebuild,
            &state.s3,
            &state.logs,
            &state.config.sandbox_bucket_name,
            &state.config.sandbox_project_name,
        );
        let source_key = sandbox
            .ensure_source(run_id, &h.base, || {
                github.download_tarball(&r.owner, &r.repo, &h.base)
            })
            .await?;
        let ask = Start {
            repo: format!("{}/{}", r.owner, r.repo),
            commit: h.base.clone(),
            source_key,
            purpose: Purpose::Held,
            size: Size::default(),
            life_secs: limits.life_secs(),
            network: crate::agent::policy::sandbox_egress(state, team).await,
        };
        let m = match machines.start(team, &ask).await {
            Ok(m) => m,
            Err(Fault::Busy(_)) => {
                local_run::send_tick(state, &next_tick(team, run_id), LOOK_STARTING).await;
                return Ok(());
            }
            Err(e) => {
                warn!(run_id, error = %e, "Takeover: no machine");
                return over(
                    state,
                    Some(machines),
                    holds,
                    team,
                    run_id,
                    Ending::NoMachine,
                )
                .await;
            }
        };
        let id = h.id.clone();
        // Two ticks at once: the one that isn't recorded ends its machine.
        let kept = holds
            .change(team, run_id, |h| {
                let ours = h.id == id && h.stage == Stage::Starting && h.machine.is_empty();
                if ours {
                    h.machine = m.id.clone();
                    h.endpoint = m.endpoint.clone();
                }
                ours
            })
            .await;
        if kept.is_err() {
            end_machine(machines, team, &m.id).await;
            return Ok(());
        }
        local_run::send_tick(state, &next_tick(team, run_id), 1).await;
        return Ok(());
    }
    let m = machines.state(team, &h.machine).await?;
    let ready = m.state == Up::Running
        && call(state, machines, team, &h.machine, &m.endpoint, "/health")
            .await
            .is_ok();
    if ready {
        let id = h.id.clone();
        let started = holds
            .change(team, run_id, |h| {
                h.id == id && h.started(&m.id, &m.endpoint, limits, now())
            })
            .await;
        if started.is_ok() {
            info!(run_id, "Takeover: the machine is the person's");
        }
    }
    let wait = if ready { LOOK } else { LOOK_STARTING };
    local_run::send_tick(state, &next_tick(team, run_id), wait).await;
    Ok(())
}

async fn watch(
    state: &WorkerState,
    machines: &dyn Machines,
    holds: &Store,
    h: &Hold,
    limits: Limits,
    team: &str,
    run_id: &str,
) -> Result<(), BoxError> {
    let lost = lost_the_right(state, team, &h.by).await;
    let why = match h.due(limits, now()) {
        _ if lost => Ending::NotAllowed,
        // Turned off for the team since.
        Due::End(_) if limits.max_min == 0 => Ending::Admin,
        Due::End(why) => why,
        _ => {
            keep(state, machines, holds, h, team, run_id, false).await;
            local_run::send_tick(state, &next_tick(team, run_id), LOOK).await;
            return Ok(());
        }
    };
    let id = h.id.clone();
    let ended = holds
        .change(team, run_id, |h| {
            // Read again: they may have typed since this tick read it.
            let over = lost || matches!(h.due(limits, now()), Due::End(_));
            h.id == id && over && h.end(why, "", now())
        })
        .await;
    match ended {
        Ok(h) => save(state, machines, holds, &h, limits, team, run_id).await,
        Err(_) => {
            local_run::send_tick(state, &next_tick(team, run_id), 1).await;
            Ok(())
        }
    }
}

/// Whether the holder left the team or became someone who only reads. A
/// record that can't be read changes nothing: it is read again in a minute,
/// and the gateway checks the person on everything they type meanwhile.
async fn lost_the_right(state: &WorkerState, team: &str, user: &str) -> bool {
    let read = state
        .dynamo
        .get_item()
        .table_name(&state.config.users_table_name)
        .key("pk", crate::passes::attr_s(team))
        .key("sk", crate::passes::attr_s(user))
        .consistent_read(true)
        .send()
        .await;
    match read {
        Ok(r) => only_reads(r.item().map(|i| {
            i.get("role")
                .and_then(|v| v.as_s().ok())
                .map(String::as_str)
        })),
        Err(e) => {
            warn!(error = %aws_sdk_dynamodb::error::DisplayErrorContext(e), "Takeover: the holder's record wasn't read");
            false
        }
    }
}

/// `None`: no such member. A record without a role is a member's, and what
/// a role of the team's own may do is the gateway's to say.
fn only_reads(member: Option<Option<&str>>) -> bool {
    matches!(member, None | Some(Some("viewer" | "reader")))
}

/// `GET /changes` of the machine (`services/machine-live`).
#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct Changes {
    pub files: Vec<Changed>,
    #[serde(default)]
    pub patch: String,
    #[serde(default)]
    pub too_large: bool,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct Changed {
    pub path: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub mode: String,
    #[serde(default)]
    pub content: String,
}

/// The changes as one commit, or why they can't be one.
pub(crate) fn commit_of(h: &Hold, c: &Changes) -> Result<AcceptedCommit, String> {
    if c.too_large {
        return Err("They are larger than CoderHelm can save (20 MB).".into());
    }
    if c.files.len() > runner_api::upload::MAX_FILES {
        return Err(format!(
            "They touch more than {} files. Add what shouldn't be saved to .gitignore.",
            runner_api::upload::MAX_FILES
        ));
    }
    let mut files = Vec::new();
    for f in &c.files {
        let deleted = f.status == "D";
        if !deleted && !matches!(f.mode.as_str(), "100644" | "100755") {
            return Err(format!(
                "`{}` is a link or a repository of its own, which CoderHelm doesn't save.",
                f.path
            ));
        }
        files.push(FileChange {
            path: f.path.clone(),
            mode: if deleted {
                String::new()
            } else {
                f.mode.clone()
            },
            content_b64: (!deleted).then(|| f.content.clone()),
        });
    }
    let first = h.note.lines().next().unwrap_or("").trim();
    Ok(AcceptedCommit {
        message: if first.is_empty() {
            format!("Changes by {} while holding the run", h.by_name)
        } else {
            common::truncate_str(first, 72).to_string()
        },
        files,
    })
}

async fn save(
    state: &WorkerState,
    machines: &dyn Machines,
    holds: &Store,
    h: &Hold,
    limits: Limits,
    team: &str,
    run_id: &str,
) -> Result<(), BoxError> {
    if h.held_at == 0 {
        // Over before the machine was theirs: nothing in it to save.
        return finish(state, Some(machines), holds, h, team, run_id, "", 0, "").await;
    }
    let c = match changes(state, machines, team, h).await {
        Ok(c) => {
            keep(state, machines, holds, h, team, run_id, true).await;
            c
        }
        Err(Read::Gone) => {
            // The machine stopped by itself: what it held went with it.
            let said = "Its machine stopped before the changes could be saved.";
            return finish(state, Some(machines), holds, h, team, run_id, "", 0, said).await;
        }
        Err(Read::Later(why)) => return again(state, holds, h, team, run_id, &why).await,
    };
    // A stopped round's work goes on the pull request even when the person
    // changed nothing on top of it.
    if c.files.is_empty() && h.base == h.tip {
        return finish(state, Some(machines), holds, h, team, run_id, "", 0, "").await;
    }
    match land_it(state, h, &c, team, run_id).await {
        Ok(sha) => {
            let n = c.files.len() as u32;
            finish(state, Some(machines), holds, h, team, run_id, &sha, n, "").await
        }
        Err(why) => {
            // The person is there and has time: theirs to put right.
            if h.ending == Some(Ending::GivenBack) && now() < h.ends_at {
                return again(state, holds, h, team, run_id, &why).await;
            }
            // Nobody to ask: kept to download before the machine goes.
            let key = common::hold::patch_key(team, run_id, &h.id);
            if let Err(e) = tables(state).put_blob(&key, &c.patch).await {
                let room =
                    h.ends_at + i64::from(limits.life_secs()) - i64::from(limits.max_min) * 60;
                warn!(run_id, error = %e, room, "Takeover: the changes weren't kept; tried again");
                return again(state, holds, h, team, run_id, &why).await;
            }
            let said = format!("{why} They are kept as a patch to download.");
            finish(state, Some(machines), holds, h, team, run_id, "", 0, &said).await
        }
    }
}

enum Read {
    Gone,
    Later(String),
}

async fn changes(
    state: &WorkerState,
    machines: &dyn Machines,
    team: &str,
    h: &Hold,
) -> Result<Changes, Read> {
    match machines.state(team, &h.machine).await {
        Ok(m) if m.state == Up::Stopped => return Err(Read::Gone),
        Err(Fault::NotFound) => return Err(Read::Gone),
        Ok(m) if m.state == Up::Paused => {
            let _ = machines.resume(team, &h.machine).await;
        }
        _ => {}
    }
    let late = |e: String| Read::Later(format!("The changes couldn't be read ({e})."));
    let body = call(state, machines, team, &h.machine, &h.endpoint, "/changes")
        .await
        .map_err(late)?;
    serde_json::from_slice(&body)
        .map_err(|e| Read::Later(format!("The changes couldn't be read ({e}).")))
}

/// Keeps what the machine's terminal printed since the last look with the
/// run, for everybody who reads it later. Nothing waits for it.
async fn keep(
    state: &WorkerState,
    machines: &dyn Machines,
    holds: &Store,
    h: &Hold,
    team: &str,
    run_id: &str,
    last: bool,
) {
    let read = read_screen(state, machines, team, h).await;
    let (from, bytes) = match read {
        Ok(r) => r,
        Err(e) => {
            warn!(run_id, error = %e, "Takeover: the terminal wasn't read");
            return;
        }
    };
    let mut kept = h.kept.clone();
    let text = common::terminal::keep_screen(&mut kept, from, &bytes, last);
    if kept == h.kept {
        return;
    }
    // Recorded first: two looks at once never keep the same lines twice.
    let (id, was) = (h.id.clone(), h.kept.clone());
    let ours = holds
        .change(team, run_id, |h| {
            let ok = h.id == id && h.kept == was;
            h.kept = kept.clone();
            ok
        })
        .await;
    if ours.is_err() || text.is_empty() {
        return;
    }
    let term = common::terminal::Store {
        dynamo: state.dynamo.clone(),
        table: state.config.traces_table_name.clone(),
        team: team.to_string(),
        run: run_id.to_string(),
    };
    let name = format!("{}'s terminal", h.by_name);
    if let Err(e) = term
        .add(&name, common::terminal::Kind::Out, &text, None)
        .await
    {
        warn!(run_id, error = %e, "Takeover: the terminal wasn't kept");
    }
}

/// The terminal from where it was last kept: where that starts, and what
/// was printed until nothing more came for a moment.
async fn read_screen(
    state: &WorkerState,
    machines: &dyn Machines,
    team: &str,
    h: &Hold,
) -> Result<(u64, Vec<u8>), String> {
    let token = machines
        .token(team, &h.machine, &[LIVE_PORT], 5)
        .await
        .map_err(|e| e.to_string())?;
    let mut res = common::hold::request(
        &state.http,
        reqwest::Method::GET,
        &h.endpoint,
        LIVE_PORT,
        &token,
        &format!("/output?after={}", h.kept.at),
    )
    .timeout(std::time::Duration::from_secs(20))
    .send()
    .await
    .map_err(|e| e.without_url().to_string())?;
    let from = res
        .headers()
        .get("x-from")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .filter(|_| res.status().is_success())
        .ok_or("the machine didn't answer")?;
    let mut bytes = Vec::new();
    let quiet = std::time::Duration::from_millis(700);
    while let Ok(Ok(Some(part))) = tokio::time::timeout(quiet, res.chunk()).await {
        bytes.extend_from_slice(&part);
        // The machine keeps no more than this either.
        if bytes.len() >= 2 * 1024 * 1024 {
            break;
        }
    }
    Ok((from, bytes))
}

/// One read from the machine's own program.
async fn call(
    state: &WorkerState,
    machines: &dyn Machines,
    team: &str,
    id: &str,
    endpoint: &str,
    path: &str,
) -> Result<Vec<u8>, String> {
    let token = machines
        .token(team, id, &[LIVE_PORT], 5)
        .await
        .map_err(|e| e.to_string())?;
    let mut res = common::hold::request(
        &state.http,
        reqwest::Method::GET,
        endpoint,
        LIVE_PORT,
        &token,
        path,
    )
    .timeout(std::time::Duration::from_secs(60))
    .send()
    .await
    .map_err(|e| e.without_url().to_string())?;
    if !res.status().is_success() {
        return Err(format!("the machine answered {}", res.status().as_u16()));
    }
    let mut body = Vec::new();
    while let Some(part) = res.chunk().await.map_err(|e| e.without_url().to_string())? {
        body.extend_from_slice(&part);
        if body.len() > MAX_ANSWER {
            return Err("the machine's answer is too large".into());
        }
    }
    Ok(body)
}

/// The changes on the run's branch, as the person's commit. A branch that
/// moved since is left alone: the changes were made on another commit.
async fn land_it(
    state: &WorkerState,
    h: &Hold,
    c: &Changes,
    team: &str,
    run_id: &str,
) -> Result<String, String> {
    let commit = commit_of(h, c)?;
    let r = run_of(state, team, run_id)
        .await
        .map_err(|e| e.to_string())?;
    let github = github(state, r.installation).map_err(|e| e.to_string())?;
    let bot = land::bot_identity(&github).await?;
    let author = match local_run::member(state, team, &h.by).await {
        Some(m) => land::person_identity(&github, &m)
            .await
            .unwrap_or_else(|_| bot.clone()),
        None => bot.clone(),
    };
    let sha = land::rebuild(
        &github,
        &r.owner,
        &r.repo,
        &h.base,
        &[commit],
        &author,
        &bot,
    )
    .await?;
    match github
        .fast_forward(&r.owner, &r.repo, &h.branch, &h.tip, &sha)
        .await
    {
        Ok(true) => Ok(sha),
        Ok(false) => Err("Someone else pushed to the branch meanwhile.".into()),
        Err(e) => Err(format!("GitHub didn't take the commit ({e}).")),
    }
}

/// The save didn't work: the machine stays and the person reads why.
async fn again(
    state: &WorkerState,
    holds: &Store,
    h: &Hold,
    team: &str,
    run_id: &str,
    why: &str,
) -> Result<(), BoxError> {
    warn!(run_id, why, "Takeover: the changes weren't saved");
    let id = h.id.clone();
    let _ = holds
        .change(team, run_id, |h| h.id == id && h.save_failed(why, now()))
        .await;
    local_run::send_tick(state, &next_tick(team, run_id), LOOK).await;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn finish(
    state: &WorkerState,
    machines: Option<&dyn Machines>,
    holds: &Store,
    h: &Hold,
    team: &str,
    run_id: &str,
    commit: &str,
    files: u32,
    problem: &str,
) -> Result<(), BoxError> {
    let id = h.id.clone();
    let back = holds
        .change(team, run_id, |h| {
            let ok = h.id == id && h.saved(commit, files, now());
            if ok {
                h.save_problem = problem.to_string();
            }
            ok
        })
        .await;
    let Ok(back) = back else {
        // Another tick finished it.
        return Ok(());
    };
    if let Some(m) = machines {
        // As recorded now: it may have come after this look at the hold.
        end_machine(m, team, &back.machine).await;
    }
    go_on(state, &back, team, run_id).await
}

/// The hold ends without a machine the person worked in.
async fn over(
    state: &WorkerState,
    machines: Option<&dyn Machines>,
    holds: &Store,
    team: &str,
    run_id: &str,
    why: Ending,
) -> Result<(), BoxError> {
    let ended = holds
        .change(team, run_id, |h| {
            h.stage == Stage::Saving || h.end(why, "", now())
        })
        .await;
    let Ok(h) = ended else {
        return Ok(());
    };
    // A machine that can't be reached any more: what it held is lost.
    let said = if h.held_at > 0 {
        "Its machine can't be reached any more."
    } else {
        ""
    };
    finish(state, machines, holds, &h, team, run_id, "", 0, said).await
}

async fn end_machine(machines: &dyn Machines, team: &str, id: &str) {
    if id.is_empty() {
        return;
    }
    // Its own end (`Limits::life_secs`) stops it when this doesn't.
    if let Err(e) = machines.stop(team, id).await {
        warn!(machine = id, error = %e, "Takeover: the machine wasn't stopped");
    }
}

/// The run goes on from the branch as it is now: the agent where it stood,
/// with what the person did and their note as a message to the run.
async fn go_on(state: &WorkerState, h: &Hold, team: &str, run_id: &str) -> Result<(), BoxError> {
    let t = tables(state);
    let _ = t.note(team, run_id, &h.for_the_page()).await;
    t.audit(
        team,
        &h.by,
        common::hold::AUDIT_BACK,
        run_id,
        &format!(
            "{} minutes, {} files, {}, ended: {:?}",
            h.minutes(now()),
            h.files,
            h.commit,
            h.ending
        ),
    )
    .await;
    // Its minutes count as build minutes, against the same limits.
    if h.held_at > 0 {
        let id = format!("hold-{}", h.id);
        let count = common::billing::counter::count_build(&id, Some(h.held_at), Some(h.stage_at));
        common::billing::counter::metered(Some(team.to_string()), count).await;
    }
    // An agent that never stopped is still working: it goes on by itself,
    // or says so in `agent_stopped`.
    if h.held_at == 0 && h.was_working && !h.agent_stopped {
        return Ok(());
    }
    carry_on(state, h, team, run_id).await
}

async fn carry_on(state: &WorkerState, h: &Hold, team: &str, run_id: &str) -> Result<(), BoxError> {
    let t = tables(state);
    let mut said = common::steer::Message::new(
        &h.by,
        &h.by_name,
        common::steer::Source::Page,
        &h.for_the_agent(),
        common::steer::Route::Live,
    );
    if !h.note.is_empty() {
        said.text = format!("{}\n\n{}", said.text, h.note);
    }
    // A run that had finished stays finished unless they changed something
    // or asked for something.
    if !h.was_working && h.commit.is_empty() && h.note.is_empty() {
        return Ok(());
    }
    let r = run_of(state, team, run_id).await?;
    let ticket: Option<TicketMessage> = t.blob(&ticket_key(team, run_id)).await.ok().flatten();
    if let (true, false, Some(msg)) = (h.was_working, h.in_round, ticket) {
        common::steer::append(
            &state.dynamo,
            &state.config.runs_table_name,
            team,
            run_id,
            &said,
        )
        .await
        .map_err(|e| format!("the note wasn't kept: {e:?}"))?;
        if let super::Handoff::Stopped(why) = super::send_next_step(
            state,
            &msg,
            run_id,
            "The run was given back; CoderHelm goes on",
            super::run_guard::NextStep::Owed,
            0,
        )
        .await
        {
            warn!(run_id, reason = %why, "Takeover: the run couldn't go on");
        }
        return Ok(());
    }
    if r.pr_number == 0 {
        return Ok(());
    }
    let round = common::messages::WorkerMessage::Feedback(common::messages::FeedbackMessage {
        team_id: team.into(),
        installation_id: r.installation,
        run_id: run_id.into(),
        repo_owner: r.owner,
        repo_name: r.repo,
        pr_number: r.pr_number,
        review_body: format!("{} wrote on the run's page:\n{}", h.by_name, said.text),
        ..Default::default()
    });
    state
        .sqs
        .send_message()
        .queue_url(&state.config.feedback_queue_url)
        .message_body(serde_json::to_string(&round)?)
        .send()
        .await?;
    Ok(())
}

fn github(state: &WorkerState, installation: u64) -> Result<GitHubClient, BoxError> {
    GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        installation,
        &state.http,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn held(note: &str) -> Hold {
        Hold {
            id: "h1".into(),
            stage: Stage::Saving,
            by_name: "Dana Ortiz".into(),
            note: note.into(),
            ..Hold::default()
        }
    }

    fn file(path: &str, status: &str, mode: &str) -> Changed {
        Changed {
            path: path.into(),
            status: status.into(),
            mode: mode.into(),
            content: "bmV3Cg==".into(),
        }
    }

    #[test]
    fn each_stage_has_its_step() {
        let mut h = held("");
        for (stage, want) in [
            (Stage::Stopping, Next::Settle),
            (Stage::Starting, Next::Start),
            (Stage::Held, Next::Watch),
            (Stage::Saving, Next::Save),
            (Stage::Back, Next::Drop),
        ] {
            h.stage = stage;
            assert_eq!(next(&h), want);
        }
        assert_eq!(next(&Hold::default()), Next::Drop, "nobody took it");
    }

    #[test]
    fn a_holder_who_left_or_only_reads_now_loses_the_machine() {
        for gone in [None, Some(Some("viewer")), Some(Some("reader"))] {
            assert!(only_reads(gone), "{gone:?}");
        }
        for stays in [Some(None), Some(Some("member")), Some(Some("custom:r1"))] {
            assert!(!only_reads(stays), "{stays:?}");
        }
    }

    #[test]
    fn the_changes_become_one_commit_of_theirs() {
        let c = Changes {
            files: vec![file("src/a.ts", "M", "100644"), file("old.ts", "D", "")],
            ..Changes::default()
        };
        let got = commit_of(&held("Use the helper\nand more"), &c).unwrap();
        assert_eq!(got.message, "Use the helper");
        assert_eq!(got.files[0].content_b64.as_deref(), Some("bmV3Cg=="));
        assert!(got.files[1].deleted());
        let got = commit_of(&held(""), &c).unwrap();
        assert!(got.message.contains("Dana Ortiz"), "{}", got.message);
    }

    #[test]
    fn what_cannot_be_saved_is_said_and_never_cut() {
        let link = Changes {
            files: vec![file("x", "A", "120000")],
            ..Changes::default()
        };
        assert!(commit_of(&held(""), &link).unwrap_err().contains("`x`"));
        let large = Changes {
            too_large: true,
            ..Changes::default()
        };
        assert!(commit_of(&held(""), &large).is_err());
    }
}
