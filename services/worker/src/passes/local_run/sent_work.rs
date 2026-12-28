//! A fix round that goes to the cloud goes on from the work its machine sent.
//!
//! The cloud writes a fix on a branch of its own beside the pull request's
//! (`run_round::wip_branch`). The machine's work is put there first, on top
//! of the pull request as it is now, and the round is told the branch. When
//! the two clash, or an unfinished round of the cloud has that branch, the
//! work goes on a branch of its own instead, and the run says which. The copy
//! CoderHelm keeps stays until it is known where the work is: on the pull
//! request, or on a branch the run names ([`landed`]). A branch that has a
//! machine's work is deleted or written over only by `round`, which asks
//! [`before_it_goes`] first.

use aws_sdk_dynamodb::types::AttributeValue;
use common::local_runs::api::machines::{Executor, LocalState};
use common::local_runs::api::run::RoundKind;
use common::local_runs::store::{RunRecord, Tables, WORK_WENT};
use common::run_round;
use tracing::warn;

use super::land;
use super::s;
use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// Where the round's work was put for the cloud: the round and the branch.
const WORK_ON: &str = "local_work_on";
/// The commit made of it, before that is put on any branch, and which work it
/// is of: a try that stopped halfway goes on with it.
const WORK_AT: &str = "local_work_at";
/// A round's work branch that has its finished work, and that work's key: it
/// was put there to land, which may have been refused.
const ON_WIP: &str = "local_work_on_wip";
/// The branch where a machine's work stays, and that work's key: one of its
/// own, the run's, or the pull request's.
const STAYS_ON: &str = "local_work_stays_on";
/// How long GitHub is tried, well under the mover's lease.
const PUT_SECS: u64 = 90;

/// Puts what the machine sent of `rec`'s round where the cloud goes on from
/// it. The branch the cloud's round works on, empty when it starts from the
/// pull request. `Err` when that couldn't be told, in several tries; nothing
/// is lost then.
async fn for_the_cloud(
    state: &WorkerState,
    t: &Tables,
    team: &str,
    rec: &RunRecord,
) -> Result<String, String> {
    let tries = async {
        let mut on = once(state, t, team, rec).await;
        for secs in land::TRY_AGAIN_SECS {
            if on.is_ok() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
            on = once(state, t, team, rec).await;
        }
        on
    };
    let most = std::time::Duration::from_secs(PUT_SECS);
    let on = tokio::time::timeout(most, tries).await;
    on.unwrap_or_else(|_| Err("it took too long".into()))
}

/// The same when GitHub, or what the run keeps, can't be reached: the round
/// goes without the work, and the run says so. The work stays the next round's
/// to go on from.
async fn or_without(
    state: &WorkerState,
    team: &str,
    rec: &RunRecord,
    on: Result<String, String>,
) -> String {
    let e = match on {
        Ok(on) => return on,
        Err(e) => e,
    };
    let run_id = rec.run_id.as_str();
    warn!(run_id, error = %e, "Local runs: a machine's work wasn't put for the cloud's round");
    let line = "The machine's work of this round couldn't be put on a branch, so the cloud's round starts without it. CoderHelm keeps it for the next round.";
    crate::passes::add_progress_note(state, team, run_id, line).await;
    String::new()
}

async fn once(
    state: &WorkerState,
    t: &Tables,
    team: &str,
    rec: &RunRecord,
) -> Result<String, String> {
    let run_id = rec.run_id.as_str();
    let Some(key) = rec.sent_work() else {
        // An earlier try of this very move put it there.
        let on = land::read_text(state, team, run_id, WORK_ON).await?;
        let mine = format!("{}:", rec.round);
        return Ok(on.strip_prefix(&mine).unwrap_or_default().to_string());
    };
    let put = put(state, t, team, rec, key, None).await?;
    was_put(state, t, team, rec, key, &put).await?;
    Ok(put.on)
}

/// Says on the run where the work at `key` was put.
async fn was_put(
    state: &WorkerState,
    t: &Tables,
    team: &str,
    rec: &RunRecord,
    key: &str,
    put: &Put,
) -> Result<(), String> {
    for line in &put.said {
        crate::passes::add_progress_note(state, team, &rec.run_id, line).await;
    }
    let mut sets = vec![
        (WORK_WENT, s(key)),
        (WORK_ON, s(&format!("{}:{}", rec.round, put.on))),
    ];
    if !put.aside.is_empty() {
        sets.push((STAYS_ON, s(&format!("{} {key}", put.aside))));
    }
    t.set_run(team, &rec.run_id, &sets).await
}

/// The cloud begins a round that is for something else than what the machine
/// worked on, and nobody goes on from that work any more: it gets a branch of
/// its own. Work that a round waits for, or a person has, is left alone.
async fn beside_another_round(
    state: &WorkerState,
    t: &Tables,
    team: &str,
    rec: &RunRecord,
) -> Result<(), String> {
    let run_id = rec.run_id.as_str();
    let Some(key) = rec.sent_work() else {
        return Ok(());
    };
    let waits = land::read_text(state, team, run_id, super::fix_route::NEXT_FIELD).await?;
    if rec.state == Some(LocalState::TakenOver)
        || !rec.lease.holder.is_empty()
        || !matches!(waits.as_str(), "" | "[]")
        || t.work(team, &rec.person, run_id).await?.is_some()
    {
        return Ok(());
    }
    let why = "its round is over and this one is for something else";
    let put = put(state, t, team, rec, key, Some(why)).await?;
    was_put(state, t, team, rec, key, &put).await
}

#[derive(Default)]
struct Put {
    /// The branch the cloud's round goes on from.
    on: String,
    /// The branch of its own it is on instead.
    aside: String,
    said: Vec<String>,
}

impl Put {
    fn stays(why: &str) -> Put {
        Put {
            said: vec![format!(
                "The machine's work isn't carried over: {why}. CoderHelm keeps it."
            )],
            ..Default::default()
        }
    }

    fn gone(why: &str) -> Put {
        Put {
            said: vec![format!(
                "The cloud's round starts without the machine's work: {why}."
            )],
            ..Default::default()
        }
    }
}

/// `beside`: why it goes on a branch of its own in any case.
async fn put(
    state: &WorkerState,
    t: &Tables,
    team: &str,
    rec: &RunRecord,
    key: &str,
    beside: Option<&str>,
) -> Result<Put, String> {
    let run_id = rec.run_id.as_str();
    let Some(acc) = t.blob::<land::Accepted>(key).await? else {
        return Ok(Put::gone("CoderHelm doesn't have it any more"));
    };
    let branch = land::read_text(state, team, run_id, "local_pr_branch").await?;
    if acc.commits.is_empty() {
        return Ok(Put::gone("nothing is in it"));
    }
    if branch.is_empty() {
        return Ok(Put::stays("the pull request's branch isn't known"));
    }
    let Some((owner, name)) = acc
        .repo
        .split_once('/')
        .filter(|_| !acc.base_sha.is_empty())
    else {
        return Ok(Put::stays("it doesn't say where it was made"));
    };
    let Some(person) = super::find_member(state, team, &acc.person_id).await? else {
        return Ok(Put::stays("its author left the team"));
    };
    if person.github_login.is_empty() {
        return Ok(Put::stays("its author has no linked GitHub login"));
    }
    if let Some(why) = acc
        .commits
        .iter()
        .find_map(|c| land::decode(&c.files).err())
    {
        return Ok(Put::stays(&why));
    }
    let github = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        acc.installation_id,
        &state.http,
    )
    .map_err(|e| e.to_string())?;
    let of = format!("{} {key} ", rec.sent_at);
    let before = land::read_text(state, team, run_id, WORK_AT).await?;
    let (sha, left) = match before.strip_prefix(&of).and_then(|b| b.split_once(' ')) {
        Some((sha, left)) => (sha.to_string(), left.to_string()),
        None => {
            let author = land::person_identity(&github, &person).await?;
            let committer = land::bot_identity(&github).await?;
            let made = land::rebuild_kept(
                &github,
                rec.kind,
                (owner, name, &branch),
                &acc.base_sha,
                &acc.commits,
                (&author, &committer),
            );
            let (sha, left) = match made.await {
                Ok(x) => x,
                Err(e) if e.starts_with(common::push_gate::outgoing::STOP_LEAD) => {
                    return Ok(Put::stays(&e))
                }
                Err(e) => return Err(e),
            };
            let at = [(WORK_AT, s(&format!("{of}{sha} {left}")))];
            t.set_run(team, run_id, &at).await?;
            (sha, left)
        }
    };
    let mut said: Vec<String> = Some(left).filter(|l| !l.is_empty()).into_iter().collect();
    let wip = run_round::wip_branch(&branch);
    let free = match beside {
        Some(_) => false,
        None => free(&github, (owner, name, &branch), &wip, &sha).await?,
    };
    let why = match free {
        false if beside.is_some() => beside.unwrap_or_default().into(),
        false => format!("`{wip}` has work of an unfinished round in the cloud"),
        true => {
            let paths = land::touched(&acc.commits);
            let on = (owner, name, wip.as_str());
            match land::put_on_branch(&github, on, &sha, land::Earlier::Nothing, &paths).await {
                Ok(_) => {
                    said.push(
                        "CoderHelm's cloud goes on from the work the machine sent of this round."
                            .into(),
                    );
                    return Ok(Put {
                        on: wip,
                        said,
                        ..Default::default()
                    });
                }
                Err(why) if land::clashed(&why) => {
                    "it changes the same lines as newer commits on the pull request".into()
                }
                Err(why) => return Err(why),
            }
        }
    };
    let aside = aside(&github, (owner, name, &branch), rec.round, &sha).await?;
    said.push(format!(
        "The machine's work of this round is on `{aside}`, because {why}. The cloud's round doesn't start from it."
    ));
    Ok(Put {
        on: String::new(),
        aside,
        said,
    })
}

/// Has `wip` at the pull request's head, unless it holds changes the pull
/// request lacks: those of the work `sha` itself, put there by an earlier
/// try, are no others.
async fn free(
    github: &GitHubClient,
    (owner, name, branch): (&str, &str, &str),
    wip: &str,
    sha: &str,
) -> Result<bool, String> {
    let text = |e: Box<dyn std::error::Error + Send + Sync>| e.to_string();
    let head = github.get_ref(owner, name, branch).await.map_err(text)?;
    if !github.ref_exists(owner, name, wip).await.map_err(text)? {
        let made = github.new_branch_at(owner, name, wip, &head).await;
        return match made.map_err(text)? {
            true => Ok(true),
            false => Err(format!("`{wip}` was made meanwhile")),
        };
    }
    let way = github.compare_status(owner, name, &head, wip).await;
    match way.map_err(text)?.as_str() {
        "identical" => Ok(true),
        "behind" => {
            let moved = github.move_forward(owner, name, wip, &head).await;
            match moved.map_err(text)? {
                true => Ok(true),
                false => Err(format!("`{wip}` moved meanwhile")),
            }
        }
        _ => {
            let has = github.compare_status(owner, name, sha, wip).await;
            Ok(matches!(has.map_err(text)?.as_str(), "identical" | "ahead"))
        }
    }
}

/// Puts `sha` on a new branch beside `branch`: never over one that is there.
async fn aside(
    github: &GitHubClient,
    (owner, name, branch): (&str, &str, &str),
    round: u32,
    sha: &str,
) -> Result<String, String> {
    let first = format!("{branch}-machine-{round}");
    let names = std::iter::once(first.clone()).chain((2..=9).map(|n| format!("{first}-{n}")));
    for on in names {
        match github.new_branch_at(owner, name, &on, sha).await {
            Ok(true) => return Ok(on),
            // An earlier try made it.
            Ok(false)
                if github
                    .get_ref(owner, name, &on)
                    .await
                    .is_ok_and(|at| at == sha) =>
            {
                return Ok(on)
            }
            Ok(false) => {}
            Err(e) => {
                warn!(branch = %on, error = %e, "Local runs: a machine's work wasn't put aside");
                return Err(format!("`{on}` wasn't created ({e})"));
            }
        }
    }
    Err(format!("no name was free beside `{first}`"))
}

/// [`for_the_cloud`], with the branch on the run's parked round when the
/// cloud's round starts from that. A comment's round finds the branch by its
/// name, and so does a fresh look at a red check. Nothing here stops the
/// round: what can't be done is said on the run.
pub(super) async fn before_the_cloud(state: &WorkerState, t: &Tables, team: &str, rec: &RunRecord) {
    let on = for_the_cloud(state, t, team, rec).await;
    let on = or_without(state, team, rec, on).await;
    if on.is_empty() || !matches!(rec.kind, RoundKind::ReviewFix | RoundKind::CiFix) {
        return;
    }
    let mut named = name_on_round(state, team, rec, &on).await;
    for secs in land::TRY_AGAIN_SECS {
        if named.is_ok() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
        named = name_on_round(state, team, rec, &on).await;
    }
    if let Err(e) = named {
        warn!(run_id = %rec.run_id, error = %e, "Local runs: the round's branch wasn't named");
        let line =
            format!("The cloud's round may start without the machine's work, which is on `{on}`.");
        crate::passes::add_progress_note(state, team, &rec.run_id, &line).await;
    }
}

async fn name_on_round(
    state: &WorkerState,
    team: &str,
    rec: &RunRecord,
    on: &str,
) -> Result<(), String> {
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(&rec.run_id))
        .update_expression("SET #round.wip_branch = :on")
        .condition_expression(
            "attribute_exists(#round) AND #round.#st = :parked AND #round.wip_branch IN (:none, :on)",
        )
        .expression_attribute_names("#round", run_round::FIELD)
        .expression_attribute_names("#st", "state")
        .expression_attribute_values(":on", s(on))
        .expression_attribute_values(":none", s(""))
        .expression_attribute_values(":parked", s(run_round::State::Pending.as_str()))
        .send()
        .await;
    match r {
        Ok(_) => Ok(()),
        Err(e) if common::run_fail::is_condition_failed(&e) => Ok(()),
        Err(e) => Err(aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string()),
    }
}

/// The same for a round the cloud begins now, from the message `again` with
/// the fix `now`: the branch with what a machine sent of that very round.
/// Work of another round is never this one's ([`beside_another_round`]).
pub(crate) async fn for_round(
    state: &WorkerState,
    (team, run_id): (&str, &str),
    again: &crate::models::WorkerMessage,
    now: (RoundKind, &str),
) -> String {
    let t = super::tables(state);
    let rec = match t.run_local(team, run_id).await {
        Ok(Some(rec)) if !rec.checkpoint.is_empty() => rec,
        Ok(_) => return String::new(),
        // Whether a machine sent anything isn't known either.
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the run wasn't read for a machine's work");
            return String::new();
        }
    };
    // An older record of a round the cloud took before: it has that work.
    if rec.sent_at == 0 && rec.executor == Executor::Cloud && rec.sent_work().is_some() {
        return String::new();
    }
    let on = match is_of(&t, team, &rec, again, now).await {
        Ok(false) => {
            if let Err(e) = beside_another_round(state, &t, team, &rec).await {
                warn!(run_id, error = %e, "Local runs: a machine's work stays kept beside this round");
            }
            return String::new();
        }
        Ok(true) => for_the_cloud(state, &t, team, &rec).await,
        // It stays the run's, for the round it is of.
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: which round a machine's work is of wasn't read");
            let line = "CoderHelm couldn't read whether a machine sent work for this round, so the cloud's round starts without it.";
            crate::passes::add_progress_note(state, team, run_id, line).await;
            return String::new();
        }
    };
    or_without(state, team, &rec, on).await
}

/// The finished work kept at `key` is on `wip`, where its round lands from.
pub(super) async fn on_wip(t: &Tables, team: &str, run_id: &str, wip: &str, key: &str) {
    let sets = [(ON_WIP, s(&format!("{wip} {key}")))];
    if let Err(e) = t.set_run(team, run_id, &sets).await {
        warn!(run_id, error = %e, "Local runs: that the work is on its branch wasn't kept");
    }
}

/// The cloud takes up what is on `wip`: when that is what a machine sent, no
/// later round goes on from it a second time. It stays kept, and on `wip`,
/// until that has landed.
pub(crate) async fn taken_up(state: &WorkerState, team: &str, run_id: &str, wip: &str) {
    let t = super::tables(state);
    let taken = async {
        let Some(rec) = t.run_local(team, run_id).await? else {
            return Ok(());
        };
        let on = land::read_text(state, team, run_id, ON_WIP).await?;
        if rec.checkpoint.is_empty() || on != format!("{wip} {}", rec.checkpoint) {
            return Ok(());
        }
        let went = [(WORK_WENT, s(&rec.checkpoint))];
        t.set_run(team, run_id, &went).await
    };
    let taken: Result<(), String> = taken.await;
    if let Err(e) = taken {
        warn!(run_id, error = %e, "Local runs: that the cloud took a machine's work wasn't kept");
    }
}

/// Where the run says that a machine's work is, in the cloud.
struct Where {
    /// The branch it was put on for a round ([`WORK_ON`]).
    put: String,
    /// The branch and the key of finished work that didn't land ([`ON_WIP`]).
    to_land: String,
    /// The branch where it stays, and its key ([`STAYS_ON`]).
    stays: String,
}

impl Where {
    async fn read(state: &WorkerState, (team, run): (&str, &str)) -> Result<Where, String> {
        let put = land::read_text(state, team, run, WORK_ON).await?;
        Ok(Where {
            put: put.split_once(':').map_or("", |(_, on)| on).to_string(),
            to_land: land::read_text(state, team, run, ON_WIP).await?,
            stays: land::read_text(state, team, run, STAYS_ON).await?,
        })
    }

    /// The key of the work on `wip`, empty when that isn't known; `None` when
    /// no work of a machine is there.
    fn on<'a>(&'a self, wip: &str, rec: &'a RunRecord) -> Option<&'a str> {
        match self.to_land.split_once(' ') {
            Some((on, key)) if on == wip => Some(key),
            // The run's work was replaced since, by newer work.
            _ if self.put == wip && rec.checkpoint != rec.work_went => Some(""),
            _ => (self.put == wip).then_some(rec.checkpoint.as_str()),
        }
    }

    /// Nothing is on `wip` any more.
    fn emptied(&self, wip: &str) -> Vec<(&'static str, AttributeValue)> {
        let mut sets = Vec::new();
        if self.put == wip {
            sets.push((WORK_ON, s("")));
        }
        if self
            .to_land
            .split_once(' ')
            .is_some_and(|(on, _)| on == wip)
        {
            sets.push((ON_WIP, s("")));
        }
        sets
    }
}

/// The round's work branch `wip` is about to be deleted or written over. What
/// a machine sent that is on it gets a branch of its own first, and the run
/// names it: which one, `None` when no such work is there. `but`: the work, by
/// its key, that a machine's finished round, which comes on `wip` now, has in
/// it.
pub(crate) async fn put_aside(
    pr: &crate::passes::round::Pr<'_>,
    wip: &str,
    but: &[&str],
) -> Result<Option<String>, String> {
    if wip.is_empty() || wip == pr.branch {
        return Ok(None);
    }
    let (state, (team, run_id)) = (pr.state, pr.run);
    let t = super::tables(state);
    let Some(rec) = t.run_local(team, run_id).await? else {
        return Ok(None);
    };
    let at = Where::read(state, pr.run).await?;
    let Some(key) = at.on(wip, &rec) else {
        return Ok(None);
    };
    let mut sets = at.emptied(wip);
    if !key.is_empty() && but.contains(&key) {
        t.set_run(team, run_id, &sets).await?;
        return Ok(None);
    }
    let there = pr.github.ref_exists(pr.owner, pr.repo, wip).await;
    if !there.map_err(|e| e.to_string())? {
        // Somebody deleted it: what CoderHelm still has is the next round's. A
        // landing says so itself once it is over ([`is_nowhere`]): it may be
        // tried again.
        if key == rec.checkpoint && !key.is_empty() && but.is_empty() {
            sets.push((WORK_WENT, s("")));
        }
        t.set_run(team, run_id, &sets).await?;
        return Ok(None);
    }
    let head = pr.github.get_ref(pr.owner, pr.repo, wip).await;
    let head = head.map_err(|e| e.to_string())?;
    let on = (pr.owner, pr.repo, pr.branch);
    let kept = aside(pr.github, on, rec.round, &head).await?;
    if !key.is_empty() {
        sets.push((STAYS_ON, s(&format!("{kept} {key}"))));
    }
    t.set_run(team, run_id, &sets).await?;
    let line = match but.is_empty() {
        true => format!("The machine's work of this round is on `{kept}` now: the cloud's round begins again without it."),
        false => format!("The machine's work of an earlier round is on `{kept}` now: this round doesn't have it."),
    };
    crate::passes::add_progress_note(state, team, run_id, &line).await;
    Ok(Some(kept))
}

/// [`put_aside`] for a branch that goes. When it can't be done and
/// CoderHelm still has the work as it was sent, that is the next round's to go
/// on from. `Err`: the work is only on `wip`, which has to stay.
pub(crate) async fn before_it_goes(
    pr: &crate::passes::round::Pr<'_>,
    wip: &str,
) -> Result<(), String> {
    let Err(e) = put_aside(pr, wip, &[]).await else {
        return Ok(());
    };
    let (state, (team, run_id)) = (pr.state, pr.run);
    warn!(run_id, error = %e, "Local runs: a machine's work wasn't put aside");
    let t = super::tables(state);
    let rec = t.run_local(team, run_id).await?;
    let at = Where::read(state, pr.run).await?;
    let has = |rec: &RunRecord| {
        let key = at.on(wip, rec).unwrap_or_default();
        !key.is_empty() && key == rec.checkpoint
    };
    if !rec.is_some_and(|rec| has(&rec)) {
        return Err(e);
    }
    let mut again = at.emptied(wip);
    again.push((WORK_WENT, s("")));
    t.set_run(team, run_id, &again).await?;
    let line = "The cloud's round begins again without the machine's work. CoderHelm keeps that work for the next round.";
    crate::passes::add_progress_note(state, team, run_id, line).await;
    Ok(())
}

/// The round on `wip` is on the pull request. What a machine sent is over when
/// it is known where that is: it was on `wip`, or it stays on a branch the run
/// names. Any other work stays the run's, for the round after this one, and so
/// does work somebody still has or waits for.
pub(crate) async fn landed(pr: &crate::passes::round::Pr<'_>, wip: &str) {
    let (state, (team, run_id)) = (pr.state, pr.run);
    let t = super::tables(state);
    let over = async {
        let Some(rec) = t.run_local(team, run_id).await? else {
            return Ok(());
        };
        let at = Where::read(state, pr.run).await?;
        let here = at.on(wip, &rec).unwrap_or_default();
        let mut sets = at.emptied(wip);
        if !here.is_empty() {
            sets.push((STAYS_ON, s(&format!("{} {here}", pr.branch))));
        }
        if !sets.is_empty() {
            t.set_run(team, run_id, &sets).await?;
        }
        let key = rec.checkpoint.as_str();
        if key.is_empty()
            || !(here == key || stays_there(&at.stays, key))
            || rec.landing.is_some()
            || rec.state == Some(LocalState::TakenOver)
            || t.work(team, &rec.person, run_id).await?.is_some()
        {
            return Ok(());
        }
        t.work_over(team, run_id, key).await.map(|_| ())
    };
    let over: Result<(), String> = over.await;
    if let Err(e) = over {
        warn!(run_id, error = %e, "Local runs: a machine's work stays kept after the round");
    }
}

fn stays_there(stays: &str, key: &str) -> bool {
    stays.split_once(' ').is_some_and(|(_, of)| of == key)
}

/// Whether the cloud took the work at `key` and the run doesn't say where it
/// is now: a round that lands from a machine doesn't end it then.
pub(super) async fn is_nowhere(
    state: &WorkerState,
    team: &str,
    rec: &RunRecord,
    key: &str,
) -> Result<bool, String> {
    if key.is_empty() || rec.work_went != key || rec.goes_on_from == key {
        return Ok(false);
    }
    let stays = land::read_text(state, team, &rec.run_id, STAYS_ON).await?;
    Ok(!stays_there(&stays, key))
}

/// The work at `key` is on `branch`, where it stays.
pub(super) async fn stays_on(t: &Tables, team: &str, run_id: &str, branch: &str, key: &str) {
    let sets = [(STAYS_ON, s(&format!("{branch} {key}")))];
    if let Err(e) = t.set_run(team, run_id, &sets).await {
        warn!(run_id, error = %e, "Local runs: where a machine's work stays wasn't kept");
    }
}

/// Whether the run's last round on a machine was for `again`. All resumes of
/// a run are the same message, so those are told apart by their fix.
async fn is_of(
    t: &Tables,
    team: &str,
    rec: &RunRecord,
    again: &crate::models::WorkerMessage,
    (kind, text): (RoundKind, &str),
) -> Result<bool, String> {
    let key = Tables::blob_key(team, &rec.run_id, rec.round, "parts");
    let Some(parts) = t.blob::<super::fix_route::Parts>(&key).await? else {
        return Ok(false);
    };
    let again_value = serde_json::to_value(again).map_err(|e| e.to_string())?;
    let resume = matches!(again, crate::models::WorkerMessage::Resume(_));
    Ok(parts.messages.iter().enumerate().any(|(i, m)| {
        let same = parts.sources.get(i);
        let same = same.is_some_and(|(k, src)| *k == kind && src.text == text);
        *m == again_value && (same || !resume)
    }))
}

/// Whether the work on `branch` is what a machine sent of an unfinished
/// round.
pub(crate) fn is_on(
    item: &std::collections::HashMap<String, AttributeValue>,
    branch: &str,
) -> bool {
    let on = item.get(WORK_ON).and_then(|v| v.as_s().ok());
    on.and_then(|on| on.split_once(':'))
        .is_some_and(|(_, on)| on == branch)
}
