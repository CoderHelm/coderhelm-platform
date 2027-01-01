//! A fix round that goes to the cloud goes on from the work its machine sent.
//!
//! The cloud writes a fix on a branch of its own beside the pull request's
//! (`run_round::wip_branch`). The machine's work is put there first, on top
//! of the pull request as it is now, and the round is told the branch. When
//! the two clash, or an unfinished round of the cloud has that branch, the
//! work goes on a branch of its own instead, and the run says which. The copy
//! CoderHelm keeps stays until it is known where the work is
//! (`common::local_runs::sent`): on the pull request, or on a branch the run
//! names. Work that newer work took the place of gets such a branch at the
//! next step of the cloud ([`others_aside`]). A round's branch goes only in
//! `round`, which asks [`before_it_goes`] first.

use aws_sdk_dynamodb::types::AttributeValue;
use common::local_runs::api::machines::{Executor, LocalState};
use common::local_runs::api::run::RoundKind;
use common::local_runs::sent;
use common::local_runs::store::{RunRecord, Tables};
use common::local_runs::LandMessage;
use common::run_round;
use tracing::warn;

use super::land;
use super::s;
use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// The commit made of it, before that is put on any branch, and which work it
/// is of: a try that stopped halfway goes on with it.
const WORK_AT: &str = "local_work_at";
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
        let now = t.run_local(team, run_id).await?;
        let on = now.map(|now| now.kept.put_for(rec.round).to_string());
        return Ok(on.unwrap_or_default());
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
    if !put.aside.is_empty() {
        let ends = with_its_round(rec, key);
        t.work_ends(team, &rec.run_id, &ends, &put.aside).await?;
    }
    let sets = sent::went(rec, key, &put.on);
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
    /// It can't be put anywhere, and CoderHelm keeps it.
    kept: bool,
    /// What CoderHelm had of it isn't there.
    missing: bool,
    said: Vec<String>,
}

impl Put {
    fn stays(why: &str) -> Put {
        Put {
            said: vec![format!(
                "The machine's work isn't carried over: {why}. CoderHelm keeps it."
            )],
            kept: true,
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
    let Some(mut acc) = t.blob::<land::Accepted>(key).await? else {
        let gone = Put::gone("CoderHelm doesn't have it any more");
        return Ok(Put {
            missing: true,
            ..gone
        });
    };
    land::in_own_words(state, team, run_id, &mut acc).await;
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
            let made = land::Built {
                sha: sha.clone(),
                base: acc.base_sha.clone(),
                ..Default::default()
            };
            let mut sets = vec![(WORK_AT, s(&format!("{of}{sha} {left}")))];
            sets.extend(land::own_commit(t, (team, run_id), key, &acc.repo, &made).await?);
            t.set_run(team, run_id, &sets).await?;
            (sha, left)
        }
    };
    let theirs = super::theirs::mark(t, (team, run_id), &acc.person_id).await?;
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
            match land::put_on_branch(&github, &theirs, on, &sha, land::Earlier::Nothing, &paths)
                .await
            {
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
    let aside = aside(
        &github,
        &theirs,
        (owner, name, &branch),
        its_round(rec, key),
        &sha,
    )
    .await?;
    said.push(format!(
        "The machine's work of this round is on `{aside}`, because {why}. The cloud's round doesn't start from it."
    ));
    Ok(Put {
        aside,
        said,
        ..Default::default()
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
    _theirs: &super::theirs::Marked,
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
    let sets = sent::lands_from(wip, key);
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
        let key = rec.checkpoint.as_str();
        if key.is_empty() || rec.kept.to_land(wip) != Some(key) {
            return Ok(());
        }
        t.set_run(team, run_id, &sent::went(&rec, key, "")).await
    };
    let taken: Result<(), String> = taken.await;
    if let Err(e) = taken {
        warn!(run_id, error = %e, "Local runs: that the cloud took a machine's work wasn't kept");
    }
}

type Pr<'a> = crate::passes::round::Pr<'a>;

/// The run as it is now.
async fn read(pr: &Pr<'_>) -> Result<(Tables, Option<RunRecord>), String> {
    let t = super::tables(pr.state);
    let rec = t.run_local(pr.run.0, pr.run.1).await?;
    Ok((t, rec))
}

/// Whether `wip` has work of a machine that isn't in `has`, the work that
/// comes on it now (by its keys).
pub(crate) async fn is_in_the_way(pr: &Pr<'_>, wip: &str, has: &[&str]) -> Result<bool, String> {
    let (_, rec) = read(pr).await?;
    let on = rec.as_ref().and_then(|rec| rec.kept.on(wip));
    Ok(on.is_some_and(|key| !has.contains(&key)))
}

/// The round's work branch `wip` is about to be deleted. What a machine sent
/// that is on it gets a branch of its own, and the run names it. When GitHub
/// doesn't make one, in three tries, the work is still kept as it was sent:
/// then what the cloud wrote on `wip` goes with it, and the last commit of
/// `wip` is returned, empty when it couldn't be read.
/// `Err`: that isn't so, and `wip` has to stay.
pub(crate) async fn before_it_goes(pr: &Pr<'_>, wip: &str) -> Result<Option<String>, String> {
    let none = Ok(None);
    let (t, Some(rec)) = read(pr).await? else {
        return none;
    };
    let Some(key) = rec.kept.on(wip).filter(|k| !rec.kept.is_named(k)) else {
        return none;
    };
    let mut put = put_aside(pr, &t, &rec, wip, key).await;
    for secs in land::TRY_AGAIN_SECS {
        if put.is_ok() {
            return none;
        }
        tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
        put = put_aside(pr, &t, &rec, wip, key).await;
    }
    let Err(e) = put else {
        return none;
    };
    warn!(run_id = pr.run.1, error = %e, "Local runs: a machine's work wasn't put aside");
    match t.blob::<land::Accepted>(key).await? {
        Some(_) => {
            let last = pr.github.get_ref(pr.owner, pr.repo, wip).await;
            Ok(Some(last.unwrap_or_default()))
        }
        None => Err(e),
    }
}

async fn put_aside(
    pr: &Pr<'_>,
    t: &Tables,
    rec: &RunRecord,
    wip: &str,
    key: &str,
) -> Result<(), String> {
    let (team, run_id) = pr.run;
    let there = pr.github.ref_exists(pr.owner, pr.repo, wip).await;
    if !there.map_err(|e| e.to_string())? {
        // Somebody deleted it: CoderHelm has the work as it was sent.
        return Ok(());
    }
    let head = pr.github.get_ref(pr.owner, pr.repo, wip).await;
    let head = head.map_err(|e| e.to_string())?;
    let on = (pr.owner, pr.repo, pr.branch);
    // Its own person, or the run's when it can't be read any more.
    let sent = t.blob::<land::Accepted>(key).await?;
    let person = sent.map(|a| a.person_id).filter(|p| !p.trim().is_empty());
    let person = person.unwrap_or_else(|| rec.person.clone());
    let theirs = match person.trim() {
        "" => super::theirs::mark_unnamed(t, pr.run).await?,
        person => super::theirs::mark(t, pr.run, person).await?,
    };
    let kept = aside(pr.github, &theirs, on, its_round(rec, key), &head).await?;
    t.work_ends(team, run_id, &with_its_round(rec, key), &kept)
        .await?;
    let line = format!(
        "The machine's work of an unfinished round is on `{kept}` now. What comes on the pull request next doesn't have it."
    );
    crate::passes::add_progress_note(pr.state, team, run_id, &line).await;
    Ok(())
}

/// `wip` is gone. Work that was on it and got no branch is the next round's to
/// go on from, or gets a branch later ([`others_aside`]). `last`: what
/// [`before_it_goes`] said of the commit that `wip` ended at.
pub(crate) async fn it_went(pr: &Pr<'_>, wip: &str, last: Option<&str>) -> Result<(), String> {
    let (t, Some(rec)) = read(pr).await? else {
        return Ok(());
    };
    let (team, run_id) = pr.run;
    t.set_run(team, run_id, &sent::left(&rec, wip)).await?;
    if rec.kept.on(wip).is_some_and(|k| !rec.kept.is_named(k)) {
        let mut line = "The machine's work of an unfinished round isn't on a branch yet. CoderHelm keeps it for the next round.".to_string();
        if let Some(last) = last {
            let went = format!(" Anything the cloud wrote after it went with the branch `{wip}`");
            line.push_str(&went);
            line.push_str(&match last {
                "" => ".".to_string(),
                last => format!(", whose last commit was `{last}`."),
            });
        }
        crate::passes::add_progress_note(pr.state, team, run_id, &line).await;
    }
    Ok(())
}

/// Work of the run that nobody has or waits for, and that is on no branch,
/// gets one of its own: what newer work took the place of. `has`: the work
/// that lands now. What can't be put now is tried again at the next step.
pub(crate) async fn others_aside(pr: &Pr<'_>, has: &[&str]) {
    beside_the_run(pr.state, pr.run, has, false).await;
}

/// No step of the cloud comes after this: a person ended the run, or its pull
/// request is closed (`closed`). Then nobody goes on from the last work either,
/// and it gets a branch too. After a Cancel it waits for a Retry, and the run
/// says that it is kept.
pub(super) async fn run_ended(state: &WorkerState, team: &str, run_id: &str, closed: bool) {
    beside_the_run(state, (team, run_id), &[], closed).await;
    let kept = async {
        let t = super::tables(state);
        let Some(rec) = t.run_local(team, run_id).await? else {
            return Ok(false);
        };
        let open = rec.kept.open().contains(&rec.checkpoint);
        let theirs = rec.state == Some(LocalState::TakenOver);
        Ok(open && !theirs && !is_held(&rec))
    };
    let kept: Result<bool, String> = kept.await;
    if kept.unwrap_or_else(|e| {
        warn!(run_id, error = %e, "Local runs: what an ended run keeps couldn't be read");
        false
    }) {
        let line =
            "CoderHelm keeps the unfinished work that the machine sent. It is not on a branch.";
        let once = "local_kept_said";
        crate::passes::add_progress_note_once(state, team, run_id, once, line).await;
    }
}

/// Whether a machine has a round of the run now.
fn is_held(rec: &RunRecord) -> bool {
    !rec.lease.holder.is_empty() && rec.lease.until >= super::now()
}

/// `over`: nobody goes on from the last work.
async fn beside_the_run(
    state: &WorkerState,
    (team, run_id): (&str, &str),
    has: &[&str],
    over: bool,
) {
    let all = async {
        let t = super::tables(state);
        let Some(rec) = t.run_local(team, run_id).await? else {
            return Ok(());
        };
        if rec.state == Some(LocalState::TakenOver) {
            return Ok(());
        }
        let landing = rec.landing.as_ref().map(|l| l.upload_key.as_str());
        let branch = land::read_text(state, team, run_id, "local_pr_branch").await?;
        let wip = run_round::wip_branch(&branch);
        let over = over && !is_held(&rec);
        for key in rec.kept.open() {
            let key = key.as_str();
            let used = key == rec.checkpoint && !over
                || Some(key) == landing
                || has.iter().any(|h| rec.work_in(h).contains(&key))
                || rec.kept.on(&wip) == Some(key)
                || !rec.lease.holder.is_empty() && key == rec.goes_on_from;
            if used {
                continue;
            }
            let why = match key == rec.checkpoint {
                true => "the pull request is closed",
                false => "newer work took its place",
            };
            // One that can't be put now keeps no other from its branch.
            if let Err(e) = one_aside(state, &t, team, &rec, key, why).await {
                warn!(run_id, key, error = %e, "Local runs: earlier work of a machine waits for a branch");
            }
        }
        Ok(())
    };
    let most = std::time::Duration::from_secs(PUT_SECS);
    let all: Result<Result<(), String>, _> = tokio::time::timeout(most, all).await;
    match all {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            warn!(run_id, error = %e, "Local runs: earlier work of a machine waits for a branch")
        }
        Err(_) => warn!(
            run_id,
            "Local runs: earlier work of a machine took too long to put"
        ),
    }
}

async fn one_aside(
    state: &WorkerState,
    t: &Tables,
    team: &str,
    rec: &RunRecord,
    key: &str,
    why: &str,
) -> Result<(), String> {
    let run_id = rec.run_id.as_str();
    let put = put(state, t, team, rec, key, Some(why)).await?;
    if put.missing {
        let line = format!(
            "CoderHelm doesn't have the machine's work of round {} any more, so it is on no branch.",
            its_round(rec, key)
        );
        crate::passes::add_progress_note(state, team, run_id, &line).await;
    }
    if !put.aside.is_empty() {
        for line in &put.said {
            crate::passes::add_progress_note(state, team, run_id, line).await;
        }
    }
    if put.kept {
        return Ok(());
    }
    let ends = with_its_round(rec, key);
    t.work_ends(team, run_id, &ends, &put.aside).await
}

/// The round that sent the work at `key`.
fn its_round(rec: &RunRecord, key: &str) -> u32 {
    sent::round_of(key).unwrap_or(rec.round)
}

/// `key`, and the open work that is in it.
fn with_its_round<'a>(rec: &'a RunRecord, key: &'a str) -> Vec<&'a str> {
    let mut all = rec.work_in(key);
    all.retain(|k| *k != key);
    all.push(key);
    all
}

/// The round on `wip` is on the pull request. What a machine sent is over when
/// it is known where that is: it was on `wip`, or it stays on a branch the run
/// names. Any other work stays the run's, for the round after this one, and so
/// does work somebody still has or waits for.
pub(crate) async fn landed(pr: &Pr<'_>, wip: &str) {
    let (team, run_id) = pr.run;
    let over = async {
        let (t, Some(rec)) = read(pr).await? else {
            return Ok(());
        };
        let here = rec.kept.on(wip);
        if let Some(here) = here {
            let ends = with_its_round(&rec, here);
            t.work_ends(team, run_id, &ends, pr.branch).await?;
        }
        let key = rec.checkpoint.as_str();
        if key.is_empty()
            || !(here == Some(key) || rec.kept.is_named(key))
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

/// What the run goes on from once the landing `m` is over, as it is now.
pub(super) async fn after_landing(t: &Tables, m: &LandMessage) -> Result<sent::Sets, String> {
    let rec = t.run_local(&m.team_id, &m.run_id).await?;
    let rec = rec.ok_or("the run is gone")?;
    Ok(sent::after_landing(&rec, &m.upload_key))
}

/// The landing `m` is over: its work, and what is in it, is on its branch.
pub(super) async fn is_in(t: &Tables, m: &LandMessage) {
    let ends = async {
        let Some(rec) = t.run_local(&m.team_id, &m.run_id).await? else {
            return Ok(());
        };
        let ends = rec.work_in(&m.upload_key);
        t.work_ends(&m.team_id, &m.run_id, &ends, "").await
    };
    let ends: Result<(), String> = ends.await;
    if let Err(e) = ends {
        warn!(run_id = %m.run_id, error = %e, "Local runs: work that landed stays open");
    }
}

/// The landing `m` failed: whenever it moves, the cloud goes on from its work.
/// A settled conflict is no such work, and what the run had stays.
pub(super) async fn didnt_land(t: &Tables, m: &LandMessage, taken: &RunRecord) {
    let now = t.run_local(&m.team_id, &m.run_id).await;
    let rec = now.ok().flatten().unwrap_or_else(|| taken.clone());
    let failed = common::local_runs::store::state_str(LocalState::CheckFailed);
    let mut sets = vec![("local_state", s(failed))];
    if sent::goes_on(rec.kind) {
        sets.push(sent::sent_now(super::now()));
        sets.extend(sent::goes_on_from(&rec, &m.upload_key));
    }
    if let Err(e) = t.set_run(&m.team_id, &m.run_id, &sets).await {
        warn!(run_id = %m.run_id, error = %e, "Local runs: that the round didn't land wasn't kept");
    }
}

/// The work at `key` is on `branch`, where it stays.
pub(super) async fn stays_on(t: &Tables, team: &str, run_id: &str, branch: &str, key: &str) {
    let on = async {
        let rec = t.run_local(team, run_id).await?.unwrap_or_default();
        let ends = with_its_round(&rec, key);
        t.work_ends(team, run_id, &ends, branch).await
    };
    let on: Result<(), String> = on.await;
    if let Err(e) = on {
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
    let kept = sent::Kept::from_item(item);
    kept.on(branch).is_some() && kept.to_land(branch).is_none()
}
