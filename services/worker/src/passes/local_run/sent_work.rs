//! A fix round that goes to the cloud goes on from the work its machine sent.
//!
//! The cloud writes a fix on a branch of its own beside the pull request's
//! (`run_round::wip_branch`). The machine's work is put there first, on top
//! of the pull request as it is now, and the round is told the branch. When
//! the two clash, or an unfinished round of the cloud has that branch, the
//! work goes on a branch of its own instead, and the run says which. The copy
//! CoderHelm keeps stays until the round has landed.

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

/// Puts what the machine sent of `rec`'s round where the cloud goes on from
/// it. The branch the cloud's round works on, empty when it starts from the
/// pull request. `Err` when that can be tried again; nothing is lost then.
pub(super) async fn for_the_cloud(
    state: &WorkerState,
    t: &Tables,
    team: &str,
    rec: &RunRecord,
) -> Result<String, String> {
    let run_id = rec.run_id.as_str();
    let Some(key) = rec.sent_work(rec.kind) else {
        // An earlier try of this very move put it there.
        let on = land::read_text(state, team, run_id, WORK_ON).await?;
        let mine = format!("{}:", rec.round);
        return Ok(on.strip_prefix(&mine).unwrap_or_default().to_string());
    };
    let put = put(state, t, team, rec, key).await?;
    for line in &put.said {
        crate::passes::add_progress_note(state, team, run_id, line).await;
    }
    let sets = [
        (WORK_WENT, s(key)),
        (WORK_ON, s(&format!("{}:{}", rec.round, put.on))),
    ];
    t.set_run(team, run_id, &sets).await?;
    Ok(put.on)
}

#[derive(Default)]
struct Put {
    /// The branch the cloud's round goes on from.
    on: String,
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
}

async fn put(
    state: &WorkerState,
    t: &Tables,
    team: &str,
    rec: &RunRecord,
    key: &str,
) -> Result<Put, String> {
    let run_id = rec.run_id.as_str();
    let Some(acc) = t.blob::<land::Accepted>(key).await? else {
        return Ok(Put::default());
    };
    let branch = land::read_text(state, team, run_id, "local_pr_branch").await?;
    let Some((owner, name)) = acc.repo.split_once('/') else {
        return Ok(Put::default());
    };
    if acc.commits.is_empty() || acc.base_sha.is_empty() || branch.is_empty() {
        return Ok(Put::default());
    }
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
    let mut said: Vec<String> = Some(left).filter(|l| !l.is_empty()).into_iter().collect();
    let wip = run_round::wip_branch(&branch);
    let why = match free(&github, owner, name, &branch, &wip).await? {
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
                    return Ok(Put { on: wip, said });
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
        "The machine's work of this round is on `{aside}`, because {why}. CoderHelm's cloud begins from the pull request."
    ));
    Ok(Put {
        on: String::new(),
        said,
    })
}

/// Has `wip` at the pull request's head, unless it holds changes the pull
/// request lacks.
async fn free(
    github: &GitHubClient,
    owner: &str,
    name: &str,
    branch: &str,
    wip: &str,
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
        _ => Ok(false),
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
/// name, and so does a fresh look at a red check.
pub(super) async fn before_the_cloud(
    state: &WorkerState,
    t: &Tables,
    team: &str,
    rec: &RunRecord,
) -> Result<(), String> {
    let on = for_the_cloud(state, t, team, rec).await?;
    if on.is_empty() || !matches!(rec.kind, RoundKind::ReviewFix | RoundKind::CiFix) {
        return Ok(());
    }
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
        .expression_attribute_values(":on", s(&on))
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
/// Work of another round stays where it is kept.
pub(crate) async fn for_round(
    state: &WorkerState,
    (team, run_id): (&str, &str),
    again: &crate::models::WorkerMessage,
    now: (RoundKind, &str),
) -> String {
    let t = super::tables(state);
    let on = async {
        let Some(rec) = t.run_local(team, run_id).await? else {
            return Ok(String::new());
        };
        if rec.checkpoint.is_empty() || !is_of(&t, team, &rec, again, now).await? {
            return Ok(String::new());
        }
        for_the_cloud(state, &t, team, &rec).await
    };
    match on.await {
        Ok(on) => on,
        Err(e) => {
            let e: String = e;
            warn!(run_id, error = %e, "Local runs: a machine's work wasn't put for the cloud's round");
            let line = "The machine's work of this round couldn't be put on a branch. CoderHelm keeps it, and its cloud begins from the pull request.";
            crate::passes::add_progress_note(state, team, run_id, line).await;
            String::new()
        }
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
    item: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
    branch: &str,
) -> bool {
    let on = item.get(WORK_ON).and_then(|v| v.as_s().ok());
    on.and_then(|on| on.split_once(':'))
        .is_some_and(|(_, on)| on == branch)
}
