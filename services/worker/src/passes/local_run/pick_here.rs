//! Which repository a ticket's work is in, when the plan is written on a
//! person's machine.
//!
//! A ticket that names no repository, and that code can't settle, used to be
//! put to a model here. The planner on the machine reads the person's clones,
//! so it settles it: [`pick`] offers the plan in the likeliest repository the
//! machine is ready for, [`note`] gives the planner what the model here would
//! have been given, and the planner names another repository with one line
//! before its files ([`SAYS`]), read by [`settled`] when the plan comes back.
//! A run the cloud plans after all chooses here, as before.

use common::local_runs::api::plan_here::PLAN_ROUND;
use common::local_runs::store::Tables;
use tracing::{info, warn};

use super::plan_here::{self, Draft};
use super::tables;
use crate::clients::github::GitHubClient;
use crate::models::TicketMessage;
use crate::passes::triage::{self, RepoFacts};
use crate::WorkerState;

/// The line a plan starts with when its work is in another repository.
pub(crate) const SAYS: &str = "WORK_REPO:";

/// The most repositories the machine is asked about.
const ASKED: usize = 10;

/// The choice left to the planner, kept with the plan round.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Open {
    /// Where the plan was offered; empty once it is settled for good.
    repo: String,
    text: String,
}

fn key(team: &str, run: &str) -> String {
    Tables::blob_key(team, run, PLAN_ROUND, "repo_choice")
}

async fn open(state: &WorkerState, team: &str, run: &str) -> Option<Open> {
    tables(state)
        .blob::<Open>(&key(team, run))
        .await
        .ok()
        .flatten()
        .filter(|o| !o.repo.is_empty())
}

async fn close(state: &WorkerState, team: &str, run: &str) {
    let done = Open::default();
    if let Err(e) = tables(state).put_blob(&key(team, run), &done).await {
        warn!(run, error = %e, "Local runs: the repository choice wasn't closed");
    }
}

/// The repositories, likeliest first: the most of the ticket's identifiers
/// in its code, then the most of its words in the repository's name, then
/// the team's own order.
fn ranked(repos: &[String], scores: &[(String, usize, usize)], ticket: &str) -> Vec<String> {
    let words: Vec<String> = ticket
        .to_ascii_lowercase()
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|w| w.len() > 2)
        .map(str::to_string)
        .collect();
    let named = |r: &str| {
        let name = r.rsplit('/').next().unwrap_or(r).to_ascii_lowercase();
        name.split(['-', '_', '.'])
            .filter(|p| words.iter().any(|w| w == p))
            .count()
    };
    let mut out = repos.to_vec();
    out.sort_by_key(|r| {
        let (terms, files) = scores
            .iter()
            .find(|(x, _, _)| x == r)
            .map_or((0, 0), |(_, t, f)| (*t, *f));
        std::cmp::Reverse((terms, named(r), files))
    });
    out
}

/// The repository to plan in, with why, when the plan goes to a person's
/// machine; `None` when it doesn't, and the choice is made here.
pub(crate) async fn pick(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    repos: &[String],
    disabled: &[String],
    github: &GitHubClient,
) -> Option<(String, String)> {
    let mut ready = Vec::new();
    for r in repos.iter().take(ASKED) {
        let mut m = msg.clone();
        let (owner, name) = r.split_once('/').unwrap_or_default();
        m.repo_owner = owner.to_string();
        m.repo_name = name.to_string();
        if plan_here::goes_to_machine(state, &m, run_id, github).await {
            ready.push(r.clone());
        }
    }
    if ready.is_empty() {
        return None;
    }
    let facts: RepoFacts = triage::repo_facts(state, msg, repos, disabled, github).await;
    if facts.picked.is_some() {
        return facts.picked;
    }
    let ticket = format!("{} {}", msg.title, msg.body);
    let repo = ranked(&ready, &facts.scores, &ticket).into_iter().next()?;
    let kept = Open {
        repo: repo.clone(),
        text: facts.for_planner(),
    };
    if let Err(e) = tables(state)
        .put_blob(&key(&msg.team_id, run_id), &kept)
        .await
    {
        warn!(run_id, error = %e, "Local runs: the repository choice wasn't kept; it is made here");
        return None;
    }
    info!(run_id, repo = %repo, "Local runs: the planner on the machine settles the repository");
    crate::passes::add_progress_note(
        state,
        &msg.team_id,
        run_id,
        &format!(
            "The ticket names no repository: planning starts in {repo}, and the planner on the \
             machine moves it if the work belongs in another"
        ),
    )
    .await;
    Some((
        repo,
        "the ticket names no repository, and the planner looked there.".to_string(),
    ))
}

/// What the planner on the machine is told; empty when the repository was
/// settled before the plan.
pub(crate) async fn note(state: &WorkerState, msg: &TicketMessage, run_id: &str) -> String {
    let Some(o) = open(state, &msg.team_id, run_id).await else {
        return String::new();
    };
    format!(
        "\n\n## Which repository\n\
         The ticket doesn't say which repository its work is in. This plan starts in {}, the \
         likeliest one; nobody has checked it. Decide it first, from the code: a repository's role \
         and the team's instructions count for more than its description.\n\
         - It belongs here: plan it, and say nothing about it.\n\
         - It belongs in another repository you can read in this folder: write `{SAYS} owner/name` \
         on a line of its own before the first file, and plan it for that repository.\n\
         - It belongs in one you can't read here, or one that isn't turned on: answer with only \
         that line.\n\n{}\n",
        o.repo, o.text
    )
}

/// The repository a plan says its work is in: the line before its first
/// file.
fn said(plan: &str) -> Option<String> {
    let before = plan.split("```").next().unwrap_or("");
    let line = before
        .lines()
        .find_map(|l| l.trim().trim_matches(['`', '*']).strip_prefix(SAYS))?;
    let repo = line.trim().trim_matches(['`', '*', '.', ' ']);
    let (owner, name) = repo.split_once('/')?;
    let plain = |s: &str| {
        !s.is_empty()
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
    };
    (plain(owner) && plain(name)).then(|| repo.to_string())
}

/// What became of a choice left to the planner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Settled {
    /// Nothing was left open, or the plan stays where it is.
    Stays,
    /// The work is in this repository. `planned` when the plan is written
    /// for it; otherwise only its name came back, and it is planned there
    /// from the start.
    Moves { repo: String, planned: bool },
    /// The cloud plans the run after all: the choice is made here.
    ChooseHere,
}

/// Reads the planner's answer about the repository, when it was left one.
pub(crate) async fn settled(state: &WorkerState, msg: &TicketMessage, run_id: &str) -> Settled {
    let on = msg.plan_on.as_deref().unwrap_or("");
    let cloud = on.starts_with(plan_here::CLOUD_AFTER);
    if run_id.is_empty() || !(cloud || on == plan_here::DRAFT) {
        return Settled::Stays;
    }
    let Some(o) = open(state, &msg.team_id, run_id).await else {
        return Settled::Stays;
    };
    if cloud {
        // Once: later steps of the run keep what is chosen now.
        close(state, &msg.team_id, run_id).await;
        return Settled::ChooseHere;
    }
    let plan = Tables::blob_key(&msg.team_id, run_id, PLAN_ROUND, "plan");
    let text = match tables(state).blob::<Draft>(&plan).await {
        Ok(Some(d)) => d.text,
        _ => return Settled::Stays,
    };
    match said(&text) {
        Some(repo) if !repo.eq_ignore_ascii_case(&o.repo) => Settled::Moves {
            repo,
            planned: text.contains("```"),
        },
        _ => Settled::Stays,
    }
}

/// The ticket planned from the start in `repo`, where the planner said the
/// work is: the choice is made, so the next plan isn't asked it again.
pub(crate) async fn plan_there(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
) -> Option<TicketMessage> {
    close(state, &msg.team_id, run_id).await;
    plan_here::start_over(state, msg, run_id).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_likeliest_repository_comes_first() {
        let repos: Vec<String> = ["fernway/api", "fernway/shop", "fernway/jobs"]
            .map(String::from)
            .to_vec();
        let none = ranked(&repos, &[], "Show the note");
        assert_eq!(none, repos, "the team's own order");
        let named = ranked(&repos, &[], "The shop's cart page is slow");
        assert_eq!(named[0], "fernway/shop");
        let scores = vec![("fernway/jobs".to_string(), 1, 4)];
        let found = ranked(&repos, &scores, "The shop's cart page is slow");
        assert_eq!(found[0], "fernway/jobs");
    }

    #[test]
    fn a_plan_names_another_repository_before_its_files() {
        assert_eq!(
            said("WORK_REPO: fernway/api\n\n```tasks.md\n- x\n```").as_deref(),
            Some("fernway/api")
        );
        assert_eq!(
            said("`WORK_REPO: fernway/api`").as_deref(),
            Some("fernway/api")
        );
        // Inside a file it is text, and only a repository's name counts.
        assert_eq!(said("```design.md\nWORK_REPO: fernway/api\n```"), None);
        for odd in ["WORK_REPO: here", "WORK_REPO: a/b/c", "WORK_REPO: a/b; rm"] {
            assert_eq!(said(odd), None, "{odd}");
        }
    }
}
