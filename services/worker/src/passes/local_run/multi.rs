//! A run across several repositories, on the assignee's machine.
//!
//! The hand-off after a plan that groups its tasks under more than one
//! repository ([`at_plan`]) sends the run to the assignee's machine when
//! one machine is ready now for every one of those repositories (picked
//! there, its clone ready, the person's GitHub access reads it:
//! `route::decide_parts`). The round's brief names the first repository as
//! its own and the others as `parts`: the machine makes one copy each,
//! plans nothing again, codes in all of them, and uploads each part before
//! its own. The landing (`super::land`) writes each repository's commits
//! on that repository's branch after CoderHelm's own checks, keeps each
//! repository's checkpoint, and the cloud's multi-repository step goes on
//! from them: it opens one pull request per repository, as for a run coded
//! in the cloud.
//!
//! When the machine isn't ready for one of the repositories, the run codes
//! in CoderHelm's cloud at once (it never waits for a machine), and the
//! run page names that repository and why (`route_repo`).

use common::local_runs::api::machines::{Executor, Moment, RouteReason, WhereWhy};
use common::local_runs::api::run::{Brief, RepoPart, RoundKind};
use common::local_runs::route::{Decision, Override};
use common::local_runs::store::Tables;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use super::hand_off::{
    limits, numbered_after, plan_scope, plan_tasks, record_cloud_only, record_why, HandOff, Only,
    FIRST_ROUND,
};
use super::{s, tables};
use crate::clients::github::GitHubClient;
use crate::models::TicketMessage;
use crate::passes::plan::PlanResult;
use crate::WorkerState;

/// One repository of the run as the hand-off offered it: where its work
/// lands.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub(crate) struct Landing {
    /// `owner/name`.
    pub repo: String,
    pub base_branch: String,
    /// The run's branch in that repository (the cloud's own, so its next
    /// step finds the work there).
    pub branch: String,
    /// Where that branch was then (`hand_off::OFFERED_HEAD`).
    #[serde(default)]
    pub head: String,
}

/// What the hand-off is given for each repository: `owner`, `name`, its
/// part of the plan's tasks, and its branch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Planned {
    pub owner: String,
    pub name: String,
    pub tasks: String,
    pub branch: String,
}

impl Planned {
    pub fn full(&self) -> String {
        format!("{}/{}", self.owner, self.name)
    }
}

/// Where each repository's work lands, kept beside the round's brief.
pub(crate) fn landings_key(team: &str, run: &str, round: u32) -> String {
    Tables::blob_key(team, run, round, "landings")
}

/// The run's repositories as the run page names them: "checkout and
/// payments", "a, b and c".
pub(crate) fn names(repos: &[String]) -> String {
    let short: Vec<&str> = repos
        .iter()
        .map(|r| r.rsplit('/').next().unwrap_or(r))
        .collect();
    match short.as_slice() {
        [] => String::new(),
        [one] => one.to_string(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}

/// Why the cloud codes a run the machine wasn't ready for, naming the
/// repository: "Priya's Mac isn't ready for payments: it isn't picked there".
pub(crate) fn blocked_words(person: &str, repo: &str, why: WhereWhy) -> String {
    let name = repo.rsplit('/').next().unwrap_or(repo);
    let what = match why {
        WhereWhy::RepoNotPicked => "it isn't picked there",
        WhereWhy::MachineNotReady => "its copy isn't ready there",
        WhereWhy::NoRepoAccess => "their GitHub access can't read it",
        WhereWhy::TeamCloudRepo => "the team runs it in the cloud",
        _ => "it can't run there now",
    };
    format!("{person}'s machine isn't ready for {name}: {what}")
}

/// The hand-off of a run across several repositories (see the module).
/// `Cloud` on anything that can't be read or written.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn at_plan(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    plan: &PlanResult,
    parts: &[Planned],
    only: Only,
) -> HandOff {
    let t = tables(state);
    let rec = match super::read_again!(t.run_local(&msg.team_id, run_id)) {
        Ok(Some(r)) if r.route_reason.is_some() && !only.moving => return HandOff::Cloud,
        Ok(r) => r.unwrap_or_default(),
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the run wasn't read; the cloud goes on");
            return HandOff::Cloud;
        }
    };
    if parts.len() < 2 {
        return HandOff::Cloud;
    }
    let repos: Vec<String> = parts.iter().map(Planned::full).collect();
    let _ = t
        .set_run(&msg.team_id, run_id, &[("run_repos", s(&repos.join(",")))])
        .await;
    if let Some(by) = msg
        .route_override
        .as_deref()
        .and_then(common::local_runs::route::assigned_by)
    {
        super::record_route(
            state,
            &msg.team_id,
            run_id,
            Executor::Cloud,
            RouteReason::AssignedByOther,
            None,
        )
        .await;
        record_why(&t, &msg.team_id, run_id, WhereWhy::AssignedByOther).await;
        if !by.is_empty() {
            let _ = t
                .set_run(&msg.team_id, run_id, &[("assigned_by", s(by))])
                .await;
        }
        return HandOff::Cloud;
    }
    // Work only the team's rows send to a machine, and work "Where work
    // runs" decides, picks one machine for one repository: across several
    // it codes in the cloud.
    if only.team_rows_only || super::team::decides(state, msg).await {
        record_cloud_only(state, &msg.team_id, run_id).await;
        return HandOff::Cloud;
    }
    let (mut assignee_id, _) = super::hand_off::assignee_of(msg);
    if assignee_id.is_empty() && !rec.route_assignee_account.is_empty() {
        if let Some(m) = t
            .member_of_jira_account(&msg.team_id, &rec.route_assignee_account)
            .await
        {
            assignee_id = m;
        }
    }
    let over = common::local_runs::route::run_override(
        &rec.route_choice,
        &rec.route_choice_by,
        msg.route_override.as_deref().unwrap_or(""),
        &assignee_id,
    );
    let (a, blocked) = super::assign_parts(
        state,
        github,
        &msg.team_id,
        &repos,
        &assignee_id,
        msg.assignee_link.as_deref(),
        over,
        over == Some(Override::Local),
    )
    .await;
    if let Some(m) = &a.member {
        let _ = t
            .set_run(&msg.team_id, run_id, &[("assignee_id", s(&m.user_id))])
            .await;
    }
    let mut d = a.decision.clone();
    let (Some(policy), Some(person)) = (a.policy.as_ref(), a.member.as_ref()) else {
        super::record_route(state, &msg.team_id, run_id, Executor::Cloud, d.reason, None).await;
        record_why(&t, &msg.team_id, run_id, d.why).await;
        return HandOff::Cloud;
    };
    if d.executor == Executor::Local {
        let waiting = a
            .works
            .iter()
            .filter(|w| w.person_id == person.user_id && w.state == "queued")
            .count() as u32;
        let free: u32 = super::machines_of(&a.devices, &a.works, &person.user_id)
            .iter()
            .map(|m| m.free_slots.saturating_sub(m.busy))
            .sum();
        let p = &policy.local_runs;
        if super::queue_spill(p.queue, p.queue_cap, waiting, free) {
            d = Decision::cloud(RouteReason::RoundCap, WhereWhy::TooManyWaiting);
        }
    }
    record_why(&t, &msg.team_id, run_id, d.why).await;
    if d.executor == Executor::Cloud {
        super::record_route(state, &msg.team_id, run_id, Executor::Cloud, d.reason, None).await;
        if !blocked.is_empty() {
            let _ = t
                .set_run(&msg.team_id, run_id, &[("route_repo", s(&blocked))])
                .await;
            crate::passes::add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!(
                    "{}; CoderHelm's cloud codes this run",
                    blocked_words(&super::person_label(person), &blocked, d.why)
                ),
            )
            .await;
        }
        return HandOff::Cloud;
    }
    match offer(state, msg, run_id, github, plan, parts, &d, policy, person).await {
        Ok(()) => HandOff::Local,
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the round across repositories couldn't be offered; the cloud goes on");
            if super::hand_off::others_work_there(state, &msg.team_id, run_id, &e).await {
                return HandOff::Cloud;
            }
            super::record_route(
                state,
                &msg.team_id,
                run_id,
                Executor::Cloud,
                RouteReason::RunnerNotReady,
                None,
            )
            .await;
            record_why(&t, &msg.team_id, run_id, WhereWhy::MachineNotReady).await;
            HandOff::Cloud
        }
    }
}

/// The run's message for one of its repositories.
pub(crate) fn for_repo(msg: &TicketMessage, owner: &str, name: &str, base: &str) -> TicketMessage {
    let mut m = msg.clone();
    m.repo_owner = owner.to_string();
    m.repo_name = name.to_string();
    m.base_branch = base.to_string();
    m
}

/// Writes the round across repositories and offers it.
#[allow(clippy::too_many_arguments)]
async fn offer(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    plan: &PlanResult,
    parts: &[Planned],
    d: &Decision,
    policy: &common::agent_policy::TeamPolicy,
    person: &super::Member,
) -> Result<(), String> {
    let t = tables(state);
    let mut landings: Vec<Landing> = Vec::new();
    let mut made: Vec<RepoPart> = Vec::new();
    for p in parts {
        let base_branch = github
            .get_default_branch(&p.owner, &p.name)
            .await
            .unwrap_or_else(|_| "main".to_string());
        let base_sha = github
            .get_ref(&p.owner, &p.name, &base_branch)
            .await
            .map_err(|e| format!("{}'s base branch wasn't read ({e})", p.full()))?;
        let head = github
            .own_head(&p.owner, &p.name, &p.branch, &base_sha)
            .await
            .map_err(|e| format!("In {}, {e}", p.full()))?;
        let before: usize = made.iter().map(|p| p.plan.len()).sum();
        let tasks = numbered_after(plan_tasks(&p.tasks), before);
        let repo_msg = for_repo(msg, &p.owner, &p.name, &base_branch);
        let probe =
            crate::passes::dep_fix::probe_steps(github, &repo_msg, &base_sha, plan_scope(&tasks))
                .await;
        made.push(RepoPart {
            repo: p.full(),
            base_branch: base_branch.clone(),
            base_sha,
            scope: plan_scope(&tasks),
            plan: tasks,
            commands: probe.steps.iter().map(|s| s.cmd.clone()).collect(),
            recheck: super::machine_checks::of(&probe),
        });
        landings.push(Landing {
            repo: p.full(),
            base_branch,
            branch: p.branch.clone(),
            head,
        });
    }
    let own = made.remove(0);
    let first = &parts[0];
    let kind = if msg.answers.is_empty() {
        RoundKind::Initial
    } else {
        RoundKind::Answer
    };
    let own_msg = for_repo(msg, &first.owner, &first.name, &own.base_branch);
    let mut brief = Brief {
        run_id: run_id.to_string(),
        round: FIRST_ROUND,
        kind,
        ticket_key: msg.ticket_id.clone(),
        ticket_title: msg.title.clone(),
        ticket_body: msg.body.clone(),
        repo: own.repo.clone(),
        base_branch: own.base_branch.clone(),
        base_sha: own.base_sha.clone(),
        plan_summary: common::steer::plan_summary(
            &msg.answers,
            common::truncate_str(&plan.proposal, 4000),
        ),
        plan: own.plan.clone(),
        fix: None,
        answers: msg
            .answers
            .iter()
            .map(|a| common::local_runs::api::run::Answered {
                question: a.question.clone(),
                answer: a.answer.clone(),
            })
            .collect(),
        team_rules: super::fix_brief::team_rules(state, &own_msg).await,
        scope: own.scope.clone(),
        limits: limits(&policy.local_runs, own.commands.clone()),
        brain: Default::default(),
        my_db: None,
        plan_prompt: None,
        parts: made,
        recheck: own.recheck.clone(),
        check_only: None,
    };
    super::brain::fill(
        state,
        &t,
        &own_msg,
        run_id,
        &mut brief,
        &person.github_login,
        Some(&super::brain::PlanWords::of(plan)),
    )
    .await;
    t.put_blob(&landings_key(&msg.team_id, run_id, FIRST_ROUND), &landings)
        .await?;
    // The run's own message is the one kept for the cloud to go on from.
    super::hand_off::write_round(
        state, &t, msg, run_id, &brief, d, policy, person, kind, None, None,
    )
    .await?;
    let repos: Vec<String> = landings.iter().map(|l| l.repo.clone()).collect();
    let _ = t
        .set_run(
            &msg.team_id,
            run_id,
            &[
                ("local_branch", s(&landings[0].branch)),
                (super::hand_off::OFFERED_HEAD, s(&landings[0].head)),
                (common::run_state::TASKS_FIELD, s("")),
                (super::land::LEFT_ALONE, s("")),
                ("assignee_id", s(&person.user_id)),
                ("run_repos", s(&repos.join(","))),
            ],
        )
        .await;
    info!(run_id, person = %person.user_id, repos = repos.len(), "Local runs: the run across repositories waits for the assignee's machine");
    super::notice(
        state,
        &msg.team_id,
        &person.user_id,
        Moment::PlanReady,
        "plan_ready",
        &msg.ticket_id,
        run_id,
        FIRST_ROUND,
        0,
    )
    .await;
    crate::passes::add_progress_note(
        state,
        &msg.team_id,
        run_id,
        &format!(
            "Planned. {}'s machine writes the code for {} with their Claude account, one copy per repository; CoderHelm checks each again before anything is pushed and opens one pull request per repository.",
            super::person_label(person),
            names(&repos)
        ),
    )
    .await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_runs_repositories_are_named_by_their_short_names() {
        assert_eq!(names(&[]), "");
        assert_eq!(names(&["fernway/storefront".into()]), "storefront");
        assert_eq!(
            names(&["fernway/storefront".into(), "fernway/orders-api".into()]),
            "storefront and orders-api"
        );
        assert_eq!(
            names(&[
                "fernway/storefront".into(),
                "fernway/orders-api".into(),
                "fernway/ledger".into()
            ]),
            "storefront, orders-api and ledger"
        );
    }

    #[test]
    fn the_repository_the_machine_isnt_ready_for_is_named_with_why() {
        assert_eq!(
            blocked_words("Priya", "fernway/orders-api", WhereWhy::RepoNotPicked),
            "Priya's machine isn't ready for orders-api: it isn't picked there"
        );
        assert_eq!(
            blocked_words("Priya", "fernway/orders-api", WhereWhy::MachineNotReady),
            "Priya's machine isn't ready for orders-api: its copy isn't ready there"
        );
        assert_eq!(
            blocked_words("Priya", "fernway/orders-api", WhereWhy::NoRepoAccess),
            "Priya's machine isn't ready for orders-api: their GitHub access can't read it"
        );
    }

    #[test]
    fn each_repository_gets_the_runs_message_with_its_own_repository() {
        let m: TicketMessage = serde_json::from_value(serde_json::json!({
            "team_id": "TEAM#fernway", "installation_id": 1, "source": "jira",
            "ticket_id": "SHOP-77", "title": "t", "body": "b",
            "repo_owner": "fernway", "repo_name": "storefront", "issue_number": 0,
            "sender": "priya", "base_branch": "main"
        }))
        .unwrap();
        let r = for_repo(&m, "fernway", "orders-api", "trunk");
        assert_eq!(
            (
                r.repo_owner.as_str(),
                r.repo_name.as_str(),
                r.base_branch.as_str()
            ),
            ("fernway", "orders-api", "trunk")
        );
        assert_eq!(r.ticket_id, m.ticket_id);
    }
}
