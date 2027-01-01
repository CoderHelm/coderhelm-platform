//! The plan on the assignee's own machine (`runner_api::plan_here`).
//!
//! Before the plan pass writes a plan, [`before_plan`] decides where it is
//! written, once per run:
//!
//! - the person's machine, when the run would go there at all
//!   (`route::decide`, the same rule as the coding hand-off) and the
//!   person's "Plan on this Mac too" is on, or they chose "Plan on: My Mac"
//!   for this run. The plan round is offered like any round
//!   (`hand_off::write_round`, kind `Plan`, round `PLAN_ROUND`), with the
//!   planner's own instructions, and this step ends;
//! - CoderHelm's cloud otherwise, with the reason on the run.
//!
//! The machine sends its plan back (`POST /api/runner/runs/{id}/plan`, kept
//! as the round's `plan` blob) and finishes the round; [`after_round`] then
//! goes on with the run from that plan (`plan_on = "draft"`): the plan
//! pass takes it as its first answer and runs the same checks it runs on any
//! plan, so it is kept and shown exactly as a plan written in the cloud.
//! When the machine is offline or busy past `PLAN_WAIT_SECS`, or stops,
//! the cloud plans it and the run says why.
//!
//! A ticket that names several of the team's repositories (`run_repos`,
//! noted when its repository is chosen) plans on the machine only when the
//! machine is ready for every one of them (`route::decide_parts`), as its
//! code will need; otherwise the cloud plans it and the run says which
//! repository the machine isn't ready for. The plan round reads each of the
//! person's clones beside the ticket's own (`runner::plan_space`).
//!
//! The coding hand-off after the plan decides on its own, as it always has
//! (`super::multi` for a plan across several repositories).

use common::local_runs::api::machines::{Executor, LocalState, RouteReason};
use common::local_runs::api::plan_here::{
    round_model, PlanOn, PlanPrompt, PlanReason, PlanReview, PlanReviewer, PLAN_ROUND,
    PLAN_WAIT_SECS,
};
use common::local_runs::api::run::{Brief, RoundKind};
use common::local_runs::given::PLAN_BRANCH;
use common::local_runs::route::{Decision, Override};
use common::local_runs::store::{RunRecord, Tables};
use tracing::{info, warn};

use super::{s, tables};
use crate::agent::provider::ModelProvider;
use crate::clients::github::GitHubClient;
use crate::models::TicketMessage;
use crate::passes::kept_work;
use crate::WorkerState;

/// `TicketMessage::plan_on` once this run's plan was written: later plans
/// in the same run are written in the cloud.
pub(crate) const PLANNED: &str = "planned";
/// `TicketMessage::plan_on` of the step that goes on from a machine's plan.
pub(crate) const DRAFT: &str = "draft";
/// The prefix of `TicketMessage::plan_on` for a step the cloud plans after
/// the machine didn't (`cloud:<reason>`).
pub(crate) const CLOUD_AFTER: &str = "cloud:";

/// The plan pass ended its step: the person's machine writes the plan.
#[derive(Debug)]
pub(crate) struct OfferedToMac;

impl std::fmt::Display for OfferedToMac {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("The plan was offered to the person's machine")
    }
}

impl std::error::Error for OfferedToMac {}

/// Whether a plan pass's error is [`OfferedToMac`].
pub(crate) fn offered(e: &(dyn std::error::Error + Send + Sync + 'static)) -> bool {
    e.downcast_ref::<OfferedToMac>().is_some()
}

/// A plan a machine wrote.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct Draft {
    pub text: String,
    #[serde(default)]
    pub folder: String,
    #[serde(default)]
    pub model: String,
    /// What the team's plan reviewers said of it there.
    #[serde(default)]
    pub reviews: Vec<PlanReview>,
}

/// What the plan pass does.
pub(crate) enum Before {
    /// Plan here, as always.
    Cloud,
    /// The plan was offered to the person's machine: end the step.
    Offered,
    /// Go on from the machine's plan.
    Draft(Draft),
}

/// What the message says about this run's plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Mode {
    /// Decide now; `Some` is a one-off choice made on Give or the run page.
    Decide(Option<PlanOn>),
    /// The machine's plan is waiting.
    Draft,
    /// Settled: planned already, or the cloud plans it (reason recorded).
    Settled,
}

pub(crate) fn mode(plan_on: Option<&str>) -> Mode {
    match plan_on.map(str::trim) {
        None | Some("") => Mode::Decide(None),
        Some(DRAFT) => Mode::Draft,
        Some(PLANNED) => Mode::Settled,
        Some(p) if p.starts_with(CLOUD_AFTER) => Mode::Settled,
        Some(p) => match PlanOn::parse(p) {
            Some(choice) => Mode::Decide(Some(choice)),
            None => Mode::Decide(None),
        },
    }
}

/// Where the plan goes, from what the coding route decided for the person
/// now, their setting and a one-off choice. `Ok(reason)`: their machine;
/// `Err(reason)`: the cloud.
pub(crate) fn decide(
    d: &Decision,
    plan_here: bool,
    choice: Option<PlanOn>,
) -> Result<PlanReason, PlanReason> {
    if choice == Some(PlanOn::Cloud) {
        return Err(PlanReason::ChoseCloud);
    }
    if d.executor != Executor::Local {
        return Err(match d.reason {
            RouteReason::RunnerNotReady => PlanReason::MacNotReady,
            _ => PlanReason::NotLocal,
        });
    }
    match choice {
        Some(PlanOn::Mac) => Ok(PlanReason::ChoseMac),
        _ if plan_here => Ok(PlanReason::MacSetting),
        _ => Err(PlanReason::SettingOff),
    }
}

/// The repositories a run names (`run_repos`, comma separated) with its
/// own first, each once.
pub(crate) fn run_repos(own: &str, named: &str) -> Vec<String> {
    let mut out = vec![own.to_string()];
    for r in named.split(',').map(str::trim).filter(|r| r.contains('/')) {
        if !out.iter().any(|x| x.eq_ignore_ascii_case(r)) {
            out.push(r.to_string());
        }
    }
    out
}

/// Why the cloud took a plan round that ended without a plan: the
/// machine started it (`claimed`) and stopped, reported a problem, or never
/// took it within the wait (busy when a ready machine was offered it,
/// offline otherwise).
pub(crate) fn late_reason(claimed: bool, why: RouteReason, offered_ready: bool) -> PlanReason {
    if claimed && why != RouteReason::OverrideCloud {
        return PlanReason::MacStopped;
    }
    match why {
        RouteReason::OverrideCloud => PlanReason::ChoseCloud,
        RouteReason::RunnerNotReady => PlanReason::MacNotReady,
        _ if offered_ready => PlanReason::MacBusy,
        _ => PlanReason::MacOffline,
    }
}

/// Whether the machine had started the round, by the state the run was
/// left in (a round never claimed is still queued, waiting or offered).
pub(crate) fn was_claimed(st: Option<LocalState>) -> bool {
    !matches!(
        st,
        None | Some(LocalState::Queued)
            | Some(LocalState::WaitingForMachine)
            | Some(LocalState::Offered)
            | Some(LocalState::AwaitingStart)
    )
}

/// A tracker's ticket that came with nobody it is assigned to: no member,
/// no Jira account, no link that names one.
pub(crate) fn no_assignee(msg: &TicketMessage) -> bool {
    let none = |v: &Option<String>| v.as_deref().is_none_or(|s| s.trim().is_empty());
    matches!(
        msg.source,
        crate::models::TicketSource::Jira | crate::models::TicketSource::Github
    ) && msg.voyage_item.is_none()
        && none(&msg.assignee_id)
        && none(&msg.assignee_account)
        && none(&msg.assignee_link)
}

/// The plan's place and reason on the run, for the run page.
async fn record(t: &Tables, team: &str, run: &str, on: PlanOn, reason: PlanReason, state: &str) {
    let _ = t
        .set_run(
            team,
            run,
            &[
                ("plan_on", s(on.as_str())),
                ("plan_reason", s(reason.as_str())),
                ("plan_state", s(state)),
            ],
        )
        .await;
}

/// Decides where this run's plan is written (see the module), and offers it
/// to the person's machine when that is where. Anything that can't be read
/// or written plans in the cloud, as before.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn before_plan(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    provider: &ModelProvider,
    system: &str,
    ask: &str,
    team_repos: &[String],
) -> Before {
    if run_id.is_empty() {
        return Before::Cloud;
    }
    let t = tables(state);
    // A choice made on the run page before the plan started counts like
    // one made on Give.
    let on_page = super::land::rec_text(state, &msg.team_id, run_id, "plan_choice").await;
    let said = msg
        .plan_on
        .clone()
        .or_else(|| (!on_page.is_empty()).then_some(on_page));
    let choice = match mode(said.as_deref()) {
        Mode::Settled => return Before::Cloud,
        Mode::Draft => {
            let key = Tables::blob_key(&msg.team_id, run_id, PLAN_ROUND, "plan");
            return match t.blob::<Draft>(&key).await {
                Ok(Some(d)) if !d.text.trim().is_empty() => {
                    let _ = t
                        .set_run(&msg.team_id, run_id, &[("plan_state", s("done"))])
                        .await;
                    Before::Draft(d)
                }
                _ => {
                    warn!(
                        run_id,
                        "Local runs: the machine's plan is gone; the cloud plans it"
                    );
                    record(
                        &t,
                        &msg.team_id,
                        run_id,
                        PlanOn::Cloud,
                        PlanReason::MacStopped,
                        "",
                    )
                    .await;
                    Before::Cloud
                }
            };
        }
        Mode::Decide(c) => c,
    };
    let chosen = match choose(state, msg, run_id, github, choice).await {
        Ok(c) => c,
        Err(no) => {
            record(&t, &msg.team_id, run_id, PlanOn::Cloud, no.reason, "").await;
            if let Some((repo, note)) = &no.blocked {
                let _ = t
                    .set_run(&msg.team_id, run_id, &[("route_repo", s(repo))])
                    .await;
                crate::passes::add_progress_note(state, &msg.team_id, run_id, note).await;
            }
            return cloud_reads_first(state, msg, run_id, provider, no.reason).await;
        }
    };
    let ask = format!(
        "{ask}{BEFORE_PLANNING}{}{}",
        super::pick_here::note(state, msg, run_id).await,
        crate::passes::stop_gate::open_work_note(msg, github).await
    );
    let reviewers =
        crate::passes::skills::plan_reviewers_for_machine(state, &msg.team_id, provider).await;
    match offer(
        state, msg, run_id, github, provider, system, &ask, team_repos, &chosen, choice, reviewers,
    )
    .await
    {
        Ok(()) => {
            crate::passes::add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!(
                    "Planning on {}'s machine, with their Claude account",
                    super::person_label(&chosen.person)
                ),
            )
            .await;
            Before::Offered
        }
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the plan round wasn't offered; the cloud plans it");
            record(
                &t,
                &msg.team_id,
                run_id,
                PlanOn::Cloud,
                PlanReason::MacNotReady,
                "",
            )
            .await;
            cloud_reads_first(state, msg, run_id, provider, PlanReason::MacNotReady).await
        }
    }
}

/// The cloud plans after all. When the run counted on the machine and so
/// read nothing itself, it starts a step that reads the ticket and the code
/// first; a plan is never written here on what was skipped for a machine.
async fn cloud_reads_first(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    provider: &ModelProvider,
    reason: PlanReason,
) -> Before {
    if !provider.on_machine() {
        return Before::Cloud;
    }
    let mut next = msg.clone();
    next.plan_on = Some(format!("{CLOUD_AFTER}{}", reason.as_str()));
    let note = format!("Planning in CoderHelm's cloud: {}", reason.words());
    match crate::passes::send_next_step(
        state,
        &next,
        run_id,
        &note,
        crate::passes::run_guard::NextStep::Moved,
        0,
    )
    .await
    {
        crate::passes::Handoff::Continued => Before::Offered,
        crate::passes::Handoff::Stopped(why) => {
            warn!(run_id, reason = %why, "Local runs: no new step to read in; planning now");
            Before::Cloud
        }
    }
}

/// The machine a plan goes to, with what the offer needs.
struct Chosen {
    policy: common::agent_policy::TeamPolicy,
    person: super::Member,
    decision: Decision,
    reason: PlanReason,
}

/// Why the cloud plans; `blocked` names the repository the machine isn't
/// ready for, with the note that says so.
struct NotHere {
    reason: PlanReason,
    blocked: Option<(String, String)>,
}

impl From<PlanReason> for NotHere {
    fn from(reason: PlanReason) -> Self {
        NotHere {
            reason,
            blocked: None,
        }
    }
}

/// Which machine plans this run, or why none does. Reads only: nothing is
/// recorded or offered, so the run can ask before it does any work of its
/// own ([`goes_to_machine`]).
async fn choose(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    choice: Option<PlanOn>,
) -> Result<Chosen, NotHere> {
    // Work someone else gave for the assignee never runs on their machine
    // unasked; the dependency and security runs never do.
    if msg
        .route_override
        .as_deref()
        .and_then(common::local_runs::route::assigned_by)
        .is_some()
        || common::security_fixes::is_ticket(&msg.ticket_id)
    {
        return Err(PlanReason::NotLocal.into());
    }
    // "Where work runs" decides this run's code (a team row for its kind,
    // or one machine chosen for it): its plan is written in the cloud, and
    // the team's route goes on deciding at the hand-off, first, as always.
    if super::team::decides(state, msg).await {
        return Err(PlanReason::NotLocal.into());
    }
    let (assignee_id, mut over) = super::hand_off::assignee_of(msg);
    if choice == Some(PlanOn::Mac) {
        over = Some(Override::Local);
    }
    let a = super::assign(
        state,
        github,
        &msg.team_id,
        &msg.repo_owner,
        &msg.repo_name,
        &assignee_id,
        "",
        msg.assignee_link.as_deref(),
        over,
        over == Some(Override::Local),
    )
    .await;
    let (Some(policy), Some(person)) = (a.policy, a.member) else {
        return Err(if choice == Some(PlanOn::Cloud) {
            PlanReason::ChoseCloud
        } else if no_assignee(msg) {
            // Said on the run page, never a silent cloud.
            PlanReason::NoAssignee
        } else {
            PlanReason::NotLocal
        }
        .into());
    };
    let t = tables(state);
    let settings = t
        .settings_of(&msg.team_id, &person.user_id)
        .await
        .unwrap_or_default();
    let reason = decide(&a.decision, settings.plan_here, choice)?;
    // A ticket naming several repositories: the machine plans it only when
    // it is ready for every one of them now.
    let named = super::land::rec_text(state, &msg.team_id, run_id, "run_repos").await;
    let several = run_repos(&format!("{}/{}", msg.repo_owner, msg.repo_name), &named);
    if several.len() > 1 {
        let (p, blocked) = super::assign_parts(
            state,
            github,
            &msg.team_id,
            &several,
            &assignee_id,
            msg.assignee_link.as_deref(),
            over,
            over == Some(Override::Local),
        )
        .await;
        if p.decision.executor != Executor::Local || p.decision.device.is_none() {
            let said = (!blocked.is_empty()).then(|| {
                let note = format!(
                    "{}; CoderHelm plans it in the cloud",
                    super::multi::blocked_words(
                        &super::person_label(&person),
                        &blocked,
                        p.decision.why
                    )
                );
                (blocked, note)
            });
            return Err(NotHere {
                reason: PlanReason::MacNotReady,
                blocked: said,
            });
        }
    }
    Ok(Chosen {
        policy,
        person,
        decision: a.decision,
        reason,
    })
}

/// Whether this run's plan goes to a person's machine, asked before the run
/// reads or thinks about anything. Then the cloud reads no code and calls no
/// model for the plan: the planner on the machine has the whole clone and
/// gets the same instructions ([`BEFORE_PLANNING`]). A plan the machine
/// already wrote counts too: nothing is read again for its check.
pub(crate) async fn goes_to_machine(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
) -> bool {
    if run_id.is_empty() {
        return false;
    }
    let on_page = super::land::rec_text(state, &msg.team_id, run_id, "plan_choice").await;
    let said = msg
        .plan_on
        .clone()
        .or_else(|| (!on_page.is_empty()).then_some(on_page));
    match mode(said.as_deref()) {
        // Planned already: by the machine, or here.
        Mode::Settled => {
            msg.plan_on.as_deref() == Some(PLANNED)
                && super::land::rec_text(state, &msg.team_id, run_id, "plan_on").await
                    == PlanOn::Mac.as_str()
        }
        Mode::Draft => true,
        Mode::Decide(c) => choose(state, msg, run_id, github, c).await.is_ok(),
    }
}

/// What the cloud reads before it plans, as the machine's planner's own
/// first steps. The cloud does none of it for a machine that plans.
pub(crate) const BEFORE_PLANNING: &str = "\n\n## Read this first, in the code\n\
Nobody has read the code or sized this ticket for you. Do it before you plan. Git doesn't run in \
this folder: commits, pull requests and blame come from CoderHelm's `history` tool.\n\
1. **Already done?** Search for what the ticket asks for by its own names, and look through the \
recent commits and pull requests of those files for the ticket's key. When a change on this branch already does all of it, set \
tasks.md to EXACTLY `NO_CHANGES_NEEDED: <reason>`, naming the commit or pull request and the \
lines. That file and what you found are then the whole plan. When CoderHelm's own pull request for \
this ticket is still open, end the reason with `Open pull request: keep, <why>` or `Open pull \
request: not needed, <why>`. When it does part, plan only the rest and say which part is there.\n\
2. **The ticket's own diagnosis.** When the ticket states its root cause, a fix plan and \
acceptance criteria, follow them. Leave them only for code that contradicts them, cited by file \
and line.\n\
3. **Who uses it.** Find every caller of what you change, in this repository and in the others \
you may read, and name them in design.md with how each keeps working.\n\
4. **What the ticket points to.** Read the tickets, pull requests and pages it links with the \
tools you have. For one you can't open, say in design.md what you couldn't read, never guess at \
it.\n\
5. **Kind and size.** The kind of ticket named above was read by rule from its type and words; \
when the ticket says otherwise, plan it as what it is. Decide how large the change is from the files it needs, and read as much as \
that takes.\n\
6. **A failing or flaky test:** read the test, what it exercises and its recent history before \
you decide which of them is wrong.\n";

/// How many times one run's machine is asked again for its plan.
pub(crate) const ASK_AGAIN: u32 = 1;

/// Where the plan a machine sent first is kept while it is asked again.
fn first_plan_key(team: &str, run: &str) -> String {
    Tables::blob_key(team, run, PLAN_ROUND, "plan_first")
}

/// The request of a round that asks for what a plan lacks: the first
/// request, what the check found missing and the plan as sent. Only the
/// files those points change come back; [`with_answer`] puts them over the
/// plan.
pub(crate) fn again_ask(ask: &str, draft: &str, gaps: &[String]) -> String {
    let list = gaps
        .iter()
        .map(|g| format!("- {}", g.trim()))
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "{ask}\n\n## Your plan, sent back\n\
         You planned this ticket already, and the plan below stands. CoderHelm checked it by rule \
         and found only this missing:\n\n{list}\n\n\
         Don't plan again. Read only what these points need, then answer with only the files they \
         change, each whole in its own fence (`fix_location.json` too, when a point is about it). \
         A file you leave out stays exactly as you sent it.\n\n\
         ### The plan you sent\n\n{}",
        draft.trim()
    )
}

/// The plan as sent first, with what the machine answered when it was asked
/// for the rest: a file written again replaces the first one
/// (`plan_sections::read` takes the last one written in full).
pub(crate) fn with_answer(first: &Draft, answer: &Draft) -> Draft {
    Draft {
        text: format!("{}\n\n{}", first.text.trim(), answer.text.trim()),
        folder: answer.folder.clone(),
        model: answer.model.clone(),
        reviews: first.reviews.clone(),
    }
}

/// What the run's log says is missing, each point in a few words.
pub(crate) fn named(gaps: &[String]) -> String {
    gaps.iter()
        .map(|g| {
            let line = g.split_whitespace().collect::<Vec<_>>().join(" ");
            format!("- {}", common::rendered::clip(&line, 220))
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Whether the machine may still be asked for its plan again.
pub(crate) async fn may_ask_again(state: &WorkerState, msg: &TicketMessage, run_id: &str) -> bool {
    super::land::rec_text(state, &msg.team_id, run_id, "plan_asked_again")
        .await
        .parse::<u32>()
        .unwrap_or(0)
        < ASK_AGAIN
}

/// Sends the machine's plan back to the machine with what its check found
/// missing. `false` when that can't be done (asked already, the machine is
/// no longer theirs to use): the plan goes on as it stands, and the gaps
/// stay on it. The cloud never answers for the machine.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn ask_again(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    provider: &ModelProvider,
    system: &str,
    ask: &str,
    team_repos: &[String],
    draft: &Draft,
    gaps: &[String],
) -> bool {
    if gaps.is_empty() || !may_ask_again(state, msg, run_id).await {
        return false;
    }
    let Ok(mut chosen) = choose(state, msg, run_id, github, Some(PlanOn::Mac)).await else {
        return false;
    };
    // The run says why the plan is on this machine as it did the first time.
    let kept = super::land::rec_text(state, &msg.team_id, run_id, "plan_reason").await;
    if let Some(r) = PlanReason::parse(&kept) {
        chosen.reason = r;
    }
    let t = tables(state);
    // The first plan is kept: it stands if the machine goes away now.
    if let Err(e) = t
        .put_blob(&first_plan_key(&msg.team_id, run_id), draft)
        .await
    {
        warn!(run_id, error = %e, "Local runs: the machine's plan wasn't kept; it isn't asked again");
        return false;
    }
    let plan_key = Tables::blob_key(&msg.team_id, run_id, PLAN_ROUND, "plan");
    if t.put_blob(&plan_key, &Draft::default()).await.is_err() {
        return false;
    }
    let _ = t
        .set_run(
            &msg.team_id,
            run_id,
            &[("plan_asked_again", s(&ASK_AGAIN.to_string()))],
        )
        .await;
    let again = again_ask(ask, &draft.text, gaps);
    // `plan_on` starts over: the round decides it when it ends.
    let mut msg = msg.clone();
    msg.plan_on = None;
    // The reviewers read the plan once: their notes are in what it is asked.
    if let Err(e) = offer(
        state,
        &msg,
        run_id,
        github,
        provider,
        system,
        &again,
        team_repos,
        &chosen,
        None,
        Vec::new(),
    )
    .await
    {
        warn!(run_id, error = %e, "Local runs: the plan wasn't sent back; it goes on as it stands");
        let _ = t.put_blob(&plan_key, draft).await;
        return false;
    }
    crate::passes::add_progress_note(
        state,
        &msg.team_id,
        run_id,
        &format!(
            "The plan lacks this, so {}'s machine was asked for it alone:\n{}",
            super::person_label(&chosen.person),
            named(gaps)
        ),
    )
    .await;
    true
}

/// A plan from a machine that can't be used, asked for from the start: the
/// ticket's next step offers it to the machine again. `None` when the plan
/// wasn't a machine's.
pub(crate) async fn start_over(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
) -> Option<TicketMessage> {
    if super::land::rec_text(state, &msg.team_id, run_id, "plan_on").await != PlanOn::Mac.as_str() {
        return None;
    }
    let t = tables(state);
    for key in [
        Tables::blob_key(&msg.team_id, run_id, PLAN_ROUND, "plan"),
        first_plan_key(&msg.team_id, run_id),
    ] {
        if let Err(e) = t.put_blob(&key, &Draft::default()).await {
            warn!(run_id, error = %e, "Local runs: an unusable plan wasn't cleared");
        }
    }
    let _ = t
        .set_run(&msg.team_id, run_id, &[("plan_asked_again", s("0"))])
        .await;
    let mut next = msg.clone();
    next.plan_on = None;
    Some(next)
}

/// Offers the plan round to the machine and records it on the run.
#[allow(clippy::too_many_arguments)]
async fn offer(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    provider: &ModelProvider,
    system: &str,
    ask: &str,
    team_repos: &[String],
    chosen: &Chosen,
    choice: Option<PlanOn>,
    reviewers: Vec<PlanReviewer>,
) -> Result<(), String> {
    let t = tables(state);
    let Chosen {
        policy,
        person,
        decision,
        reason,
    } = chosen;
    let settings = t
        .settings_of(&msg.team_id, &person.user_id)
        .await
        .unwrap_or_default();
    // Where a person who takes the run over now puts their work: the branch
    // the plan builds on, which the copy starts from, or a new one. One
    // branch says nothing of a second repository. A plan isn't offered from
    // the base when the run can't be read: it may have somebody's work.
    let read = |k: &'static str| super::land::read_text(state, &msg.team_id, run_id, k);
    let kept = read(kept_work::FIELD).await?;
    let kept = Some(kept).filter(|b| !b.is_empty() && b != kept_work::NOTHING);
    let base_sha = github
        .get_ref(
            &msg.repo_owner,
            &msg.repo_name,
            kept.as_deref().unwrap_or(&msg.base_branch),
        )
        .await
        .map_err(|e| format!("the plan's start wasn't read ({e})"))?;
    let ask = match &kept {
        Some(_) => kept_work::in_a_copy(ask),
        None => ask.to_string(),
    };
    let theirs = match (read("run_repos").await?.contains(','), kept) {
        (true, _) => None,
        (false, Some(b)) => Some(b),
        (false, None) => crate::passes::unused_branch(state, msg, run_id, github).await,
    };
    let own = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let mut repos = vec![own.clone()];
    repos.extend(team_repos.iter().filter(|r| **r != own).cloned());
    let ladder = provider.plan_ladder();
    let mut limits = super::hand_off::limits(&policy.local_runs, Vec::new());
    limits.model = round_model(provider.plan_model_id(), &settings.plan_model);
    limits.fallback_models = ladder.into_iter().filter(|m| *m != limits.model).collect();
    let brief = Brief {
        run_id: run_id.to_string(),
        round: PLAN_ROUND,
        kind: RoundKind::Plan,
        ticket_key: msg.ticket_id.clone(),
        ticket_title: msg.title.clone(),
        ticket_body: msg.body.clone(),
        repo: own,
        base_branch: msg.base_branch.clone(),
        base_sha,
        plan_summary: String::new(),
        plan: Vec::new(),
        fix: None,
        answers: msg
            .answers
            .iter()
            .map(|a| common::local_runs::api::run::Answered {
                question: a.question.clone(),
                answer: a.answer.clone(),
            })
            .collect(),
        team_rules: super::fix_brief::team_rules(state, msg).await,
        scope: Vec::new(),
        limits,
        brain: Default::default(),
        my_db: None,
        plan_prompt: Some(PlanPrompt {
            system: system.to_string(),
            ask,
            repos,
            reviewers,
        }),
        parts: Vec::new(),
        recheck: None,
        check_only: None,
    };
    t.set_run(
        &msg.team_id,
        run_id,
        &[(PLAN_BRANCH, s(&theirs.unwrap_or_default()))],
    )
    .await?;
    // A short wait: a plan never holds a run for the coding round's wait.
    let d = Decision {
        wait_minutes: Some(Some((PLAN_WAIT_SECS / 60).max(1) as u32)),
        ..decision.clone()
    };
    super::hand_off::write_round(
        state,
        &t,
        msg,
        run_id,
        &brief,
        &d,
        policy,
        person,
        RoundKind::Plan,
        None,
        None,
    )
    .await?;
    let _ = t
        .set_run(
            &msg.team_id,
            run_id,
            &[
                ("plan_on", s(PlanOn::Mac.as_str())),
                ("plan_reason", s(reason.as_str())),
                ("plan_state", s("waiting")),
                (
                    "plan_offered_ready",
                    s(if decision.device.is_some() { "1" } else { "" }),
                ),
                ("plan_choice", s(choice.map(PlanOn::as_str).unwrap_or(""))),
            ],
        )
        .await;
    info!(run_id, person = %person.user_id, "Local runs: the plan waits for the assignee's machine");
    Ok(())
}

/// A plan round ended (the machine finished it, stopped, or the wait ran
/// out) and the cloud holds the lease again: the run goes on from the
/// machine's plan when there is one, else the cloud plans it, with why. The
/// run's route is cleared, so the coding hand-off decides as it always has.
///
/// One its person gave back with their work on a branch is planned again in
/// the cloud, on top of that work (`kept_work`), and keeps its route: the
/// cloud codes it there. `Err` when the run couldn't go on.
pub(crate) async fn after_round(
    state: &WorkerState,
    t: &Tables,
    team: &str,
    run_id: &str,
    rec: &RunRecord,
    why: RouteReason,
) -> Result<(), String> {
    let mut ticket: TicketMessage = match t.blob(&Tables::blob_key(team, run_id, 0, "ticket")).await
    {
        Ok(Some(m)) => m,
        _ => {
            warn!(
                run_id,
                "Local runs: the run's ticket is gone; the plan can't go on"
            );
            crate::passes::add_progress_note(
                    state,
                    team,
                    run_id,
                    "The run couldn't go on: what it started from is gone. Start it again from the ticket.",
                )
                .await;
            return Err("what the run started from is gone".into());
        }
    };
    let who = if rec.person_name.is_empty() {
        "The assignee".to_string()
    } else {
        rec.person_name.clone()
    };
    if !rec.given_branch.is_empty() {
        let sets = [
            ("plan_on", s(PlanOn::Cloud.as_str())),
            ("plan_reason", s("")),
            ("plan_state", s("")),
        ];
        let _ = t.set_run(team, run_id, &sets).await;
        ticket.plan_on = Some(format!("{CLOUD_AFTER}{}", why.as_str()));
        let note = format!(
            "{who} gave the run back: CoderHelm's cloud plans on top of the commits on `{}`",
            rec.given_branch
        );
        return go_on(state, &ticket, run_id, &note).await;
    }
    let plan_key = Tables::blob_key(team, run_id, PLAN_ROUND, "plan");
    let written = |d: &Draft| !d.text.trim().is_empty();
    let mut has_plan = matches!(t.blob::<Draft>(&plan_key).await, Ok(Some(d)) if written(&d));
    // Asked again and it went away: the plan it sent first stands. The
    // cloud never plans over a plan the machine wrote.
    let mut first_stands = false;
    let first_key = first_plan_key(team, run_id);
    if let Some(first) = t.blob::<Draft>(&first_key).await.ok().flatten() {
        if written(&first) && !has_plan {
            if t.put_blob(&plan_key, &first).await.is_ok() {
                has_plan = true;
                first_stands = true;
            }
        } else if written(&first) {
            // It answered with only what was missing: over its first plan.
            let answer = t.blob::<Draft>(&plan_key).await.ok().flatten();
            let whole = with_answer(&first, &answer.unwrap_or_default());
            if t.put_blob(&plan_key, &whole).await.is_ok() {
                let _ = t.put_blob(&first_key, &Draft::default()).await;
            }
        }
    }
    let _ = clear_route(state, team, run_id).await;
    let note = if has_plan {
        ticket.plan_on = Some(DRAFT.to_string());
        let _ = t.set_run(team, run_id, &[("plan_state", s("done"))]).await;
        if first_stands {
            format!("{who}'s machine didn't answer; the plan it wrote first stands")
        } else {
            format!("{who}'s machine wrote the plan; CoderHelm checks it by rule, with no model")
        }
    } else {
        let ready = super::land::rec_text(state, team, run_id, "plan_offered_ready").await;
        let claimed = was_claimed(rec.state);
        let reason = late_reason(claimed, why, !ready.is_empty());
        // Nothing was wrong with the machine: its person gave the run back.
        let given = why == RouteReason::HandedBack;
        let _ = t
            .set_run(
                team,
                run_id,
                &[
                    ("plan_on", s(PlanOn::Cloud.as_str())),
                    ("plan_reason", s(if given { "" } else { reason.as_str() })),
                    ("plan_state", s("")),
                ],
            )
            .await;
        ticket.plan_on = Some(format!("{CLOUD_AFTER}{}", reason.as_str()));
        if given {
            format!("{who} gave the run back: CoderHelm's cloud plans it")
        } else {
            format!("Planning in CoderHelm's cloud: {}", reason.words())
        }
    };
    go_on(state, &ticket, run_id, &note).await
}

/// Queues the run's next step after its plan round.
async fn go_on(
    state: &WorkerState,
    ticket: &TicketMessage,
    run_id: &str,
    note: &str,
) -> Result<(), String> {
    let moved = crate::passes::run_guard::NextStep::Moved;
    match crate::passes::send_next_step(state, ticket, run_id, note, moved, 5).await {
        crate::passes::Handoff::Continued => Ok(()),
        crate::passes::Handoff::Stopped(reason) => {
            warn!(run_id, reason = %reason, "Local runs: the run couldn't go on after its plan");
            Err(reason)
        }
    }
}

/// The run's route as the coding hand-off finds it before it decides: none.
async fn clear_route(state: &WorkerState, team: &str, run_id: &str) -> Result<(), String> {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(run_id))
        .condition_expression("attribute_exists(run_id)")
        .update_expression("REMOVE route_reason, route_why, local_state, executor")
        .send()
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_tracker_ticket_with_nobody_assigned_says_no_assignee() {
        use crate::models::{TicketMessage, TicketSource};
        let t = |source, id: Option<&str>, account: Option<&str>| TicketMessage {
            source,
            assignee_id: id.map(str::to_string),
            assignee_account: account.map(str::to_string),
            ..Default::default()
        };
        assert!(super::no_assignee(&t(TicketSource::Jira, None, None)));
        assert!(super::no_assignee(&t(
            TicketSource::Github,
            None,
            Some(" ")
        )));
        assert!(!super::no_assignee(&t(
            TicketSource::Jira,
            Some("USER#dana"),
            None
        )));
        assert!(!super::no_assignee(&t(
            TicketSource::Jira,
            None,
            Some("712020:x")
        )));
        assert!(!super::no_assignee(&t(TicketSource::Alert, None, None)));
    }

    use super::*;

    fn local(device: Option<&str>) -> Decision {
        Decision {
            executor: Executor::Local,
            reason: RouteReason::AssigneeRunner,
            device: device.map(str::to_string),
            wait_minutes: None,
            why: common::local_runs::api::machines::WhereWhy::MachineReady,
        }
    }

    fn cloud(reason: RouteReason) -> Decision {
        Decision {
            executor: Executor::Cloud,
            reason,
            device: None,
            wait_minutes: None,
            why: common::local_runs::api::machines::WhereWhy::MachineNotReady,
        }
    }

    #[test]
    fn the_message_says_whether_to_decide_go_on_or_leave_it() {
        assert_eq!(mode(None), Mode::Decide(None));
        assert_eq!(mode(Some("mac")), Mode::Decide(Some(PlanOn::Mac)));
        assert_eq!(mode(Some("cloud")), Mode::Decide(Some(PlanOn::Cloud)));
        assert_eq!(mode(Some(DRAFT)), Mode::Draft);
        assert_eq!(mode(Some(PLANNED)), Mode::Settled);
        assert_eq!(mode(Some("cloud:mac_offline")), Mode::Settled);
    }

    #[test]
    fn a_mac_that_takes_the_run_takes_its_plan_by_default() {
        assert_eq!(
            decide(&local(Some("mbp")), true, None),
            Ok(PlanReason::MacSetting)
        );
        // Offline: still offered, with the short wait.
        assert_eq!(decide(&local(None), true, None), Ok(PlanReason::MacSetting));
    }

    #[test]
    fn the_setting_off_plans_in_the_cloud_unless_this_run_chose_the_mac() {
        assert_eq!(
            decide(&local(Some("mbp")), false, None),
            Err(PlanReason::SettingOff)
        );
        assert_eq!(
            decide(&local(Some("mbp")), false, Some(PlanOn::Mac)),
            Ok(PlanReason::ChoseMac)
        );
    }

    #[test]
    fn a_run_that_chose_coderhelm_plans_there_whatever_the_setting() {
        assert_eq!(
            decide(&local(Some("mbp")), true, Some(PlanOn::Cloud)),
            Err(PlanReason::ChoseCloud)
        );
    }

    #[test]
    fn a_run_that_doesnt_go_to_the_mac_plans_in_the_cloud() {
        assert_eq!(
            decide(&cloud(RouteReason::NoRunner), true, None),
            Err(PlanReason::NotLocal)
        );
        assert_eq!(
            decide(&cloud(RouteReason::RunnerNotReady), true, Some(PlanOn::Mac)),
            Err(PlanReason::MacNotReady)
        );
    }

    #[test]
    fn the_runs_own_repository_comes_first_and_each_once() {
        assert_eq!(
            run_repos(
                "fernway/storefront",
                "fernway/orders-api, Fernway/Storefront"
            ),
            vec![
                "fernway/storefront".to_string(),
                "fernway/orders-api".to_string()
            ]
        );
        assert_eq!(
            run_repos("fernway/storefront", ""),
            vec!["fernway/storefront".to_string()]
        );
    }

    #[test]
    fn a_round_left_queued_was_never_started() {
        assert!(!was_claimed(Some(LocalState::WaitingForMachine)));
        assert!(!was_claimed(Some(LocalState::Offered)));
        assert!(was_claimed(Some(LocalState::Running)));
        assert!(was_claimed(Some(LocalState::MovedToCloud)));
    }

    #[test]
    fn a_plan_the_mac_didnt_write_says_why() {
        assert_eq!(
            late_reason(false, RouteReason::AssigneeOfflineWaited, false),
            PlanReason::MacOffline
        );
        assert_eq!(
            late_reason(false, RouteReason::AssigneeOfflineWaited, true),
            PlanReason::MacBusy
        );
        assert_eq!(
            late_reason(true, RouteReason::RunnerNotReady, true),
            PlanReason::MacStopped
        );
        assert_eq!(
            late_reason(false, RouteReason::RunnerNotReady, false),
            PlanReason::MacNotReady
        );
        // "Plan on CoderHelm instead" while it waited for the Mac.
        assert_eq!(
            late_reason(false, RouteReason::OverrideCloud, true),
            PlanReason::ChoseCloud
        );
    }
}
