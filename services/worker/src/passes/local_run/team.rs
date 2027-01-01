//! "Where work runs" on the worker: a run's kind of work, the team's row
//! for it (`common::local_runs::team_route::pick`), and the hand-off of
//! team work to one machine of the team (`team_route::decide`).
//!
//! Team work is offered like the owner's own tickets (the same brief,
//! sandbox, rules, checks and asks) with three differences: only that
//! machine may take it, only while its owner allows that kind there, and
//! the run says it is team work and who routed it.

use common::local_runs::api::machines::{Executor, RouteReason};
use common::local_runs::api::team_work::{self, WorkKind};
use common::local_runs::route::{self, Decision};
use common::local_runs::store::{Tables, Work};
use common::local_runs::team_route::{self, Pick, RunChoice, TeamInput};
use tracing::{info, warn};

use super::hand_off::HandOff;
use super::{s, tables, Member};
use crate::clients::github::GitHubClient;
use crate::models::TicketMessage;
use crate::passes::plan::PlanResult;
use crate::WorkerState;

/// What makes a round team work: its kind, what it is for, who routed it
/// and the one machine it may go to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TeamTag {
    pub kind: WorkKind,
    pub what: String,
    pub by: String,
    pub by_id: String,
    pub device: String,
}

impl TeamTag {
    /// "Team work: Security fix for ..., routed by ...".
    pub fn line(&self) -> String {
        team_work::line(self.kind, &self.what, &self.by)
    }
}

/// The waiting round as team work: only for the routed machine, as that
/// kind; when the machine never claims it, the cloud says why.
pub(crate) fn tag_work(mut w: Work, t: &TeamTag) -> Work {
    w.team_kind = Some(t.kind);
    w.team_line = t.line();
    w.target_device = t.device.clone();
    if w.late_reason.is_none() {
        w.late_reason = Some(team_route::LATE_REASON);
    }
    w
}

/// Keep on the run that it is team work (the run page's line).
pub(crate) async fn record(t: &Tables, team: &str, run: &str, tw: &TeamTag) {
    let _ = t
        .set_run(
            team,
            run,
            &[
                ("team_kind", s(tw.kind.as_str())),
                ("team_what", s(common::truncate_str(&tw.what, 200))),
                ("team_by", s(&tw.by)),
                ("team_by_id", s(&tw.by_id)),
            ],
        )
        .await;
}

/// The run's kind of work, from what started it.
pub(crate) fn kind_of(msg: &TicketMessage) -> WorkKind {
    team_route::kind_of_fields(
        &msg.source,
        msg.voyage_item.is_some(),
        msg.assignee_id.as_deref().unwrap_or(""),
        &msg.ticket_id,
        &msg.title,
    )
}

/// The run's kind, with a ticketed Voyages item (a GitHub issue or Jira
/// ticket a voyage released) read as one through its plan link.
pub(crate) async fn kind_for(state: &WorkerState, msg: &TicketMessage) -> WorkKind {
    let k = kind_of(msg);
    if matches!(k, WorkKind::Assigned | WorkKind::Unassigned)
        && crate::passes::voyage_run_live::item_of_run(state, msg)
            .await
            .is_some()
    {
        return WorkKind::Voyage;
    }
    k
}

/// A person's choice for this one run, from its message.
pub(crate) fn run_choice(msg: &TicketMessage) -> RunChoice<'_> {
    match msg.route_override.as_deref() {
        Some("cloud") => RunChoice::Cloud,
        Some("local") | Some("wait_for_machine") => RunChoice::Assignee,
        Some(r) => match team_route::machine_of(r) {
            Some((device, by)) => RunChoice::Machine { device, by },
            None if route::assigned_by(r).is_some() => RunChoice::Cloud,
            None => RunChoice::None,
        },
        None => RunChoice::None,
    }
}

/// What the decision for one machine read.
pub(crate) struct MachineRoute {
    pub decision: Decision,
    pub owner: Option<Member>,
    pub policy: Option<common::agent_policy::TeamPolicy>,
}

/// Where a run of `kind` on `owner/repo` goes when the team routes it to
/// `device`, read now.
pub(crate) async fn for_machine(
    state: &WorkerState,
    github: &GitHubClient,
    team: &str,
    owner: &str,
    repo: &str,
    kind: WorkKind,
    device: &str,
) -> MachineRoute {
    let t = tables(state);
    let policy = super::team_policy(state, team).await;
    let devices = super::read_again!(t.devices(team)).unwrap_or_default();
    let works = super::read_again!(t.team_works(team)).unwrap_or_default();
    let dev = devices.iter().find(|d| d.device_id == device);
    let member = match dev {
        Some(d) => super::member(state, team, &d.person_id).await,
        None => None,
    };
    let settings = match &member {
        Some(m) => super::read_again!(t.settings_of(team, &m.user_id)).unwrap_or_default(),
        None => Default::default(),
    };
    let who = match &member {
        Some(m) => {
            let perm = super::github_permission(github, owner, repo, &m.github_login).await;
            Some(route::Assignee {
                user_id: m.user_id.clone(),
                role: m.role.clone(),
                github_linked: !m.github_login.is_empty(),
                can_read: super::may_route_local(&perm),
            })
        }
        None => None,
    };
    let machine = dev.and_then(|d| {
        super::machines_of(std::slice::from_ref(d), &works, &d.person_id)
            .into_iter()
            .next()
    });
    let full = format!("{owner}/{repo}");
    let decision = team_route::decide(&TeamInput {
        kill_switch: policy.as_ref().is_some_and(super::paused),
        policy: policy.as_ref().map(|p| &p.local_runs),
        repo: &full,
        kind,
        machine,
        owner: who,
        owner_settings: Some(&settings),
        now: super::now(),
    });
    MachineRoute {
        decision,
        owner: member,
        policy,
    }
}

/// Whether "Where work runs" decides this run's code (a team row for its
/// kind, or a person's choice of one machine), rather than the assignee
/// rule. Reads only; the hand-off after the plan records it.
pub(crate) async fn decides(state: &WorkerState, msg: &TicketMessage) -> bool {
    let kind = kind_for(state, msg).await;
    let routes = super::team_policy(state, &msg.team_id)
        .await
        .map(|p| p.local_runs.work_routes)
        .unwrap_or_default();
    !matches!(
        team_route::pick(kind, &routes, run_choice(msg)),
        Pick::AssigneeRule
    )
}

/// The hand-off after the plan, for "Where work runs": `None` when the
/// assignee rule decides (no row for the kind, "The assignee's machine",
/// or a person's choice of the cloud or their own machine for this run).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn at_plan(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    plan: &PlanResult,
    branch: &str,
    mechanical: bool,
    over: Option<route::Override>,
) -> Option<HandOff> {
    let kind = kind_for(state, msg).await;
    let routes = super::team_policy(state, &msg.team_id)
        .await
        .map(|p| p.local_runs.work_routes)
        .unwrap_or_default();
    // The run's own choice: the cloud or the assignee's machine as
    // `route::run_override` read it (the run page's choice first, then the
    // give's), else one machine from the give.
    let choice = match over {
        Some(route::Override::Cloud) => RunChoice::Cloud,
        Some(route::Override::Local) => RunChoice::Assignee,
        None => run_choice(msg),
    };
    let (device, by, by_id) = match team_route::pick(kind, &routes, choice) {
        Pick::AssigneeRule => return None,
        Pick::Cloud(reason) => {
            super::record_route(state, &msg.team_id, run_id, Executor::Cloud, reason, None).await;
            super::hand_off::record_why(
                &tables(state),
                &msg.team_id,
                run_id,
                common::local_runs::api::machines::WhereWhy::of_reason(reason),
            )
            .await;
            info!(
                run_id,
                kind = kind.as_str(),
                "Local runs: the team runs this kind in the cloud"
            );
            return Some(HandOff::Cloud);
        }
        Pick::Machine {
            device, by, by_id, ..
        } => (device, by, by_id),
    };
    let tag = TeamTag {
        kind,
        what: msg.title.clone(),
        by,
        by_id,
        device: device.clone(),
    };
    let r = for_machine(
        state,
        github,
        &msg.team_id,
        &msg.repo_owner,
        &msg.repo_name,
        kind,
        &device,
    )
    .await;
    let t = tables(state);
    record(&t, &msg.team_id, run_id, &tag).await;
    if mechanical {
        // A bump the rules planned is checked in CoderHelm's sandbox; it
        // never needs a machine.
        super::record_route(
            state,
            &msg.team_id,
            run_id,
            Executor::Cloud,
            RouteReason::RoundCloudOnly,
            None,
        )
        .await;
        crate::passes::add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &format!(
                "{}. A dependency bump CoderHelm plans by rule runs in its cloud, where its sandbox checks every bump.",
                tag.line()
            ),
        )
        .await;
        return Some(HandOff::Cloud);
    }
    let tag_ref = &tag;
    let cloud = |reason: RouteReason| async move {
        super::record_route(state, &msg.team_id, run_id, Executor::Cloud, reason, None).await;
        super::hand_off::record_why(
            &tables(state),
            &msg.team_id,
            run_id,
            common::local_runs::api::machines::WhereWhy::of_reason(reason),
        )
        .await;
        crate::passes::add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &format!(
                "{}. It runs in CoderHelm's cloud: {}.",
                tag_ref.line(),
                cloud_words(reason)
            ),
        )
        .await;
        Some(HandOff::Cloud)
    };
    let (Some(policy), Some(owner)) = (r.policy.as_ref(), r.owner.as_ref()) else {
        return cloud(r.decision.reason).await;
    };
    if r.decision.executor != Executor::Local {
        return cloud(r.decision.reason).await;
    }
    match super::hand_off::offer(
        state,
        msg,
        run_id,
        github,
        plan,
        branch,
        &r.decision,
        policy,
        owner,
        Some(&tag),
    )
    .await
    {
        Ok(()) => {
            super::hand_off::record_why(&t, &msg.team_id, run_id, r.decision.why).await;
            info!(run_id, device = %device, kind = kind.as_str(), "Local runs: team work offered to the team's machine");
            Some(HandOff::Local)
        }
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: team work couldn't be offered; the cloud goes on");
            if super::hand_off::others_work_there(state, &msg.team_id, run_id, &e).await {
                return Some(HandOff::Cloud);
            }
            cloud(RouteReason::TeamMachineNotReady).await
        }
    }
}

/// The team's row for CI fixes and review rounds, when it names a machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CiRow {
    pub device: String,
    pub by: String,
    pub by_id: String,
}

pub(crate) async fn ci_review_row(state: &WorkerState, team: &str) -> Option<CiRow> {
    let p = super::team_policy(state, team).await?;
    ci_row_of(&p.local_runs.work_routes)
}

pub(crate) fn ci_row_of(routes: &[team_work::KindRoute]) -> Option<CiRow> {
    match team_route::pick(WorkKind::CiAndReview, routes, RunChoice::None) {
        Pick::Machine {
            device, by, by_id, ..
        } => Some(CiRow { device, by, by_id }),
        _ => None,
    }
}

/// The owner of one of the team's machines, while it is the team's.
pub(crate) async fn owner_of(state: &WorkerState, team: &str, device: &str) -> Option<String> {
    tables(state)
        .devices(team)
        .await
        .ok()?
        .into_iter()
        .find(|d| d.device_id == device && d.active())
        .map(|d| d.person_id)
}

/// Note on the run that team work went to the cloud, and why.
pub(crate) async fn note_cloud(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    tw: &TeamTag,
    reason: RouteReason,
) {
    crate::passes::add_progress_note(
        state,
        team,
        run_id,
        &format!(
            "{}. This round runs in CoderHelm's cloud: {}.",
            tw.line(),
            cloud_words(reason)
        ),
    )
    .await;
}

/// Why team work runs in the cloud, in a few words for the run's notes.
pub(crate) fn cloud_words(reason: RouteReason) -> &'static str {
    match reason {
        RouteReason::TeamMachineOffline => "the team's machine for it is offline",
        RouteReason::TeamMachineBusy => "the team's machine for it is busy",
        RouteReason::TeamMachinePaused => "its owner paused the team's machine for it",
        RouteReason::TeamMachineNoRepo => {
            "the team's machine for it doesn't have the repository ready"
        }
        RouteReason::TeamMachineNotReady => "the team's machine for it isn't ready",
        RouteReason::TeamMachineNoConsent => {
            "the machine's owner doesn't run this kind of team work there"
        }
        RouteReason::TeamMachineGone => "the team's machine for it was removed",
        RouteReason::LocalRunsOff => "runs on machines are off for the team",
        RouteReason::PolicyDenied => "the team keeps this repository or person in the cloud",
        _ => "the team's machine can't take it now",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::messages::TicketSource;

    #[test]
    fn each_source_reads_as_its_kind() {
        use TicketSource::*;
        let k = |src: TicketSource, voyage, who: &str, id: &str| {
            team_route::kind_of_fields(&src, voyage, who, id, "t")
        };
        assert_eq!(
            k(Github, false, "USER#priya", "SHOP-412"),
            WorkKind::Assigned
        );
        assert_eq!(k(Jira, false, "", "SHOP-412"), WorkKind::Unassigned);
        assert_eq!(k(Github, true, "USER#priya", "SHOP-412"), WorkKind::Voyage);
        assert_eq!(k(Alert, false, "", "x"), WorkKind::Alert);
        // Every automatic source, by its key.
        let a = |id: &str, title: &str| team_route::kind_of_fields(&Alert, false, "", id, title);
        assert_eq!(
            a("SEC-3F2A9C01B7DE", "fix(deps): bump lodash [SECURITY]"),
            WorkKind::Security
        );
        assert_eq!(
            a(
                "SEC-3F2A9C01B7DE",
                "fix(infra): pin the AMI [SECURITY] (CVE-2026-1)"
            ),
            WorkKind::AwsVulnerability
        );
        assert_eq!(a("E2E-FIX-checkout-total", "t"), WorkKind::FlakyTest);
        assert_eq!(a("E2E-RM-checkout-total", "t"), WorkKind::FlakyTest);
        assert_eq!(a("E2E-GEN-cart", "t"), WorkKind::Maintenance);
        assert_eq!(a("ALERT-9c1e", "t"), WorkKind::Alert);
        assert_eq!(a("LOG-41", "t"), WorkKind::Alert);
        assert_eq!(a("mainred-larkspur-web-1a2b3c4", "t"), WorkKind::Alert);
        assert_eq!(a("HELM-12", "t"), WorkKind::Voyage);
        // A retry keeps its ticket key, so it keeps its kind.
        assert_eq!(k(Github, false, "", "SEC-AB12"), WorkKind::Security);
        // A person's ticket whose key happens to look like nothing special.
        assert_eq!(k(Jira, false, "USER#priya", "SECURE-9"), WorkKind::Assigned);
    }

    #[test]
    fn a_run_choice_reads_from_the_route_override() {
        let mut m: TicketMessage = serde_json::from_value(serde_json::json!({
            "team_id": "TEAM#larkspur", "installation_id": 1, "source": "github",
            "ticket_id": "SHOP-412", "title": "t", "body": "b",
            "repo_owner": "larkspur", "repo_name": "checkout", "issue_number": 0,
            "sender": "priya"
        }))
        .unwrap();
        assert_eq!(run_choice(&m), RunChoice::None);
        m.route_override = Some("cloud".into());
        assert_eq!(run_choice(&m), RunChoice::Cloud);
        m.route_override = Some("local".into());
        assert_eq!(run_choice(&m), RunChoice::Assignee);
        m.route_override = Some(team_route::machine_route("dev-desk", "Sam Lee"));
        assert_eq!(
            run_choice(&m),
            RunChoice::Machine {
                device: "dev-desk",
                by: "Sam Lee"
            }
        );
        m.route_override = Some(route::assigned_route("Alex Kim"));
        assert_eq!(run_choice(&m), RunChoice::Cloud);
    }

    #[test]
    fn a_team_round_goes_only_to_its_machine_as_its_kind() {
        let tag = TeamTag {
            kind: WorkKind::Security,
            what: "Bump lodash".into(),
            by: "Alex Kim".into(),
            by_id: "USER#alex".into(),
            device: "dev-desk".into(),
        };
        let w = tag_work(Work::default(), &tag);
        assert_eq!(w.team_kind, Some(WorkKind::Security));
        assert_eq!(w.target_device, "dev-desk");
        assert_eq!(w.late_reason, Some(team_route::LATE_REASON));
        assert_eq!(
            tag.line(),
            "Team work: Security fix for Bump lodash, routed by Alex Kim"
        );
    }
}
