//! Where a started run goes: the assignee decides.
//!
//! What starts a run is unchanged: the CoderHelm label, or Give to
//! CoderHelm. Assigning a ticket never starts anything. Once a run is
//! started, its assignee's machine takes it when all of these hold:
//!
//! 1. the team's `local_runs` flag is on and its policy is not `off`, and
//!    the kill switch is not on;
//! 2. the assignee is a linked member the policy allows, for a repository
//!    the policy allows, with a linked GitHub login that can read it;
//! 3. the assignee turned "Run my tickets on my machine" on and picked the
//!    repository;
//! 4. one of their machines is ready: heard from in the last 60 seconds, no
//!    readiness problem, the repository ready there, a free slot, an
//!    allowed Claude Code and runner version and credential kind.
//!
//! When 1 to 3 hold but no machine is ready right now because it is
//! offline (asleep, closed), the run waits for it by the team's fallback
//! (10 minutes, then the cloud, by default). A machine that reported a
//! problem is skipped at once: the cloud, `runner_not_ready`. Everything
//! else is a cloud run, as today, with the reason recorded.

use runner_api::machines::{Executor, PersonSettings, PreferredMachine, RouteReason, WhereWhy};
use runner_api::policy::LocalRunsPolicy;
use runner_api::{AuthKind, Readiness};

/// A machine is online when heard from within this many seconds.
pub const ONLINE_SECS: i64 = 60;

/// A machine as the router sees it (from its last heartbeat).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Machine {
    pub device_id: String,
    /// Epoch seconds of the last heartbeat.
    pub last_seen: i64,
    pub readiness: Vec<Readiness>,
    /// Repositories ready on it (`owner/name`, lowercase).
    pub ready_repos: Vec<String>,
    /// Repositories picked but not ready on it.
    pub unready_repos: Vec<String>,
    pub free_slots: u32,
    /// Paused on the machine or from the dashboard.
    pub paused: bool,
    pub removed: bool,
    pub claude_version: String,
    pub runner_version: String,
    pub auth: AuthKind,
    /// Rounds coming to it that `free_slots` doesn't count yet.
    pub busy: u32,
    /// Rounds it works on now, which `free_slots` is without.
    pub working: u32,
}

/// The assignee, as a member.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Assignee {
    pub user_id: String,
    pub role: String,
    pub github_linked: bool,
    /// Their GitHub access lets them read the repository.
    pub can_read: bool,
}

/// A person's one-off choice on Give to CoderHelm, or on the run page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Override {
    Local,
    Cloud,
}

/// Everything the decision reads.
#[derive(Debug, Clone, Default)]
pub struct Input<'a> {
    pub kill_switch: bool,
    pub policy: Option<&'a LocalRunsPolicy>,
    /// `owner/name`.
    pub repo: &'a str,
    /// The ticket's assignee's display name, as the tracker says it.
    pub assignee_name: &'a str,
    /// The assignee as a linked member; `None` when unassigned or unlinked.
    pub assignee: Option<Assignee>,
    /// Why the tracker's assignee isn't a member when somebody's link names
    /// their account but it isn't settled
    /// ([`RouteReason::JiraLinkContested`], [`RouteReason::JiraNameMismatch`]);
    /// `None` reads as [`RouteReason::Unassigned`].
    pub unlinked: Option<RouteReason>,
    pub settings: Option<&'a PersonSettings>,
    pub machines: &'a [Machine],
    pub over: Option<Override>,
    /// Who made the override: an override to local counts only from the
    /// assignee.
    pub override_by_assignee: bool,
    pub now: i64,
}

/// Where the run goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    pub executor: Executor,
    pub reason: RouteReason,
    /// The machine to offer to now (local and ready).
    pub device: Option<String>,
    /// Local, but no machine is ready now: wait this many minutes for one
    /// (`None` under `wait`: until the team's longest hold), then the cloud.
    pub wait_minutes: Option<Option<u32>>,
    /// Why, as the run page says it.
    pub why: WhereWhy,
}

impl Decision {
    /// The cloud, for `reason`, said as `why`.
    pub fn cloud(reason: RouteReason, why: WhereWhy) -> Self {
        Decision {
            executor: Executor::Cloud,
            reason,
            device: None,
            wait_minutes: None,
            why,
        }
    }
}

/// A machine that could take this repository now.
pub fn ready_for(m: &Machine, repo: &str, policy: &LocalRunsPolicy, now: i64) -> bool {
    let repo = repo.to_ascii_lowercase();
    !m.removed
        && !m.paused
        && now - m.last_seen <= ONLINE_SECS
        && m.readiness.is_empty()
        && takes_repo(m, &repo)
        && m.free_slots > m.busy
        && runner_api::at_least(&m.claude_version, &policy.min_claude_version)
        && runner_api::at_least(&m.runner_version, &policy.min_runner_version)
        && policy.auth_allowed(m.auth)
}

/// The machine runs `repo` (lowercase): it lists it as ready, or it lists
/// no repository at all because its person picked none ("any repo you can
/// read"; runners up to 0.1.7 then report nothing) and it doesn't say
/// `repo` can't run there. The person's picks are checked by the router.
pub fn takes_repo(m: &Machine, repo: &str) -> bool {
    m.ready_repos.iter().any(|r| r == repo)
        || (m.ready_repos.is_empty() && !m.unready_repos.iter().any(|r| r == repo))
}

/// The first runner that works a round across several repositories (one
/// copy each, `Brief::parts`).
pub const PARTS_RUNNER: &str = "0.1.12";

/// Where a run across several repositories codes: the assignee's machine
/// only when one machine is ready now for every repository the run works
/// in (the run's own first, in `repos`), else the cloud. A run across
/// several repositories never waits for a machine: it goes to the cloud
/// at once, and the second value names the repository the machine isn't
/// ready for (empty when the reason isn't one repository's). `can_read`
/// says whether the assignee's GitHub access reads a repository.
pub fn decide_parts(
    i: &Input<'_>,
    repos: &[String],
    can_read: &dyn Fn(&str) -> bool,
) -> (Decision, String) {
    use WhereWhy as W;
    let Some(first) = repos.first() else {
        return (decide(i), String::new());
    };
    let own = decide(&Input {
        repo: first,
        assignee: i.assignee.clone().map(|mut a| {
            a.can_read = a.can_read && can_read(first);
            a
        }),
        ..i.clone()
    });
    let repo_why = |w: W| {
        matches!(
            w,
            W::RepoNotPicked | W::NoRepoAccess | W::TeamCloudRepo | W::MachineNotReady
        )
    };
    if own.executor != Executor::Local {
        let blocked = if repo_why(own.why) {
            first.clone()
        } else {
            String::new()
        };
        return (own, blocked);
    }
    let Some(device) = own.device.clone() else {
        // No machine is ready now: the cloud, said as why (asleep, busy,
        // paused, not ready).
        let reason = if own.why == W::MachineNotReady {
            RouteReason::RunnerNotReady
        } else {
            RouteReason::AssigneeOfflineWaited
        };
        return (Decision::cloud(reason, own.why), String::new());
    };
    let Some(m) = i.machines.iter().find(|m| m.device_id == device) else {
        return (
            Decision::cloud(RouteReason::RunnerNotReady, W::MachineNotReady),
            String::new(),
        );
    };
    let policy = match i.policy {
        Some(p) => p,
        None => {
            return (
                Decision::cloud(RouteReason::LocalRunsOff, W::LocalRunsOff),
                String::new(),
            )
        }
    };
    // A runner before rounds across repositories would work in one copy.
    if !runner_api::at_least(&m.runner_version, PARTS_RUNNER) {
        return (
            Decision::cloud(RouteReason::RunnerNotReady, W::MachineNotReady),
            String::new(),
        );
    }
    let local_asked = i.over == Some(Override::Local) && i.override_by_assignee;
    for repo in &repos[1..] {
        let low = repo.to_ascii_lowercase();
        let why = if !policy.repo_allowed(repo) {
            Some((RouteReason::PolicyDenied, W::TeamCloudRepo))
        } else if !can_read(repo) {
            Some((RouteReason::PolicyDenied, W::NoRepoAccess))
        } else if !local_asked
            && i.settings.is_some_and(|s| {
                !s.repos.is_empty() && !s.repos.iter().any(|r| r.eq_ignore_ascii_case(repo))
            })
        {
            Some((RouteReason::NoRunner, W::RepoNotPicked))
        } else if !ready_for(m, &low, policy, i.now) {
            Some((RouteReason::RunnerNotReady, W::MachineNotReady))
        } else {
            None
        };
        if let Some((reason, why)) = why {
            return (Decision::cloud(reason, why), repo.clone());
        }
    }
    (own, String::new())
}

/// A machine that is online but reports a problem for this repository.
fn reports_problem(m: &Machine, repo: &str, policy: &LocalRunsPolicy, now: i64) -> bool {
    let repo = repo.to_ascii_lowercase();
    now - m.last_seen <= ONLINE_SECS
        && !m.paused
        && (!m.readiness.is_empty()
            || m.unready_repos.contains(&repo)
            || !runner_api::at_least(&m.claude_version, &policy.min_claude_version)
            || !runner_api::at_least(&m.runner_version, &policy.min_runner_version)
            || !policy.auth_allowed(m.auth))
}

/// True when the tracker's assignee is CoderHelm itself.
pub fn coderhelm_assignee(name: &str) -> bool {
    name.to_ascii_lowercase().contains("coderhelm")
}

/// The one-off route of work someone gave to CoderHelm for another person
/// (a manager assigning a voyage item): CoderHelm's cloud, never the
/// assignee's machine unasked. It carries who gave it, for the run page.
pub const ASSIGNED_ROUTE: &str = "cloud_assigned";

/// The route for work `by` gave to CoderHelm for someone else.
pub fn assigned_route(by: &str) -> String {
    let by = by.trim().replace(['\n', '\r'], " ");
    if by.is_empty() {
        ASSIGNED_ROUTE.to_string()
    } else {
        format!("{ASSIGNED_ROUTE}:{by}")
    }
}

/// Who gave the work (`Some("")` when not known), when `route` is an
/// assigned route.
pub fn assigned_by(route: &str) -> Option<&str> {
    let rest = route.strip_prefix(ASSIGNED_ROUTE)?;
    if rest.is_empty() {
        return Some("");
    }
    rest.strip_prefix(':').map(str::trim)
}

/// The route reason a run carries for its assignee's unsettled Jira link
/// (`TicketMessage::assignee_link`, as `foryou::AssigneeStanding::problem`
/// words it).
pub fn unlinked_reason(assignee_link: Option<&str>) -> Option<RouteReason> {
    match assignee_link? {
        crate::foryou::ASSIGNEE_CONTESTED => Some(RouteReason::JiraLinkContested),
        crate::foryou::ASSIGNEE_NAME_MISMATCH => Some(RouteReason::JiraNameMismatch),
        _ => None,
    }
}

/// The one-off route of a run, as the hand-off after its plan takes it:
/// a choice made on the run page while it planned (`choice`: the cloud from
/// anyone, the machine only from the assignee), else the give's (`given`:
/// `local`, `wait_for_machine`, `cloud`, or an assigned route, which is the
/// cloud).
pub fn run_override(
    choice: &str,
    choice_by: &str,
    given: &str,
    assignee: &str,
) -> Option<Override> {
    match choice {
        "cloud" => return Some(Override::Cloud),
        "local" if !assignee.is_empty() && choice_by == assignee => return Some(Override::Local),
        _ => {}
    }
    match given {
        "local" | "wait_for_machine" => Some(Override::Local),
        "cloud" => Some(Override::Cloud),
        r if assigned_by(r).is_some() => Some(Override::Cloud),
        _ => None,
    }
}

/// The run record's field for the ticket's assignee as a member, as the
/// run started.
pub const FIELD_ASSIGNEE: &str = "route_assignee";
/// The run record's field for the person who started the run to work on it
/// themselves: nothing of CoderHelm's ran before them, and the run's
/// `local_branch` is its branch from the first moment.
pub const FIELD_PERSON_STARTED: &str = "local_started_by_person";
/// The run record's field for when a run its person started counted as one
/// of the team's runs: at CoderHelm's first own step of it.
pub const FIELD_PERSON_COUNTED: &str = "local_started_counted_at";
/// The run record's field for [`crate::messages::TicketMessage::assignee_link`].
pub const FIELD_ASSIGNEE_LINK: &str = "route_assignee_link";
/// The run record's field for the give's one-off route.
pub const FIELD_OVERRIDE: &str = "route_override";
/// The run record's field for the tracker's account the ticket is assigned
/// to.
pub const FIELD_ASSIGNEE_ACCOUNT: &str = "route_assignee_account";

/// What a run's record keeps of how its ticket routes (the assignee, an
/// unsettled link, the give's one-off route), so the run an answer or a
/// Retry starts routes as this one did ([`carry_route`]).
pub fn carried_fields(m: &crate::messages::TicketMessage) -> Vec<(&'static str, String)> {
    let mut out = Vec::new();
    for (k, v) in [
        (FIELD_ASSIGNEE, &m.assignee_id),
        (FIELD_ASSIGNEE_ACCOUNT, &m.assignee_account),
        (FIELD_ASSIGNEE_LINK, &m.assignee_link),
        (FIELD_OVERRIDE, &m.route_override),
    ] {
        if let Some(v) = v.as_deref().map(str::trim).filter(|v| !v.is_empty()) {
            out.push((k, v.to_string()));
        }
    }
    // How it was settled: for the run page and the record, never carried
    // to the next run (that one is settled again).
    if let Some(s) = m.route_from {
        out.push((super::assignee::FIELD_ROUTE_FROM, s.as_str().to_string()));
    }
    out
}

/// Puts back on `m` how the run whose record reads `field` routed: the
/// assignee (the hand-off's `assignee_id` for runs from before the record
/// kept it), an unsettled link, and the one-off route.
pub fn carry_route(m: &mut crate::messages::TicketMessage, field: impl Fn(&str) -> String) {
    let some = |v: String| Some(v.trim().to_string()).filter(|v| !v.is_empty());
    m.assignee_id = some(field(FIELD_ASSIGNEE)).or_else(|| some(field("assignee_id")));
    m.assignee_account = some(field(FIELD_ASSIGNEE_ACCOUNT));
    m.assignee_link = some(field(FIELD_ASSIGNEE_LINK)).filter(|_| m.assignee_id.is_none());
    m.route_override = some(field(FIELD_OVERRIDE));
}

/// The decision.
pub fn decide(i: &Input<'_>) -> Decision {
    use WhereWhy as W;
    if coderhelm_assignee(i.assignee_name) {
        return Decision::cloud(RouteReason::CoderhelmAssignee, W::CoderhelmAssignee);
    }
    if i.over == Some(Override::Cloud) {
        return Decision::cloud(RouteReason::OverrideCloud, W::ChoseCloud);
    }
    let policy = match i.policy {
        Some(p) if p.on() && !i.kill_switch => p,
        Some(p) if p.on() => return Decision::cloud(RouteReason::LocalRunsOff, W::LocalRunsPaused),
        _ => return Decision::cloud(RouteReason::LocalRunsOff, W::LocalRunsOff),
    };
    if !policy.isolation.available() {
        return Decision::cloud(RouteReason::PolicyDenied, W::LocalRunsOff);
    }
    let Some(who) = &i.assignee else {
        return match i.unlinked {
            Some(r) => Decision::cloud(r, WhereWhy::of_reason(r)),
            None => Decision::cloud(RouteReason::Unassigned, W::NotAssigned),
        };
    };
    let denied = if !policy.repo_allowed(i.repo) {
        Some(W::TeamCloudRepo)
    } else if !policy.person_allowed(&who.user_id, &who.role) {
        Some(W::TeamCloudPerson)
    } else if !who.github_linked {
        Some(W::GithubNotLinked)
    } else if !who.can_read {
        Some(W::NoRepoAccess)
    } else {
        None
    };
    if let Some(why) = denied {
        return Decision::cloud(RouteReason::PolicyDenied, why);
    }
    let local_asked = i.over == Some(Override::Local) && i.override_by_assignee;
    // A removed machine is gone; so is one not heard from in a week (an
    // uninstall that couldn't tell CoderHelm): nothing waits for either.
    let gone_after = runner_api::machines::MACHINE_GONE_DAYS * 86_400;
    let kept: Vec<&Machine> = i.machines.iter().filter(|m| !m.removed).collect();
    let live: Vec<&Machine> = kept
        .iter()
        .copied()
        .filter(|m| i.now - m.last_seen <= gone_after)
        .collect();
    if live.is_empty() {
        let why = if kept.is_empty() {
            W::NotSetUp
        } else {
            W::MachineGone
        };
        return Decision::cloud(RouteReason::NoRunner, why);
    }
    if !local_asked {
        let off = match i.settings {
            Some(s) => closed_by(s, i.repo),
            None => Some(W::SwitchedOff),
        };
        if let Some(why) = off {
            return Decision::cloud(RouteReason::NoRunner, why);
        }
    }
    let reason = if local_asked {
        RouteReason::OverrideLocal
    } else {
        RouteReason::AssigneeRunner
    };
    let ready_why = if local_asked {
        W::ChoseLocal
    } else {
        W::MachineReady
    };
    // The person's choice for the machine (the preferred one), else the
    // team's: by default, wait for the machine.
    let own = i.settings.and_then(|s| {
        let first = match &s.preferred_machine {
            PreferredMachine::InOrder { order } => order.first().cloned(),
            PreferredMachine::LastUsed => live
                .iter()
                .max_by_key(|m| m.last_seen)
                .map(|m| m.device_id.clone()),
        }?;
        s.machine_offline.get(&first).copied()
    });
    let wait = match own {
        Some(f) => LocalRunsPolicy {
            fallback: f,
            ..policy.clone()
        }
        .wait_minutes(),
        None => policy.wait_minutes(),
    };
    // The person's preferred ready machine: the first ready one in their
    // order, or the one heard from last.
    let ready: Vec<&&Machine> = live
        .iter()
        .filter(|m| ready_for(m, i.repo, policy, i.now))
        .collect();
    let picked = match i.settings.map(|s| &s.preferred_machine) {
        Some(PreferredMachine::InOrder { order }) => order
            .iter()
            .find_map(|id| ready.iter().find(|m| &m.device_id == id).copied())
            .or_else(|| ready.iter().max_by_key(|m| m.last_seen).copied()),
        _ => ready.iter().max_by_key(|m| m.last_seen).copied(),
    };
    if let Some(m) = picked {
        // Offered now. Under "wait for the machine" an offer it doesn't
        // claim waits for it too (up to the longest hold); under a timed
        // choice the cloud takes it after the usual 10 minutes.
        return Decision {
            executor: Executor::Local,
            reason,
            device: Some(m.device_id.clone()),
            wait_minutes: wait.is_none().then_some(None),
            why: ready_why,
        };
    }
    // Every online machine says it can't: under "wait for the machine" the
    // run waits for it to be ready (and says why); under a timed choice,
    // the cloud now, as before.
    let online: Vec<&&Machine> = live
        .iter()
        .filter(|m| i.now - m.last_seen <= ONLINE_SECS && !m.paused)
        .collect();
    if !online.is_empty()
        && online
            .iter()
            .all(|m| reports_problem(m, i.repo, policy, i.now))
    {
        if wait.is_none() {
            return Decision {
                executor: Executor::Local,
                reason,
                device: None,
                wait_minutes: Some(None),
                why: W::MachineNotReady,
            };
        }
        return Decision::cloud(RouteReason::RunnerNotReady, W::MachineNotReady);
    }
    // Why no machine takes it now: all paused, one online but busy, or
    // asleep.
    let not_now = if live.iter().all(|m| m.paused) {
        W::MachinePaused
    } else if !online.is_empty() {
        W::MachineBusy
    } else {
        W::MachineOffline
    };
    match wait {
        Some(0) => Decision::cloud(RouteReason::AssigneeOfflineWaited, not_now),
        w => Decision {
            executor: Executor::Local,
            reason,
            device: None,
            wait_minutes: Some(w),
            why: not_now,
        },
    }
}

/// What a person's settings say against running `repo` on their machines:
/// runs there are switched off or paused, or the repository isn't picked.
/// No machine of theirs takes a round then.
pub fn closed_by(
    s: &runner_api::machines::PersonSettings,
    repo: &str,
) -> Option<runner_api::machines::WhereWhy> {
    use runner_api::machines::WhereWhy as W;
    if !s.on || s.paused {
        return Some(W::SwitchedOff);
    }
    let picked = s.repos.is_empty() || s.repos.iter().any(|r| r.eq_ignore_ascii_case(repo));
    (!picked).then_some(W::RepoNotPicked)
}

/// [`closed_by`] for a round of the team's work on their machine. Their consent
/// for that work stands beside runs switched off and the repositories they
/// picked; a pause holds everything.
pub fn team_work_closed_by(
    s: &runner_api::machines::PersonSettings,
) -> Option<runner_api::machines::WhereWhy> {
    s.paused
        .then_some(runner_api::machines::WhereWhy::SwitchedOff)
}

#[cfg(test)]
mod tests {
    use super::*;
    use runner_api::machines::WhereWhy as W;
    use runner_api::policy::{Fallback, Mode};

    const NOW: i64 = 1_800_000_000;

    #[test]
    fn a_pause_holds_team_work_too() {
        let repo = "larkspur/other";
        for (on, paused, own, team) in [
            (true, false, Some(W::RepoNotPicked), None),
            (false, false, Some(W::SwitchedOff), None),
            (true, true, Some(W::SwitchedOff), Some(W::SwitchedOff)),
        ] {
            let s = PersonSettings {
                on,
                paused,
                ..settings()
            };
            assert_eq!(closed_by(&s, repo), own);
            assert_eq!(team_work_closed_by(&s), team);
        }
    }

    fn policy() -> LocalRunsPolicy {
        LocalRunsPolicy {
            mode: Mode::Allow,
            ..Default::default()
        }
    }

    fn settings() -> PersonSettings {
        PersonSettings {
            on: true,
            repos: vec!["larkspur/checkout".into()],
            ..Default::default()
        }
    }

    fn machine(id: &str, seen_ago: i64) -> Machine {
        Machine {
            device_id: id.into(),
            last_seen: NOW - seen_ago,
            ready_repos: vec!["larkspur/checkout".into()],
            free_slots: 1,
            claude_version: "2.1.352".into(),
            runner_version: "0.1.0".into(),
            auth: AuthKind::PersonalPlan,
            ..Default::default()
        }
    }

    fn priya() -> Assignee {
        Assignee {
            user_id: "USER#priya".into(),
            role: "member".into(),
            github_linked: true,
            can_read: true,
        }
    }

    fn input<'a>(
        p: &'a LocalRunsPolicy,
        s: &'a PersonSettings,
        machines: &'a [Machine],
    ) -> Input<'a> {
        Input {
            policy: Some(p),
            repo: "Larkspur/Checkout",
            assignee_name: "Priya Raman",
            assignee: Some(priya()),
            settings: Some(s),
            machines,
            now: NOW,
            ..Default::default()
        }
    }

    fn both(ms: &[Machine]) -> Vec<Machine> {
        ms.iter()
            .cloned()
            .map(|mut m| {
                m.ready_repos.push("larkspur/payments".into());
                m.runner_version = PARTS_RUNNER.into();
                m
            })
            .collect()
    }

    fn two() -> Vec<String> {
        vec!["Larkspur/Checkout".into(), "larkspur/payments".into()]
    }

    #[test]
    fn a_run_across_repositories_goes_to_the_machine_ready_for_all_of_them() {
        let p = policy();
        let mut s = settings();
        s.repos.push("larkspur/payments".into());
        let ms = both(&[machine("mbp", 5)]);
        let (d, blocked) = decide_parts(&input(&p, &s, &ms), &two(), &|_| true);
        assert_eq!(d.executor, Executor::Local);
        assert_eq!(d.device.as_deref(), Some("mbp"));
        assert_eq!(blocked, "");
    }

    #[test]
    fn a_repository_the_machine_isnt_ready_for_sends_the_run_to_the_cloud_and_is_named() {
        let p = policy();
        let mut s = settings();
        // Not picked on the machine.
        let ms = both(&[machine("mbp", 5)]);
        let (d, blocked) = decide_parts(&input(&p, &s, &ms), &two(), &|_| true);
        assert_eq!(d.executor, Executor::Cloud);
        assert_eq!(d.why, W::RepoNotPicked);
        assert_eq!(blocked, "larkspur/payments");
        // Picked, but its clone isn't ready there.
        s.repos.push("larkspur/payments".into());
        let mut m = machine("mbp", 5);
        m.runner_version = PARTS_RUNNER.into();
        m.unready_repos.push("larkspur/payments".into());
        let ms = [m];
        let (d, blocked) = decide_parts(&input(&p, &s, &ms), &two(), &|_| true);
        assert_eq!((d.executor, d.why), (Executor::Cloud, W::MachineNotReady));
        assert_eq!(blocked, "larkspur/payments");
        // Their GitHub access can't read it.
        let ms = both(&[machine("mbp", 5)]);
        let (d, blocked) = decide_parts(&input(&p, &s, &ms), &two(), &|r| !r.ends_with("payments"));
        assert_eq!((d.executor, d.why), (Executor::Cloud, W::NoRepoAccess));
        assert_eq!(blocked, "larkspur/payments");
    }

    #[test]
    fn a_runner_before_rounds_across_repositories_never_takes_one() {
        let p = policy();
        let mut s = settings();
        s.repos.push("larkspur/payments".into());
        let mut ms = both(&[machine("mbp", 5)]);
        ms[0].runner_version = "0.1.10".into();
        let (d, blocked) = decide_parts(&input(&p, &s, &ms), &two(), &|_| true);
        assert_eq!((d.executor, d.why), (Executor::Cloud, W::MachineNotReady));
        assert_eq!(blocked, "");
    }

    #[test]
    fn a_run_across_repositories_never_waits_for_a_machine() {
        let p = policy();
        let mut s = settings();
        s.repos.push("larkspur/payments".into());
        let ms = both(&[machine("mbp", 600)]);
        let (d, blocked) = decide_parts(&input(&p, &s, &ms), &two(), &|_| true);
        assert_eq!(d.executor, Executor::Cloud);
        assert_eq!(d.why, W::MachineOffline);
        assert_eq!(blocked, "");
        // The run's own repository not picked: it is the one named.
        let s = PersonSettings {
            repos: vec!["larkspur/payments".into()],
            ..settings()
        };
        let ms = both(&[machine("mbp", 5)]);
        let (d, blocked) = decide_parts(&input(&p, &s, &ms), &two(), &|_| true);
        assert_eq!((d.executor, d.why), (Executor::Cloud, W::RepoNotPicked));
        assert_eq!(blocked, "Larkspur/Checkout");
    }

    #[test]
    fn the_assignees_ready_machine_takes_it() {
        let (p, s) = (policy(), settings());
        let ms = [machine("old", 50), machine("new", 5)];
        let d = decide(&input(&p, &s, &ms));
        assert_eq!(d.executor, Executor::Local);
        assert_eq!(d.reason, RouteReason::AssigneeRunner);
        assert_eq!(d.device.as_deref(), Some("new"));
    }

    #[test]
    fn a_runs_route_is_kept_on_its_record_and_put_back_on_the_next_run() {
        let first = crate::messages::TicketMessage {
            assignee_id: Some("USER#priya".into()),
            route_override: Some("local".into()),
            ..Default::default()
        };
        let kept: std::collections::HashMap<&str, String> =
            carried_fields(&first).into_iter().collect();
        assert_eq!(
            kept,
            [
                (FIELD_ASSIGNEE, "USER#priya".to_string()),
                (FIELD_OVERRIDE, "local".to_string())
            ]
            .into_iter()
            .collect()
        );
        let mut next = crate::messages::TicketMessage::default();
        carry_route(&mut next, |k| kept.get(k).cloned().unwrap_or_default());
        assert_eq!(
            (
                next.assignee_id.as_deref(),
                next.assignee_link.as_deref(),
                next.route_override.as_deref()
            ),
            (Some("USER#priya"), None, Some("local"))
        );
        // A run from before the record kept it: the hand-off's assignee.
        let mut old = crate::messages::TicketMessage::default();
        carry_route(&mut old, |k| {
            if k == "assignee_id" {
                "USER#priya".into()
            } else {
                String::new()
            }
        });
        assert_eq!(old.assignee_id.as_deref(), Some("USER#priya"));
        // An unsettled link is carried while nobody is the member.
        let contested = crate::messages::TicketMessage {
            assignee_link: Some(crate::foryou::ASSIGNEE_CONTESTED.into()),
            ..Default::default()
        };
        let kept: std::collections::HashMap<&str, String> =
            carried_fields(&contested).into_iter().collect();
        let mut next = crate::messages::TicketMessage::default();
        carry_route(&mut next, |k| kept.get(k).cloned().unwrap_or_default());
        assert_eq!(
            next.assignee_link.as_deref(),
            Some(crate::foryou::ASSIGNEE_CONTESTED)
        );
        assert_eq!(next.assignee_id, None);
    }

    #[test]
    fn everything_else_is_the_cloud_with_its_reason() {
        let (p, s) = (policy(), settings());
        let ms = [machine("d", 5)];
        let mut i = input(&p, &s, &ms);
        i.policy = None;
        assert_eq!(decide(&i).reason, RouteReason::LocalRunsOff);
        let mut i = input(&p, &s, &ms);
        i.kill_switch = true;
        assert_eq!(decide(&i).reason, RouteReason::LocalRunsOff);
        let mut i = input(&p, &s, &ms);
        i.assignee = None;
        assert_eq!(decide(&i).reason, RouteReason::Unassigned);
        // Somebody's link names the account but isn't settled: the run
        // says which, so the run page can show what settles it.
        i.unlinked = unlinked_reason(Some(crate::foryou::ASSIGNEE_CONTESTED));
        assert_eq!(decide(&i).reason, RouteReason::JiraLinkContested);
        i.unlinked = unlinked_reason(Some(crate::foryou::ASSIGNEE_NAME_MISMATCH));
        assert_eq!(decide(&i).reason, RouteReason::JiraNameMismatch);
        assert_eq!(unlinked_reason(Some("anything else")), None);
        assert_eq!(unlinked_reason(None), None);
        let mut i = input(&p, &s, &ms);
        i.assignee_name = "CoderHelm";
        assert_eq!(decide(&i).reason, RouteReason::CoderhelmAssignee);
        let mut i = input(&p, &s, &ms);
        i.over = Some(Override::Cloud);
        assert_eq!(decide(&i).reason, RouteReason::OverrideCloud);
        // No GitHub link, or can't read: the policy's refusal.
        let mut i = input(&p, &s, &ms);
        i.assignee = Some(Assignee {
            github_linked: false,
            ..priya()
        });
        assert_eq!(decide(&i).reason, RouteReason::PolicyDenied);
        let mut i = input(&p, &s, &ms);
        i.assignee = Some(Assignee {
            can_read: false,
            ..priya()
        });
        assert_eq!(decide(&i).reason, RouteReason::PolicyDenied);
        let off = PersonSettings {
            on: false,
            ..settings()
        };
        assert_eq!(decide(&input(&p, &off, &ms)).reason, RouteReason::NoRunner);
        assert_eq!(decide(&input(&p, &s, &[])).reason, RouteReason::NoRunner);
        let only_web = LocalRunsPolicy {
            repos: vec!["larkspur/web".into()],
            ..policy()
        };
        assert_eq!(
            decide(&input(&only_web, &s, &ms)).reason,
            RouteReason::PolicyDenied
        );
    }

    #[test]
    fn each_decision_says_why_as_the_run_page_words_it() {
        use WhereWhy as W;
        let (p, s) = (policy(), settings());
        let ms = [machine("d", 5)];
        let why = |i: &Input<'_>| decide(i).why;
        assert_eq!(why(&input(&p, &s, &ms)), W::MachineReady);
        let mut i = input(&p, &s, &ms);
        i.kill_switch = true;
        assert_eq!(why(&i), W::LocalRunsPaused);
        let mut i = input(&p, &s, &ms);
        i.policy = None;
        assert_eq!(why(&i), W::LocalRunsOff);
        let mut i = input(&p, &s, &ms);
        i.assignee = None;
        assert_eq!(why(&i), W::NotAssigned);
        let mut i = input(&p, &s, &ms);
        i.over = Some(Override::Cloud);
        assert_eq!(why(&i), W::ChoseCloud);
        let only_web = LocalRunsPolicy {
            repos: vec!["larkspur/web".into()],
            ..policy()
        };
        assert_eq!(why(&input(&only_web, &s, &ms)), W::TeamCloudRepo);
        let mut i = input(&p, &s, &ms);
        i.assignee = Some(Assignee {
            github_linked: false,
            ..priya()
        });
        assert_eq!(why(&i), W::GithubNotLinked);
        let mut i = input(&p, &s, &ms);
        i.assignee = Some(Assignee {
            can_read: false,
            ..priya()
        });
        assert_eq!(why(&i), W::NoRepoAccess);
        // No machine at all, whatever the switch says.
        let off = PersonSettings {
            on: false,
            ..settings()
        };
        assert_eq!(why(&input(&p, &off, &[])), W::NotSetUp);
        assert_eq!(why(&input(&p, &off, &ms)), W::SwitchedOff);
        let other_repo = PersonSettings {
            repos: vec!["larkspur/web".into()],
            ..settings()
        };
        let d = decide(&input(&p, &other_repo, &ms));
        assert_eq!((d.executor, d.why), (Executor::Cloud, W::RepoNotPicked));
        // The assignee's own "on my machine" goes past the switch.
        let mut i = input(&p, &off, &ms);
        i.over = Some(Override::Local);
        i.override_by_assignee = true;
        let d = decide(&i);
        assert_eq!((d.executor, d.why), (Executor::Local, W::ChoseLocal));
        // Asleep, busy and paused machines wait, each with its reason.
        let d = decide(&input(&p, &s, &[machine("d", 600)]));
        assert_eq!((d.executor, d.why), (Executor::Local, W::MachineOffline));
        let mut busy = machine("d", 5);
        busy.busy = 1;
        assert_eq!(why(&input(&p, &s, &[busy])), W::MachineBusy);
        let mut paused = machine("d", 5);
        paused.paused = true;
        assert_eq!(why(&input(&p, &s, &[paused])), W::MachinePaused);
        let now_cloud = LocalRunsPolicy {
            fallback: Fallback::CloudNow,
            ..policy()
        };
        let d = decide(&input(&now_cloud, &s, &[machine("d", 600)]));
        assert_eq!((d.executor, d.why), (Executor::Cloud, W::MachineOffline));
        let mut m = machine("d", 5);
        m.readiness = vec![Readiness::ClaudeSignedOut];
        assert_eq!(why(&input(&p, &s, &[m])), W::MachineNotReady);
    }

    #[test]
    fn a_machine_that_isnt_ready_is_waited_for_by_default() {
        let (p, s) = (policy(), settings());
        let mut m = machine("d", 5);
        m.readiness = vec![Readiness::DiskNotEncrypted];
        let d = decide(&input(&p, &s, std::slice::from_ref(&m)));
        assert_eq!(
            d,
            Decision {
                executor: Executor::Local,
                reason: RouteReason::AssigneeRunner,
                device: None,
                wait_minutes: Some(None),
                why: W::MachineNotReady,
            }
        );
    }

    #[test]
    fn a_machine_with_a_problem_is_skipped_at_once_under_a_timed_choice() {
        let s = settings();
        let p = LocalRunsPolicy {
            fallback: Fallback::WaitThenCloud,
            ..policy()
        };
        let mut m = machine("d", 5);
        m.readiness = vec![Readiness::ClaudeSignedOut];
        let d = decide(&input(&p, &s, std::slice::from_ref(&m)));
        assert_eq!(d.executor, Executor::Cloud);
        assert_eq!(d.reason, RouteReason::RunnerNotReady);
        let mut old = machine("d", 5);
        old.claude_version = "2.1.200".into();
        let p2 = LocalRunsPolicy {
            min_claude_version: "2.1.330".into(),
            ..p.clone()
        };
        assert_eq!(
            decide(&input(&p2, &s, &[old])).reason,
            RouteReason::RunnerNotReady
        );
        let p3 = LocalRunsPolicy {
            allowed_auth: vec![AuthKind::OrgPlan],
            ..p.clone()
        };
        assert_eq!(
            decide(&input(&p3, &s, &[machine("d", 5)])).reason,
            RouteReason::RunnerNotReady
        );
    }

    #[test]
    fn an_offline_machine_is_waited_for_by_the_fallback() {
        let (p, s) = (policy(), settings());
        let ms = [machine("d", 600)];
        // Nobody chose: wait for the machine, with no move to the cloud
        // after 10 minutes.
        let d = decide(&input(&p, &s, &ms));
        assert_eq!(d.executor, Executor::Local);
        assert_eq!(d.device, None);
        assert_eq!(d.wait_minutes, Some(None));
        // The team's explicit 10 minutes is kept.
        let ten = LocalRunsPolicy {
            fallback: Fallback::WaitThenCloud,
            ..policy()
        };
        assert_eq!(decide(&input(&ten, &s, &ms)).wait_minutes, Some(Some(10)));
        // The person's own explicit 10 minutes for this machine is kept.
        let mut mine = settings();
        mine.machine_offline
            .insert("d".into(), Fallback::WaitThenCloud);
        assert_eq!(decide(&input(&p, &mine, &ms)).wait_minutes, Some(Some(10)));
        // No machine set up: the cloud, as before.
        let d = decide(&input(&p, &s, &[]));
        assert_eq!((d.executor, d.why), (Executor::Cloud, W::NotSetUp));
        let now_cloud = LocalRunsPolicy {
            fallback: Fallback::CloudNow,
            ..policy()
        };
        let d = decide(&input(&now_cloud, &s, &ms));
        assert_eq!(d.executor, Executor::Cloud);
        assert_eq!(d.reason, RouteReason::AssigneeOfflineWaited);
        let wait = LocalRunsPolicy {
            fallback: Fallback::Wait,
            ..policy()
        };
        assert_eq!(decide(&input(&wait, &s, &ms)).wait_minutes, Some(None));
        // A busy machine is waited for too (queued, one at a time).
        let mut busy = machine("d", 5);
        busy.busy = 1;
        let d = decide(&input(&p, &s, &[busy]));
        assert_eq!((d.executor, d.device), (Executor::Local, None));
    }

    #[test]
    fn a_removed_or_long_gone_machine_never_holds_work() {
        let (p, s) = (policy(), settings());
        // Removed (`coderhelm uninstall` told CoderHelm): the cloud, as
        // with no machine.
        let mut removed = machine("d", 600);
        removed.removed = true;
        let d = decide(&input(&p, &s, &[removed]));
        assert_eq!((d.executor, d.why), (Executor::Cloud, W::NotSetUp));
        // Not heard from in a week (the uninstall couldn't tell it): the
        // cloud, with the reason shown, never a silent wait.
        let week = runner_api::machines::MACHINE_GONE_DAYS * 86_400;
        let d = decide(&input(&p, &s, &[machine("d", week + 60)]));
        assert_eq!(
            (d.executor, d.reason, d.why),
            (Executor::Cloud, RouteReason::NoRunner, W::MachineGone)
        );
        // Asleep for a day still waits.
        let d = decide(&input(&p, &s, &[machine("d", 86_400)]));
        assert_eq!((d.executor, d.wait_minutes), (Executor::Local, Some(None)));
    }

    #[test]
    fn an_offer_a_ready_machine_doesnt_claim_waits_by_default() {
        let (p, s) = (policy(), settings());
        let ms = [machine("d", 5)];
        let d = decide(&input(&p, &s, &ms));
        assert_eq!(
            (d.device.as_deref(), d.wait_minutes),
            (Some("d"), Some(None))
        );
        // Under a timed choice the usual claim wait applies (`None`).
        let ten = LocalRunsPolicy {
            fallback: Fallback::WaitThenCloud,
            ..policy()
        };
        let d = decide(&input(&ten, &s, &ms));
        assert_eq!((d.device.as_deref(), d.wait_minutes), (Some("d"), None));
    }

    #[test]
    fn a_fresh_person_is_on_for_every_repo_their_machine_has_ready() {
        // Nothing saved yet: on, every repository the machine reports ready.
        let fresh = PersonSettings::default();
        assert!(fresh.on);
        assert!(fresh.repos.is_empty());
        let p = policy();
        let ms = [machine("d", 5)];
        let d = decide(&input(&p, &fresh, &ms));
        assert_eq!(
            (d.executor, d.device.as_deref()),
            (Executor::Local, Some("d"))
        );
        // A repository the machine doesn't have ready waits, as any other.
        let mut i = input(&p, &fresh, &ms);
        i.repo = "larkspur/web";
        assert_eq!(decide(&i).device, None);
    }

    #[test]
    fn the_preferred_machine_and_its_offline_choice() {
        let p = policy();
        let mut s = settings();
        s.preferred_machine = PreferredMachine::InOrder {
            order: vec!["desk".into(), "laptop".into()],
        };
        let ms = [machine("laptop", 1), machine("desk", 30)];
        assert_eq!(decide(&input(&p, &s, &ms)).device.as_deref(), Some("desk"));
        // The desk machine is off: its own choice is the cloud at once.
        s.machine_offline
            .insert("desk".into(), runner_api::policy::Fallback::CloudNow);
        let off = [machine("desk", 900)];
        assert_eq!(decide(&input(&p, &s, &off)).executor, Executor::Cloud);
        // Container isolation can't run on machines yet: the cloud.
        let c = LocalRunsPolicy {
            isolation: runner_api::policy::Isolation::Container,
            ..policy()
        };
        assert_eq!(
            decide(&input(&c, &settings(), &ms)).reason,
            RouteReason::PolicyDenied
        );
    }

    #[test]
    fn only_the_assignee_can_send_it_to_their_machine() {
        let p = policy();
        let off = PersonSettings {
            on: false,
            ..settings()
        };
        let ms = [machine("d", 5)];
        let mut i = input(&p, &off, &ms);
        i.over = Some(Override::Local);
        i.override_by_assignee = false;
        assert_eq!(decide(&i).executor, Executor::Cloud);
        i.override_by_assignee = true;
        let d = decide(&i);
        assert_eq!(d.executor, Executor::Local);
        assert_eq!(d.reason, RouteReason::OverrideLocal);
    }

    #[test]
    fn every_repo_picked_means_a_machine_that_lists_none_takes_any_repo() {
        // "Any repo you can read": the person picked none, so the runner
        // (0.1.7 and older) reports no repo at all. The ticket goes to
        // the ready machine, never a wait that reads as busy.
        let p = policy();
        let every = PersonSettings {
            repos: Vec::new(),
            ..settings()
        };
        let mut m = machine("d", 5);
        m.ready_repos.clear();
        let ms = [m.clone()];
        let d = decide(&input(&p, &every, &ms));
        assert_eq!(d.executor, Executor::Local, "{d:?}");
        assert_eq!(d.device.as_deref(), Some("d"));
        // A repo the machine says it can't run is still refused: it isn't
        // offered there, and (waiting for the machine by default) it waits
        // and says why.
        m.unready_repos = vec!["larkspur/checkout".into()];
        let ms = [m];
        let d = decide(&input(&p, &every, &ms));
        assert_eq!(d.device, None, "{d:?}");
        assert_eq!(d.why, WhereWhy::MachineNotReady);
    }

    #[test]
    fn an_assigned_route_carries_who_gave_it() {
        assert_eq!(
            super::assigned_by(&super::assigned_route("Alex Kim")),
            Some("Alex Kim")
        );
        assert_eq!(super::assigned_by(&super::assigned_route("")), Some(""));
        assert_eq!(super::assigned_by("cloud"), None);
        assert_eq!(super::assigned_by("cloud_assignedX"), None);
    }
}
