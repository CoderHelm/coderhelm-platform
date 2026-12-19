//! "Where work runs": which router a run goes to, by its kind of work
//! (`runner_api::team_work`), and the decision for one machine of the team.
//!
//! [`pick`] reads the team's row for the run's kind and the run's own
//! choice, if a person made one:
//!
//! - no row, or "The assignee's machine": the assignee rule as before
//!   (`super::route::decide`), unchanged;
//! - "CoderHelm's cloud": the cloud (`kind_cloud`), unless the assignee
//!   chose their own machine for this run;
//! - "A specific machine": [`decide`] for that machine.
//!
//! A person's choice for one run wins over the row: the cloud from anyone,
//! their own machine from the assignee (the assignee rule), a specific
//! machine from whoever gave the work (still only with its owner's
//! consent).
//!
//! [`decide`] offers the run to the machine when it can take it now. When
//! it can't, the run goes to the cloud at once with the reason: removed or
//! its owner gone, no consent from its owner for this kind, the team's
//! policy, paused, offline, a problem it reported, the repository not
//! ready there, or busy past its at-once limit.

use runner_api::machines::{Executor, PersonSettings, RouteReason, WhereWhy};
use runner_api::policy::LocalRunsPolicy;
use runner_api::team_work::{self, KindRoute, Place, WorkKind};

use super::route::{Assignee, Decision, Machine, ONLINE_SECS};

/// A one-off route to one machine, made on Give (or a retry, or the MCP
/// give): `machine:<device id>:<who gave it>`.
pub const MACHINE_ROUTE: &str = "machine";

/// The route for work `by` sends to `device` for this run only.
pub fn machine_route(device: &str, by: &str) -> String {
    let by = by.trim().replace(['\n', '\r'], " ");
    format!("{MACHINE_ROUTE}:{}:{by}", device.trim())
}

/// `(device, who gave it)` when `route` is a one-off machine route.
pub fn machine_of(route: &str) -> Option<(&str, &str)> {
    let rest = route.strip_prefix(MACHINE_ROUTE)?.strip_prefix(':')?;
    let (device, by) = rest.split_once(':').unwrap_or((rest, ""));
    (!device.trim().is_empty()).then(|| (device.trim(), by.trim()))
}

/// The kind from the message's fields (each automatic source keys its
/// tickets in its own way).
pub fn kind_of_fields(
    source: &crate::messages::TicketSource,
    voyage: bool,
    assignee: &str,
    ticket_id: &str,
    title: &str,
) -> WorkKind {
    if voyage {
        return WorkKind::Voyage;
    }
    if let Some(k) = automatic_kind(ticket_id, title) {
        return k;
    }
    if matches!(source, crate::messages::TicketSource::Alert) {
        return WorkKind::Alert;
    }
    if assignee.trim().is_empty() {
        WorkKind::Unassigned
    } else {
        WorkKind::Assigned
    }
}

/// The kind of an automatic ticket CoderHelm filed itself, by the key its
/// source gives it: `SEC-` security fixes (an AWS finding's title says
/// `fix(infra)`), `E2E-FIX-`/`E2E-RM-` flaky and quarantined tests,
/// `E2E-GEN-` new tests, `ALERT-`/`LOG-`/`mainred-` alerts, logs and a red
/// main branch, `HELM-` ticketless Voyages items.
pub fn automatic_kind(ticket_id: &str, title: &str) -> Option<WorkKind> {
    let id = ticket_id.trim();
    let has = |p: &str| id.len() >= p.len() && id[..p.len()].eq_ignore_ascii_case(p);
    if has(crate::security_fixes::TICKET_PREFIX) {
        return Some(
            if title
                .trim_start()
                .to_ascii_lowercase()
                .starts_with("fix(infra)")
            {
                WorkKind::AwsVulnerability
            } else {
                WorkKind::Security
            },
        );
    }
    if has("E2E-FIX-") || has("E2E-RM-") {
        return Some(WorkKind::FlakyTest);
    }
    if has("E2E-GEN-") {
        return Some(WorkKind::Maintenance);
    }
    if has("ALERT-") || has(crate::log_findings::TICKET_PREFIX) || has("mainred-") {
        return Some(WorkKind::Alert);
    }
    if has("HELM-") {
        return Some(WorkKind::Voyage);
    }
    None
}

/// A person's choice for this one run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RunChoice<'a> {
    #[default]
    None,
    /// "Run in cloud", from anyone.
    Cloud,
    /// "Run on my machine", from the assignee.
    Assignee,
    /// One machine, from whoever gave the work.
    Machine { device: &'a str, by: &'a str },
}

/// Which router the run goes to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pick {
    /// The assignee rule (`route::decide`), as before the table.
    AssigneeRule,
    /// The cloud, for this reason.
    Cloud(RouteReason),
    /// One machine of the team ([`decide`]), routed by `by`.
    Machine {
        device: String,
        by: String,
        by_id: String,
        /// Chosen for this run (not the team's row).
        one_off: bool,
    },
}

/// The router for a run of `kind`, by the team's table and the run's own
/// choice.
pub fn pick(kind: WorkKind, routes: &[KindRoute], choice: RunChoice<'_>) -> Pick {
    match choice {
        RunChoice::Cloud | RunChoice::Assignee => return Pick::AssigneeRule,
        RunChoice::Machine { device, by } => {
            return Pick::Machine {
                device: device.to_string(),
                by: by.to_string(),
                by_id: String::new(),
                one_off: true,
            }
        }
        RunChoice::None => {}
    }
    let Some(row) = team_work::route_of(routes, kind) else {
        return Pick::AssigneeRule;
    };
    match row.place {
        Place::Assignee if kind.has_assignee() => Pick::AssigneeRule,
        Place::Assignee | Place::Cloud => Pick::Cloud(RouteReason::KindCloud),
        Place::Machine => Pick::Machine {
            device: row.device_id.clone(),
            by: row.set_by.clone(),
            by_id: row.set_by_id.clone(),
            one_off: false,
        },
    }
}

/// Everything the decision for one machine reads.
#[derive(Debug, Clone)]
pub struct TeamInput<'a> {
    pub kill_switch: bool,
    pub policy: Option<&'a LocalRunsPolicy>,
    /// `owner/name`.
    pub repo: &'a str,
    pub kind: WorkKind,
    /// The machine as the router sees it, with what it holds now; `None`
    /// when it isn't one of the team's.
    pub machine: Option<Machine>,
    /// The machine's owner as a member; `None` when they left the team.
    pub owner: Option<Assignee>,
    /// The owner's settings (their consent, pause and repositories).
    pub owner_settings: Option<&'a PersonSettings>,
    pub now: i64,
}

fn cloud(reason: RouteReason) -> Decision {
    Decision::cloud(reason, WhereWhy::of_reason(reason))
}

/// The decision for one machine: offered now, or the cloud with why.
pub fn decide(i: &TeamInput<'_>) -> Decision {
    let policy = match i.policy {
        Some(p) if p.on() && !i.kill_switch => p,
        _ => return cloud(RouteReason::LocalRunsOff),
    };
    if !policy.isolation.available() {
        return cloud(RouteReason::PolicyDenied);
    }
    let (Some(m), Some(owner)) = (i.machine.as_ref().filter(|m| !m.removed), &i.owner) else {
        return cloud(RouteReason::TeamMachineGone);
    };
    let consented = i
        .owner_settings
        .is_some_and(|s| team_work::allows(&s.team_work, &m.device_id, i.kind));
    if !consented {
        return cloud(RouteReason::TeamMachineNoConsent);
    }
    if !policy.repo_allowed(i.repo)
        || !policy.person_allowed(&owner.user_id, &owner.role)
        || !owner.github_linked
        || !owner.can_read
    {
        return cloud(RouteReason::PolicyDenied);
    }
    if m.paused || i.owner_settings.is_some_and(|s| s.paused) {
        return cloud(RouteReason::TeamMachinePaused);
    }
    // The owner's choice for this machine when it can't take work now,
    // else the team's: by default, the work waits for the machine (up to
    // the longest hold), offered to it alone.
    let waits = i
        .owner_settings
        .and_then(|s| s.machine_offline.get(&m.device_id).copied())
        .unwrap_or(policy.fallback)
        == runner_api::policy::Fallback::Wait;
    let wait_for = |why: RouteReason| {
        if waits {
            Decision {
                executor: Executor::Local,
                reason: RouteReason::TeamMachine,
                device: Some(m.device_id.clone()),
                wait_minutes: Some(None),
                why: WhereWhy::of_reason(why),
            }
        } else {
            cloud(why)
        }
    };
    if i.now - m.last_seen > ONLINE_SECS {
        return wait_for(RouteReason::TeamMachineOffline);
    }
    if !m.readiness.is_empty()
        || !runner_api::at_least(&m.claude_version, &policy.min_claude_version)
        || !runner_api::at_least(&m.runner_version, &policy.min_runner_version)
        || !policy.auth_allowed(m.auth)
    {
        return wait_for(RouteReason::TeamMachineNotReady);
    }
    let repo = i.repo.to_ascii_lowercase();
    let picked = i.owner_settings.is_none_or(|s| {
        s.repos.is_empty() || s.repos.iter().any(|r| r.eq_ignore_ascii_case(i.repo))
    });
    if !super::route::takes_repo(m, &repo) || !picked {
        return cloud(RouteReason::TeamMachineNoRepo);
    }
    if m.busy >= m.free_slots {
        return wait_for(RouteReason::TeamMachineBusy);
    }
    Decision {
        executor: Executor::Local,
        reason: RouteReason::TeamMachine,
        device: Some(m.device_id.clone()),
        wait_minutes: waits.then_some(None),
        why: WhereWhy::of_reason(RouteReason::TeamMachine),
    }
}

/// The reason a team run's wait for its claim ends with, when the machine
/// never claimed the offer.
pub const LATE_REASON: RouteReason = RouteReason::TeamMachineOffline;

/// One of the team's machines, as the admin's save checks it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TeamMachine {
    pub device_id: String,
    pub machine_name: String,
    pub person_id: String,
    pub person_name: String,
    /// Not removed, and its owner is still on the team.
    pub live: bool,
    /// The kinds of team work its owner allows on it.
    pub consent: Vec<WorkKind>,
}

/// A person's choice of one machine for one run they start (Give, Retry,
/// the MCP start): only an admin, or the machine's own owner, may pick a
/// machine; it must be live and its owner must allow `kind` of team work
/// there. `Ok` carries the route the run takes.
pub fn one_off(
    machines: &[TeamMachine],
    device: &str,
    kind: WorkKind,
    giver_id: &str,
    giver_name: &str,
    giver_is_admin: bool,
) -> Result<String, String> {
    let Some(m) = machines.iter().find(|m| m.device_id == device && m.live) else {
        return Err("That machine isn't one of the team's any more.".into());
    };
    let own = m.person_id == giver_id;
    if !own && !giver_is_admin {
        return Err("Only an admin, or the machine's owner, can send work to a machine.".into());
    }
    if !own && !m.consent.contains(&kind) {
        let first = m.person_name.split(' ').next().unwrap_or("");
        return Err(format!(
            "{} hasn't allowed {} as team work on {}.",
            if first.is_empty() { "Its owner" } else { first },
            kind.label().to_lowercase(),
            m.machine_name
        ));
    }
    Ok(machine_route(&m.device_id, giver_name))
}

/// Who is saving the table.
#[derive(Debug, Clone, Copy)]
pub struct Saver<'a> {
    pub name: &'a str,
    pub id: &'a str,
    pub at: &'a str,
}

/// The table as saved: each machine row checked against the machine's
/// owner's consent, with its owner filled in, and who chose it (a row that
/// didn't change keeps who chose it first). Rows equal to the default are
/// dropped.
pub fn stamp(
    rows: &[KindRoute],
    before: &[KindRoute],
    machines: &[TeamMachine],
    by: Saver<'_>,
) -> Result<Vec<KindRoute>, String> {
    if let Some(why) = team_work::invalid(rows) {
        return Err(why);
    }
    let mut out = Vec::new();
    for r in rows {
        let Some(kind) = r.kind else { continue };
        let mut row = KindRoute {
            kind: Some(kind),
            place: r.place,
            ..Default::default()
        };
        if r.place == Place::Machine {
            let Some(m) = machines
                .iter()
                .find(|m| m.device_id == r.device_id && m.live)
            else {
                return Err(format!(
                    "That machine isn't one of the team's any more. Pick another for {}.",
                    kind.label()
                ));
            };
            if !m.consent.contains(&kind) {
                let first = m.person_name.split(' ').next().unwrap_or("Its owner");
                return Err(format!(
                    "{} hasn't allowed {} as team work on {}. They turn it on in Your machine, under Run team work here.",
                    if first.is_empty() { "Its owner" } else { first },
                    kind.label().to_lowercase(),
                    m.machine_name
                ));
            }
            row.device_id = m.device_id.clone();
            row.person_id = m.person_id.clone();
        } else if r.place == kind.default_place() {
            continue;
        }
        let same = team_work::route_of(before, kind)
            .filter(|b| b.place == row.place && b.device_id == row.device_id);
        match same {
            Some(b) => {
                row.set_by = b.set_by.clone();
                row.set_by_id = b.set_by_id.clone();
                row.set_at = b.set_at.clone();
            }
            None => {
                row.set_by = by.name.to_string();
                row.set_by_id = by.id.to_string();
                row.set_at = by.at.to_string();
            }
        }
        out.push(row);
    }
    out.sort_by_key(|r| r.kind);
    Ok(out)
}

/// One of the team's live machines, as the "Run on" menu shows it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunOnMachine {
    pub device_id: String,
    pub machine_name: String,
    pub person_id: String,
    pub person_name: String,
    /// The machine list's state: `ready`, `not_ready`, `offline`, `paused`.
    pub state: String,
    /// It holds a run now.
    pub busy: bool,
    /// The kinds of team work its owner allows on it.
    pub consent: Vec<WorkKind>,
    /// The repositories ready on it, `owner/name`.
    pub ready_repos: Vec<String>,
}

/// Everything the "Run on" menu reads.
#[derive(Debug, Clone)]
pub struct RunOnInput<'a> {
    pub kind: WorkKind,
    /// `owner/name` the work is for; empty when it spans repositories (a
    /// bulk selection).
    pub repo: &'a str,
    pub routes: &'a [KindRoute],
    pub machines: &'a [RunOnMachine],
    pub caller_id: &'a str,
    pub caller_is_admin: bool,
    /// The team allows runs on machines (policy on, not paused).
    pub local_runs_on: bool,
}

/// The cloud's label on the menu.
pub const CLOUD_LABEL: &str = "CoderHelm cloud";

/// A person's first name as people say it: "Priya" from "Priya Raman", and
/// from a login like "priya-raman" when no display name was given.
pub fn first_name(person: &str) -> String {
    let w = person
        .split(|c: char| c.is_whitespace() || matches!(c, '-' | '_' | '.'))
        .find(|w| !w.is_empty())
        .unwrap_or("");
    let mut c = w.chars();
    match c.next() {
        Some(f) => f.to_uppercase().chain(c).collect(),
        None => String::new(),
    }
}

/// "Sam's workstation"; a name that already says whose it is stays as it is.
pub fn machine_words(person: &str, machine: &str) -> String {
    let first = first_name(person);
    let first = first.as_str();
    if first.is_empty() || machine.to_lowercase().contains(&first.to_lowercase()) {
        return machine.to_string();
    }
    format!("{first}'s {machine}")
}

fn status_of(m: &RunOnMachine) -> &'static str {
    match m.state.as_str() {
        "paused" => "paused",
        "ready" if m.busy => "busy",
        "ready" => "online",
        _ => "offline",
    }
}

/// The "Run on" menu for one action: the team's default for the kind, the
/// cloud, the person's own machines, and (for an admin) the teammates'
/// machines. Only an admin or a machine's owner may pick a machine
/// ([`one_off`]); a machine whose owner hasn't allowed the kind, or that
/// doesn't have the repository ready, is shown with why and can't be
/// picked. Someone who may pick nothing sees the default only.
pub fn run_on(i: &RunOnInput<'_>) -> team_work::RunOn {
    use team_work::{RunOn, RunOnOption};
    let kind_words = i.kind.label().to_lowercase();
    let option = |m: &RunOnMachine| {
        let mine = m.person_id == i.caller_id;
        let first = first_name(&m.person_name);
        let first = first.as_str();
        // "this Mac Studio", or "Priya's MacBook" when its name says whose.
        let this = if !first.is_empty()
            && m.machine_name
                .to_lowercase()
                .contains(&first.to_lowercase())
        {
            m.machine_name.clone()
        } else {
            format!("this {}", m.machine_name)
        };
        let consent_missing = !m.consent.contains(&i.kind);
        let why = if consent_missing {
            if mine {
                format!("You haven't allowed {kind_words} on {this}")
            } else {
                format!(
                    "{} hasn't allowed {kind_words} on {this}",
                    if first.is_empty() { "Its owner" } else { first }
                )
            }
        } else if !i.repo.trim().is_empty()
            // No repo listed: its person picked none, so it takes any.
            && !m.ready_repos.is_empty()
            && !m
                .ready_repos
                .iter()
                .any(|r| r.eq_ignore_ascii_case(i.repo.trim()))
        {
            format!("No repo picked for {}", i.repo.trim())
        } else {
            String::new()
        };
        RunOnOption {
            value: format!("machine:{}", m.device_id),
            label: if mine {
                m.machine_name.clone()
            } else {
                machine_words(&m.person_name, &m.machine_name)
            },
            group: if mine { "mine" } else { "team" }.into(),
            machine_name: m.machine_name.clone(),
            person_name: m.person_name.clone(),
            status: status_of(m).into(),
            default: false,
            disabled: !why.is_empty(),
            why,
            // Their own machine, held back only by their own consent: the
            // menu offers "Allow <kind> here" in place.
            can_allow: mine && consent_missing,
        }
    };
    let cloud = RunOnOption {
        value: "cloud".into(),
        label: CLOUD_LABEL.into(),
        group: "cloud".into(),
        ..Default::default()
    };
    // What the team's row picks with nothing chosen for this run.
    let default = if !i.local_runs_on {
        cloud.clone()
    } else {
        match pick(i.kind, i.routes, RunChoice::None) {
            Pick::Machine { device, .. } => i
                .machines
                .iter()
                .find(|m| m.device_id == device)
                .map(|m| RunOnOption {
                    disabled: false,
                    why: String::new(),
                    ..option(m)
                })
                .unwrap_or_else(|| cloud.clone()),
            Pick::AssigneeRule if i.kind.has_assignee() => RunOnOption {
                value: "assignee".into(),
                label: "Where the run started".into(),
                group: "cloud".into(),
                ..Default::default()
            },
            _ => cloud.clone(),
        }
    };
    let own = i.machines.iter().any(|m| m.person_id == i.caller_id);
    let can_choose = i.local_runs_on && (i.caller_is_admin || own);
    let mut options = Vec::new();
    if can_choose {
        options.push(cloud);
        options.extend(
            i.machines
                .iter()
                .filter(|m| m.person_id == i.caller_id)
                .map(option),
        );
        if i.caller_is_admin {
            options.extend(
                i.machines
                    .iter()
                    .filter(|m| m.person_id != i.caller_id)
                    .map(option),
            );
        }
    }
    match options.iter_mut().find(|o| o.value == default.value) {
        Some(o) => {
            o.default = true;
            // The team's default is always pickable: it is what happens
            // with nothing chosen.
            o.disabled = false;
            o.why.clear();
            o.can_allow = false;
        }
        None => options.insert(
            0,
            RunOnOption {
                default: true,
                ..default.clone()
            },
        ),
    }
    RunOn {
        kind: Some(i.kind),
        can_choose,
        default: default.value,
        default_label: default.label,
        options,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use runner_api::policy::{Fallback, Mode};
    use runner_api::{AuthKind, Readiness};

    const NOW: i64 = 1_800_000_000;
    const REPO: &str = "larkspur/checkout";

    fn policy() -> LocalRunsPolicy {
        LocalRunsPolicy {
            mode: Mode::Allow,
            ..Default::default()
        }
    }

    fn desk() -> Machine {
        Machine {
            device_id: "dev-desk".into(),
            last_seen: NOW - 5,
            ready_repos: vec![REPO.into()],
            free_slots: 1,
            claude_version: "2.1.352".into(),
            runner_version: "0.1.0".into(),
            auth: AuthKind::PersonalPlan,
            ..Default::default()
        }
    }

    fn owner() -> Assignee {
        Assignee {
            user_id: "USER#robin".into(),
            role: "member".into(),
            github_linked: true,
            can_read: true,
        }
    }

    fn consenting(kinds: &[WorkKind]) -> PersonSettings {
        let mut s = PersonSettings::default();
        s.team_work.insert("dev-desk".into(), kinds.to_vec());
        s
    }

    fn input<'a>(p: &'a LocalRunsPolicy, s: &'a PersonSettings, m: Machine) -> TeamInput<'a> {
        TeamInput {
            kill_switch: false,
            policy: Some(p),
            repo: "Larkspur/Checkout",
            kind: WorkKind::Security,
            machine: Some(m),
            owner: Some(owner()),
            owner_settings: Some(s),
            now: NOW,
        }
    }

    fn row(kind: WorkKind, place: Place) -> KindRoute {
        KindRoute {
            kind: Some(kind),
            place,
            device_id: if place == Place::Machine {
                "dev-desk".into()
            } else {
                String::new()
            },
            set_by: "Alex Kim".into(),
            set_by_id: "USER#alex".into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_ready_consenting_machine_takes_the_run() {
        let (p, s) = (policy(), consenting(&[WorkKind::Security]));
        let d = decide(&input(&p, &s, desk()));
        assert_eq!(d.executor, Executor::Local);
        assert_eq!(d.reason, RouteReason::TeamMachine);
        assert_eq!(d.device.as_deref(), Some("dev-desk"));
        // By default an offer it doesn't claim waits for it.
        assert_eq!(d.wait_minutes, Some(None));
        let timed = LocalRunsPolicy {
            fallback: Fallback::WaitThenCloud,
            ..policy()
        };
        assert_eq!(decide(&input(&timed, &s, desk())).wait_minutes, None);
    }

    #[test]
    fn by_default_routed_work_waits_for_its_machine_with_why() {
        let (p, s) = (policy(), consenting(&[WorkKind::Security]));
        let waits = |m: Machine| {
            let d = decide(&input(&p, &s, m));
            (d.executor, d.device, d.wait_minutes, d.why)
        };
        let mut off = desk();
        off.last_seen = NOW - 600;
        assert_eq!(
            waits(off),
            (
                Executor::Local,
                Some("dev-desk".into()),
                Some(None),
                WhereWhy::MachineOffline
            )
        );
        let mut busy = desk();
        busy.busy = 1;
        assert_eq!(waits(busy).3, WhereWhy::MachineBusy);
        let mut sick = desk();
        sick.readiness = vec![Readiness::DiskNotEncrypted];
        assert_eq!(waits(sick).3, WhereWhy::MachineNotReady);
        // The owner's own timed choice for the machine is kept.
        let mut own = s.clone();
        own.machine_offline
            .insert("dev-desk".into(), Fallback::WaitThenCloud);
        let mut off = desk();
        off.last_seen = NOW - 600;
        assert_eq!(
            decide(&input(&p, &own, off)).reason,
            RouteReason::TeamMachineOffline
        );
        // Removed: never waits.
        let mut gone = desk();
        gone.removed = true;
        assert_eq!(decide(&input(&p, &s, gone)).executor, Executor::Cloud);
    }

    #[test]
    fn without_the_owners_consent_for_the_kind_it_is_the_cloud() {
        let p = policy();
        for s in [
            PersonSettings::default(),
            consenting(&[WorkKind::Alert]),
            consenting(&[]),
        ] {
            let d = decide(&input(&p, &s, desk()));
            assert_eq!(
                (d.executor, d.reason),
                (Executor::Cloud, RouteReason::TeamMachineNoConsent)
            );
        }
        // Consent on another machine of theirs doesn't count for this one.
        let mut s = PersonSettings::default();
        s.team_work
            .insert("dev-laptop".into(), vec![WorkKind::Security]);
        assert_eq!(
            decide(&input(&p, &s, desk())).reason,
            RouteReason::TeamMachineNoConsent
        );
    }

    #[test]
    fn every_fallback_has_its_reason() {
        // Under a timed choice: the cloud, with why.
        let p = LocalRunsPolicy {
            fallback: Fallback::WaitThenCloud,
            ..policy()
        };
        let s = consenting(&[WorkKind::Security]);
        let reason = |i: TeamInput<'_>| {
            let d = decide(&i);
            assert_eq!(d.executor, Executor::Cloud);
            assert_eq!(d.device, None);
            d.reason
        };
        // Offline.
        let mut m = desk();
        m.last_seen = NOW - 600;
        assert_eq!(reason(input(&p, &s, m)), RouteReason::TeamMachineOffline);
        // Busy beyond its at-once limit.
        let mut m = desk();
        m.busy = 1;
        assert_eq!(reason(input(&p, &s, m)), RouteReason::TeamMachineBusy);
        let mut m = desk();
        m.free_slots = 2;
        m.busy = 1;
        assert_eq!(decide(&input(&p, &s, m)).executor, Executor::Local);
        // Paused on the machine, or by its owner from the dashboard.
        let mut m = desk();
        m.paused = true;
        assert_eq!(reason(input(&p, &s, m)), RouteReason::TeamMachinePaused);
        let mut paused = s.clone();
        paused.paused = true;
        assert_eq!(
            reason(input(&p, &paused, desk())),
            RouteReason::TeamMachinePaused
        );
        // Lacks the repository: not ready there, or not one the owner runs.
        let mut m = desk();
        m.ready_repos = vec!["larkspur/web".into()];
        assert_eq!(reason(input(&p, &s, m)), RouteReason::TeamMachineNoRepo);
        let mut only_web = s.clone();
        only_web.repos = vec!["larkspur/web".into()];
        assert_eq!(
            reason(input(&p, &only_web, desk())),
            RouteReason::TeamMachineNoRepo
        );
        // Lists no repo at all: its owner picked none, so it takes any.
        let mut m = desk();
        m.ready_repos.clear();
        assert_eq!(decide(&input(&p, &s, m)).executor, Executor::Local);
        // A problem it reported, or a version or sign-in the team refuses.
        let mut m = desk();
        m.readiness = vec![Readiness::ClaudeSignedOut];
        assert_eq!(reason(input(&p, &s, m)), RouteReason::TeamMachineNotReady);
        let old = LocalRunsPolicy {
            min_runner_version: "0.9.0".into(),
            ..p.clone()
        };
        assert_eq!(
            reason(input(&old, &s, desk())),
            RouteReason::TeamMachineNotReady
        );
        // Removed, not the team's, or its owner left.
        let mut m = desk();
        m.removed = true;
        assert_eq!(reason(input(&p, &s, m)), RouteReason::TeamMachineGone);
        let mut i = input(&p, &s, desk());
        i.machine = None;
        assert_eq!(reason(i), RouteReason::TeamMachineGone);
        let mut i = input(&p, &s, desk());
        i.owner = None;
        assert_eq!(reason(i), RouteReason::TeamMachineGone);
        // The team's policy: off, the kill switch, the repo or the person.
        let mut i = input(&p, &s, desk());
        i.policy = None;
        assert_eq!(reason(i), RouteReason::LocalRunsOff);
        let mut i = input(&p, &s, desk());
        i.kill_switch = true;
        assert_eq!(reason(i), RouteReason::LocalRunsOff);
        let web_only = LocalRunsPolicy {
            repos: vec!["larkspur/web".into()],
            ..policy()
        };
        assert_eq!(
            reason(input(&web_only, &s, desk())),
            RouteReason::PolicyDenied
        );
        let mut i = input(&p, &s, desk());
        i.owner = Some(Assignee {
            can_read: false,
            ..owner()
        });
        assert_eq!(reason(i), RouteReason::PolicyDenied);
    }

    #[test]
    fn each_kinds_row_picks_its_router() {
        // No row: the assignee rule, as before the table, for every kind.
        for k in WorkKind::ALL {
            assert_eq!(pick(*k, &[], RunChoice::None), Pick::AssigneeRule, "{k:?}");
        }
        for k in WorkKind::ALL {
            let cloud = [row(*k, Place::Cloud)];
            assert_eq!(
                pick(*k, &cloud, RunChoice::None),
                Pick::Cloud(RouteReason::KindCloud),
                "{k:?}"
            );
            let machine = [row(*k, Place::Machine)];
            assert_eq!(
                pick(*k, &machine, RunChoice::None),
                Pick::Machine {
                    device: "dev-desk".into(),
                    by: "Alex Kim".into(),
                    by_id: "USER#alex".into(),
                    one_off: false
                },
                "{k:?}"
            );
            let assignee = [row(*k, Place::Assignee)];
            let want = if k.has_assignee() {
                Pick::AssigneeRule
            } else {
                Pick::Cloud(RouteReason::KindCloud)
            };
            assert_eq!(pick(*k, &assignee, RunChoice::None), want, "{k:?}");
        }
        // Another kind's row doesn't touch this one.
        let alerts = [row(WorkKind::Alert, Place::Machine)];
        assert_eq!(
            pick(WorkKind::Security, &alerts, RunChoice::None),
            Pick::AssigneeRule
        );
    }

    #[test]
    fn a_persons_choice_for_one_run_wins_over_the_row() {
        let rows = [row(WorkKind::Security, Place::Machine)];
        assert_eq!(
            pick(WorkKind::Security, &rows, RunChoice::Cloud),
            Pick::AssigneeRule
        );
        assert_eq!(
            pick(WorkKind::Security, &rows, RunChoice::Assignee),
            Pick::AssigneeRule
        );
        let cloud = [row(WorkKind::Assigned, Place::Cloud)];
        assert_eq!(
            pick(WorkKind::Assigned, &cloud, RunChoice::Assignee),
            Pick::AssigneeRule
        );
        assert_eq!(
            pick(
                WorkKind::Assigned,
                &cloud,
                RunChoice::Machine {
                    device: "dev-lab",
                    by: "Sam Lee"
                }
            ),
            Pick::Machine {
                device: "dev-lab".into(),
                by: "Sam Lee".into(),
                by_id: String::new(),
                one_off: true
            }
        );
    }

    fn robins_desk(consent: &[WorkKind]) -> TeamMachine {
        TeamMachine {
            device_id: "dev-desk".into(),
            machine_name: "Robin's Mac Studio".into(),
            person_id: "USER#robin".into(),
            person_name: "Robin Ortiz".into(),
            live: true,
            consent: consent.to_vec(),
        }
    }

    const ALEX: Saver<'static> = Saver {
        name: "Alex Kim",
        id: "USER#alex",
        at: "2026-12-17T10:00:00Z",
    };

    #[test]
    fn a_machine_is_a_choice_only_with_its_owners_consent_for_the_kind() {
        let rows = [row(WorkKind::Security, Place::Machine)];
        let err = stamp(&rows, &[], &[robins_desk(&[WorkKind::Alert])], ALEX).unwrap_err();
        assert!(err.contains("Robin hasn't allowed security fixes"), "{err}");
        assert!(err.contains("Run team work here"), "{err}");
        let err = stamp(&rows, &[], &[robins_desk(&[])], ALEX).unwrap_err();
        assert!(err.contains("hasn't allowed"), "{err}");
        // Removed, or its owner left: not a choice.
        let mut gone = robins_desk(&[WorkKind::Security]);
        gone.live = false;
        assert!(stamp(&rows, &[], &[gone], ALEX).is_err());
        assert!(stamp(&rows, &[], &[], ALEX).is_err());
        let ok = stamp(&rows, &[], &[robins_desk(&[WorkKind::Security])], ALEX).unwrap();
        assert_eq!(ok[0].person_id, "USER#robin");
        assert_eq!(ok[0].set_by, "Alex Kim");
        assert_eq!(ok[0].set_by_id, "USER#alex");
    }

    #[test]
    fn a_saved_row_keeps_who_chose_it_and_defaults_are_dropped() {
        let m = [robins_desk(&[WorkKind::Security])];
        let first = stamp(&[row(WorkKind::Security, Place::Machine)], &[], &m, ALEX).unwrap();
        let sam = Saver {
            name: "Sam Lee",
            id: "USER#sam",
            at: "2026-12-18T09:00:00Z",
        };
        let rows = [
            row(WorkKind::Security, Place::Machine),
            row(WorkKind::Alert, Place::Cloud),
            row(WorkKind::Assigned, Place::Assignee),
            row(WorkKind::Maintenance, Place::Cloud),
        ];
        let again = stamp(&rows, &first, &m, sam).unwrap();
        assert_eq!(again.len(), 1, "defaults aren't kept: {again:?}");
        assert_eq!(again[0].set_by, "Alex Kim");
        // A changed default is kept, by who changed it.
        let to_cloud = stamp(&[row(WorkKind::Assigned, Place::Cloud)], &first, &m, sam).unwrap();
        assert_eq!(to_cloud[0].kind, Some(WorkKind::Assigned));
        assert_eq!(to_cloud[0].set_by, "Sam Lee");
        // A bad table is refused whole.
        assert!(stamp(&[row(WorkKind::Alert, Place::Assignee)], &[], &m, sam).is_err());
    }

    #[test]
    fn a_one_off_machine_needs_an_admin_or_its_owner_and_consent() {
        let m = [robins_desk(&[WorkKind::Assigned])];
        let ok = one_off(
            &m,
            "dev-desk",
            WorkKind::Assigned,
            "USER#alex",
            "Alex Kim",
            true,
        )
        .unwrap();
        assert_eq!(machine_of(&ok), Some(("dev-desk", "Alex Kim")));
        // A member who isn't its owner can't.
        assert!(
            one_off(&m, "dev-desk", WorkKind::Assigned, "USER#sam", "Sam", false)
                .unwrap_err()
                .contains("Only an admin")
        );
        // An admin can't without consent for the kind.
        assert!(one_off(
            &m,
            "dev-desk",
            WorkKind::Unassigned,
            "USER#alex",
            "Alex",
            true
        )
        .unwrap_err()
        .contains("hasn't allowed"));
        // The owner sends their own work to their own machine: their plan.
        assert!(one_off(
            &m,
            "dev-desk",
            WorkKind::Unassigned,
            "USER#robin",
            "Robin",
            false
        )
        .is_ok());
        assert!(one_off(
            &m,
            "dev-gone",
            WorkKind::Assigned,
            "USER#alex",
            "Alex",
            true
        )
        .is_err());
    }

    #[test]
    fn a_one_off_machine_route_carries_the_device_and_who_gave_it() {
        let r = machine_route("dev-desk", "Sam Lee");
        assert_eq!(machine_of(&r), Some(("dev-desk", "Sam Lee")));
        assert_eq!(machine_of("machine:dev-desk"), Some(("dev-desk", "")));
        assert_eq!(machine_of("machine:"), None);
        assert_eq!(machine_of("machinery"), None);
        assert_eq!(machine_of("cloud"), None);
    }

    fn mac(id: &str, person: &str, name: &str, owner: &str, consent: &[WorkKind]) -> RunOnMachine {
        RunOnMachine {
            device_id: id.into(),
            machine_name: name.into(),
            person_id: person.into(),
            person_name: owner.into(),
            state: "ready".into(),
            busy: false,
            consent: consent.to_vec(),
            ready_repos: vec!["acme/web".into()],
        }
    }

    fn run_on_input<'a>(
        machines: &'a [RunOnMachine],
        routes: &'a [KindRoute],
        caller: &'a str,
        admin: bool,
    ) -> RunOnInput<'a> {
        RunOnInput {
            kind: WorkKind::Security,
            repo: "acme/web",
            routes,
            machines,
            caller_id: caller,
            caller_is_admin: admin,
            local_runs_on: true,
        }
    }

    #[test]
    fn an_admin_sees_the_cloud_their_own_and_the_teams_machines_with_why_one_cant_be_picked() {
        let mut busy = mac(
            "dev-dana",
            "USER#dana",
            "MacBook Air",
            "Dana Cruz",
            &[WorkKind::Security],
        );
        busy.busy = true;
        let mut other_repo = mac(
            "dev-lee",
            "USER#lee",
            "Mac mini",
            "Lee Park",
            &[WorkKind::Security],
        );
        other_repo.ready_repos = vec!["acme/api".into()];
        let ms = [
            mac(
                "dev-mine",
                "USER#alex",
                "MacBook Pro",
                "Alex Kim",
                &[WorkKind::Security],
            ),
            mac(
                "dev-sam",
                "USER#sam",
                "Mac Studio",
                "Sam Lee",
                &[WorkKind::Alert],
            ),
            busy,
            other_repo,
        ];
        let r = run_on(&run_on_input(&ms, &[], "USER#alex", true));
        assert!(r.can_choose);
        assert_eq!(r.default, "cloud");
        assert_eq!(r.default_label, CLOUD_LABEL);
        let v: Vec<(&str, &str, &str, bool)> = r
            .options
            .iter()
            .map(|o| {
                (
                    o.value.as_str(),
                    o.group.as_str(),
                    o.status.as_str(),
                    o.disabled,
                )
            })
            .collect();
        assert_eq!(
            v,
            vec![
                ("cloud", "cloud", "", false),
                ("machine:dev-mine", "mine", "online", false),
                ("machine:dev-sam", "team", "online", true),
                ("machine:dev-dana", "team", "busy", false),
                ("machine:dev-lee", "team", "online", true),
            ]
        );
        assert!(r.options[0].default);
        assert_eq!(r.options[2].label, "Sam's Mac Studio");
        assert_eq!(
            r.options[2].why,
            "Sam hasn't allowed security fixes on this Mac Studio"
        );
        assert_eq!(r.options[4].why, "No repo picked for acme/web");
        // A machine that lists no repo: its owner picked none, so it
        // takes any (runners up to 0.1.7 report nothing then).
        let mut any = ms.clone();
        any[3].ready_repos.clear();
        let r_any = run_on(&run_on_input(&any, &[], "USER#alex", true));
        assert!(!r_any.options[4].disabled, "{:?}", r_any.options[4]);
        assert_eq!(r_any.options[4].why, "");
        // A bulk selection names no repository: only consent is checked.
        let bulk = run_on(&RunOnInput {
            repo: "",
            ..run_on_input(&ms, &[], "USER#alex", true)
        });
        assert!(!bulk.options[4].disabled);
    }

    #[test]
    fn a_member_sees_only_their_own_machines_and_without_one_the_default_only() {
        let ms = [
            mac("dev-mine", "USER#alex", "MacBook Pro", "Alex Kim", &[]),
            mac(
                "dev-sam",
                "USER#sam",
                "Mac Studio",
                "Sam Lee",
                &[WorkKind::Security],
            ),
        ];
        let r = run_on(&run_on_input(&ms, &[], "USER#alex", false));
        assert!(r.can_choose);
        assert_eq!(
            r.options
                .iter()
                .map(|o| o.value.as_str())
                .collect::<Vec<_>>(),
            vec!["cloud", "machine:dev-mine"]
        );
        // Their own machine still needs the kind turned on there.
        assert!(r.options[1].disabled);
        assert_eq!(
            r.options[1].why,
            "You haven't allowed security fixes on this MacBook Pro"
        );
        // Their own machine, held back only by consent: allowed from the menu.
        assert!(r.options[1].can_allow);
        let none = run_on(&run_on_input(&ms, &[], "USER#robin", false));
        assert!(!none.can_choose);
        assert_eq!(none.options.len(), 1);
        assert!(none.options[0].default);
        // Runs on machines off for the team: the cloud only, for anyone.
        let off = run_on(&RunOnInput {
            local_runs_on: false,
            ..run_on_input(&ms, &[], "USER#alex", true)
        });
        assert!(!off.can_choose);
        assert_eq!(off.default, "cloud");
    }

    #[test]
    fn the_default_is_what_the_teams_row_picks() {
        let ms = [mac(
            "dev-sam",
            "USER#sam",
            "Mac Studio",
            "Sam Lee",
            &[WorkKind::Security],
        )];
        let routes = [KindRoute {
            kind: Some(WorkKind::Security),
            place: Place::Machine,
            device_id: "dev-sam".into(),
            ..Default::default()
        }];
        let admin = run_on(&run_on_input(&ms, &routes, "USER#alex", true));
        assert_eq!(admin.default, "machine:dev-sam");
        assert_eq!(admin.default_label, "Sam's Mac Studio");
        assert!(admin.options.iter().find(|o| o.default).unwrap().value == "machine:dev-sam");
        // Someone who can't pick still sees where it goes.
        let member = run_on(&run_on_input(&ms, &routes, "USER#robin", false));
        assert_eq!(member.options.len(), 1);
        assert_eq!(member.options[0].label, "Sam's Mac Studio");
        // CI fixes go where the run started unless the row names a machine.
        let ci = run_on(&RunOnInput {
            kind: WorkKind::CiAndReview,
            ..run_on_input(&ms, &[], "USER#alex", true)
        });
        assert_eq!(ci.default, "assignee");
        assert_eq!(ci.options[0].label, "Where the run started");
    }

    #[test]
    fn names_read_as_people_say_them() {
        assert_eq!(first_name("Priya Raman"), "Priya");
        assert_eq!(first_name("priya-raman"), "Priya");
        assert_eq!(first_name(""), "");
        assert_eq!(
            machine_words("priya-raman", "Priya's MacBook"),
            "Priya's MacBook"
        );
        assert_eq!(machine_words("Sam Lee", "Mac Studio"), "Sam's Mac Studio");
        let ms = [
            mac(
                "dev-priya",
                "USER#priya",
                "Priya's MacBook",
                "priya-raman",
                &[],
            ),
            mac("dev-mine", "USER#alex", "Mac", "Alex Kim", &[]),
        ];
        let r = run_on(&RunOnInput {
            kind: WorkKind::Alert,
            ..run_on_input(&ms, &[], "USER#alex", true)
        });
        let why: Vec<(&str, bool)> = r.options[1..]
            .iter()
            .map(|o| (o.why.as_str(), o.can_allow))
            .collect();
        assert_eq!(
            why,
            vec![
                ("You haven't allowed alerts on this Mac", true),
                ("Priya hasn't allowed alerts on Priya's MacBook", false),
            ]
        );
    }
}
