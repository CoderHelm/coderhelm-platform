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
    if i.now - m.last_seen > ONLINE_SECS {
        return cloud(RouteReason::TeamMachineOffline);
    }
    if !m.readiness.is_empty()
        || !runner_api::at_least(&m.claude_version, &policy.min_claude_version)
        || !runner_api::at_least(&m.runner_version, &policy.min_runner_version)
        || !policy.auth_allowed(m.auth)
    {
        return cloud(RouteReason::TeamMachineNotReady);
    }
    let repo = i.repo.to_ascii_lowercase();
    let picked = i.owner_settings.is_none_or(|s| {
        s.repos.is_empty() || s.repos.iter().any(|r| r.eq_ignore_ascii_case(i.repo))
    });
    if !m.ready_repos.contains(&repo) || !picked {
        return cloud(RouteReason::TeamMachineNoRepo);
    }
    if m.busy >= m.free_slots {
        return cloud(RouteReason::TeamMachineBusy);
    }
    Decision {
        executor: Executor::Local,
        reason: RouteReason::TeamMachine,
        device: Some(m.device_id.clone()),
        wait_minutes: None,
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

#[cfg(test)]
mod tests {
    use super::*;
    use runner_api::policy::Mode;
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
        assert_eq!(d.wait_minutes, None);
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
        let (p, s) = (policy(), consenting(&[WorkKind::Security]));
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
        // A problem it reported, or a version or sign-in the team refuses.
        let mut m = desk();
        m.readiness = vec![Readiness::ClaudeSignedOut];
        assert_eq!(reason(input(&p, &s, m)), RouteReason::TeamMachineNotReady);
        let old = LocalRunsPolicy {
            min_runner_version: "0.9.0".into(),
            ..policy()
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
}
