//! "Where work runs": the team's choice, for each kind of work CoderHelm
//! starts, of where it runs: CoderHelm's cloud, the assignee's machine, or
//! one machine of the team picked by person and machine name. An admin sets
//! it ([`KindRoute`], in the team's local runs policy); a machine is only a
//! choice for team work when its owner allows that kind on it
//! ([`Consent`]), because the run uses the owner's own Claude plan.
//!
//! The run is offered to the chosen machine with the same sandbox, rules,
//! checks and asks as the owner's own tickets. When the machine can't take
//! it now (offline, busy past its at-once limit, paused, or without the
//! repository), the run goes to the cloud and says why.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// A kind of work CoderHelm starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorkKind {
    /// A ticket with an assignee: a GitHub issue or Jira ticket given to
    /// CoderHelm (label, Give, Chat, the MCP give), assigned to someone.
    Assigned,
    /// A ticket nobody is assigned to.
    Unassigned,
    /// A fix for a security advisory (Dependabot, a GitHub advisory, code
    /// scanning, a secret found).
    Security,
    /// A fix for a vulnerability AWS found (Inspector, Security Hub, the
    /// infrastructure analysis).
    AwsVulnerability,
    /// A fix for an alert (a CloudWatch alarm, a monitoring alert, an
    /// error spike).
    Alert,
    /// A fix for a flaky test.
    FlakyTest,
    /// CI fixes and review rounds on a pull request whose run started in
    /// the cloud (a run that started on a machine goes back to it).
    CiAndReview,
    /// Maintenance: dependency updates, upgrades, clean-ups, health checks.
    Maintenance,
    /// A Voyages item.
    Voyage,
}

impl WorkKind {
    /// Every kind, in the order the table shows them.
    pub const ALL: &'static [WorkKind] = &[
        WorkKind::Assigned,
        WorkKind::Unassigned,
        WorkKind::Security,
        WorkKind::AwsVulnerability,
        WorkKind::Alert,
        WorkKind::FlakyTest,
        WorkKind::CiAndReview,
        WorkKind::Maintenance,
        WorkKind::Voyage,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            WorkKind::Assigned => "assigned",
            WorkKind::Unassigned => "unassigned",
            WorkKind::Security => "security",
            WorkKind::AwsVulnerability => "aws_vulnerability",
            WorkKind::Alert => "alert",
            WorkKind::FlakyTest => "flaky_test",
            WorkKind::CiAndReview => "ci_and_review",
            WorkKind::Maintenance => "maintenance",
            WorkKind::Voyage => "voyage",
        }
    }

    /// The kind a word names: its key, or the CLI's short words
    /// (`security`, `alerts`, `aws`, `flaky`, `ci`, `review`...).
    pub fn parse(s: &str) -> Option<WorkKind> {
        let k = s.trim().to_ascii_lowercase().replace(['-', ' '], "_");
        Some(match k.as_str() {
            "assigned" | "tickets" | "assigned_tickets" => WorkKind::Assigned,
            "unassigned" | "unassigned_tickets" => WorkKind::Unassigned,
            "security" | "security_fixes" | "advisories" => WorkKind::Security,
            "aws_vulnerability" | "aws_vulnerabilities" | "aws" | "infra" => {
                WorkKind::AwsVulnerability
            }
            "alert" | "alerts" => WorkKind::Alert,
            "flaky_test" | "flaky_tests" | "flaky" => WorkKind::FlakyTest,
            "ci_and_review" | "ci" | "review" | "ci_fixes" | "review_rounds" => {
                WorkKind::CiAndReview
            }
            "maintenance" => WorkKind::Maintenance,
            "voyage" | "voyages" | "voyage_items" => WorkKind::Voyage,
            _ => return None,
        })
    }

    /// The table's row label.
    pub fn label(self) -> &'static str {
        match self {
            WorkKind::Assigned => "Tickets assigned to someone",
            WorkKind::Unassigned => "Tickets nobody is assigned to",
            WorkKind::Security => "Security fixes",
            WorkKind::AwsVulnerability => "AWS vulnerabilities",
            WorkKind::Alert => "Alerts",
            WorkKind::FlakyTest => "Flaky tests",
            WorkKind::CiAndReview => "CI fixes and review rounds",
            WorkKind::Maintenance => "Maintenance",
            WorkKind::Voyage => "Voyages items",
        }
    }

    /// One run of this kind, as "Team work: <noun> for <ticket>" says it.
    pub fn noun(self) -> &'static str {
        match self {
            WorkKind::Assigned | WorkKind::Unassigned => "Ticket",
            WorkKind::Security => "Security fix",
            WorkKind::AwsVulnerability => "AWS vulnerability fix",
            WorkKind::Alert => "Alert fix",
            WorkKind::FlakyTest => "Flaky test fix",
            WorkKind::CiAndReview => "CI or review fix",
            WorkKind::Maintenance => "Maintenance",
            WorkKind::Voyage => "Voyages item",
        }
    }

    /// Work of this kind has an assignee whose machine can take it.
    pub fn has_assignee(self) -> bool {
        matches!(
            self,
            WorkKind::Assigned | WorkKind::Voyage | WorkKind::CiAndReview
        )
    }

    /// Where it runs when the team never chose: what CoderHelm did before
    /// the table (the assignee's machine for assigned work and Voyages
    /// items, by the assignee's own settings; the cloud for the rest).
    pub fn default_place(self) -> Place {
        match self {
            WorkKind::Assigned | WorkKind::Voyage => Place::Assignee,
            _ => Place::Cloud,
        }
    }
}

/// Where a kind of work runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Place {
    /// CoderHelm's cloud.
    #[default]
    Cloud,
    /// The assignee's machine, by the assignee's own settings (only for
    /// kinds that have an assignee).
    Assignee,
    /// One machine of the team ([`KindRoute::device_id`]).
    Machine,
}

impl Place {
    pub fn as_str(self) -> &'static str {
        match self {
            Place::Cloud => "cloud",
            Place::Assignee => "assignee",
            Place::Machine => "machine",
        }
    }
}

/// One row of the table: where `kind` runs.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct KindRoute {
    pub kind: Option<WorkKind>,
    #[serde(default)]
    pub place: Place,
    /// The machine, when `place` is `machine`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub device_id: String,
    /// The machine's owner (filled in by the server on save).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub person_id: String,
    /// The admin who chose it, as the run page names them (filled in by
    /// the server on save).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub set_by: String,
    /// Their user id, for the notification when a run asks.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub set_by_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub set_at: String,
}

/// `GET /api/local-runs/work-routes`: every kind's row as it stands, and
/// the machines an admin may pick.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct WorkRoutes {
    pub rows: Vec<RowView>,
    pub machines: Vec<MachineChoice>,
}

/// One kind's row, as the table shows it.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RowView {
    pub kind: Option<WorkKind>,
    pub label: String,
    pub place: Place,
    /// The kind has an assignee ("The assignee's machine" is a choice).
    pub has_assignee: bool,
    /// The team never chose: the default.
    pub default: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub device_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub machine_name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub person_name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub set_by: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub set_at: String,
    /// Why runs of this kind go to the cloud now instead of the machine
    /// (its owner turned the kind off, it was removed); empty when fine.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub problem: String,
}

/// A machine of the team, as the picker lists it.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct MachineChoice {
    pub device_id: String,
    pub machine_name: String,
    pub person_name: String,
    /// `ready`, `offline`, `paused`, `not_ready`.
    pub state: String,
    /// The kinds its owner allows here: only these can be picked.
    pub team_work: Vec<WorkKind>,
}

/// `GET /api/local-runs/run-on`: the "Run on" choice on an action that
/// starts work of one kind (a security Fix, a log finding's fix, a test's
/// fix): where the team's row sends it, and the places this person may
/// pick instead.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunOn {
    pub kind: Option<WorkKind>,
    /// The person may pick another place. False: `options` holds the
    /// team's default only.
    pub can_choose: bool,
    /// `cloud` or `machine:<device id>`: where the team's row sends it.
    pub default: String,
    pub default_label: String,
    pub options: Vec<RunOnOption>,
}

/// One place on the "Run on" menu.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunOnOption {
    /// `cloud` or `machine:<device id>`: the action's `where`.
    pub value: String,
    pub label: String,
    /// `cloud`, `mine` (the person's own machine) or `team`.
    pub group: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub machine_name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub person_name: String,
    /// `online`, `busy`, `paused` or `offline`; empty for the cloud.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub status: String,
    /// The team's row picks it.
    pub default: bool,
    pub disabled: bool,
    /// Why it can't be picked.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub why: String,
    /// The caller's own machine, held back only because they haven't
    /// allowed this kind there: they can allow it from the menu (the same
    /// settings Your machine saves) and then pick it.
    #[serde(default)]
    pub can_allow: bool,
}

/// `PUT /api/local-runs/work-routes`: the rows to save (kinds left out run
/// where they run by default).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct WorkRoutesSave {
    pub rows: Vec<KindRoute>,
}

/// Every kind's row: the team's, else the default; with each machine row's
/// names and whether its owner still allows it.
pub fn view(routes: &[KindRoute], machines: &[MachineChoice]) -> Vec<RowView> {
    WorkKind::ALL
        .iter()
        .map(|k| {
            let row = route_of(routes, *k);
            let place = row.map_or(k.default_place(), |r| r.place);
            let mut v = RowView {
                kind: Some(*k),
                label: k.label().into(),
                place,
                has_assignee: k.has_assignee(),
                default: row.is_none(),
                set_by: row.map(|r| r.set_by.clone()).unwrap_or_default(),
                set_at: row.map(|r| r.set_at.clone()).unwrap_or_default(),
                ..Default::default()
            };
            if let Some(r) = row.filter(|r| r.place == Place::Machine) {
                v.device_id = r.device_id.clone();
                match machines.iter().find(|m| m.device_id == r.device_id) {
                    Some(m) => {
                        v.machine_name = m.machine_name.clone();
                        v.person_name = m.person_name.clone();
                        if !m.team_work.contains(k) {
                            v.problem = format!(
                                "{} turned this kind off on {}: these run in CoderHelm's cloud until it is on again or you pick another machine.",
                                first_name(&m.person_name),
                                m.machine_name
                            );
                        }
                    }
                    None => {
                        v.problem = "That machine was removed: these run in CoderHelm's cloud until you pick another.".into()
                    }
                }
            }
            v
        })
        .collect()
}

fn first_name(n: &str) -> &str {
    n.split(' ')
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or("Its owner")
}

/// The row for `kind`, when the team chose one.
pub fn route_of(routes: &[KindRoute], kind: WorkKind) -> Option<&KindRoute> {
    routes.iter().find(|r| r.kind == Some(kind))
}

/// Where `kind` runs: the team's row, else the default.
pub fn place_of(routes: &[KindRoute], kind: WorkKind) -> Place {
    route_of(routes, kind).map_or(kind.default_place(), |r| r.place)
}

/// Why the table can't be saved.
pub fn invalid(routes: &[KindRoute]) -> Option<String> {
    if routes.len() > WorkKind::ALL.len() {
        return Some("One row per kind of work.".into());
    }
    let mut seen = Vec::new();
    for r in routes {
        let Some(k) = r.kind else {
            return Some("Each row names a kind of work.".into());
        };
        if seen.contains(&k) {
            return Some(format!("{} has more than one row.", k.label()));
        }
        seen.push(k);
        match r.place {
            Place::Assignee if !k.has_assignee() => {
                return Some(format!(
                    "{} have no assignee: pick CoderHelm's cloud or a machine.",
                    k.label()
                ))
            }
            Place::Machine if !device_ok(&r.device_id) => {
                return Some(format!("Pick the machine {} run on.", k.label()))
            }
            _ => {}
        }
    }
    None
}

fn device_ok(d: &str) -> bool {
    !d.is_empty()
        && d.len() <= 128
        && d.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | ':'))
}

/// "Run team work here": per machine (device id), the kinds of team work
/// its owner allows on it. Off (absent) unless the owner turns it on.
pub type Consent = BTreeMap<String, Vec<WorkKind>>;

/// The owner allows `kind` of team work on `device`.
pub fn allows(consent: &Consent, device: &str, kind: WorkKind) -> bool {
    consent.get(device).is_some_and(|k| k.contains(&kind))
}

/// What turning it on means, as Your machine, setup and
/// `coderhelm settings` say it.
pub const NOTICE: &str = "Team work an admin routes here runs on this machine with your own Claude plan and counts toward its limits. It runs like your own tickets: the same sandbox, rules and checks, and its questions come to you. Only the kinds you turn on come here, and you can turn them off at any time.";

/// The kinds a CLI value names: `off`, `all`, or a comma list of kinds
/// (`security,alerts`).
pub fn parse_kinds(v: &str) -> Result<Vec<WorkKind>, String> {
    let v = v.trim().to_ascii_lowercase();
    match v.as_str() {
        "off" | "none" | "no" | "" => return Ok(Vec::new()),
        "all" | "on" | "yes" => return Ok(WorkKind::ALL.to_vec()),
        _ => {}
    }
    let mut out = Vec::new();
    for w in v.split(',').map(str::trim).filter(|w| !w.is_empty()) {
        let k = WorkKind::parse(w).ok_or_else(|| {
            format!(
                "No kind of work called {w}. Kinds: {}; or all, or off.",
                WorkKind::ALL
                    .iter()
                    .map(|k| k.as_str().replace('_', "-"))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        })?;
        if !out.contains(&k) {
            out.push(k);
        }
    }
    out.sort();
    Ok(out)
}

/// The kinds in words, as `coderhelm settings` prints them.
pub fn kinds_words(kinds: &[WorkKind]) -> String {
    if kinds.is_empty() {
        return "off".into();
    }
    if WorkKind::ALL.iter().all(|k| kinds.contains(k)) {
        return "all".into();
    }
    let mut k = kinds.to_vec();
    k.sort();
    k.iter()
        .map(|k| k.as_str().replace('_', "-"))
        .collect::<Vec<_>>()
        .join(",")
}

/// The run's line: "Team work: Security fix for <title>, routed by <admin>".
pub fn line(kind: WorkKind, what: &str, by: &str) -> String {
    let what = what.trim();
    let mut s = format!("Team work: {}", kind.noun());
    if !what.is_empty() {
        s.push_str(" for ");
        s.push_str(what);
    }
    if !by.trim().is_empty() {
        s.push_str(", routed by ");
        s.push_str(by.trim());
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_kind_reads_back_from_its_key_and_wire_name() {
        for k in WorkKind::ALL {
            assert_eq!(WorkKind::parse(k.as_str()), Some(*k));
            assert_eq!(WorkKind::parse(&k.as_str().replace('_', "-")), Some(*k));
            let wire = serde_json::to_value(k).unwrap();
            assert_eq!(wire, serde_json::json!(k.as_str()));
        }
        assert_eq!(WorkKind::parse("alerts"), Some(WorkKind::Alert));
        assert_eq!(WorkKind::parse("nope"), None);
    }

    #[test]
    fn defaults_are_what_coderhelm_did_before() {
        let none: Vec<KindRoute> = Vec::new();
        assert_eq!(place_of(&none, WorkKind::Assigned), Place::Assignee);
        assert_eq!(place_of(&none, WorkKind::Voyage), Place::Assignee);
        for k in [
            WorkKind::Unassigned,
            WorkKind::Security,
            WorkKind::AwsVulnerability,
            WorkKind::Alert,
            WorkKind::FlakyTest,
            WorkKind::CiAndReview,
            WorkKind::Maintenance,
        ] {
            assert_eq!(place_of(&none, k), Place::Cloud, "{k:?}");
        }
    }

    #[test]
    fn the_table_refuses_what_cant_run() {
        let row = |k, p, d: &str| KindRoute {
            kind: Some(k),
            place: p,
            device_id: d.into(),
            ..Default::default()
        };
        assert!(invalid(&[row(WorkKind::Security, Place::Machine, "dev-1")]).is_none());
        assert!(invalid(&[row(WorkKind::Security, Place::Assignee, "")])
            .unwrap()
            .contains("no assignee"));
        assert!(invalid(&[row(WorkKind::Alert, Place::Machine, "")]).is_some());
        assert!(invalid(&[row(WorkKind::Alert, Place::Machine, "a b")]).is_some());
        assert!(invalid(&[
            row(WorkKind::Alert, Place::Cloud, ""),
            row(WorkKind::Alert, Place::Cloud, "")
        ])
        .is_some());
        assert!(invalid(&[KindRoute::default()]).is_some());
        assert!(invalid(&[row(WorkKind::Voyage, Place::Assignee, "")]).is_none());
    }

    #[test]
    fn consent_is_per_machine_and_per_kind_and_off_by_default() {
        let mut c = Consent::new();
        assert!(!allows(&c, "desk", WorkKind::Security));
        c.insert("desk".into(), vec![WorkKind::Security]);
        assert!(allows(&c, "desk", WorkKind::Security));
        assert!(!allows(&c, "desk", WorkKind::Alert));
        assert!(!allows(&c, "laptop", WorkKind::Security));
    }

    #[test]
    fn the_cli_value_reads_off_all_or_a_list() {
        assert_eq!(parse_kinds("off").unwrap(), Vec::<WorkKind>::new());
        assert_eq!(parse_kinds("all").unwrap(), WorkKind::ALL.to_vec());
        assert_eq!(
            parse_kinds("alerts, security,security").unwrap(),
            vec![WorkKind::Security, WorkKind::Alert]
        );
        assert!(parse_kinds("security,bogus").unwrap_err().contains("bogus"));
        assert_eq!(
            kinds_words(&[WorkKind::Alert, WorkKind::Security]),
            "security,alert"
        );
        assert_eq!(kinds_words(WorkKind::ALL), "all");
        assert_eq!(kinds_words(&[]), "off");
    }

    #[test]
    fn the_view_lists_every_kind_and_flags_a_machine_its_owner_turned_off() {
        let rows = [KindRoute {
            kind: Some(WorkKind::Security),
            place: Place::Machine,
            device_id: "dev-desk".into(),
            set_by: "Alex Kim".into(),
            ..Default::default()
        }];
        let m = |kinds: Vec<WorkKind>| MachineChoice {
            device_id: "dev-desk".into(),
            machine_name: "Mac Studio".into(),
            person_name: "Robin Ortiz".into(),
            state: "ready".into(),
            team_work: kinds,
        };
        let v = view(&rows, &[m(vec![WorkKind::Security])]);
        assert_eq!(v.len(), WorkKind::ALL.len());
        let sec = v
            .iter()
            .find(|r| r.kind == Some(WorkKind::Security))
            .unwrap();
        assert_eq!(
            (sec.place, sec.default, sec.machine_name.as_str()),
            (Place::Machine, false, "Mac Studio")
        );
        assert!(sec.problem.is_empty());
        let assigned = v
            .iter()
            .find(|r| r.kind == Some(WorkKind::Assigned))
            .unwrap();
        assert!(assigned.default && assigned.has_assignee);
        assert_eq!(assigned.place, Place::Assignee);
        let v = view(&rows, &[m(vec![])]);
        assert!(v[2].problem.contains("Robin turned this kind off"));
        let v = view(&rows, &[]);
        assert!(v[2].problem.contains("removed"));
    }

    #[test]
    fn the_runs_line_names_the_kind_the_work_and_the_admin() {
        assert_eq!(
            line(WorkKind::Security, "lodash prototype pollution", "Alex Kim"),
            "Team work: Security fix for lodash prototype pollution, routed by Alex Kim"
        );
        assert_eq!(line(WorkKind::Alert, "", ""), "Team work: Alert fix");
    }
}
