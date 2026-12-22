//! Where a run codes, and why, for the top of the run page: the router's
//! own answer, never a guess in the dashboard.
//!
//! A routed run says what the hand-off decided (`route_why`, or the closest
//! reason for a run routed before it was kept). A run still planning says
//! where its coding step would go if the hand-off were now: the same
//! `route::decide` the worker calls after the plan, with the same inputs
//! (the ticket's assignee as the run started, the give's route, the run
//! page's choice), read again on each look.
//!
//! A run on its first step (reading the ticket and its comments, picking a
//! Jira ticket's repo) is on CoderHelm's servers whatever happens next, and
//! nothing about its plan or code is decided: it says only that it reads
//! the ticket, and names the machine its plan and code go to next when the
//! router would send them to one that is ready for this repo now. Never
//! "the cloud" before the hand-off decides it.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::local_runs::move_run::{self, MoveTo};
use common::local_runs::route::{self, Decision, Override};
use common::local_runs::store::{Device, RunRecord};
use common::local_runs::team_route;
use runner_api::machines::{
    Executor, LocalState, Moving, NextPlace, Placement, PlacementStage, RouteReason, WhereWhy,
};

use super::tables;
use crate::models::Claims;
use crate::AppState;

type Item = HashMap<String, AttributeValue>;

/// Run statuses that still reach the hand-off after the plan.
const BEFORE_HAND_OFF: &[&str] = &["pending", "queued", "running", "needs_input"];

/// Run statuses of a run that may still be on its first step.
const MAY_BE_READING: &[&str] = &["pending", "queued", "running"];

fn gs(i: &Item, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// The stage and what the page reads first, from the run record alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Known {
    /// Routed (or never routed: cloud only, or finished before it).
    Decided { executor: Executor, why: WhereWhy },
    /// Still planning: ask the router.
    AfterPlan,
}

/// What the run record says about where it codes.
pub fn known(rec: &RunRecord) -> Known {
    if let Some(reason) = rec.route_reason {
        let why = rec.route_why.unwrap_or_else(|| WhereWhy::of_reason(reason));
        return Known::Decided {
            executor: rec.executor,
            why,
        };
    }
    if rec.route_why == Some(WhereWhy::CloudOnlyWork) {
        return Known::Decided {
            executor: Executor::Cloud,
            why: WhereWhy::CloudOnlyWork,
        };
    }
    // Kept its assignee at the start and never routed: still planning, or
    // stopped before coding. Either way, where coding goes as of now.
    if rec.route_assignee.is_some() {
        return Known::AfterPlan;
    }
    Known::Decided {
        executor: Executor::Cloud,
        why: WhereWhy::Other,
    }
}

/// The run is still before its hand-off: a choice made now is taken.
pub fn still_planning(rec: &RunRecord, status: &str) -> bool {
    known(rec) == Known::AfterPlan && BEFORE_HAND_OFF.contains(&status)
}

/// A repo named in full (`owner/name`). A Jira ticket's run is written as
/// "/" until its first step picks the repo.
pub fn repo_known(repo: &str) -> bool {
    repo.split_once('/')
        .is_some_and(|(owner, name)| !owner.trim().is_empty() && !name.trim().is_empty())
}

/// The run is on its first step: still before its hand-off, with no place
/// chosen for its plan (`plan_on`), and its pass is the first one (or none
/// yet), or its repo isn't picked yet.
pub fn reading(rec: &RunRecord, status: &str, pass: &str, plan_on: &str, repo: &str) -> bool {
    known(rec) == Known::AfterPlan
        && MAY_BE_READING.contains(&status)
        && plan_on.trim().is_empty()
        && (matches!(pass, "" | "triage") || !repo_known(repo))
}

/// Whether the machine writes the plan too, as the plan step decides it
/// (`worker::passes::local_run::plan_here::decide`): the run page's choice,
/// else the person's "Plan on this Mac too". Work "Where work runs" routes,
/// work someone else gave and security fixes are planned by CoderHelm.
pub fn plans_too(
    choice: &str,
    plan_here: bool,
    routed_by_team: bool,
    cloud_plan_only: bool,
) -> bool {
    if routed_by_team || cloud_plan_only {
        return false;
    }
    match choice {
        "mac" => true,
        "cloud" => false,
        _ => plan_here,
    }
}

/// The placement said while the run reads its ticket: the machine next
/// when the router would send the run to one that is ready now (with
/// "the cloud instead" open as before), and otherwise no place and no
/// reason, keeping only the assignee's "on my machine" choice.
pub fn as_reading(mut p: Placement, plans: bool) -> Placement {
    p.stage = PlacementStage::Reading;
    let ready = p.executor == Executor::Local && !p.waits && p.why != WhereWhy::NotChecked;
    if ready {
        p.next = Some(NextPlace { plans });
        p.can_local = false;
        return p;
    }
    Placement {
        person_name: p.person_name,
        mine: p.mine,
        can_local: p.can_local,
        ..unknown_place()
    }
}

/// A placement that says nothing yet.
fn unknown_place() -> Placement {
    Placement {
        stage: PlacementStage::Reading,
        executor: Executor::Cloud,
        why: WhereWhy::Other,
        person_name: String::new(),
        machine_name: String::new(),
        machine_os: None,
        mine: false,
        wait_minutes: None,
        waits: false,
        viewer_jira_unlinked: false,
        chosen_by_viewer: false,
        can_local: false,
        can_cloud: false,
        can_move: false,
        kind: None,
        moving: None,
        next: None,
        choosing_repo: false,
        repos: Vec::new(),
        blocked_repo: String::new(),
    }
}

/// Nobody assigned, but the tracker names an account: linked by nobody
/// (their Jira account isn't linked yet), or linked and not confirmed.
/// `link` is who linked the account and whether they proved it.
pub fn jira_refined(
    why: WhereWhy,
    member: Option<&str>,
    account: &str,
    link: Option<&(String, bool)>,
) -> WhereWhy {
    if why != WhereWhy::NotAssigned || member.is_some() || account.is_empty() {
        return why;
    }
    match link {
        Some((_, false)) => WhereWhy::JiraLinkUnconfirmed,
        _ => WhereWhy::JiraNotLinked,
    }
}

/// The reason with the tracker's account read now, and whether the Jira
/// step is the viewer's own.
async fn jira_now(
    state: &AppState,
    claims: &Claims,
    why: WhereWhy,
    member: Option<&str>,
    account: &str,
) -> (WhereWhy, bool) {
    if why != WhereWhy::NotAssigned || member.is_some() || account.is_empty() {
        return (why, false);
    }
    let link = tables(state)
        .jira_link_of_account(&claims.team_id, account)
        .await;
    let why = jira_refined(why, member, account, link.as_ref());
    let viewers = match (&why, &link) {
        (WhereWhy::JiraLinkUnconfirmed, Some((user, _))) => user == &claims.sub,
        _ => crate::identity::proven_jira(state, &claims.team_id, &claims.sub)
            .await
            .is_none(),
    };
    (why, viewers)
}

/// The give's route and the run page's choice, as the hand-off reads them.
pub fn override_of(rec: &RunRecord, assignee: &str) -> Option<Override> {
    route::run_override(
        &rec.route_choice,
        &rec.route_choice_by,
        &rec.route_override,
        assignee,
    )
}

/// The machine the page names: the one the run went to, else the person's
/// one heard from last.
fn named_machine<'a>(devices: &'a [Device], person: &str, device: &str) -> Option<&'a Device> {
    devices
        .iter()
        .find(|d| !device.is_empty() && d.device_id == device)
        .or_else(|| {
            devices
                .iter()
                .filter(|d| d.person_id == person && d.active())
                .max_by_key(|d| d.last_seen)
        })
}

/// The placement for the run page.
pub async fn of_run(state: &AppState, claims: &Claims, item: &Item, rec: &RunRecord) -> Placement {
    let team = &claims.team_id;
    let admin = claims.role_level() >= 3;
    let t = tables(state);
    match known(rec) {
        Known::Decided { executor, why } => {
            let (why, viewer_jira_unlinked) =
                jira_now(state, claims, why, None, &rec.route_assignee_account).await;
            let assignee = if rec.assignee_id.is_empty() {
                rec.person.clone()
            } else {
                rec.assignee_id.clone()
            };
            let mine = !assignee.is_empty() && assignee == claims.sub;
            let device = if executor == Executor::Local || !rec.device.is_empty() {
                let devices = t.devices(team).await.unwrap_or_default();
                named_machine(&devices, &assignee, &rec.device).cloned()
            } else {
                None
            };
            let person_name = if !rec.person_name.is_empty() {
                rec.person_name.clone()
            } else if !assignee.is_empty() {
                super::member(state, team, &assignee)
                    .await
                    .ok()
                    .flatten()
                    .map(|m| m.display_name())
                    .unwrap_or_default()
            } else {
                String::new()
            };
            // A run in the cloud whose coding hasn't started may still move
            // to a machine (`move_run`).
            let status = gs(item, "status");
            let open = |to| move_run::may_move(rec, &status, to).is_ok();
            let acts = claims.role_level() >= 1 && executor == Executor::Cloud;
            let (can_local, can_move) = if acts && open(MoveTo::Machine("")) {
                let devices = t.devices(team).await.unwrap_or_default();
                let has_own = devices
                    .iter()
                    .any(|d| d.person_id == claims.sub && d.active());
                (mine && has_own && open(MoveTo::Assignee), has_own || admin)
            } else {
                (false, false)
            };
            Placement {
                stage: PlacementStage::Decided,
                executor,
                why,
                person_name,
                machine_name: device
                    .as_ref()
                    .filter(|_| mine || admin)
                    .map(|d| d.machine_name.clone())
                    .unwrap_or_default(),
                machine_os: device.as_ref().map(|d| d.os),
                mine,
                wait_minutes: None,
                waits: rec.state == Some(LocalState::WaitingForMachine),
                viewer_jira_unlinked,
                chosen_by_viewer: false,
                // The run's own panel offers the moves once it is on a
                // machine; a cloud run moves here until its coding starts.
                can_local,
                can_cloud: false,
                can_move,
                kind: can_move.then(|| kind_of(item, rec, &assignee)),
                moving: rec
                    .move_ask
                    .as_ref()
                    .filter(|_| executor == Executor::Cloud)
                    .map(|a| Moving {
                        label: a.label.clone(),
                        by_name: a.by_name.clone(),
                    }),
                next: None,
                choosing_repo: false,
                repos: run_repos(&run_repo(item, rec), &gs(item, "run_repos")),
                blocked_repo: if executor == Executor::Cloud {
                    gs(item, "route_repo")
                } else {
                    String::new()
                },
            }
        }
        Known::AfterPlan => {
            let repo = run_repo(item, rec);
            let first_step = reading(
                rec,
                &gs(item, "status"),
                &gs(item, "current_pass"),
                &gs(item, "plan_on"),
                &repo,
            );
            if first_step && !repo_known(&repo) {
                // The repo isn't picked yet: no machine can be named. A
                // ticket naming several repositories chooses them.
                let mut p = choosing_repo(rec, &claims.sub);
                p.repos = run_repos("", &gs(item, "run_repos"));
                return p;
            }
            after_plan(state, claims, item, rec, first_step).await
        }
    }
}

/// Where a task `claims` starts in `repo` would code now: the hand-off's own
/// decision for a run that is their work, before there is one.
pub async fn for_start(
    state: &AppState,
    claims: &Claims,
    installation: u64,
    repo: &str,
) -> Placement {
    use aws_sdk_dynamodb::types::AttributeValue as A;
    let s = |v: &str| A::S(v.to_string());
    let item: Item = [
        ("ticket_source", s("task")),
        ("ticket_id", s("ASK-0")),
        ("repo", s(repo)),
        ("installation_id", A::N(installation.to_string())),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect();
    let rec = RunRecord {
        repo: repo.to_string(),
        ticket_key: "ASK-0".into(),
        route_assignee: Some(claims.sub.clone()),
        ..Default::default()
    };
    after_plan(state, claims, &item, &rec, false).await
}

/// A run reading a ticket whose repo isn't picked yet: no machine can be
/// named (none can be ready for a repo nobody chose), and no move offered.
pub fn choosing_repo(rec: &RunRecord, viewer: &str) -> Placement {
    Placement {
        mine: rec.route_assignee.as_deref() == Some(viewer),
        choosing_repo: true,
        ..unknown_place()
    }
}

/// The repositories a run works in when it spans several: its own first,
/// then the ones its plan or its ticket names (`run_repos`). Empty: one.
pub fn run_repos(own: &str, named: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    if repo_known(own) {
        out.push(own.to_string());
    }
    for r in named.split(',').map(str::trim).filter(|r| repo_known(r)) {
        if !out.iter().any(|x| x.eq_ignore_ascii_case(r)) {
            out.push(r.to_string());
        }
    }
    if out.len() > 1 {
        out
    } else {
        Vec::new()
    }
}

/// The run's repo: the run item's, else the local record's.
fn run_repo(item: &Item, rec: &RunRecord) -> String {
    match gs(item, "repo") {
        r if !r.is_empty() => r,
        _ => rec.repo.clone(),
    }
}

/// A preview built while a read failed: said as "not checked", with no
/// move offered on it.
pub fn not_checked(mut p: Placement, failed: &[&str]) -> Placement {
    if !failed.is_empty() {
        tracing::warn!(reads = ?failed, "Placement preview: reads failed, shown as not checked");
        p.why = WhereWhy::NotChecked;
        p.can_local = false;
        p.can_cloud = false;
    }
    p
}

/// Where the coding step goes if the hand-off were now; on the first step
/// (`first_step`), only the machine next when one is ready.
async fn after_plan(
    state: &AppState,
    claims: &Claims,
    item: &Item,
    rec: &RunRecord,
    first_step: bool,
) -> Placement {
    let team = &claims.team_id;
    let t = tables(state);
    let repo = run_repo(item, rec);
    let mut assignee = rec.route_assignee.clone().unwrap_or_default();
    if assignee.is_empty() && !rec.route_assignee_account.is_empty() {
        if let Some(m) = t
            .member_of_jira_account(team, &rec.route_assignee_account)
            .await
        {
            assignee = m;
        }
    }
    let over = override_of(rec, &assignee);
    // A read that fails is kept apart from a real answer: the preview is
    // marked "not checked" and offers no move (never "local runs off",
    // "no machine" or "can't read the repo" from a failed read).
    let mut failed: Vec<&'static str> = Vec::new();
    let member = match assignee.as_str() {
        "" => None,
        id => super::member(state, team, id).await.unwrap_or_else(|_| {
            failed.push("the assignee");
            None
        }),
    };
    let policy = super::team(state, team)
        .await
        .map_err(|_| failed.push("the team's policy"))
        .ok();
    let settings = match &member {
        Some(m) => t.settings_of(team, &m.sub).await.unwrap_or_else(|_| {
            failed.push("the assignee's settings");
            Default::default()
        }),
        None => Default::default(),
    };
    let devices = t.devices(team).await.unwrap_or_else(|_| {
        failed.push("the machines");
        Vec::new()
    });
    let works = t.team_works(team).await.unwrap_or_else(|_| {
        failed.push("the waiting rounds");
        Vec::new()
    });
    let machines: Vec<route::Machine> = match &member {
        Some(m) => devices
            .iter()
            .filter(|d| d.person_id == m.sub)
            .map(|d| {
                let busy = works
                    .iter()
                    .filter(|w| {
                        (w.state == "claimed" && w.device == d.device_id)
                            || (w.state == "offered" && w.offer_device == d.device_id)
                    })
                    .count() as u32;
                d.for_route(busy)
            })
            .collect(),
        None => Vec::new(),
    };
    let who = match &member {
        Some(m) => {
            let installation = item
                .get("installation_id")
                .and_then(|v| v.as_n().ok())
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            let login = m.github_login.clone().unwrap_or_default();
            // GitHub not answering is no answer: the preview says what the
            // hand-off says (the claim checks access again).
            let can_read = super::github_permission(state, installation, &repo, &login)
                .await
                .map_or_else(
                    |_| {
                        // Said as "couldn't check", never as no access.
                        failed.push("GitHub access");
                        true
                    },
                    |p| super::can_read(&p),
                );
            Some(route::Assignee {
                user_id: m.sub.clone(),
                role: m.role.clone(),
                github_linked: !login.is_empty(),
                can_read,
            })
        }
        None => None,
    };
    let name = member
        .as_ref()
        .map(|m| m.display_name())
        .unwrap_or_default();
    let decide = |over: Option<Override>| -> Decision {
        route::decide(&route::Input {
            kill_switch: policy.as_ref().is_some_and(|p| p.paused()),
            policy: policy.as_ref().map(|p| &p.policy.local_runs),
            repo: &repo,
            assignee_name: &name,
            assignee: who.clone(),
            // Somebody's link names the account but doesn't settle it.
            unlinked: route::unlinked_reason(Some(gs(item, route::FIELD_ASSIGNEE_LINK).as_str())),
            settings: Some(&settings),
            machines: &machines,
            over,
            override_by_assignee: over == Some(Override::Local),
            now: super::now(),
        })
    };
    let assigned_by_other = route::assigned_by(&rec.route_override).is_some();
    let mut d = decide(over);
    // A run across several repositories: the machine only when it is ready
    // for every one of them, the repository it isn't ready for named.
    let several = run_repos(&repo, &gs(item, "run_repos"));
    let mut blocked = String::new();
    if !several.is_empty() {
        let mut readable: Vec<String> = Vec::new();
        if let Some(m) = &member {
            let installation = item
                .get("installation_id")
                .and_then(|v| v.as_n().ok())
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            let login = m.github_login.clone().unwrap_or_default();
            for r in &several {
                match super::github_permission(state, installation, r, &login).await {
                    Ok(p) if super::can_read(&p) => readable.push(r.to_ascii_lowercase()),
                    Ok(_) => {}
                    Err(_) => {
                        failed.push("GitHub access");
                        readable.push(r.to_ascii_lowercase());
                    }
                }
            }
        }
        let can_read = |r: &str| readable.contains(&r.to_ascii_lowercase());
        let (dd, b) = route::decide_parts(
            &route::Input {
                kill_switch: policy.as_ref().is_some_and(|p| p.paused()),
                policy: policy.as_ref().map(|p| &p.policy.local_runs),
                repo: &repo,
                assignee_name: &name,
                assignee: who.clone(),
                unlinked: route::unlinked_reason(Some(
                    gs(item, route::FIELD_ASSIGNEE_LINK).as_str(),
                )),
                settings: Some(&settings),
                machines: &machines,
                over,
                override_by_assignee: over == Some(Override::Local),
                now: super::now(),
            },
            &several,
            &can_read,
        );
        d = dd;
        blocked = b;
    }
    if assigned_by_other && rec.route_choice.is_empty() {
        d = Decision::cloud(RouteReason::AssignedByOther, WhereWhy::AssignedByOther);
    }
    // "Where work runs": the team's row for this run's kind, or one machine
    // chosen for it, goes before the assignee rule (as at the hand-off).
    let team_device = if assigned_by_other {
        None
    } else {
        let routes = policy
            .as_ref()
            .map(|p| p.policy.local_runs.work_routes.clone())
            .unwrap_or_default();
        let kind = kind_of(item, rec, &assignee);
        let choice = match over {
            Some(Override::Cloud) => team_route::RunChoice::Cloud,
            Some(Override::Local) => team_route::RunChoice::Assignee,
            None => team_route::machine_of(&rec.route_override)
                .map(|(device, by)| team_route::RunChoice::Machine { device, by })
                .unwrap_or_default(),
        };
        match team_route::pick(kind, &routes, choice) {
            team_route::Pick::Cloud(r) => {
                d = Decision::cloud(r, WhereWhy::of_reason(r));
                None
            }
            team_route::Pick::Machine { device, .. } => {
                let dev = devices.iter().find(|x| x.device_id == device).cloned();
                let owner_settings = match &dev {
                    Some(x) => t.settings_of(team, &x.person_id).await.unwrap_or_else(|_| {
                        failed.push("the machine owner's settings");
                        Default::default()
                    }),
                    None => Default::default(),
                };
                let machine = dev.as_ref().map(|x| {
                    let busy = works
                        .iter()
                        .filter(|w| {
                            (w.state == "claimed" && w.device == x.device_id)
                                || (w.state == "offered" && w.offer_device == x.device_id)
                        })
                        .count() as u32;
                    x.for_route(busy)
                });
                // A preview: the owner's access is checked again at the
                // hand-off.
                d = team_route::decide(&team_route::TeamInput {
                    kill_switch: policy.as_ref().is_some_and(|p| p.paused()),
                    policy: policy.as_ref().map(|p| &p.policy.local_runs),
                    repo: &repo,
                    kind,
                    machine,
                    owner: dev.as_ref().map(|x| route::Assignee {
                        user_id: x.person_id.clone(),
                        role: "member".into(),
                        github_linked: true,
                        can_read: true,
                    }),
                    owner_settings: Some(&owner_settings),
                    now: super::now(),
                });
                dev
            }
            team_route::Pick::AssigneeRule => None,
        }
    };
    let (why, viewer_jira_unlinked) = jira_now(
        state,
        claims,
        d.why,
        member.as_ref().map(|m| m.sub.as_str()),
        &rec.route_assignee_account,
    )
    .await;
    let mine = match &team_device {
        Some(x) => x.person_id == claims.sub,
        None => member.as_ref().is_some_and(|m| m.sub == claims.sub),
    };
    let device = match &team_device {
        Some(x) => Some(x),
        None => member
            .as_ref()
            .and_then(|m| named_machine(&devices, &m.sub, d.device.as_deref().unwrap_or(""))),
    };
    let name = match &team_device {
        Some(x) => x.person_name.clone(),
        None => name.clone(),
    };
    let acts = claims.role_level() >= 1;
    let several_now = !several.is_empty();
    let p = Placement {
        stage: PlacementStage::AfterPlan,
        executor: d.executor,
        why,
        person_name: name.clone(),
        machine_name: device
            .filter(|_| mine || claims.role_level() >= 3)
            .map(|d| d.machine_name.clone())
            .unwrap_or_default(),
        machine_os: device.map(|d| d.os),
        mine,
        wait_minutes: d.wait_minutes.flatten(),
        waits: d.executor == Executor::Local && d.device.is_none(),
        viewer_jira_unlinked,
        chosen_by_viewer: !rec.route_choice.is_empty() && rec.route_choice_by == claims.sub,
        can_local: acts
            && mine
            && team_device.is_none()
            && !several_now
            && d.executor == Executor::Cloud
            && decide(Some(Override::Local)).executor == Executor::Local,
        can_cloud: acts && d.executor == Executor::Local,
        can_move: false,
        kind: None,
        moving: None,
        next: None,
        choosing_repo: false,
        repos: several.clone(),
        blocked_repo: blocked,
    };
    let p = not_checked(p, &failed);
    if !first_step {
        return p;
    }
    // Whether the machine next writes the plan too: its owner's setting
    // (the team's machine plans nothing; CoderHelm plans that work).
    let plans = plans_too(
        &gs(item, "plan_choice"),
        settings.plan_here,
        team_device.is_some(),
        assigned_by_other || common::security_fixes::is_ticket(&gs(item, "ticket_id")),
    );
    let mut p = as_reading(p, plans);
    // The repositories are said while reading too ("for checkout and
    // payments"); which one isn't ready is said once decided.
    p.repos = several;
    p.blocked_repo = String::new();
    p
}

/// The run's kind of work ("Where work runs"), from its record.
pub fn kind_of(item: &Item, rec: &RunRecord, assignee: &str) -> runner_api::team_work::WorkKind {
    let source = common::messages::TicketSource::parse(&gs(item, "ticket_source").as_str());
    if let Some(k) = rec.team_kind {
        return k;
    }
    team_route::kind_of_fields(
        &source,
        !gs(item, "voyage_item").is_empty(),
        assignee,
        &rec.ticket_key,
        &gs(item, "title"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_preview_built_on_a_failed_read_offers_nothing() {
        let p = Placement {
            stage: PlacementStage::AfterPlan,
            executor: Executor::Cloud,
            why: WhereWhy::LocalRunsOff,
            person_name: String::new(),
            machine_name: String::new(),
            machine_os: None,
            mine: true,
            wait_minutes: None,
            waits: false,
            viewer_jira_unlinked: false,
            chosen_by_viewer: false,
            can_local: true,
            can_cloud: true,
            can_move: false,
            kind: None,
            moving: None,
            next: None,
            choosing_repo: false,
            repos: Vec::new(),
            blocked_repo: String::new(),
        };
        let same = not_checked(p.clone(), &[]);
        assert_eq!(same, p);
        let n = not_checked(p, &["the team's policy"]);
        assert_eq!(n.why, WhereWhy::NotChecked);
        assert!(!n.can_local && !n.can_cloud);
    }

    fn preview(executor: Executor, why: WhereWhy, waits: bool) -> Placement {
        Placement {
            stage: PlacementStage::AfterPlan,
            executor,
            why,
            person_name: "Dana Ortiz".into(),
            machine_name: "Dana's MacBook".into(),
            machine_os: Some(runner_api::Os::Macos),
            mine: true,
            wait_minutes: waits.then_some(10),
            waits,
            can_local: executor == Executor::Cloud,
            can_cloud: executor == Executor::Local,
            ..unknown_place()
        }
    }

    #[test]
    fn the_first_step_is_reading_until_a_pass_after_it_or_a_place_for_the_plan() {
        let r = rec();
        assert!(reading(&r, "running", "", "", "/"));
        assert!(reading(&r, "running", "triage", "", "fernway/shop"));
        assert!(reading(&r, "pending", "", "", "fernway/shop"));
        // A Jira ticket's repo is picked on the first step.
        assert!(reading(&r, "running", "plan", "", "/"));
        // Planning: where its coding goes after the plan, as before.
        assert!(!reading(&r, "running", "plan", "", "fernway/shop"));
        // The plan's place is chosen: past the first step.
        assert!(!reading(&r, "running", "triage", "mac", "fernway/shop"));
        // Stopped, or asking: not reading.
        assert!(!reading(&r, "failed", "triage", "", "fernway/shop"));
        assert!(!reading(&r, "needs_input", "triage", "", "fernway/shop"));
        // Routed already: the hand-off's answer.
        let routed = RunRecord {
            route_reason: Some(RouteReason::AssigneeRunner),
            ..rec()
        };
        assert!(!reading(&routed, "running", "triage", "", "fernway/shop"));
        assert!(repo_known("fernway/shop"));
        assert!(!repo_known("/"));
        assert!(!repo_known(""));
        assert!(!repo_known("fernway/"));
    }

    #[test]
    fn reading_names_the_machine_next_only_when_it_is_ready() {
        let r = as_reading(
            preview(Executor::Local, WhereWhy::MachineReady, false),
            true,
        );
        assert_eq!(r.stage, PlacementStage::Reading);
        assert_eq!(r.executor, Executor::Local);
        assert_eq!(r.next, Some(NextPlace { plans: true }));
        assert_eq!(r.machine_name, "Dana's MacBook");
        assert!(r.can_cloud && !r.can_local);

        // Asleep, so it would wait: not known yet, and nothing is said.
        let w = as_reading(
            preview(Executor::Local, WhereWhy::MachineOffline, true),
            true,
        );
        assert_eq!(w.next, None);
        assert_eq!(w.why, WhereWhy::Other);
        assert!(w.machine_name.is_empty() && w.machine_os.is_none());
        assert!(!w.waits && w.wait_minutes.is_none() && !w.can_cloud);

        // The router says the cloud now: never said before the hand-off;
        // the assignee keeps "on my machine".
        let c = as_reading(
            preview(Executor::Cloud, WhereWhy::SwitchedOff, false),
            false,
        );
        assert_eq!(c.stage, PlacementStage::Reading);
        assert_eq!(c.next, None);
        assert_eq!(c.why, WhereWhy::Other);
        assert!(c.mine && c.can_local);

        // A read that failed is no answer either.
        let n = as_reading(
            not_checked(
                preview(Executor::Local, WhereWhy::MachineReady, false),
                &["the machines"],
            ),
            true,
        );
        assert_eq!(n.next, None);
    }

    #[test]
    fn several_repositories_are_the_runs_own_first_each_once() {
        assert_eq!(
            run_repos(
                "fernway/storefront",
                "fernway/orders-api,Fernway/Storefront"
            ),
            vec![
                "fernway/storefront".to_string(),
                "fernway/orders-api".to_string()
            ]
        );
        // One repository is no list.
        assert!(run_repos("fernway/storefront", "").is_empty());
        assert!(run_repos("fernway/storefront", "fernway/storefront").is_empty());
        // No repo picked yet: the ticket's own names.
        assert_eq!(
            run_repos("/", "fernway/storefront,fernway/orders-api"),
            vec![
                "fernway/storefront".to_string(),
                "fernway/orders-api".to_string()
            ]
        );
    }

    #[test]
    fn a_ticket_with_no_repo_yet_names_no_place_and_no_machine() {
        assert_eq!(
            choosing_repo(&rec(), "USER#dana"),
            Placement {
                mine: true,
                choosing_repo: true,
                ..unknown_place()
            }
        );
        let p = choosing_repo(&rec(), "USER#dana");
        assert_eq!(p.stage, PlacementStage::Reading);
        assert!(p.next.is_none() && p.machine_name.is_empty() && p.machine_os.is_none());
        assert!(!p.can_local && !p.can_cloud && !p.can_move);
        let json = serde_json::to_value(&p).unwrap();
        assert_eq!(json["stage"], "reading");
        assert_eq!(json["choosing_repo"], true);
    }

    #[test]
    fn the_machine_plans_too_as_the_plan_step_decides_it() {
        assert!(plans_too("", true, false, false));
        assert!(!plans_too("", false, false, false));
        assert!(plans_too("mac", false, false, false));
        assert!(!plans_too("cloud", true, false, false));
        // A team's machine, work someone else gave, a security fix: CoderHelm plans.
        assert!(!plans_too("mac", true, true, false));
        assert!(!plans_too("", true, false, true));
    }

    fn rec() -> RunRecord {
        RunRecord {
            route_assignee: Some("USER#dana".into()),
            ..Default::default()
        }
    }

    #[test]
    fn a_routed_run_says_what_the_hand_off_decided() {
        let r = RunRecord {
            executor: Executor::Local,
            route_reason: Some(RouteReason::AssigneeRunner),
            route_why: Some(WhereWhy::MachineReady),
            ..rec()
        };
        assert_eq!(
            known(&r),
            Known::Decided {
                executor: Executor::Local,
                why: WhereWhy::MachineReady
            }
        );
        // Routed before the reason was kept: the closest one.
        let old = RunRecord {
            route_reason: Some(RouteReason::OverrideCloud),
            ..rec()
        };
        assert_eq!(
            known(&old),
            Known::Decided {
                executor: Executor::Cloud,
                why: WhereWhy::ChoseCloud
            }
        );
    }

    #[test]
    fn a_run_before_its_hand_off_asks_the_router_even_when_it_stopped_there() {
        assert_eq!(known(&rec()), Known::AfterPlan);
        assert!(still_planning(&rec(), "running"));
        assert!(still_planning(&rec(), "needs_input"));
        // Stopped at the plan: where coding would go, but no choice to make.
        assert!(!still_planning(&rec(), "failed"));
        // Started before the run kept its assignee: never guessed.
        assert_eq!(
            known(&RunRecord::default()),
            Known::Decided {
                executor: Executor::Cloud,
                why: WhereWhy::Other
            }
        );
        let only_cloud = RunRecord {
            route_why: Some(WhereWhy::CloudOnlyWork),
            ..rec()
        };
        assert_eq!(
            known(&only_cloud),
            Known::Decided {
                executor: Executor::Cloud,
                why: WhereWhy::CloudOnlyWork
            }
        );
    }

    #[test]
    fn the_page_choice_goes_before_the_give_as_the_hand_off_reads_it() {
        let gave_local = RunRecord {
            route_override: "local".into(),
            ..rec()
        };
        assert_eq!(override_of(&gave_local, "USER#dana"), Some(Override::Local));
        let chose_cloud = RunRecord {
            route_choice: "cloud".into(),
            route_choice_by: "USER#sam".into(),
            ..gave_local.clone()
        };
        assert_eq!(
            override_of(&chose_cloud, "USER#dana"),
            Some(Override::Cloud)
        );
        // Someone else's "on my machine" is no choice at all.
        let sams_local = RunRecord {
            route_choice: "local".into(),
            route_choice_by: "USER#sam".into(),
            ..rec()
        };
        assert_eq!(override_of(&sams_local, "USER#dana"), None);
        let danas_local = RunRecord {
            route_choice_by: "USER#dana".into(),
            ..sams_local
        };
        assert_eq!(
            override_of(&danas_local, "USER#dana"),
            Some(Override::Local)
        );
        assert_eq!(
            override_of(
                &RunRecord {
                    route_override: "cloud_assigned:Alex".into(),
                    ..rec()
                },
                "USER#dana"
            ),
            Some(Override::Cloud)
        );
    }

    #[test]
    fn nobody_assigned_with_a_tracker_account_says_what_its_link_lacks() {
        use WhereWhy as W;
        assert_eq!(
            jira_refined(W::NotAssigned, None, "acct-sam", None),
            W::JiraNotLinked
        );
        let unproven = ("USER#sam".to_string(), false);
        assert_eq!(
            jira_refined(W::NotAssigned, None, "acct-sam", Some(&unproven)),
            W::JiraLinkUnconfirmed
        );
        assert_eq!(jira_refined(W::NotAssigned, None, "", None), W::NotAssigned);
        assert_eq!(
            jira_refined(W::NotAssigned, Some("USER#sam"), "acct-sam", None),
            W::NotAssigned
        );
        assert_eq!(
            jira_refined(W::TeamCloudRepo, None, "acct-sam", None),
            W::TeamCloudRepo
        );
    }
}
