//! Where a run codes, and why, for the top of the run page: the router's
//! own answer, never a guess in the dashboard.
//!
//! A routed run says what the hand-off decided (`route_why`, or the closest
//! reason for a run routed before it was kept). A run still planning says
//! where its coding step would go if the hand-off were now: the same
//! `route::decide` the worker calls after the plan, with the same inputs
//! (the ticket's assignee as the run started, the give's route, the run
//! page's choice), read again on each look.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::local_runs::move_run::{self, MoveTo};
use common::local_runs::route::{self, Decision, Override};
use common::local_runs::store::{Device, RunRecord};
use common::local_runs::team_route;
use runner_api::machines::{
    Executor, LocalState, Moving, Placement, PlacementStage, RouteReason, WhereWhy,
};

use super::tables;
use crate::models::Claims;
use crate::AppState;

type Item = HashMap<String, AttributeValue>;

/// Run statuses that still reach the hand-off after the plan.
const BEFORE_HAND_OFF: &[&str] = &["pending", "queued", "running", "needs_input"];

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
            }
        }
        Known::AfterPlan => after_plan(state, claims, item, rec).await,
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

/// Where the coding step goes if the hand-off were now.
async fn after_plan(state: &AppState, claims: &Claims, item: &Item, rec: &RunRecord) -> Placement {
    let team = &claims.team_id;
    let t = tables(state);
    let repo = match gs(item, "repo") {
        r if !r.is_empty() => r,
        _ => rec.repo.clone(),
    };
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
            && d.executor == Executor::Cloud
            && decide(Some(Override::Local)).executor == Executor::Local,
        can_cloud: acts && d.executor == Executor::Local,
        can_move: false,
        kind: None,
        moving: None,
    };
    not_checked(p, &failed)
}

/// The run's kind of work ("Where work runs"), from its record.
pub fn kind_of(item: &Item, rec: &RunRecord, assignee: &str) -> runner_api::team_work::WorkKind {
    let source = match gs(item, "ticket_source").as_str() {
        "jira" => common::messages::TicketSource::Jira,
        "alert" => common::messages::TicketSource::Alert,
        _ => common::messages::TicketSource::Github,
    };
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
        };
        let same = not_checked(p.clone(), &[]);
        assert_eq!(same, p);
        let n = not_checked(p, &["the team's policy"]);
        assert_eq!(n.why, WhereWhy::NotChecked);
        assert!(!n.can_local && !n.can_cloud);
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
