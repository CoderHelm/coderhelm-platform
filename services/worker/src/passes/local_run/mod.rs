//! The worker's side of local runs (`common::local_runs`): where a started
//! run goes at the hand-off after the plan ([`hand_off`]), the wait for a
//! machine and the move to the cloud ([`tick`]), the landing of a round a
//! machine wrote ([`land`]), the merge rule for work written on a person's
//! machine ([`merge_rule`]) and where each fix round runs ([`fix_route`]).
//!
//! What a machine sends is file contents and commit messages, nothing more:
//! CoderHelm writes every commit itself, as its App, with the person as the
//! author, checks it in its own sandbox and only then moves a branch.

pub(crate) mod digest;
pub(crate) mod evidence;
pub(crate) mod fix_brief;
pub(crate) mod fix_route;
pub(crate) mod hand_off;
pub(crate) mod land;
pub(crate) mod merge_rule;
pub(crate) mod own_setup;
pub(crate) mod tick;

use aws_sdk_dynamodb::types::AttributeValue;
use common::local_runs::api::machines::{
    Channel, Executor, LocalNotify, LocalState, Moment, Notice, RouteReason,
};
use common::local_runs::route::{self, Decision};
use common::local_runs::store::{Device, Tables, Work};
use tracing::warn;

use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// The longest one SQS delay: a later check hops.
pub(crate) const MAX_HOP_SECS: i64 = 900;

/// The tables and bucket local runs keep their records in.
pub(crate) fn tables(state: &WorkerState) -> Tables {
    Tables {
        dynamo: state.dynamo.clone(),
        s3: state.s3.clone(),
        settings: state.config.settings_table_name.clone(),
        runs: state.config.runs_table_name.clone(),
        events: state.config.events_table_name.clone(),
        bucket: state.config.bucket_name.clone(),
    }
}

pub(crate) fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

pub(crate) fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

pub(crate) fn n(v: impl ToString) -> AttributeValue {
    AttributeValue::N(v.to_string())
}

/// A team member as their record says now.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Member {
    pub user_id: String,
    pub name: String,
    pub email: String,
    pub role: String,
    pub github_login: String,
}

/// The member `user` of `team`; `None` when not an active member.
pub(crate) async fn member(state: &WorkerState, team: &str, user: &str) -> Option<Member> {
    if user.trim().is_empty() {
        return None;
    }
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.users_table_name)
        .key("pk", s(team))
        .key("sk", s(user))
        .send()
        .await
        .ok()?;
    let item = r.item()?;
    let get = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    if get("status") == "invited" {
        return None;
    }
    let email = get("email");
    let name = [get("name"), get("display_name")]
        .into_iter()
        .find(|v| !v.trim().is_empty())
        .unwrap_or_else(|| email.split('@').next().unwrap_or("").to_string());
    Some(Member {
        user_id: user.to_string(),
        name,
        email,
        role: {
            let r = get("role");
            if r.is_empty() {
                "member".into()
            } else {
                r
            }
        },
        github_login: get("github_login"),
    })
}

/// What a GitHub login may do in the repository now: `admin`, `maintain`,
/// `write`, `triage`, `read` or `none` (also for an unreadable answer).
pub(crate) async fn github_permission(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    login: &str,
) -> String {
    let valid = !login.is_empty()
        && login.len() <= 39
        && login.chars().all(|c| c.is_ascii_alphanumeric() || c == '-');
    if !valid {
        return "none".into();
    }
    match github
        .get_api(&format!(
            "/repos/{owner}/{repo}/collaborators/{login}/permission"
        ))
        .await
    {
        Ok(v) => v["role_name"]
            .as_str()
            .or(v["permission"].as_str())
            .unwrap_or("none")
            .to_string(),
        Err(_) => "none".into(),
    }
}

pub(crate) fn can_read(permission: &str) -> bool {
    matches!(
        permission,
        "admin" | "maintain" | "write" | "triage" | "read"
    )
}

pub(crate) fn can_write(permission: &str) -> bool {
    matches!(permission, "admin" | "maintain" | "write")
}

/// The team's policy, as the router reads it: `None` when it can't be read
/// (then nothing goes to a machine).
pub(crate) async fn team_policy(
    state: &WorkerState,
    team: &str,
) -> Option<common::agent_policy::TeamPolicy> {
    use common::agent_policy::store::PolicyStore;
    match common::agent_policy::store::DynamoStore::new(
        state.dynamo.clone(),
        state.config.settings_table_name.clone(),
    )
    .load(team)
    .await
    {
        Ok(p) => Some(p),
        Err(e) => {
            warn!(team, error = %e, "Local runs: the team's policy wasn't read");
            None
        }
    }
}

/// The kill switch is on now.
pub(crate) fn paused(p: &common::agent_policy::TeamPolicy) -> bool {
    let now = chrono::Utc::now().to_rfc3339();
    p.local_runs_pause.as_ref().is_some_and(|x| x.active(&now))
}

/// The person's machines as the router sees them, each with the rounds it
/// holds or was offered now.
pub(crate) fn machines_of(devices: &[Device], works: &[Work], person: &str) -> Vec<route::Machine> {
    devices
        .iter()
        .filter(|d| d.person_id == person)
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
        .collect()
}

/// The person was active on one of their machines in the last 15 minutes.
pub(crate) fn person_active(devices: &[Device], person: &str, now: i64) -> bool {
    devices.iter().any(|d| {
        d.person_id == person
            && d.active()
            && now - d.last_seen <= 15 * 60
            && d.beat.as_ref().and_then(|b| b.user_active) == Some(true)
    })
}

/// Everything the router needs about the assignee, read now.
pub(crate) struct Assignment {
    pub member: Option<Member>,
    pub decision: Decision,
    pub policy: Option<common::agent_policy::TeamPolicy>,
    pub devices: Vec<Device>,
    pub works: Vec<Work>,
}

/// Where a round for `assignee` on `owner/repo` goes now (`route::decide`),
/// with what it read.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn assign(
    state: &WorkerState,
    github: &GitHubClient,
    team: &str,
    owner: &str,
    repo: &str,
    assignee_id: &str,
    assignee_name: &str,
    over: Option<route::Override>,
    override_by_assignee: bool,
) -> Assignment {
    let t = tables(state);
    let policy = team_policy(state, team).await;
    let member = match assignee_id {
        "" => None,
        id => member(state, team, id).await,
    };
    let settings = match &member {
        Some(m) => t.settings_of(team, &m.user_id).await.unwrap_or_default(),
        None => Default::default(),
    };
    let devices = t.devices(team).await.unwrap_or_default();
    let works = t.team_works(team).await.unwrap_or_default();
    let full = format!("{owner}/{repo}");
    let who = match &member {
        Some(m) => {
            let perm = github_permission(github, owner, repo, &m.github_login).await;
            Some(route::Assignee {
                user_id: m.user_id.clone(),
                role: m.role.clone(),
                github_linked: !m.github_login.is_empty(),
                can_read: can_read(&perm),
            })
        }
        None => None,
    };
    let machines = match &member {
        Some(m) => machines_of(&devices, &works, &m.user_id),
        None => Vec::new(),
    };
    let name = if assignee_name.is_empty() {
        member.as_ref().map(|m| m.name.as_str()).unwrap_or("")
    } else {
        assignee_name
    };
    let decision = route::decide(&route::Input {
        kill_switch: policy.as_ref().is_some_and(paused),
        policy: policy.as_ref().map(|p| &p.local_runs),
        repo: &full,
        assignee_name: name,
        assignee: who,
        settings: Some(&settings),
        machines: &machines,
        over,
        override_by_assignee,
        now: now(),
    });
    Assignment {
        member,
        decision,
        policy,
        devices,
        works,
    }
}

/// How many rounds a person has waiting for their machines, and how many
/// slots their ready machines have free: the team's bulk rule reads them.
pub(crate) fn queue_spill(
    q: common::local_runs::api::policy::Queue,
    cap: u32,
    waiting: u32,
    free_slots: u32,
) -> bool {
    use common::local_runs::api::policy::Queue;
    match q {
        Queue::Queue => false,
        Queue::Spill => waiting >= free_slots,
        Queue::Cap => waiting >= cap,
    }
}

/// When the next check for a wait that ends at `due` goes: now when due,
/// else at most one SQS hop away.
pub(crate) fn next_check_delay(due: i64, now: i64) -> i64 {
    (due - now).clamp(0, MAX_HOP_SECS)
}

/// Queue a lease or fallback check for the run's round after `delay`
/// seconds (at most one hop).
pub(crate) async fn send_tick(
    state: &WorkerState,
    msg: &common::local_runs::TickMessage,
    delay: i64,
) -> bool {
    if state.config.ticket_queue_url.is_empty() {
        return false;
    }
    let Ok(body) = serde_json::to_string(&crate::models::WorkerMessage::LocalTick(msg.clone()))
    else {
        return false;
    };
    match state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .delay_seconds(delay.clamp(0, MAX_HOP_SECS) as i32)
        .send()
        .await
    {
        Ok(_) => true,
        Err(e) => {
            warn!(run_id = %msg.run_id, error = %e, "Local runs: the check wasn't queued");
            false
        }
    }
}

/// Tell the person about a moment of their local run, on the channels
/// their choices say now (`common::local_runs::notify::channels`): a
/// desktop notice for their machines, and a pending record for the daily
/// digest or for push. `kind` is the fixed phrase's code.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn notice(
    state: &WorkerState,
    team: &str,
    person: &str,
    moment: Moment,
    kind: &str,
    ticket_key: &str,
    run_id: &str,
) {
    use common::local_runs::notify;
    if person.is_empty() {
        return;
    }
    let table = &state.config.settings_table_name;
    let choices = notify_choices(state, team, person).await;
    let link = format!("/runs/{run_id}");
    for c in notify::channels(&choices, moment, chrono::Utc::now()) {
        let id = ulid::Ulid::new().to_string();
        let r = match c {
            Channel::Desktop => {
                notify::put_notice(
                    &state.dynamo,
                    table,
                    team,
                    person,
                    &Notice {
                        id,
                        kind: kind.to_string(),
                        ticket_key: ticket_key.to_string(),
                        run_id: run_id.to_string(),
                        link: link.clone(),
                    },
                )
                .await
            }
            Channel::Digest | Channel::Push => {
                notify::put_pending(
                    &state.dynamo,
                    table,
                    team,
                    &notify::Pending {
                        id,
                        person_id: person.to_string(),
                        moment,
                        channel: c,
                        kind: kind.to_string(),
                        ticket_key: ticket_key.to_string(),
                        run_id: run_id.to_string(),
                        link: link.clone(),
                        at: now(),
                    },
                )
                .await
            }
            // One email per run and moment, for the moments the person
            // chose email for.
            Channel::Email => {
                if matches!(moment, Moment::PrReady | Moment::Fixed | Moment::Failed) {
                    digest::moment_email(
                        state,
                        team,
                        &notify::Pending {
                            id,
                            person_id: person.to_string(),
                            moment,
                            channel: c,
                            kind: kind.to_string(),
                            ticket_key: ticket_key.to_string(),
                            run_id: run_id.to_string(),
                            link: link.clone(),
                            at: now(),
                        },
                    )
                    .await;
                }
                Ok(())
            }
        };
        if let Err(e) = r {
            warn!(run_id, error = %e, "Local runs: a notice wasn't kept");
        }
    }
}

/// The person's notification choices, or the defaults.
pub(crate) async fn notify_choices(state: &WorkerState, team: &str, person: &str) -> LocalNotify {
    let saved = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key(
            "sk",
            s(&format!(
                "{}{person}",
                common::local_runs::notify::NOTIFY_PREFIX
            )),
        )
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|i| i.get("data").and_then(|v| v.as_s().ok()).cloned())
        .and_then(|d| serde_json::from_str::<LocalNotify>(&d).ok());
    match saved {
        Some(n) => n,
        None => LocalNotify::defaults(
            team_policy(state, team)
                .await
                .map(|p| p.local_runs.max_hold_hours)
                .unwrap_or(16),
        ),
    }
}

/// Record where the run goes and why (every run, cloud ones too).
pub(crate) async fn record_route(
    state: &WorkerState,
    team: &str,
    run: &str,
    executor: Executor,
    reason: RouteReason,
    st: Option<LocalState>,
) {
    if let Err(e) = tables(state)
        .set_route(team, run, executor, reason, st)
        .await
    {
        warn!(run_id = run, error = %e, "Local runs: the route wasn't recorded");
    }
    // A run routed to the cloud at its hand-off started there: its
    // follow-ups stay there (sticky follow-through).
    if executor == Executor::Cloud {
        let _ = tables(state)
            .set_origin(team, run, Executor::Cloud, "")
            .await;
    }
}

/// The GitHub noreply address of a login with its numeric id.
pub(crate) fn noreply(id: u64, login: &str) -> String {
    format!("{id}+{login}@users.noreply.github.com")
}

/// The person's name as the PR shows it: their name, else their login.
pub(crate) fn person_label(m: &Member) -> String {
    if !m.name.trim().is_empty() {
        m.name.trim().to_string()
    } else if !m.github_login.is_empty() {
        m.github_login.clone()
    } else {
        "the assignee".into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::local_runs::api::policy::Queue;

    #[test]
    fn the_bulk_rule_queues_spills_or_caps() {
        assert!(!queue_spill(Queue::Queue, 5, 40, 0));
        assert!(queue_spill(Queue::Spill, 5, 1, 1));
        assert!(!queue_spill(Queue::Spill, 5, 0, 1));
        assert!(queue_spill(Queue::Cap, 5, 5, 9));
        assert!(!queue_spill(Queue::Cap, 5, 4, 0));
    }

    #[test]
    fn a_check_waits_at_most_one_hop() {
        assert_eq!(next_check_delay(100, 0), 100);
        assert_eq!(next_check_delay(5000, 0), MAX_HOP_SECS);
        assert_eq!(next_check_delay(0, 100), 0);
    }

    #[test]
    fn the_noreply_address_carries_the_id_and_login() {
        assert_eq!(
            noreply(4021, "priya-raman"),
            "4021+priya-raman@users.noreply.github.com"
        );
    }

    #[test]
    fn permissions_read_and_write() {
        assert!(can_read("triage") && !can_write("triage"));
        assert!(can_write("maintain") && can_read("maintain"));
        assert!(!can_read("none"));
    }

    #[test]
    fn busy_counts_held_and_offered_rounds_per_machine() {
        let d = Device {
            device_id: "desk".into(),
            person_id: "USER#priya".into(),
            state: "active".into(),
            ..Default::default()
        };
        let w = |st: &str, dev: &str, offer: &str| Work {
            state: st.into(),
            device: dev.into(),
            offer_device: offer.into(),
            ..Default::default()
        };
        let works = vec![
            w("claimed", "desk", ""),
            w("offered", "", "desk"),
            w("queued", "", ""),
        ];
        let m = machines_of(std::slice::from_ref(&d), &works, "USER#priya");
        assert_eq!(m[0].busy, 2);
        assert!(machines_of(&[d], &works, "USER#other").is_empty());
    }
}
