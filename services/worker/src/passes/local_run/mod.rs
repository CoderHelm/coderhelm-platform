//! The worker's side of local runs (`common::local_runs`): where a started
//! run goes at the hand-off after the plan ([`hand_off`]), the wait for a
//! machine and the move to the cloud ([`tick`]), the landing of a round a
//! machine wrote ([`land`]), a cloud run moved to a machine before coding
//! ([`move_run`]), the merge rule for work written on a person's
//! machine ([`merge_rule`]) and where each fix round runs ([`fix_route`]).
//!
//! What a machine sends is file contents and commit messages, nothing more:
//! CoderHelm writes every commit itself, as its App, with the person as the
//! author, checks it in its own sandbox and only then moves a branch.

pub(crate) mod assignee;
pub(crate) mod brain;
pub(crate) mod check_there;
pub(crate) mod digest;
pub(crate) mod evidence;
pub(crate) mod fix_brief;
pub(crate) mod fix_route;
pub(crate) mod hand_off;
pub(crate) mod land;
pub(crate) mod machine_checks;
pub(crate) mod merge_rule;
pub(crate) mod move_run;
pub(crate) mod multi;
pub(crate) mod own_setup;
pub(crate) mod pick_here;
pub(crate) mod plan_here;
pub(crate) mod rounds_over;
pub(crate) mod sent_work;
pub(crate) mod team;
pub(crate) mod theirs;
pub(crate) mod tick;

use aws_sdk_dynamodb::types::AttributeValue;
use common::local_runs::api::machines::{Executor, LocalNotify, LocalState, Moment, RouteReason};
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
        users: state.config.users_table_name.clone(),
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

/// A read, tried three times in all, about two seconds apart from first to
/// last: one that fails once says nothing about the person's machine.
macro_rules! read_again {
    ($read:expr) => {{
        let mut out = $read.await;
        for wait_ms in [500u64, 1500] {
            if out.is_ok() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(wait_ms)).await;
            out = $read.await;
        }
        out
    }};
}
pub(crate) use read_again;

/// The member `user` of `team`; `None` when not an active member.
pub(crate) async fn member(state: &WorkerState, team: &str, user: &str) -> Option<Member> {
    read_again!(find_member(state, team, user)).ok().flatten()
}

/// [`member`], which says when the team couldn't be read.
pub(crate) async fn find_member(
    state: &WorkerState,
    team: &str,
    user: &str,
) -> Result<Option<Member>, String> {
    if user.trim().is_empty() {
        return Ok(None);
    }
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.users_table_name)
        .key("pk", s(team))
        .key("sk", s(user))
        .send()
        .await
        .map_err(|e| format!("the team's members weren't read ({e})"))?;
    let Some(item) = r.item() else {
        return Ok(None);
    };
    let get = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    if get("status") == "invited" {
        return Ok(None);
    }
    let email = get("email");
    let name = [get("name"), get("display_name")]
        .into_iter()
        .find(|v| !v.trim().is_empty())
        .unwrap_or_else(|| email.split('@').next().unwrap_or("").to_string());
    Ok(Some(Member {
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
    }))
}

/// What a GitHub login may do in the repository now: `admin`, `maintain`,
/// `write`, `triage`, `read`, `none` (not a collaborator, or an unreadable
/// answer), or [`UNCHECKED`] when GitHub didn't answer after three tries.
pub(crate) async fn github_permission(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    login: &str,
) -> String {
    let valid = !login.is_empty() && login.len() <= 39 && login.chars().all(is_login_char);
    if !valid {
        return "none".into();
    }
    for wait_ms in [0u64, 500, 1500] {
        if wait_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(wait_ms)).await;
        }
        let r = github
            .get_api(&format!(
                "/repos/{owner}/{repo}/collaborators/{login}/permission"
            ))
            .await;
        if let Some(p) = permission_of(r) {
            return p;
        }
    }
    UNCHECKED.into()
}

/// GitHub didn't answer the access check (an outage, a rate limit).
pub(crate) const UNCHECKED: &str = "unchecked";

/// What a GitHub login is made of; an organization's own accounts have an
/// underscore.
pub(crate) fn is_login_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '-' | '_')
}

/// The permission in GitHub's answer: the role, or for an organization's own
/// role the one it is based on. `None` when it failed for any reason
/// but "not a collaborator" (404), so it is asked again.
pub(crate) fn permission_of(
    r: Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>>,
) -> Option<String> {
    match r {
        Ok(v) => {
            let role = v["role_name"].as_str().filter(|r| can_read(r));
            let based_on = v["permission"].as_str();
            Some(role.or(based_on).unwrap_or("none").to_string())
        }
        Err(e) if crate::clients::github::is_not_found(e.as_ref()) => Some("none".into()),
        Err(_) => None,
    }
}

/// Whether the router may send the round to the person's machine: they
/// can read the repository, or GitHub didn't answer. An outage is never
/// read as "no access" (the run would move to the cloud for a reason that
/// isn't true); the claim asks GitHub again and refuses a person who can't
/// read it, and a claim that can't ask is retried, never let through.
pub(crate) fn may_route_local(permission: &str) -> bool {
    can_read(permission) || permission == UNCHECKED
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
    let store = common::agent_policy::store::DynamoStore::new(
        state.dynamo.clone(),
        state.config.settings_table_name.clone(),
    );
    match read_again!(store.load(team)) {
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
/// is about to hold.
pub(crate) fn machines_of(devices: &[Device], works: &[Work], person: &str) -> Vec<route::Machine> {
    devices
        .iter()
        .filter(|d| d.person_id == person)
        .map(|d| d.for_route(d.to_come(works, now())))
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
    assignee_link: Option<&str>,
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
        Some(m) => read_again!(t.settings_of(team, &m.user_id)).unwrap_or_default(),
        None => Default::default(),
    };
    let devices = read_again!(t.devices(team)).unwrap_or_default();
    let works = read_again!(t.team_works(team)).unwrap_or_default();
    let full = format!("{owner}/{repo}");
    let who = match &member {
        Some(m) => {
            let perm = github_permission(github, owner, repo, &m.github_login).await;
            Some(route::Assignee {
                user_id: m.user_id.clone(),
                role: m.role.clone(),
                github_linked: !m.github_login.is_empty(),
                can_read: may_route_local(&perm),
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
        unlinked: route::unlinked_reason(assignee_link),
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

/// Where a run across several repositories (`repos`, `owner/name`, the
/// run's own first) goes now (`route::decide_parts`): the assignee's
/// machine only when it is ready for every one of them. The second value
/// names the repository it isn't ready for, when that is the reason.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn assign_parts(
    state: &WorkerState,
    github: &GitHubClient,
    team: &str,
    repos: &[String],
    assignee_id: &str,
    assignee_link: Option<&str>,
    over: Option<route::Override>,
    override_by_assignee: bool,
) -> (Assignment, String) {
    let t = tables(state);
    let policy = team_policy(state, team).await;
    let member = match assignee_id {
        "" => None,
        id => member(state, team, id).await,
    };
    let settings = match &member {
        Some(m) => read_again!(t.settings_of(team, &m.user_id)).unwrap_or_default(),
        None => Default::default(),
    };
    let devices = read_again!(t.devices(team)).unwrap_or_default();
    let works = read_again!(t.team_works(team)).unwrap_or_default();
    // What the assignee's GitHub access reads, repository by repository.
    let mut readable: Vec<String> = Vec::new();
    if let Some(m) = &member {
        for r in repos {
            let (owner, name) = r.split_once('/').unwrap_or(("", r));
            let perm = github_permission(github, owner, name, &m.github_login).await;
            if may_route_local(&perm) {
                readable.push(r.to_ascii_lowercase());
            }
        }
    }
    let who = member.as_ref().map(|m| route::Assignee {
        user_id: m.user_id.clone(),
        role: m.role.clone(),
        github_linked: !m.github_login.is_empty(),
        can_read: true,
    });
    let machines = match &member {
        Some(m) => machines_of(&devices, &works, &m.user_id),
        None => Vec::new(),
    };
    let name = member.as_ref().map(|m| m.name.as_str()).unwrap_or("");
    let can_read = |r: &str| readable.contains(&r.to_ascii_lowercase());
    let (decision, blocked) = route::decide_parts(
        &route::Input {
            kill_switch: policy.as_ref().is_some_and(paused),
            policy: policy.as_ref().map(|p| &p.local_runs),
            repo: repos.first().map(String::as_str).unwrap_or(""),
            assignee_name: name,
            assignee: who,
            unlinked: route::unlinked_reason(assignee_link),
            settings: Some(&settings),
            machines: &machines,
            over,
            override_by_assignee,
            now: now(),
        },
        repos,
        &can_read,
    );
    (
        Assignment {
            member,
            decision,
            policy,
            devices,
            works,
        },
        blocked,
    )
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
    let tick = crate::models::WorkerMessage::LocalTick(msg.clone());
    send_later(state, &msg.run_id, &tick, delay).await
}

/// Queues a message about a run for the worker itself, `delay` seconds on.
pub(crate) async fn send_later(
    state: &WorkerState,
    run_id: &str,
    msg: &crate::models::WorkerMessage,
    delay: i64,
) -> bool {
    if state.config.ticket_queue_url.is_empty() {
        return false;
    }
    let Ok(body) = serde_json::to_string(msg) else {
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
            warn!(run_id, error = %e, "Local runs: the message wasn't queued");
            false
        }
    }
}

/// The sender's context on the worker: the same sender as the gateway's
/// (`common::local_runs::send`), with this service's clients.
pub(crate) fn send_ctx(state: &WorkerState) -> common::local_runs::send::Ctx<'_> {
    common::local_runs::send::Ctx {
        dynamo: &state.dynamo,
        table: &state.config.settings_table_name,
        users_table: &state.config.users_table_name,
        runs_table: &state.config.runs_table_name,
        mail: crate::clients::email::sender(state),
        sqs: &state.sqs,
        queue_url: &state.config.ticket_queue_url,
        jwt_secret: &state.secrets.jwt_secret,
        app_url: common::public_urls::app_url_from_env(),
        retry_ms: 1000,
        kms: (!state.config.secrets_key_id.is_empty()).then_some(common::mcp_credentials::Kms {
            client: &state.kms,
            key_id: &state.config.secrets_key_id,
        }),
    }
}

/// Tell the person about a moment of their local run, once per state
/// change (`round`, `version`: the round and its epoch), on the channels
/// their choices say now. `kind` is the fixed words' code.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn notice(
    state: &WorkerState,
    team: &str,
    person: &str,
    moment: Moment,
    kind: &str,
    ticket_key: &str,
    run_id: &str,
    round: u32,
    version: u64,
) {
    common::local_runs::send::tell(
        &send_ctx(state),
        &common::local_runs::send::Tell {
            team,
            person,
            moment,
            kind,
            ticket_key,
            run_id,
            round,
            version,
        },
    )
    .await;
}

/// The person's notification choices, or the defaults.
pub(crate) async fn notify_choices(state: &WorkerState, team: &str, person: &str) -> LocalNotify {
    common::local_runs::notify::choices(
        &state.dynamo,
        &state.config.settings_table_name,
        team,
        person,
    )
    .await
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
    #[test]
    fn a_github_outage_is_never_read_as_no_access() {
        use super::{may_route_local, permission_of, UNCHECKED};
        let err = |m: &str| -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
            Err(m.to_string().into())
        };
        // Not a collaborator: no access, as before.
        assert_eq!(
            permission_of(err("HTTP status client error (404 Not Found) for url (x)")).as_deref(),
            Some("none")
        );
        // A server error or a rate limit: asked again, never "none".
        assert_eq!(
            permission_of(err(
                "HTTP status server error (502 Bad Gateway) for url (x)"
            )),
            None
        );
        assert_eq!(
            permission_of(Ok(serde_json::json!({"role_name": "write"}))).as_deref(),
            Some("write")
        );
        let own = |based_on: &str| {
            let v = serde_json::json!({"role_name": "release-captain", "permission": based_on});
            permission_of(Ok(v)).unwrap()
        };
        assert!(can_write(&own("write")) && can_write(&own("admin")));
        assert!(!can_write(&own("read")) && can_read(&own("read")));
        assert!("ana-moreau_fernway".chars().all(is_login_char));
        assert!(!"ana/moreau".chars().all(is_login_char));
        assert!(may_route_local("read"));
        assert!(may_route_local(UNCHECKED));
        assert!(!may_route_local("none"));
    }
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
    fn busy_counts_what_the_machines_beat_doesnt() {
        use common::local_runs::api::poll::{HeldRun, PollRequest};
        let mut d = Device {
            device_id: "desk".into(),
            person_id: "USER#priya".into(),
            state: "active".into(),
            ..Default::default()
        };
        let w = |st: &str, dev: &str, offer: &str| Work {
            state: st.into(),
            device: dev.into(),
            offer_device: offer.into(),
            offer_until: now() + 60,
            run_id: "RUN1".into(),
            round: 2,
            ..Default::default()
        };
        let mut works = vec![
            w("claimed", "desk", ""),
            w("offered", "", "desk"),
            w("queued", "", ""),
        ];
        let m = machines_of(std::slice::from_ref(&d), &works, "USER#priya");
        assert_eq!((m[0].busy, m[0].working), (2, 0));
        // It says it holds that round: its free places are without it.
        let held = HeldRun {
            run_id: "RUN1".into(),
            round: 2,
            epoch: 1,
            acked_seq: 0,
            alive: true,
            interrupted: false,
        };
        d.beat = Some(PollRequest {
            free_slots: 2,
            held: vec![held],
            ..Default::default()
        });
        let m = machines_of(std::slice::from_ref(&d), &works, "USER#priya");
        assert_eq!((m[0].busy, m[0].working), (1, 1));
        // An offer nobody took in time holds no place.
        works[1].offer_until = now() - 1;
        let m = machines_of(std::slice::from_ref(&d), &works, "USER#priya");
        assert_eq!(m[0].busy, 0);
        // One its person interrupted waits for them.
        d.beat.as_mut().unwrap().held[0].interrupted = true;
        let m = machines_of(std::slice::from_ref(&d), &works, "USER#priya");
        assert_eq!((m[0].busy, m[0].working), (0, 0));
        assert!(machines_of(&[d], &works, "USER#other").is_empty());
    }
}
