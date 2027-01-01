//! Sticky follow-through: a round after the pull request goes where its
//! run started.
//!
//! The run keeps `origin_executor` (`local` or `cloud`) and `origin_device`
//! from its first claim. Before each round, in this order:
//!
//! 1. The kind of round: mechanical rounds (a conflict, a flaky rerun, a
//!    rebase) stay on the server and never wait for a laptop.
//! 2. The team allows fix rounds on machines (`fix_rounds`), and its
//!    `follow_through` says whether the origin rule applies
//!    (`origin_machine`, the default) or version 1's assignee rule.
//! 3. The person: "Fix my PRs on my machine" (always, while active, never)
//!    and "Follow-ups on my runs" (where the run started, any of my
//!    machines, always the cloud).
//! 4. Who asked has standing ([`asker_standing`]).
//! 5. The caps, counted for the run whichever executor ran its rounds.
//! 6. The assignee is still the run's person; a reassigned ticket goes by
//!    the new assignee's settings ([`Step::AssigneeRule`], `reassigned`).
//! 7. The origin device: ready, offered now; busy with another ticket,
//!    queued behind it (ahead of new tickets) for the team's busy wait, then
//!    the cloud; off, the person's laptop-off choice for that device.
//!
//! A run that started in the cloud stays there; the person can still send
//! one round to their machine (`local_once`).

use runner_api::machines::{FixChoice, FollowUps, RouteReason};
use runner_api::policy::{Fallback, FixRounds, FollowThrough, LocalRunsPolicy};
use runner_api::run::RoundKind;

use super::fix_router::{FixInput, Round};
use super::route::{ready_for, Machine, ONLINE_SECS};

/// What the run says about where it started.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Origin {
    /// `local` or `cloud`; empty before the first round ran anywhere.
    pub executor: String,
    pub device: String,
    /// The person whose run it is (the assignee it was routed for).
    pub person: String,
}

/// A one-off choice for this run's next rounds, made on the run page.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RunChoice {
    #[default]
    None,
    /// "Send follow-ups to the cloud": every next round of this run.
    Cloud,
    /// "Run the next round on my machine": once, for a run that started
    /// in the cloud.
    LocalOnce,
}

impl RunChoice {
    pub fn parse(s: &str) -> Self {
        match s {
            "cloud" => RunChoice::Cloud,
            "local_once" => RunChoice::LocalOnce,
            _ => RunChoice::None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            RunChoice::None => "",
            RunChoice::Cloud => "cloud",
            RunChoice::LocalOnce => "local_once",
        }
    }
}

/// Everything the decision reads.
#[derive(Debug, Clone)]
pub struct FollowInput<'a> {
    pub round: Round,
    pub policy: &'a LocalRunsPolicy,
    /// The run's person's "Fix my PRs on my machine".
    pub fixes: FixChoice,
    /// The run's person's "Follow-ups on my runs".
    pub follow_ups: FollowUps,
    /// The run's person's laptop-off choice for the origin device, if set.
    pub offline_choice: Option<Fallback>,
    pub counts: FixInput,
    pub origin: Origin,
    /// The ticket's assignee now.
    pub assignee: String,
    pub run_choice: RunChoice,
    /// The origin device as the router sees it; `None` when it was removed.
    pub device: Option<Machine>,
    /// The repository (`owner/name`).
    pub repo: &'a str,
    pub now: i64,
}

/// Where the round goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// The cloud runs it now, for this reason.
    Cloud(RouteReason),
    /// Version 1's rule decides (`route::decide` for the assignee, read
    /// now): any of the person's machines, or a reassigned ticket.
    AssigneeRule(RouteReason),
    /// Offer it to the origin device now.
    Offer { device: String },
    /// The origin device is busy with another ticket: queue it there,
    /// ahead of new tickets, for this many minutes, then the cloud
    /// (`origin_machine_busy_cloud`).
    Queue { device: String, minutes: u32 },
    /// The origin device is off: wait by the person's choice for it.
    /// `Some(m)`: this many minutes; `None`: up to the team's longest hold.
    /// Then the cloud (`origin_machine_waited`).
    Wait {
        device: String,
        minutes: Option<u32>,
    },
}

impl Step {
    /// The reason recorded when the round is routed.
    pub fn reason(&self) -> RouteReason {
        match self {
            Step::Cloud(r) | Step::AssigneeRule(r) => *r,
            Step::Offer { .. } | Step::Queue { .. } | Step::Wait { .. } => {
                RouteReason::OriginMachine
            }
        }
    }

    /// The reason recorded when the round's wait ends and the cloud runs it.
    pub fn late_reason(&self) -> RouteReason {
        match self {
            Step::Queue { .. } => RouteReason::OriginMachineBusyCloud,
            _ => RouteReason::OriginMachineWaited,
        }
    }
}

/// The comment's author may send a round to the person's machine: CoderHelm
/// itself and CI (`asker` empty), someone with write access, or a linked
/// team member. A plain `COLLABORATOR` association counts only on a
/// private repository: on a public one it can be an outside contributor.
pub fn asker_standing(
    asker_empty: bool,
    write_access: bool,
    linked_member: bool,
    association: &str,
    repo_private: bool,
) -> bool {
    asker_empty
        || write_access
        || linked_member
        || (repo_private && matches!(association, "OWNER" | "MEMBER" | "COLLABORATOR"))
}

/// The person's laptop-off choice for a device, as minutes to wait:
/// `Some(0)` the cloud at once, `Some(m)` wait `m`, `None` up to the hold.
pub fn wait_of(choice: Option<Fallback>, policy: &LocalRunsPolicy) -> Option<u32> {
    LocalRunsPolicy {
        fallback: choice.unwrap_or(policy.fallback),
        ..policy.clone()
    }
    .wait_minutes()
}

/// The decision, in the order of the module's list.
pub fn decide(i: &FollowInput<'_>) -> Step {
    // 1. Mechanical rounds stay on the server, and never wait.
    let kind = match i.round {
        Round::Code(k) => k,
        _ => return Step::Cloud(RouteReason::RoundCloudOnly),
    };
    let is_fix = matches!(
        kind,
        RoundKind::ReviewFix | RoundKind::HumanReview | RoundKind::CiFix | RoundKind::Conflict
    );
    // 2. The team.
    let p = i.policy;
    if !p.on() {
        return Step::Cloud(RouteReason::LocalRunsOff);
    }
    if is_fix && p.fix_rounds == FixRounds::CloudOnly {
        return Step::Cloud(RouteReason::RoundCloudOnly);
    }
    // 3. The person, and this run's own choice.
    if i.run_choice == RunChoice::Cloud {
        return Step::Cloud(RouteReason::OverrideCloud);
    }
    // "Run the next round on my machine" goes before the general choices.
    let once = i.run_choice == RunChoice::LocalOnce;
    if is_fix && !once {
        match i.fixes {
            FixChoice::Never => return Step::Cloud(RouteReason::RoundCloudOnly),
            FixChoice::WhileActive if !i.counts.person_active => {
                return Step::Cloud(RouteReason::RoundCloudOnly)
            }
            _ => {}
        }
    }
    if i.follow_ups == FollowUps::Cloud && !once {
        return Step::Cloud(RouteReason::RoundCloudOnly);
    }
    // 4. Standing; 5. the caps (for the run, across executors).
    if is_fix {
        if !i.counts.asker_has_standing {
            return Step::Cloud(RouteReason::PolicyDenied);
        }
        if i.counts.pr_rounds_today >= p.max_fix_rounds_per_pr_day
            || i.counts.person_rounds_today >= p.max_fix_rounds_per_person_day
        {
            return Step::Cloud(RouteReason::RoundCap);
        }
    }
    // 6. A reassigned ticket follows its new assignee's settings.
    if !i.origin.person.is_empty() && !i.assignee.is_empty() && i.origin.person != i.assignee {
        return Step::AssigneeRule(RouteReason::Reassigned);
    }
    if p.follow_through == FollowThrough::AssigneeRule || i.follow_ups == FollowUps::AnyMachine {
        return Step::AssigneeRule(RouteReason::AssigneeRunner);
    }
    // A run that started in the cloud stays there, unless the person sends
    // this one round to their machine.
    let started_local = i.origin.executor == "local" && !i.origin.device.is_empty();
    if !started_local {
        return if once {
            Step::AssigneeRule(RouteReason::OverrideLocal)
        } else {
            Step::Cloud(RouteReason::OriginMachine)
        };
    }
    // 7. The origin device.
    let device = i.origin.device.clone();
    let Some(m) = i.device.as_ref().filter(|m| !m.removed) else {
        return Step::Cloud(RouteReason::NoRunner);
    };
    if ready_for(m, i.repo, p, i.now) {
        return Step::Offer { device };
    }
    let online = i.now - m.last_seen <= ONLINE_SECS && !m.paused;
    if online && m.busy >= m.free_slots && m.free_slots > 0 {
        return Step::Queue {
            device,
            minutes: p.busy_wait_minutes,
        };
    }
    if online && m.busy < m.free_slots {
        // Online, a slot free, and still not ready: it reported a problem.
        return Step::Cloud(RouteReason::RunnerNotReady);
    }
    let waits = wait_of(i.offline_choice, p);
    // Every place is taken, and it would take the round with one free: it is
    // busy, not off. A choice to wait for the machine stays that.
    let one_free = Machine {
        free_slots: m.busy + 1,
        ..m.clone()
    };
    if let (true, Some(minutes)) = (m.working > 0, waits) {
        if ready_for(&one_free, i.repo, p, i.now) {
            return Step::Queue {
                device,
                minutes: minutes.max(p.busy_wait_minutes),
            };
        }
    }
    match waits {
        Some(0) => Step::Cloud(RouteReason::OriginMachineWaited),
        minutes => Step::Wait { device, minutes },
    }
}

/// The ids of what started a round (a review, comments, check runs, the
/// head), for dedupe: `review:<id>`, `comment:<id>`, `check:<id>`,
/// `head:<sha>`.
pub fn trigger_ids(review: u64, comments: &[u64], checks: &[u64], head: &str) -> Vec<String> {
    let mut out = Vec::new();
    if review > 0 {
        out.push(format!("review:{review}"));
    }
    out.extend(
        comments
            .iter()
            .filter(|c| **c > 0)
            .map(|c| format!("comment:{c}")),
    );
    out.extend(
        checks
            .iter()
            .filter(|c| **c > 0)
            .map(|c| format!("check:{c}")),
    );
    if !head.is_empty() {
        out.push(format!("head:{head}"));
    }
    out
}

/// What a new trigger does to the round already waiting for (or working
/// on) the machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Merge {
    /// No round is open: route a new one.
    New,
    /// A round covers every one of its ids: nothing to do.
    Covered,
    /// A round is waiting (queued, offered or held for a sleeping or busy
    /// machine): the trigger joins it as one more part.
    Join,
    /// A round is working on the machine now: the trigger is kept for the
    /// round after it, never sent again on a timer.
    Next,
}

/// How a trigger with `ids` meets the open round (`open`: its state, as
/// the waiting record says it, and the ids it covers). Mechanical triggers
/// never join a round that waits for a laptop: they run on the server now.
pub fn merge(round: Round, ids: &[String], open: Option<(&str, &[String])>) -> Merge {
    if !matches!(round, Round::Code(_)) {
        return Merge::New;
    }
    let Some((state, covered)) = open else {
        return Merge::New;
    };
    // Nothing to tell it by, or something the open round doesn't have:
    // a review, a comment, a check run or a head it hasn't seen.
    if !ids.is_empty() && ids.iter().all(|id| covered.contains(id)) {
        return Merge::Covered;
    }
    match state {
        "claimed" => Merge::Next,
        _ => Merge::Join,
    }
}

/// A waiting round may be offered to this machine: a follow-up only to the
/// machine its run started on, anything else to any of the person's.
pub fn offer_to(target_device: &str, device: &str) -> bool {
    target_device.is_empty() || target_device == device
}

/// Where a round ran, for its line in the pull request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place {
    /// On the person's machine.
    Machine,
    /// In CoderHelm's cloud, for this reason (none: no reason to give).
    Cloud(Option<RouteReason>),
}

/// Why a round ran in the cloud, in a few words for the pull request;
/// `None` when the cloud is simply where the run lives.
pub fn cloud_why(reason: RouteReason, person: &str) -> Option<String> {
    Some(match reason {
        RouteReason::OriginMachineWaited | RouteReason::AssigneeOfflineWaited => {
            format!("{person}'s machine was asleep")
        }
        RouteReason::OriginMachineBusyCloud => {
            format!("{person}'s machine was busy with another ticket")
        }
        RouteReason::RoundCap => "the day's local rounds were used".to_string(),
        RouteReason::OverrideCloud => format!("{person} sent it there"),
        RouteReason::RunnerNotReady => format!("{person}'s machine wasn't ready"),
        RouteReason::NoRunner => format!("{person}'s machine was removed"),
        RouteReason::PolicyDenied => "who asked can't send rounds to a machine".to_string(),
        RouteReason::RoundCloudOnly => "follow-ups run in the cloud for this run".to_string(),
        RouteReason::LocalRunsOff => "runs on machines are off for the team".to_string(),
        RouteReason::Reassigned => "the ticket was reassigned".to_string(),
        RouteReason::HandedBack => format!("{person} took it over and gave it back"),
        RouteReason::AssignedByOther => {
            format!("someone else assigned it, and {person} hasn't taken it yet")
        }
        RouteReason::KindCloud => "the team runs this kind of work in the cloud".to_string(),
        RouteReason::TeamMachineOffline => format!("{person}'s machine was offline"),
        RouteReason::TeamMachineBusy => format!("{person}'s machine was busy"),
        RouteReason::TeamMachinePaused => format!("{person} paused their machine"),
        RouteReason::TeamMachineNoRepo => {
            format!("{person}'s machine doesn't have the repository ready")
        }
        RouteReason::TeamMachineNotReady => format!("{person}'s machine wasn't ready"),
        RouteReason::TeamMachineNoConsent => {
            format!("{person} doesn't run this kind of team work")
        }
        RouteReason::TeamMachineGone => "the team's machine was removed".to_string(),
        _ => return None,
    })
}

/// A round's line in the pull request's review fixes section:
/// "Round 4, in CoderHelm's cloud (Dana's machine was asleep): 2 review
/// findings." Other parts of CoderHelm may add a sentence after it; this
/// is the whole of where and why.
pub fn round_line(round: u32, place: Place, person: &str, what: &str) -> String {
    let what = what.trim().trim_end_matches('.');
    let what = if what.is_empty() { "fixes" } else { what };
    match place {
        Place::Machine => format!("Round {round}, on {person}'s machine: {what}."),
        Place::Cloud(reason) => match reason.and_then(|r| cloud_why(r, person)) {
            Some(why) => format!("Round {round}, in CoderHelm's cloud ({why}): {what}."),
            None => format!("Round {round}, in CoderHelm's cloud: {what}."),
        },
    }
}

/// What a round is for, in a few words: "2 review findings", "CI fix",
/// "@coderhelm ask from Sam Lee", "3 review comments".
pub fn what_of(kind: RoundKind, findings: usize, comments: usize, asker: &str) -> String {
    match kind {
        RoundKind::CiFix => "CI fix".to_string(),
        RoundKind::Conflict => "merge conflict".to_string(),
        RoundKind::ReviewFix => match findings {
            0 => "review findings".to_string(),
            1 => "1 review finding".to_string(),
            n => format!("{n} review findings"),
        },
        RoundKind::HumanReview if !asker.is_empty() && comments <= 1 => {
            format!("@coderhelm ask from {asker}")
        }
        RoundKind::HumanReview => match comments {
            0 | 1 => "a review comment".to_string(),
            n => format!("{n} review comments"),
        },
        _ => "a follow-up".to_string(),
    }
}

/// The merge-status comment's item while a follow-up is on, or waits for,
/// the person's machine.
pub fn merge_status_line(kind: RoundKind, person: &str, working: bool) -> String {
    let what = match kind {
        RoundKind::CiFix => "the failed check",
        RoundKind::Conflict => "the merge conflict",
        RoundKind::HumanReview => "review comments",
        _ => "review findings",
    };
    if working {
        format!("Fixing {what} on {person}'s machine")
    } else {
        let w = match kind {
            RoundKind::CiFix => "The fix for the failed check waits",
            RoundKind::Conflict => "The merge conflict waits",
            RoundKind::HumanReview => "Review comments wait",
            _ => "Review findings wait",
        };
        format!("{w} for {person}'s machine")
    }
}

/// A round's identity: `run:round:epoch`. Every write a round makes is
/// fenced by its epoch (`super::lease`); once the epoch moves (a new round
/// claimed, the cloud took over), the old round's writes are refused with
/// `epoch_moved`.
pub fn round_id(run: &str, round: u32, epoch: u64) -> String {
    format!("{run}:{round}:{epoch}")
}

/// Order of a person's waiting rounds for their machines: follow-ups on an
/// open pull request before new tickets (someone usually waits on the
/// pull request), then oldest first.
pub fn queue_order(follow_up: bool, created_at: &str) -> (u8, String) {
    (if follow_up { 0 } else { 1 }, created_at.to_string())
}

/// Rounds of a run that count against its caps: every fix round, on a
/// machine or in the cloud, so a loop can't reset itself by moving.
pub fn rounds_today(local: u32, cloud: u32) -> u32 {
    local.saturating_add(cloud)
}

#[cfg(test)]
mod tests {
    use super::*;
    use runner_api::policy::Mode;
    use runner_api::AuthKind;

    const NOW: i64 = 1_800_000_000;

    fn policy() -> LocalRunsPolicy {
        LocalRunsPolicy {
            mode: Mode::Allow,
            ..Default::default()
        }
    }

    fn macbook(seen_ago: i64, busy: u32) -> Machine {
        Machine {
            device_id: "dana-mbp".into(),
            last_seen: NOW - seen_ago,
            ready_repos: vec!["acme/web".into()],
            free_slots: 1,
            claude_version: "2.4.0".into(),
            runner_version: "2.1.0".into(),
            auth: AuthKind::PersonalPlan,
            busy,
            ..Default::default()
        }
    }

    fn counts() -> FixInput {
        FixInput {
            asker_has_standing: true,
            person_active: true,
            ..Default::default()
        }
    }

    fn input(p: &LocalRunsPolicy, device: Option<Machine>) -> FollowInput<'_> {
        FollowInput {
            round: Round::Code(RoundKind::ReviewFix),
            policy: p,
            fixes: FixChoice::Always,
            follow_ups: FollowUps::Origin,
            offline_choice: None,
            counts: counts(),
            origin: Origin {
                executor: "local".into(),
                device: "dana-mbp".into(),
                person: "USER#dana".into(),
            },
            assignee: "USER#dana".into(),
            run_choice: RunChoice::None,
            device,
            repo: "acme/web",
            now: NOW,
        }
    }

    #[test]
    fn step1_mechanical_rounds_stay_on_the_server_and_never_wait() {
        let p = LocalRunsPolicy {
            fallback: Fallback::Wait,
            ..policy()
        };
        for r in [Round::Conflict, Round::FlakyRerun, Round::Rebase] {
            let mut i = input(&p, Some(macbook(900, 0)));
            i.round = r;
            i.offline_choice = Some(Fallback::Wait);
            assert_eq!(decide(&i), Step::Cloud(RouteReason::RoundCloudOnly));
        }
    }

    #[test]
    fn step2_the_team_decides_fix_rounds_and_the_rule() {
        let off = LocalRunsPolicy {
            mode: Mode::Off,
            ..policy()
        };
        assert_eq!(
            decide(&input(&off, Some(macbook(5, 0)))),
            Step::Cloud(RouteReason::LocalRunsOff)
        );
        let cloud_only = LocalRunsPolicy {
            fix_rounds: FixRounds::CloudOnly,
            ..policy()
        };
        assert_eq!(
            decide(&input(&cloud_only, Some(macbook(5, 0)))),
            Step::Cloud(RouteReason::RoundCloudOnly)
        );
        let v1 = LocalRunsPolicy {
            follow_through: FollowThrough::AssigneeRule,
            ..policy()
        };
        assert_eq!(
            decide(&input(&v1, Some(macbook(5, 0)))),
            Step::AssigneeRule(RouteReason::AssigneeRunner)
        );
    }

    #[test]
    fn step3_the_persons_choices() {
        let p = policy();
        let mut i = input(&p, Some(macbook(5, 0)));
        i.fixes = FixChoice::Never;
        assert_eq!(decide(&i), Step::Cloud(RouteReason::RoundCloudOnly));
        let mut i = input(&p, Some(macbook(5, 0)));
        i.fixes = FixChoice::WhileActive;
        i.counts.person_active = false;
        assert_eq!(decide(&i), Step::Cloud(RouteReason::RoundCloudOnly));
        let mut i = input(&p, Some(macbook(5, 0)));
        i.follow_ups = FollowUps::Cloud;
        assert_eq!(decide(&i), Step::Cloud(RouteReason::RoundCloudOnly));
        let mut i = input(&p, Some(macbook(5, 0)));
        i.follow_ups = FollowUps::AnyMachine;
        assert_eq!(decide(&i), Step::AssigneeRule(RouteReason::AssigneeRunner));
        let mut i = input(&p, Some(macbook(5, 0)));
        i.run_choice = RunChoice::Cloud;
        assert_eq!(decide(&i), Step::Cloud(RouteReason::OverrideCloud));
    }

    #[test]
    fn one_round_sent_to_the_machine_goes_before_the_general_choices() {
        let p = policy();
        for fixes in [FixChoice::Never, FixChoice::WhileActive] {
            let mut i = input(&p, Some(macbook(5, 0)));
            i.fixes = fixes;
            i.counts.person_active = false;
            i.run_choice = RunChoice::LocalOnce;
            assert!(matches!(decide(&i), Step::Offer { .. }), "{fixes:?}");
        }
    }

    #[test]
    fn a_machine_with_every_place_taken_is_busy_not_off() {
        let p = policy();
        let full = || Machine {
            free_slots: 0,
            working: 1,
            ..macbook(5, 0)
        };
        let decided = |m: Machine, c: Fallback| {
            let mut i = input(&p, Some(m));
            i.offline_choice = Some(c);
            decide(&i)
        };
        let step = decided(full(), Fallback::CloudNow);
        let device = "dana-mbp".to_string();
        assert_eq!(
            step,
            Step::Queue {
                device: device.clone(),
                minutes: 30
            }
        );
        assert_eq!(step.late_reason(), RouteReason::OriginMachineBusyCloud);
        // Their choice to wait for it stays.
        let waits = Step::Wait {
            device,
            minutes: None,
        };
        assert_eq!(decided(full(), Fallback::Wait), waits);
        // One that is off, paused or reports a problem isn't waited for.
        let mut off = full();
        off.last_seen = NOW - 900;
        let mut paused = full();
        paused.paused = true;
        let mut old = full();
        old.readiness = vec![runner_api::Readiness::PlanLimit];
        for m in [off, paused, old] {
            let step = decided(m, Fallback::CloudNow);
            assert_eq!(step, Step::Cloud(RouteReason::OriginMachineWaited));
        }
    }

    #[test]
    fn step4_standing_and_the_collaborator_rule() {
        let p = policy();
        let mut i = input(&p, Some(macbook(5, 0)));
        i.counts.asker_has_standing = false;
        assert_eq!(decide(&i), Step::Cloud(RouteReason::PolicyDenied));
        assert!(asker_standing(true, false, false, "", false));
        assert!(asker_standing(false, true, false, "NONE", false));
        assert!(asker_standing(false, false, true, "CONTRIBUTOR", false));
        // A plain collaborator association: only on a private repository.
        assert!(!asker_standing(false, false, false, "COLLABORATOR", false));
        assert!(asker_standing(false, false, false, "COLLABORATOR", true));
        assert!(!asker_standing(false, false, false, "CONTRIBUTOR", true));
    }

    #[test]
    fn step5_caps_count_for_the_run_across_executors() {
        let p = policy();
        let mut i = input(&p, Some(macbook(5, 0)));
        // Two rounds on the laptop and one in the cloud: three for the PR.
        i.counts.pr_rounds_today = rounds_today(2, 1);
        assert_eq!(decide(&i), Step::Cloud(RouteReason::RoundCap));
        let mut i = input(&p, Some(macbook(5, 0)));
        i.counts.person_rounds_today = 10;
        assert_eq!(decide(&i), Step::Cloud(RouteReason::RoundCap));
        let mut i = input(&p, Some(macbook(5, 0)));
        i.counts.pr_rounds_today = rounds_today(1, 1);
        assert!(matches!(decide(&i), Step::Offer { .. }));
    }

    #[test]
    fn step6_a_reassigned_ticket_follows_the_new_assignee() {
        let p = policy();
        let mut i = input(&p, Some(macbook(5, 0)));
        i.assignee = "USER#sam".into();
        assert_eq!(decide(&i), Step::AssigneeRule(RouteReason::Reassigned));
        assert_eq!(decide(&i).reason(), RouteReason::Reassigned);
    }

    #[test]
    fn step7_the_origin_device_ready_busy_or_off() {
        let p = policy();
        let ready = decide(&input(&p, Some(macbook(5, 0))));
        assert_eq!(
            ready,
            Step::Offer {
                device: "dana-mbp".into()
            }
        );
        assert_eq!(ready.reason(), RouteReason::OriginMachine);
        // Busy with another ticket: queued for the team's busy wait.
        let busy = decide(&input(&p, Some(macbook(5, 1))));
        assert_eq!(
            busy,
            Step::Queue {
                device: "dana-mbp".into(),
                minutes: 30
            }
        );
        assert_eq!(busy.late_reason(), RouteReason::OriginMachineBusyCloud);
        let p45 = LocalRunsPolicy {
            busy_wait_minutes: 45,
            ..policy()
        };
        assert_eq!(
            decide(&input(&p45, Some(macbook(5, 1)))),
            Step::Queue {
                device: "dana-mbp".into(),
                minutes: 45
            }
        );
        // Removed: the cloud.
        assert_eq!(decide(&input(&p, None)), Step::Cloud(RouteReason::NoRunner));
        // Online, a free slot, a problem: the cloud at once.
        let mut sick = macbook(5, 0);
        sick.readiness = vec![runner_api::Readiness::ClaudeSignedOut];
        assert_eq!(
            decide(&input(&p, Some(sick))),
            Step::Cloud(RouteReason::RunnerNotReady)
        );
    }

    #[test]
    fn the_laptop_off_choices_for_that_device() {
        let p = policy();
        // Nobody chose: wait for the machine, up to the team's longest hold.
        assert_eq!(
            decide(&input(&p, Some(macbook(900, 0)))),
            Step::Wait {
                device: "dana-mbp".into(),
                minutes: None
            }
        );
        // The team's saved 10 minutes is kept.
        let ten = LocalRunsPolicy {
            fallback: Fallback::WaitThenCloud,
            ..policy()
        };
        let off = decide(&input(&ten, Some(macbook(900, 0))));
        assert_eq!(
            off,
            Step::Wait {
                device: "dana-mbp".into(),
                minutes: Some(10)
            }
        );
        assert_eq!(off.late_reason(), RouteReason::OriginMachineWaited);
        // Cloud at once.
        let mut i = input(&p, Some(macbook(900, 0)));
        i.offline_choice = Some(Fallback::CloudNow);
        assert_eq!(decide(&i), Step::Cloud(RouteReason::OriginMachineWaited));
        // Wait for the machine: up to the team's longest hold.
        let mut i = input(&p, Some(macbook(900, 0)));
        i.offline_choice = Some(Fallback::Wait);
        assert_eq!(
            decide(&i),
            Step::Wait {
                device: "dana-mbp".into(),
                minutes: None
            }
        );
        // A paused machine is treated as off.
        let mut paused = macbook(5, 0);
        paused.paused = true;
        assert!(matches!(
            decide(&input(&p, Some(paused))),
            Step::Wait { .. }
        ));
    }

    #[test]
    fn a_run_that_started_in_the_cloud_stays_there_unless_sent_once() {
        let p = policy();
        let mut i = input(&p, Some(macbook(5, 0)));
        i.origin = Origin {
            executor: "cloud".into(),
            device: String::new(),
            person: "USER#dana".into(),
        };
        assert_eq!(decide(&i), Step::Cloud(RouteReason::OriginMachine));
        i.run_choice = RunChoice::LocalOnce;
        assert_eq!(decide(&i), Step::AssigneeRule(RouteReason::OverrideLocal));
        // "Always the cloud" yields to a one-off "on my machine".
        i.follow_ups = FollowUps::Cloud;
        assert_eq!(decide(&i), Step::AssigneeRule(RouteReason::OverrideLocal));
    }

    #[test]
    fn two_machines_the_origin_one_first() {
        // The router only ever looks at the origin device; the other one
        // takes rounds only under "Any of my machines" (the assignee rule).
        let p = policy();
        let i = input(&p, Some(macbook(5, 0)));
        assert_eq!(
            decide(&i),
            Step::Offer {
                device: "dana-mbp".into()
            }
        );
    }

    #[test]
    fn triggers_dedupe_and_coalesce() {
        let ids = trigger_ids(0, &[], &[11, 12], "abc");
        assert_eq!(ids, vec!["check:11", "check:12", "head:abc"]);
        let code = Round::Code(RoundKind::CiFix);
        assert_eq!(merge(code, &ids, None), Merge::New);
        // The same checks while a round covering them waits: nothing new.
        assert_eq!(merge(code, &ids, Some(("queued", &ids))), Merge::Covered);
        assert_eq!(merge(code, &ids, Some(("claimed", &ids))), Merge::Covered);
        // Two review comments arrive while it waits: they join it.
        let comments = trigger_ids(5, &[21, 22], &[], "abc");
        assert_eq!(merge(code, &comments, Some(("queued", &ids))), Merge::Join);
        assert_eq!(merge(code, &comments, Some(("offered", &ids))), Merge::Join);
        // ... and while it works: kept for the round after it.
        assert_eq!(merge(code, &comments, Some(("claimed", &ids))), Merge::Next);
        // A conflict never joins a waiting round.
        assert_eq!(
            merge(Round::Conflict, &comments, Some(("queued", &ids))),
            Merge::New
        );
    }

    #[test]
    fn each_round_has_its_own_lease_and_old_epochs_are_fenced_out() {
        use super::super::lease::{local_holder, Lease};
        let h = local_holder("dana-mbp");
        // Round 2 claimed epoch 4; round 3 (a follow-up) claims epoch 5.
        let r2 = Lease {
            epoch: 4,
            holder: h.clone(),
            until: NOW + 180,
        };
        assert!(r2.is(&h, 4));
        let r3 = Lease {
            epoch: 5,
            holder: h.clone(),
            until: NOW + 180,
        };
        assert_ne!(round_id("run_412", 2, 4), round_id("run_412", 3, 5));
        assert_eq!(round_id("run_412", 3, 5), "run_412:3:5");
        // A late write from round 2 names epoch 4: refused.
        assert!(!r3.is(&h, 4));
        assert!(r3.is(&h, 5));
        // The cloud took round 3 over: the machine's epoch is out too.
        let cloud = Lease {
            epoch: 6,
            holder: super::super::lease::cloud_holder("worker"),
            until: NOW + 180,
        };
        assert!(!cloud.is(&h, 5));
    }

    #[test]
    fn round_lines_say_where_and_why() {
        assert_eq!(
            round_line(2, Place::Machine, "Dana", "CI fix"),
            "Round 2, on Dana's machine: CI fix."
        );
        assert_eq!(
            round_line(
                4,
                Place::Cloud(Some(RouteReason::OriginMachineWaited)),
                "Dana",
                "2 review findings"
            ),
            "Round 4, in CoderHelm's cloud (Dana's machine was asleep): 2 review findings."
        );
        assert_eq!(
            round_line(
                5,
                Place::Cloud(Some(RouteReason::OriginMachineBusyCloud)),
                "Dana",
                "@coderhelm ask from Sam Lee"
            ),
            "Round 5, in CoderHelm's cloud (Dana's machine was busy with another ticket): @coderhelm ask from Sam Lee."
        );
        assert_eq!(
            round_line(
                3,
                Place::Cloud(Some(RouteReason::OriginMachine)),
                "Dana",
                ""
            ),
            "Round 3, in CoderHelm's cloud: fixes."
        );
        assert_eq!(what_of(RoundKind::ReviewFix, 2, 0, ""), "2 review findings");
        assert_eq!(
            what_of(RoundKind::HumanReview, 1, 1, "Sam Lee"),
            "@coderhelm ask from Sam Lee"
        );
        assert_eq!(
            what_of(RoundKind::HumanReview, 0, 3, "Sam Lee"),
            "3 review comments"
        );
        assert_eq!(
            merge_status_line(RoundKind::ReviewFix, "Dana", true),
            "Fixing review findings on Dana's machine"
        );
        assert_eq!(
            merge_status_line(RoundKind::CiFix, "Dana", false),
            "The fix for the failed check waits for Dana's machine"
        );
        for l in [
            round_line(1, Place::Machine, "Dana", "x"),
            merge_status_line(RoundKind::HumanReview, "Dana", false),
        ] {
            assert!(!l.contains('\u{2192}'));
        }
    }

    #[test]
    fn a_follow_up_is_offered_to_its_origin_machine_only() {
        assert!(offer_to("", "dana-linux"));
        assert!(offer_to("dana-mbp", "dana-mbp"));
        assert!(!offer_to("dana-mbp", "dana-linux"));
    }

    #[test]
    fn follow_ups_queue_ahead_of_new_tickets() {
        let mut q = vec![
            (false, "2026-12-15T09:00:00Z"),
            (true, "2026-12-15T10:00:00Z"),
            (false, "2026-12-15T08:00:00Z"),
            (true, "2026-12-15T09:30:00Z"),
        ];
        q.sort_by_key(|(f, at)| queue_order(*f, at));
        assert_eq!(
            q,
            vec![
                (true, "2026-12-15T09:30:00Z"),
                (true, "2026-12-15T10:00:00Z"),
                (false, "2026-12-15T08:00:00Z"),
                (false, "2026-12-15T09:00:00Z"),
            ]
        );
    }
}
