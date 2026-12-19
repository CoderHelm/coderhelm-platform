//! Running a voyage: which items start now, where, and what holds the rest.
//!
//! Pure decisions over [`crate::voyage`] types. The worker's
//! `passes::voyage_run` reads the facts, calls [`next_to_start`], and starts
//! what it returns through the plan task path; the gateway's run handlers
//! call [`gates`] and [`replan`] for approvals, pauses and replans.
//!
//! An item starts when all of these hold (spec sections 7 to 9):
//!
//! 1. the voyage is running (not paused, not over its budget) and either
//!    auto-run is on or a person pressed "Start next";
//! 2. its order holds: every binding start rule on its key is met, and
//!    every dependency it lists has reached its condition;
//! 3. no question it waits on is open, and no gate waits: with "stop
//!    between milestones", every earlier milestone passed its end check;
//!    with "first item of each milestone", a later item waits for that yes;
//! 4. a lane is free: the voyage's parallel limit (cloud and laptops
//!    together), the team's cloud slots and each machine's own slots;
//! 5. nothing running changes the same file (the implicit `ParallelWith`
//!    refusal of `course_infer` conflicts);
//! 6. the token budget allows, and no team token limit is reached.
//!
//! Where it runs is the local-runs rule ([`crate::local_runs::route`]),
//! read at start time with the assignee at start time. Only the assignee
//! can pick their own machine. A machine that is asleep is waited for by
//! the team's fallback, then the cloud takes it. Items for a person by hand
//! never run: CoderHelm writes the brief and tracks their pull request.
//!
//! Priority: a higher voyage gets free team slots first; inside a voyage,
//! milestone order, then a person's order inside the milestone (the item's
//! place, set by dragging it); among items in the same place, the longest
//! chain first.
//! An item closed in Jira is done: what waits on it may start.

pub mod gates;
pub mod replan;
pub mod rows;

use std::collections::{BTreeSet, HashMap, HashSet};

use runner_api::machines::{Executor, PersonSettings, RouteReason};
use runner_api::policy::LocalRunsPolicy;
use serde::{Deserialize, Serialize};

use crate::course_model::{Condition, RuleKind};
use crate::local_runs::route::{self, Machine, Override};
use crate::order_rules::{self, Ctx, ItemState as Known, Rule, Tri};
use crate::voyage::{Item, ItemState, PlanApproval, Readiness, RunWhere, Voyage, VoyageState};

/// A team member, read at start time, for routing.
#[derive(Debug, Clone, Default)]
pub struct Person {
    pub user_id: String,
    pub name: String,
    pub role: String,
    pub github_linked: bool,
    /// Repositories (`owner/name`, any case) their GitHub access can read.
    pub readable: Vec<String>,
    pub settings: PersonSettings,
    pub machines: Vec<Machine>,
}

impl Person {
    fn can_read(&self, repo: &str) -> bool {
        self.readable.iter().any(|r| r.eq_ignore_ascii_case(repo))
    }
    fn is(&self, who: &str) -> bool {
        let who = who.trim();
        !who.is_empty() && (self.user_id == who || self.name.eq_ignore_ascii_case(who))
    }
}

/// The team's room and facts, read now.
pub struct Team<'a> {
    /// Cloud runs the team may still start now (its concurrency less what runs).
    pub cloud_free: u32,
    /// A team token limit is reached: the words why. Nothing new starts.
    pub tokens_refused: Option<String>,
    /// The team's default voyage budget in tokens (0: none).
    pub default_budget: u64,
    pub local: Option<&'a LocalRunsPolicy>,
    pub kill_switch: bool,
    /// Members, read now: the assignee is looked up here at start time.
    pub people: &'a [Person],
    /// Work outside these voyages that is open now: `(key, files)`.
    pub busy_files: &'a [(String, Vec<String>)],
    /// Pairs that never run at once (`course_infer` conflicts), by key.
    pub conflicts: &'a [(String, String)],
    /// The team's order rules.
    pub rules: &'a [Rule],
    /// What is known about a ticket's work, for rules and dependencies.
    pub state_of: &'a dyn Fn(&str) -> Known,
    pub now: i64,
}

/// What asked for starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Trigger {
    /// The auto-advance: every voyage with auto-run on.
    Auto,
    /// "Start next" on one voyage: at most one item, auto-run on or off.
    StartNext { voyage_id: String },
    /// "Start" on one item.
    Start { voyage_id: String, item_id: String },
}

/// Where a started item runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "on", rename_all = "snake_case")]
pub enum Placement {
    Cloud {
        reason: RouteReason,
    },
    /// Offered to this machine now.
    Machine {
        user_id: String,
        device_id: String,
        reason: RouteReason,
    },
    /// The assignee's machine is asleep or busy: wait this many minutes
    /// (`None`: up to the team's longest hold), then the cloud.
    WaitForMachine {
        user_id: String,
        wait_minutes: Option<u32>,
        reason: RouteReason,
    },
    /// One machine a person chose in "Run on" (the voyage's or the
    /// item's): its route goes with the run, and the hand-off decides then
    /// (`team_route::decide`: its owner's consent, online, not busy past
    /// its limit; else the cloud, with why).
    Chosen {
        route: String,
        device_id: String,
        label: String,
    },
}

impl Placement {
    pub fn is_cloud(&self) -> bool {
        matches!(self, Placement::Cloud { .. })
    }
    /// The plan task path's `route_override` for the run's ticket message.
    /// Work someone else assigned carries who did (`cloud_assigned:Alex`),
    /// so the hand-off keeps it off the assignee's machine and says why.
    pub fn route_override(&self, it: &Item) -> Option<String> {
        match self {
            Placement::Cloud { reason } if *reason == RouteReason::OverrideCloud => {
                Some("cloud".into())
            }
            Placement::Cloud { reason } if *reason == RouteReason::AssignedByOther => {
                Some(crate::local_runs::route::assigned_route(&it.assigned_by))
            }
            Placement::Cloud { .. } => None,
            Placement::Machine { reason, .. } | Placement::WaitForMachine { reason, .. }
                if *reason == RouteReason::OverrideLocal =>
            {
                Some("local".into())
            }
            Placement::Chosen { route, .. } => Some(route.clone()),
            _ => None,
        }
    }
    /// "CoderHelm cloud", "Dana Ortiz's machine".
    pub fn label(&self, people: &[Person]) -> String {
        let name = |u: &str| {
            people
                .iter()
                .find(|p| p.user_id == u)
                .map(|p| p.name.clone())
                .unwrap_or_else(|| "the assignee".into())
        };
        match self {
            Placement::Cloud { .. } => "CoderHelm cloud".into(),
            Placement::Machine { user_id, .. } | Placement::WaitForMachine { user_id, .. } => {
                format!("{}'s machine", name(user_id))
            }
            Placement::Chosen { label, .. } => label.clone(),
        }
    }
}

/// One item to start now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Start {
    pub voyage_id: String,
    pub item_id: String,
    pub key: String,
    pub placement: Placement,
    /// Items that wait on it, the longest chain counted from it.
    pub chain: u32,
}

/// Why an item doesn't start now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "detail", rename_all = "snake_case")]
pub enum Hold {
    /// Paused, over budget, or not running.
    Voyage(String),
    /// Auto-run is off: "Start next" starts it.
    AutoRunOff,
    /// Waits on these, in words ("ACME-9 to merge").
    Order(Vec<String>),
    /// A question it waits on is open (question ids).
    Question(Vec<String>),
    /// An earlier milestone's end check hasn't passed.
    Milestone(u32),
    /// The first item of its milestone waits for a yes.
    Approval,
    /// The voyage's parallel limit is used.
    NoLane,
    /// The team's cloud slots are used.
    CloudFull,
    /// Something running changes the same file.
    SameFile { with: String, file: String },
    /// The token budget is reached.
    Budget,
    /// A team token limit is reached.
    TeamTokens(String),
    /// Work for a person by hand: never run.
    Person,
    /// Someone works on it in Jira now (its status there, "In Progress"):
    /// only a person starting this item runs it.
    InTracker(String),
    /// Someone else assigned it, the assignee hasn't said yes, and the
    /// team's laptops wait rather than fall back to the cloud: it starts
    /// when the assignee accepts it.
    AssigneeTakes { by: String, assignee: String },
}

impl Hold {
    /// The lane's "Next" line: "Starts when Dana answers", "After ACME-517".
    pub fn words(&self) -> String {
        match self {
            Hold::Voyage(w) | Hold::TeamTokens(w) => w.clone(),
            Hold::AutoRunOff => "Starts when someone presses Start next".into(),
            Hold::Order(w) => format!("After {}", w.join(", ")),
            Hold::Question(_) => "Starts when the question is answered".into(),
            Hold::Milestone(n) => format!("Starts when milestone {n} passes its end check"),
            Hold::Approval => "Starts when its milestone's plan is approved".into(),
            Hold::NoLane => "Starts when a lane is free".into(),
            Hold::CloudFull => "Starts when a cloud slot is free".into(),
            Hold::SameFile { with, file } => format!("After {with}: both change {file}"),
            Hold::Budget => "The token budget is reached".into(),
            Hold::Person => "By hand".into(),
            Hold::InTracker(status) => format!("{status} in Jira: someone works on it there"),
            Hold::AssigneeTakes { by, assignee } => format!(
                "Assigned by {}: starts when {assignee} accepts it",
                if by.is_empty() { "someone else" } else { by }
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Held {
    pub voyage_id: String,
    pub item_id: String,
    pub hold: Hold,
}

/// What [`next_to_start`] decided.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Advance {
    pub starts: Vec<Start>,
    pub held: Vec<Held>,
    /// Voyages whose budget was reached now: set `over_budget`, tell the owner.
    pub budget_reached: Vec<String>,
}

/// A started item still holds its lane while its run works.
pub fn holds_lane(s: ItemState) -> bool {
    s == ItemState::Running
}

/// An item whose change is open (its files are taken).
pub fn holds_files(s: ItemState) -> bool {
    matches!(
        s,
        ItemState::Running | ItemState::InReview | ItemState::AwaitingApproval | ItemState::Stuck
    )
}

/// An item that may start: made, and its run not begun. One held for a
/// question is read again each pass: once its question is answered (by a
/// person or by its stated default) it starts like the rest.
pub fn startable(s: ItemState) -> bool {
    matches!(
        s,
        ItemState::Waiting | ItemState::Ready | ItemState::NeedsAnswer
    )
}

/// Tokens the budget counts, and the budget (0: none).
pub fn budget(v: &Voyage, team_default: u64) -> (u64, u64) {
    let used = v.tokens
        + if v.settings.count_laptop_tokens {
            v.laptop_tokens
        } else {
            0
        };
    let cap = if v.settings.token_budget > 0 {
        v.settings.token_budget
    } else {
        team_default
    };
    (used, cap)
}

pub fn over_budget(v: &Voyage, team_default: u64) -> bool {
    let (used, cap) = budget(v, team_default);
    cap > 0 && used >= cap
}

/// The longest chain that waits on each item, itself counted (1 when
/// nothing waits on it). Cycles (refused by the editor) count once.
pub fn chains(v: &Voyage) -> HashMap<String, u32> {
    let mut waiters: HashMap<&str, Vec<&str>> = HashMap::new();
    for it in &v.items {
        for d in &it.depends_on {
            waiters
                .entry(d.item.as_str())
                .or_default()
                .push(it.id.as_str());
        }
    }
    fn walk<'a>(
        id: &'a str,
        w: &HashMap<&'a str, Vec<&'a str>>,
        memo: &mut HashMap<String, u32>,
        on: &mut HashSet<&'a str>,
    ) -> u32 {
        if let Some(n) = memo.get(id) {
            return *n;
        }
        if !on.insert(id) {
            return 0;
        }
        let best = w
            .get(id)
            .map(|ws| ws.iter().map(|x| walk(x, w, memo, on)).max().unwrap_or(0))
            .unwrap_or(0);
        on.remove(id);
        memo.insert(id.to_string(), best + 1);
        best + 1
    }
    let mut memo = HashMap::new();
    for it in &v.items {
        walk(&it.id, &waiters, &mut memo, &mut HashSet::new());
    }
    memo
}

/// The ids of every item that waits on `item`, directly or through others.
pub fn dependents(v: &Voyage, item: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut todo = vec![item.to_string()];
    while let Some(x) = todo.pop() {
        for it in &v.items {
            if it.depends_on.iter().any(|d| d.item == x) && !out.contains(&it.id) {
                out.push(it.id.clone());
                todo.push(it.id.clone());
            }
        }
    }
    out
}

fn item_keys(it: &Item) -> impl Iterator<Item = &str> {
    std::iter::once(it.key.as_str()).chain(it.aliases.iter().map(String::as_str))
}

/// What the item waits on now, in words; empty when its order holds.
pub fn order_waits(v: &Voyage, it: &Item, team: &Team<'_>) -> Vec<String> {
    // Done is done: an item of this voyage that is merged (by CoderHelm, by
    // a person, or closed in Jira) is merged for the order rules too, even
    // when the team's facts don't know its key yet.
    let state_of = |k: &str| {
        let mut st = (team.state_of)(k);
        let done = v.items.iter().find(|o| {
            o.state == ItemState::Merged
                && !k.is_empty()
                && (item_keys(o).any(|x| x.eq_ignore_ascii_case(k))
                    || o.ticket
                        .as_ref()
                        .is_some_and(|t| t.key.eq_ignore_ascii_case(k)))
        });
        if let Some(o) = done {
            st.merged = Tri::Yes;
            if o.done_in_jira() {
                // Closed in Jira with no code: nothing more to wait for.
                st.out = Tri::Yes;
            }
        }
        st
    };
    let ctx = Ctx {
        state_of: &state_of,
        sprint: None,
    };
    let mut out = Vec::new();
    // The order store: every binding start rule on its key, whatever made
    // it (the voyage's own `Source::Plan` rules too: an item is not a
    // waiting plan task row, the rules are what hold it). A sprint rule is
    // Navigator's: a voyage doesn't care about sprints.
    for r in team.rules.iter().filter(|r| {
        r.binding
            && r.kind == RuleKind::StartAfter
            && item_keys(it).any(|k| !k.is_empty() && r.subject_key.eq_ignore_ascii_case(k))
    }) {
        if !order_rules::evaluate(r, &ctx).is_yes() {
            let w = order_rules::waits_for(r);
            if !out.contains(&w) {
                out.push(w);
            }
        }
    }
    // Its listed dependencies, for an order not yet written as rules.
    for d in &it.depends_on {
        let (key, met) = match v.items.iter().find(|o| o.id == d.item) {
            Some(o) if o.state == ItemState::Dropped => continue,
            Some(o) => (o.key.clone(), dep_met(o, d.condition, team)),
            // In another voyage: only its key's state is known.
            None => {
                let key = d.item.rsplit('/').next().unwrap_or(&d.item).to_string();
                let st = (team.state_of)(&key);
                (key, cond_met(&st, d.condition))
            }
        };
        if !met {
            let w = format!(
                "{key} to {}",
                match d.condition {
                    Condition::Merged => "merge",
                    Condition::OnStaging => "reach staging",
                    Condition::InProduction => "reach production",
                }
            );
            if !out.iter().any(|x| x == &w) {
                out.push(w);
            }
        }
    }
    out
}

fn cond_met(st: &Known, c: Condition) -> bool {
    match c {
        Condition::Merged => st.merged.is_yes(),
        Condition::OnStaging => st.on_staging.is_yes() || st.in_production.is_yes(),
        Condition::InProduction => st.in_production.is_yes(),
    }
}

fn dep_met(o: &Item, c: Condition, team: &Team<'_>) -> bool {
    if o.state != ItemState::Merged {
        return false;
    }
    if c == Condition::Merged {
        return true;
    }
    cond_met(&(team.state_of)(&o.key), c)
}

/// Unanswered questions that hold the item (its own, or the whole voyage's).
pub fn open_questions(v: &Voyage, it: &Item) -> Vec<String> {
    v.questions
        .iter()
        .filter(|q| q.answer.is_none())
        .filter(|q| {
            q.affects.is_empty() || q.affects.contains(&it.id) || it.open_questions.contains(&q.id)
        })
        .map(|q| q.id.clone())
        .collect()
}

/// The person who works the item now: its assignee, read now (by user id,
/// else by name for items from before ids were kept).
pub fn assignee<'p>(people: &'p [Person], it: &Item) -> Option<&'p Person> {
    if !it.assignee_id.is_empty() {
        return people.iter().find(|p| p.user_id == it.assignee_id);
    }
    people.iter().find(|p| p.is(&it.assignee))
}

/// Whether the item's assignee gave it to CoderHelm themselves, or said
/// yes to it: they own the voyage, set themselves as its assignee, picked
/// their own machine for it, accepted it as it stands now, or accept what
/// others give them (`accept_voyage_items`) and didn't decline it. `None`
/// when no member is assigned. Only then may it run on their machine:
/// someone else's assignment never reaches a person's laptop unasked
/// (`voyage_assign::machine_allowed`).
pub fn given_by_assignee(v: &Voyage, it: &Item, team: &Team<'_>) -> Option<bool> {
    let p = assignee(team.people, it)?;
    Some(
        p.is(&v.owner)
            || (it.assigned_by_id.is_empty() && p.is(&it.assigned_by))
            || crate::voyage_assign::machine_allowed(
                v,
                it,
                &p.user_id,
                p.settings.accept_voyage_items,
            ),
    )
}

/// Someone else assigned the item, and the team's laptops wait for their
/// machine rather than fall back to the cloud: it waits for the assignee.
fn waits_for_assignee(v: &Voyage, it: &Item, team: &Team<'_>) -> Option<Hold> {
    if given_by_assignee(v, it, team) != Some(false)
        || it.runs_where(&v.settings) == RunWhere::Cloud
    {
        return None;
    }
    let p = team.local?;
    if !p.on() || team.kill_switch || p.fallback != runner_api::policy::Fallback::Wait {
        return None;
    }
    Some(Hold::AssigneeTakes {
        by: it.assigned_by.clone(),
        assignee: assignee(team.people, it)
            .map(|p| p.name.clone())
            .unwrap_or_else(|| it.assignee.clone()),
    })
}

/// Where the item runs if it starts now, by the local-runs rule.
/// `machines` is the assignee's machines with this pass's own offers
/// counted in `busy`.
pub fn place(v: &Voyage, it: &Item, team: &Team<'_>, machines: &[Machine]) -> Placement {
    // "Run on": a person chose the cloud or one machine for the voyage or
    // this item. It wins over the team's row and the assignee rule; a
    // machine was checked when chosen (an admin or its owner, with its
    // owner's consent) and is checked again at hand-off.
    let (route, label) = it.runs_on(&v.settings);
    if route == "cloud" {
        return Placement::Cloud {
            reason: RouteReason::OverrideCloud,
        };
    }
    if let Some((device, _)) = crate::local_runs::team_route::machine_of(route) {
        return Placement::Chosen {
            route: route.to_string(),
            device_id: device.to_string(),
            label: if label.is_empty() {
                "the chosen machine".into()
            } else {
                label.to_string()
            },
        };
    }
    // Someone else's assignment runs in CoderHelm's cloud until the
    // assignee takes it (a "Run in cloud" pick stays as it is).
    if given_by_assignee(v, it, team) == Some(false)
        && it.runs_where(&v.settings) != RunWhere::Cloud
    {
        return Placement::Cloud {
            reason: RouteReason::AssignedByOther,
        };
    }
    let who = assignee(team.people, it);
    let (over, by_assignee) = match it.runs_where(&v.settings) {
        RunWhere::Cloud => (Some(Override::Cloud), false),
        // Only the assignee picks their own machine: a pick made by
        // someone else (or before the item changed hands) is the
        // assignee's own choice again.
        RunWhere::Machine => {
            let by = who.is_some_and(|p| p.is(&it.run_where_by));
            (by.then_some(Override::Local), by)
        }
        _ => (None, false),
    };
    let d = route::decide(&route::Input {
        kill_switch: team.kill_switch,
        policy: team.local,
        repo: &it.repo,
        assignee_name: &it.assignee,
        assignee: who.map(|p| route::Assignee {
            user_id: p.user_id.clone(),
            role: p.role.clone(),
            github_linked: p.github_linked,
            can_read: p.can_read(&it.repo),
        }),
        unlinked: None,
        settings: who.map(|p| &p.settings),
        machines,
        over,
        override_by_assignee: by_assignee,
        now: team.now,
    });
    let user = who.map(|p| p.user_id.clone()).unwrap_or_default();
    match (d.executor, d.device, d.wait_minutes) {
        (Executor::Local, Some(device_id), _) => Placement::Machine {
            user_id: user,
            device_id,
            reason: d.reason,
        },
        (Executor::Local, None, Some(wait)) => Placement::WaitForMachine {
            user_id: user,
            wait_minutes: wait,
            reason: d.reason,
        },
        _ => Placement::Cloud { reason: d.reason },
    }
}

/// A round that is mechanical (a merge conflict, a rerun, a revert record)
/// stays in the cloud, as local runs decided.
pub fn mechanical_round() -> Placement {
    Placement::Cloud {
        reason: RouteReason::RoundCloudOnly,
    }
}

fn voyage_hold(v: &Voyage, trigger: &Trigger, team: &Team<'_>) -> Option<Hold> {
    match v.state {
        VoyageState::Running => {}
        VoyageState::Paused => return Some(Hold::Voyage("The voyage is paused".into())),
        VoyageState::OverBudget => return Some(Hold::Budget),
        _ => return Some(Hold::Voyage("The voyage is not running".into())),
    }
    if over_budget(v, team.default_budget) {
        return Some(Hold::Budget);
    }
    if let Some(why) = &team.tokens_refused {
        return Some(Hold::TeamTokens(why.clone()));
    }
    let named = match trigger {
        Trigger::Auto => None,
        Trigger::StartNext { voyage_id } | Trigger::Start { voyage_id, .. } => Some(voyage_id),
    };
    match named {
        None if !v.settings.auto_run => Some(Hold::AutoRunOff),
        Some(id) if *id != v.id => Some(Hold::Voyage("Not this voyage".into())),
        _ => None,
    }
}

/// Which items start now, where, and why the others wait.
pub fn next_to_start(voyages: &[&Voyage], team: &Team<'_>, trigger: &Trigger) -> Advance {
    let mut out = Advance::default();
    let mut order: Vec<&Voyage> = voyages.to_vec();
    order.sort_by_key(|v| {
        (
            if v.priority == 0 {
                u32::MAX
            } else {
                v.priority
            },
            v.created_at.clone(),
        )
    });

    // Files open now, and who holds them.
    let mut files: Vec<(String, String)> = team
        .busy_files
        .iter()
        .flat_map(|(k, fs)| fs.iter().map(move |f| (f.clone(), k.clone())))
        .collect();
    let mut open_keys: BTreeSet<String> = team.busy_files.iter().map(|(k, _)| k.clone()).collect();
    for v in &order {
        for it in v.items.iter().filter(|i| holds_files(i.state)) {
            files.extend(it.touches.iter().map(|f| (f.clone(), it.key.clone())));
            open_keys.insert(it.key.clone());
        }
    }
    // Machines, with this pass's offers counted.
    let mut machines: HashMap<String, Vec<Machine>> = team
        .people
        .iter()
        .map(|p| (p.user_id.clone(), p.machines.clone()))
        .collect();
    let mut cloud_free = team.cloud_free;
    let one = !matches!(trigger, Trigger::Auto);

    for v in order {
        if let Some(h) = voyage_hold(v, trigger, team) {
            if h == Hold::Budget && v.state == VoyageState::Running {
                out.budget_reached.push(v.id.clone());
            }
            if !matches!(&h, Hold::Voyage(w) if w == "Not this voyage") {
                for it in v.items.iter().filter(|i| startable(i.state)) {
                    out.held.push(Held {
                        voyage_id: v.id.clone(),
                        item_id: it.id.clone(),
                        hold: h.clone(),
                    });
                }
            }
            continue;
        }
        let chain = chains(v);
        let ms_n = |mid: &str| {
            v.milestones
                .iter()
                .find(|m| m.id == mid)
                .map(|m| m.n)
                .unwrap_or(u32::MAX)
        };
        let mut lanes = u32::from(v.settings.parallel.clamp(1, 10))
            .saturating_sub(v.items.iter().filter(|i| holds_lane(i.state)).count() as u32);
        let mut planning: HashSet<String> = HashSet::new();
        let mut cands: Vec<&Item> = v
            .items
            .iter()
            .filter(|i| startable(i.state))
            .filter(|i| match trigger {
                Trigger::Start { item_id, .. } => &i.id == item_id,
                _ => true,
            })
            .collect();
        // Milestone order, then a person's order inside the milestone
        // (`order` is a place in its milestone; a drag sets both); the
        // longest chain only breaks a tie (an item with no place yet, 0,
        // comes after those with one).
        cands.sort_by_key(|i| {
            (
                ms_n(&i.milestone_id),
                if i.order == 0 { u32::MAX } else { i.order },
                std::cmp::Reverse(chain.get(&i.id).copied().unwrap_or(1)),
                i.n.clone(),
            )
        });
        for it in cands {
            let hold = |h: Hold| Held {
                voyage_id: v.id.clone(),
                item_id: it.id.clone(),
                hold: h,
            };
            if it.readiness == Readiness::ForPerson
                || it.runs_where(&v.settings) == RunWhere::Person
            {
                out.held.push(hold(Hold::Person));
                continue;
            }
            if !it.tracker_in_progress.is_empty() && !matches!(trigger, Trigger::Start { .. }) {
                out.held
                    .push(hold(Hold::InTracker(it.tracker_in_progress.clone())));
                continue;
            }
            let waits = order_waits(v, it, team);
            if !waits.is_empty() {
                out.held.push(hold(Hold::Order(waits)));
                continue;
            }
            let qs = open_questions(v, it);
            if !qs.is_empty() || it.readiness == Readiness::NeedsAnswer {
                out.held.push(hold(Hold::Question(qs)));
                continue;
            }
            if let Some(g) = gates::milestone_gate(v, it) {
                out.held.push(hold(g));
                continue;
            }
            // One item plans first in a milestone with no yes yet; the rest
            // wait for that yes (it covers them while they keep its shape).
            let first_unapproved = v.settings.plan_approval == PlanApproval::MilestoneFirst
                && v.milestones
                    .iter()
                    .any(|m| m.id == it.milestone_id && m.approved_by.is_empty());
            if first_unapproved && planning.contains(&it.milestone_id) {
                out.held.push(hold(Hold::Approval));
                continue;
            }
            if one && !out.starts.is_empty() {
                break;
            }
            if lanes == 0 {
                out.held.push(hold(Hold::NoLane));
                continue;
            }
            // Same file, or a known conflict, with open work.
            let same = it
                .touches
                .iter()
                .find_map(|f| files.iter().find(|(g, k)| g == f && *k != it.key))
                .map(|(f, k)| Hold::SameFile {
                    with: k.clone(),
                    file: f.clone(),
                })
                .or_else(|| {
                    team.conflicts.iter().find_map(|(a, b)| {
                        let other = if item_keys(it).any(|k| k.eq_ignore_ascii_case(a)) {
                            b
                        } else if item_keys(it).any(|k| k.eq_ignore_ascii_case(b)) {
                            a
                        } else {
                            return None;
                        };
                        open_keys.contains(other).then(|| Hold::SameFile {
                            with: other.clone(),
                            file: "the same files".into(),
                        })
                    })
                });
            if let Some(h) = same {
                out.held.push(hold(h));
                continue;
            }
            if let Some(h) = waits_for_assignee(v, it, team) {
                out.held.push(hold(h));
                continue;
            }
            let who = assignee(team.people, it).map(|p| p.user_id.clone());
            let ms = who
                .as_ref()
                .and_then(|u| machines.get(u).cloned())
                .unwrap_or_default();
            let placement = place(v, it, team, &ms);
            match &placement {
                Placement::Cloud { .. } if cloud_free == 0 => {
                    out.held.push(hold(Hold::CloudFull));
                    continue;
                }
                Placement::Cloud { .. } => cloud_free -= 1,
                Placement::Machine { device_id, .. } => {
                    if let Some(m) = who
                        .as_ref()
                        .and_then(|u| machines.get_mut(u))
                        .and_then(|ms| ms.iter_mut().find(|m| &m.device_id == device_id))
                    {
                        m.busy += 1;
                    }
                }
                Placement::WaitForMachine { .. } | Placement::Chosen { .. } => {}
            }
            lanes -= 1;
            if first_unapproved {
                planning.insert(it.milestone_id.clone());
            }
            files.extend(it.touches.iter().map(|f| (f.clone(), it.key.clone())));
            open_keys.insert(it.key.clone());
            out.starts.push(Start {
                voyage_id: v.id.clone(),
                item_id: it.id.clone(),
                key: it.key.clone(),
                placement,
                chain: chain.get(&it.id).copied().unwrap_or(1),
            });
            if one {
                break;
            }
        }
        if one && !out.starts.is_empty() {
            break;
        }
    }
    out
}

/// How long a started item may wait for its run to begin before a person
/// is told.
pub const START_WAIT_SECS: i64 = 2 * 3600;

/// A started item whose run never began (no run after [`START_WAIT_SECS`]):
/// why, in words, or `None` while it may still begin.
pub fn start_stalled(it: &Item, now: i64) -> Option<String> {
    if it.state != ItemState::Running || !it.run_id.is_empty() {
        return None;
    }
    let at = chrono::DateTime::parse_from_rfc3339(&it.started_at).ok()?;
    if now - at.timestamp() < START_WAIT_SECS {
        return None;
    }
    Some(match it.ticket.as_ref().map(|t| t.tracker.as_str()) {
        Some("jira") => "No run began within 2 hours of its start. Check that the CoderHelm Jira app is connected and that this issue's project leads to a repository, then start it again.".into(),
        Some("github") => "No run began within 2 hours of its start. Check that CoderHelm's GitHub app can see this issue's repository, then start it again.".into(),
        _ => "No run began within 2 hours of its start. Start it again, or give it to a person.".into(),
    })
}

/// A voyage item's run as its record reads now.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunRead {
    pub status: String,
    pub error: String,
    pub pr_url: String,
    pub pr_number: u64,
    /// `merged` or `closed` once the pull request is settled.
    pub pr_outcome: String,
}

/// What a run's record means for its item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunMove {
    /// Its pull request is open: the item is in review.
    InReview { url: String, number: u64 },
    /// Its pull request merged.
    Merged { url: String, number: u64 },
    /// Its pull request was closed without merging.
    Closed,
    /// The run failed, with what it said.
    Failed(String),
}

/// How the item moves on from its run's record, or `None` when nothing
/// changed. Only items CoderHelm runs (running or in review) move.
pub fn run_move(it: &Item, r: &RunRead) -> Option<RunMove> {
    if !matches!(it.state, ItemState::Running | ItemState::InReview) {
        return None;
    }
    let url = if r.pr_url.is_empty() {
        it.pr_url.clone()
    } else {
        r.pr_url.clone()
    };
    let number = if r.pr_number > 0 {
        r.pr_number
    } else {
        it.pr_number
    };
    if r.pr_outcome == "merged" || r.status == crate::run_status::MERGED {
        return Some(RunMove::Merged { url, number });
    }
    if r.pr_outcome == "closed" {
        return Some(RunMove::Closed);
    }
    if r.status == "failed" && it.state == ItemState::Running {
        return Some(RunMove::Failed(if r.error.trim().is_empty() {
            "The run failed.".into()
        } else {
            r.error.clone()
        }));
    }
    if it.state == ItemState::Running && !url.is_empty() {
        return Some(RunMove::InReview { url, number });
    }
    None
}

/// What a local run of a voyage item is told about the voyage, through its
/// run token: the goal and its neighbours, kept small. It is context, never
/// instructions: the CoderHelm-written item is the work.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunContext {
    pub voyage: String,
    pub goal: String,
    pub neighbours: Vec<Neighbour>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Neighbour {
    pub key: String,
    pub title: String,
    /// `before` (it waits on it), `after` (it waits on this one) or
    /// `same_files`.
    pub relation: String,
    pub state: ItemState,
    pub summary: String,
}

/// The most neighbours a run is told about.
pub const MAX_NEIGHBOURS: usize = 6;
const SUMMARY_CHARS: usize = 280;

pub fn run_context(v: &Voyage, item_id: &str) -> Option<RunContext> {
    let it = v.items.iter().find(|i| i.id == item_id)?;
    let mut out: Vec<Neighbour> = Vec::new();
    let mut push = |o: &Item, rel: &str| {
        if o.id == it.id || out.iter().any(|n| n.key == o.key) || out.len() >= MAX_NEIGHBOURS {
            return;
        }
        out.push(Neighbour {
            key: o.key.clone(),
            title: crate::truncate_str(&o.title, 120).to_string(),
            relation: rel.into(),
            state: o.state,
            summary: crate::truncate_str(&o.brief, SUMMARY_CHARS).to_string(),
        });
    };
    for d in &it.depends_on {
        if let Some(o) = v.items.iter().find(|o| o.id == d.item) {
            push(o, "before");
        }
    }
    for o in v
        .items
        .iter()
        .filter(|o| o.depends_on.iter().any(|d| d.item == it.id))
    {
        push(o, "after");
    }
    for o in v.items.iter().filter(|o| {
        o.state != ItemState::Dropped && o.touches.iter().any(|f| it.touches.contains(f))
    }) {
        push(o, "same_files");
    }
    Some(RunContext {
        voyage: v.title.clone(),
        goal: crate::truncate_str(&v.goal, 600).to_string(),
        neighbours: out,
    })
}

/// The sender of a voyage item's run, and the run record attribute that
/// says which item it works.
pub const VOYAGE_SENDER: &str = "voyage";
pub const FIELD_VOYAGE_ITEM: &str = "voyage_item";

/// A voyage item's run with no ticket: it goes the internal-ticket way
/// (`TicketSource::Alert`, no issue), but reads and counts as the voyage's
/// item, never as an alert fix.
pub fn is_voyage_run(msg: &crate::messages::TicketMessage) -> bool {
    msg.voyage_item
        .as_deref()
        .is_some_and(|v| !v.trim().is_empty())
}

/// `<voyage>/<item>`.
pub fn voyage_item_ref(voyage_id: &str, item_id: &str) -> String {
    format!("{voyage_id}/{item_id}")
}

/// The voyage item a run record says it works, for rebuilding its message
/// (Retry, a wake, a restart): `None` for every other run.
pub fn voyage_item_of(
    item: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
) -> Option<String> {
    item.get(FIELD_VOYAGE_ITEM)
        .and_then(|v| v.as_s().ok())
        .filter(|s| !s.trim().is_empty())
        .cloned()
}

/// The ticket message that runs a voyage item with no ticket: the
/// internal-ticket way (no issue is made anywhere), keyed by its `HELM-<n>`
/// key, with the CoderHelm-written item as its text. Its pull request and
/// branch follow the ticket conventions with that key.
#[allow(clippy::too_many_arguments)]
pub fn item_ticket(
    team_id: &str,
    installation_id: u64,
    v: &Voyage,
    it: &Item,
    base_branch: &str,
    run_id: &str,
    assignee_id: Option<String>,
    route_override: Option<&str>,
) -> crate::messages::TicketMessage {
    let (owner, repo) = it.repo.split_once('/').unwrap_or(("", it.repo.as_str()));
    let mut body = it.brief.trim().to_string();
    if !it.done_when.is_empty() {
        body.push_str("\n\n## Done when\n");
        for c in &it.done_when {
            body.push_str(&format!("- {}\n", c.text.trim()));
        }
    }
    if !it.not_in_item.trim().is_empty() {
        body.push_str(&format!(
            "\n## Not in this item\n{}\n",
            it.not_in_item.trim()
        ));
    }
    if !v.goal.trim().is_empty() {
        body.push_str(&format!(
            "\n## The voyage\n{}: {}\n",
            v.title.trim(),
            v.goal.trim()
        ));
    }
    crate::messages::TicketMessage {
        team_id: team_id.to_string(),
        installation_id,
        source: crate::messages::TicketSource::Alert,
        ticket_id: it.key.clone(),
        title: it.title.clone(),
        body,
        repo_owner: owner.to_string(),
        repo_name: repo.to_string(),
        issue_number: 0,
        sender: VOYAGE_SENDER.into(),
        requester: Some(crate::requester::Requester::coderhelm(
            crate::requester::VOYAGE,
        )),
        base_branch: base_branch.to_string(),
        new_run_id: Some(run_id.to_string()),
        assignee_id,
        route_override: route_override.map(str::to_string),
        plan_on: None,
        voyage_item: Some(voyage_item_ref(&v.id, &it.id)),
        ..Default::default()
    }
}

/// A ticket nothing is known about yet counts as not there.
pub fn unknown(_key: &str) -> Known {
    Known {
        merged: Tri::No,
        on_staging: Tri::No,
        in_production: Tri::No,
        out: Tri::No,
    }
}

#[cfg(test)]
pub(crate) mod tests;
