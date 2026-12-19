//! `next_to_start`, the gates, stuck items and replans, on invented data
//! (team acme, acme/web and acme/api, Dana Ortiz and Sam Lee).

use super::gates::*;
use super::replan::*;
use super::*;
use crate::course_model::Condition;
use crate::order_rules::{ItemState as Known, Rule, Source, Tri};
use crate::voyage::*;
use runner_api::policy::{Fallback, Mode};
use runner_api::AuthKind;

pub(crate) const NOW: i64 = 1_800_000_000;

pub(crate) fn milestone(id: &str, n: u32) -> Milestone {
    Milestone {
        id: id.into(),
        n,
        title: format!("Milestone {n}"),
        end_check: EndCheck::default(),
        state: MilestoneState::NotStarted,
        approved_by: String::new(),
        done_at: String::new(),
    }
}

pub(crate) fn item(id: &str, key: &str, ms: &str, order: u32) -> Item {
    serde_json::from_value(serde_json::json!({
        "id": id, "n": format!("1.{order}"), "key": key, "milestone_id": ms,
        "title": format!("Item {key}"), "repo": "acme/web", "order": order,
        "state": "waiting"
    }))
    .unwrap()
}

pub(crate) fn voyage(items: Vec<Item>) -> Voyage {
    let mut v: Voyage = serde_json::from_value(serde_json::json!({
        "id": "v1", "title": "Saved addresses at checkout", "state": "running",
        "owner": "USER#dana", "owner_name": "Dana Ortiz", "settings": {},
        "created_at": "2026-12-07T14:02:11Z"
    }))
    .unwrap();
    v.settings.auto_run = true;
    v.settings.plan_approval = PlanApproval::None;
    v.milestones = vec![milestone("m1", 1), milestone("m2", 2)];
    v.items = items;
    v
}

fn dep(on: &str) -> Dep {
    Dep {
        item: on.into(),
        condition: Condition::Merged,
        why: String::new(),
    }
}

fn policy() -> LocalRunsPolicy {
    LocalRunsPolicy {
        mode: Mode::Allow,
        ..Default::default()
    }
}

fn laptop(id: &str, seen_ago: i64) -> Machine {
    Machine {
        device_id: id.into(),
        last_seen: NOW - seen_ago,
        ready_repos: vec!["acme/web".into()],
        free_slots: 1,
        claude_version: "2.1.352".into(),
        runner_version: "0.1.0".into(),
        auth: AuthKind::PersonalPlan,
        ..Default::default()
    }
}

fn dana(machines: Vec<Machine>) -> Person {
    Person {
        user_id: "USER#dana".into(),
        name: "Dana Ortiz".into(),
        role: "member".into(),
        github_linked: true,
        readable: vec!["acme/web".into(), "acme/api".into()],
        settings: PersonSettings {
            on: true,
            ..Default::default()
        },
        machines,
    }
}

fn sam() -> Person {
    Person {
        user_id: "USER#sam".into(),
        name: "Sam Lee".into(),
        role: "member".into(),
        github_linked: true,
        readable: vec!["acme/web".into()],
        settings: PersonSettings {
            on: false,
            ..Default::default()
        },
        machines: Vec::new(),
    }
}

fn merged_known(keys: &'static [&'static str]) -> impl Fn(&str) -> Known {
    move |k: &str| {
        let m = if keys.contains(&k) { Tri::Yes } else { Tri::No };
        Known {
            merged: m.clone(),
            on_staging: Tri::No,
            in_production: Tri::No,
            out: m,
        }
    }
}

struct World {
    people: Vec<Person>,
    busy: Vec<(String, Vec<String>)>,
    conflicts: Vec<(String, String)>,
    rules: Vec<Rule>,
    policy: LocalRunsPolicy,
    cloud_free: u32,
    tokens_refused: Option<String>,
    default_budget: u64,
}

impl World {
    fn new() -> Self {
        World {
            people: vec![dana(Vec::new()), sam()],
            busy: Vec::new(),
            conflicts: Vec::new(),
            rules: Vec::new(),
            policy: policy(),
            cloud_free: 10,
            tokens_refused: None,
            default_budget: 0,
        }
    }
    fn run(&self, vs: &[&Voyage], t: &Trigger, known: &dyn Fn(&str) -> Known) -> Advance {
        let team = Team {
            cloud_free: self.cloud_free,
            tokens_refused: self.tokens_refused.clone(),
            default_budget: self.default_budget,
            local: Some(&self.policy),
            kill_switch: false,
            people: &self.people,
            busy_files: &self.busy,
            conflicts: &self.conflicts,
            rules: &self.rules,
            state_of: known,
            now: NOW,
        };
        next_to_start(vs, &team, t)
    }
    fn auto(&self, vs: &[&Voyage]) -> Advance {
        self.run(vs, &Trigger::Auto, &unknown)
    }
}

fn started(a: &Advance) -> Vec<&str> {
    a.starts.iter().map(|s| s.key.as_str()).collect()
}

fn hold_of<'a>(a: &'a Advance, id: &str) -> Option<&'a Hold> {
    a.held.iter().find(|h| h.item_id == id).map(|h| &h.hold)
}

// ── Limits ──────────────────────────────────────────────────────────────────

#[test]
fn the_parallel_limit_counts_cloud_and_laptops_together() {
    let mut running = item("a", "ACME-1", "m1", 1);
    running.state = ItemState::Running;
    running.assignee = "Dana Ortiz".into(); // on her machine
    let v = voyage(vec![
        running,
        item("b", "ACME-2", "m1", 2),
        item("c", "ACME-3", "m1", 3),
        item("d", "ACME-4", "m1", 4),
    ]);
    let a = World::new().auto(&[&v]);
    assert_eq!(started(&a), ["ACME-2", "ACME-3"]);
    assert_eq!(hold_of(&a, "d"), Some(&Hold::NoLane));
}

#[test]
fn the_teams_cloud_slots_hold_the_rest() {
    let v = voyage(vec![
        item("a", "ACME-1", "m1", 1),
        item("b", "ACME-2", "m1", 2),
    ]);
    let mut w = World::new();
    w.cloud_free = 1;
    let a = w.auto(&[&v]);
    assert_eq!(started(&a), ["ACME-1"]);
    assert_eq!(hold_of(&a, "b"), Some(&Hold::CloudFull));
}

#[test]
fn a_team_token_limit_starts_nothing() {
    let v = voyage(vec![item("a", "ACME-1", "m1", 1)]);
    let mut w = World::new();
    w.tokens_refused = Some("The team's monthly token limit is reached".into());
    let a = w.auto(&[&v]);
    assert!(a.starts.is_empty());
    assert!(matches!(hold_of(&a, "a"), Some(Hold::TeamTokens(_))));
}

// ── Files ───────────────────────────────────────────────────────────────────

#[test]
fn items_that_change_the_same_file_never_run_at_once() {
    let mut running = item("a", "ACME-1", "m1", 1);
    running.state = ItemState::Running;
    running.touches = vec!["src/checkout/ShippingStep.tsx".into()];
    let mut b = item("b", "ACME-2", "m1", 2);
    b.touches = vec!["src/checkout/ShippingStep.tsx".into()];
    let mut c = item("c", "ACME-3", "m1", 3);
    c.touches = vec!["src/account/AddressesPage.tsx".into()];
    let mut d = item("d", "ACME-4", "m1", 4);
    d.touches = vec!["src/account/AddressesPage.tsx".into()];
    let v = voyage(vec![running, b, c, d]);
    let a = World::new().auto(&[&v]);
    assert_eq!(started(&a), ["ACME-3"]);
    assert_eq!(
        hold_of(&a, "b"),
        Some(&Hold::SameFile {
            with: "ACME-1".into(),
            file: "src/checkout/ShippingStep.tsx".into()
        })
    );
    // Started in this same pass counts too.
    assert!(matches!(hold_of(&a, "d"), Some(Hold::SameFile { with, .. }) if with == "ACME-3"));
}

#[test]
fn a_known_conflict_and_open_work_outside_the_voyage_hold_it() {
    let mut a1 = item("a", "ACME-1", "m1", 1);
    a1.touches = vec!["src/api/addresses.ts".into()];
    let b = item("b", "ACME-2", "m1", 2);
    let v = voyage(vec![a1, b]);
    let mut w = World::new();
    w.busy = vec![("ACME-90".into(), vec!["src/api/addresses.ts".into()])];
    w.conflicts = vec![("ACME-91".into(), "ACME-2".into())];
    w.busy.push(("ACME-91".into(), vec![]));
    let a = w.auto(&[&v]);
    assert!(a.starts.is_empty());
    assert!(matches!(hold_of(&a, "a"), Some(Hold::SameFile { with, .. }) if with == "ACME-90"));
    assert!(matches!(hold_of(&a, "b"), Some(Hold::SameFile { with, .. }) if with == "ACME-91"));
}

// ── Priority ────────────────────────────────────────────────────────────────

#[test]
fn milestone_order_then_the_persons_order_then_the_longest_chain() {
    // c <- d <- e is the longest chain; a and b stand alone. A person put
    // b before c in milestone 2: their order wins over c's longer chain.
    let a1 = item("a", "ACME-1", "m1", 1);
    let b = item("b", "ACME-2", "m2", 1);
    let c = item("c", "ACME-3", "m2", 2);
    let mut d = item("d", "ACME-4", "m2", 3);
    d.depends_on = vec![dep("c")];
    let mut e = item("e", "ACME-5", "m2", 4);
    e.depends_on = vec![dep("d")];
    let mut v = voyage(vec![b, a1, c, d, e]);
    v.settings.stop_between_milestones = false;
    v.settings.parallel = 2;
    let a = World::new().auto(&[&v]);
    assert_eq!(started(&a), ["ACME-1", "ACME-2"]);
    assert_eq!(hold_of(&a, "c"), Some(&Hold::NoLane));
    // In the same place, the longest chain goes first.
    for i in v.items.iter_mut() {
        if i.id == "c" {
            i.order = 1;
        }
    }
    let a = World::new().auto(&[&v]);
    assert_eq!(started(&a), ["ACME-1", "ACME-3"]);
    assert_eq!(chains(&v)["c"], 3);
    assert_eq!(
        hold_of(&a, "e").map(|h| h.words()),
        Some("After ACME-4 to merge".into())
    );
}

#[test]
fn a_higher_voyage_gets_free_team_slots_first() {
    let mut low = voyage(vec![item("a", "ACME-1", "m1", 1)]);
    low.id = "v-low".into();
    low.priority = 2;
    let mut high = voyage(vec![item("x", "ACME-7", "m1", 1)]);
    high.id = "v-high".into();
    high.priority = 1;
    let mut w = World::new();
    w.cloud_free = 1;
    let a = w.auto(&[&low, &high]);
    assert_eq!(started(&a), ["ACME-7"]);
    assert_eq!(hold_of(&a, "a"), Some(&Hold::CloudFull));
}

// ── Order, questions, gates ─────────────────────────────────────────────────

#[test]
fn order_rules_from_the_store_hold_until_met() {
    let v = voyage(vec![item("b", "ACME-2", "m1", 2)]);
    let mut w = World::new();
    w.rules = vec![Rule {
        id: "plan-v1-b-a".into(),
        subject_key: "ACME-2".into(),
        kind: RuleKind::StartAfter,
        object_key: Some("ACME-1".into()),
        condition: Some(Condition::Merged),
        source: Source::Plan,
        binding: true,
        evidence: vec![],
        created_by: "plan".into(),
        created_at: NOW,
        accepted_by: String::new(),
        fallback_merged: false,
        jira_sync: String::new(),
    }];
    let a = w.run(&[&v], &Trigger::Auto, &unknown);
    assert_eq!(
        hold_of(&a, "b"),
        Some(&Hold::Order(vec!["ACME-1 to merge".into()]))
    );
    let a = w.run(&[&v], &Trigger::Auto, &merged_known(&["ACME-1"]));
    assert_eq!(started(&a), ["ACME-2"]);
}

#[test]
fn deploy_before_next_waits_for_staging() {
    let mut a1 = item("a", "ACME-1", "m1", 1);
    a1.state = ItemState::Merged;
    let mut b = item("b", "ACME-2", "m1", 2);
    b.depends_on = vec![Dep {
        item: "a".into(),
        condition: Condition::OnStaging,
        why: String::new(),
    }];
    let v = voyage(vec![a1, b]);
    let w = World::new();
    let a = w.auto(&[&v]);
    assert_eq!(
        hold_of(&a, "b"),
        Some(&Hold::Order(vec!["ACME-1 to reach staging".into()]))
    );
    let staged = |_: &str| Known {
        merged: Tri::Yes,
        on_staging: Tri::Yes,
        in_production: Tri::No,
        out: Tri::No,
    };
    assert_eq!(started(&w.run(&[&v], &Trigger::Auto, &staged)), ["ACME-2"]);
}

#[test]
fn an_open_question_holds_only_what_it_affects() {
    let mut v = voyage(vec![
        item("a", "ACME-1", "m1", 1),
        item("b", "ACME-2", "m1", 2),
    ]);
    v.questions = vec![serde_json::from_value(serde_json::json!({
        "id": "q1", "text": "How far back should addresses be copied?", "affects": ["b"]
    }))
    .unwrap()];
    let a = World::new().auto(&[&v]);
    assert_eq!(started(&a), ["ACME-1"]);
    assert_eq!(hold_of(&a, "b"), Some(&Hold::Question(vec!["q1".into()])));
}

#[test]
fn stop_between_milestones_holds_the_next_until_its_check_passes() {
    let mut a1 = item("a", "ACME-1", "m1", 1);
    a1.state = ItemState::Merged;
    let b = item("b", "ACME-2", "m2", 1);
    let mut v = voyage(vec![a1, b]);
    v.milestones[0].end_check.kind = EndCheckKind::E2ePreview;
    let a = World::new().auto(&[&v]);
    assert_eq!(hold_of(&a, "b"), Some(&Hold::Milestone(1)));
    assert_eq!(
        end_step(&v, &v.milestones[0]),
        EndStep::RunCheck(EndCheckKind::E2ePreview)
    );
    v.milestones[0].state = MilestoneState::Checked;
    assert_eq!(started(&World::new().auto(&[&v])), ["ACME-2"]);
    v.milestones[0].state = MilestoneState::CheckFailed;
    assert_eq!(
        hold_of(&World::new().auto(&[&v]), "b"),
        Some(&Hold::Milestone(1))
    );
    v.settings.stop_between_milestones = false;
    assert_eq!(started(&World::new().auto(&[&v])), ["ACME-2"]);
}

#[test]
fn the_first_item_of_a_milestone_plans_alone_until_its_yes() {
    let mut v = voyage(vec![
        item("a", "ACME-1", "m1", 1),
        item("b", "ACME-2", "m1", 2),
    ]);
    v.settings.plan_approval = PlanApproval::MilestoneFirst;
    let a = World::new().auto(&[&v]);
    assert_eq!(started(&a), ["ACME-1"]);
    assert_eq!(hold_of(&a, "b"), Some(&Hold::Approval));
    v.items[0].state = ItemState::AwaitingApproval;
    assert_eq!(
        hold_of(&World::new().auto(&[&v]), "b"),
        Some(&Hold::Approval)
    );
    v.milestones[0].approved_by = "Dana Ortiz".into();
    assert_eq!(started(&World::new().auto(&[&v])), ["ACME-2"]);
}

#[test]
fn paused_over_budget_and_auto_run_off_start_nothing_new() {
    let mut v = voyage(vec![item("a", "ACME-1", "m1", 1)]);
    v.state = VoyageState::Paused;
    assert!(World::new().auto(&[&v]).starts.is_empty());

    v.state = VoyageState::Running;
    v.settings.token_budget = 4_000_000;
    v.tokens = 3_900_000;
    v.laptop_tokens = 200_000;
    assert_eq!(
        started(&World::new().auto(&[&v])),
        ["ACME-1"],
        "laptop tokens are not counted"
    );
    v.settings.count_laptop_tokens = true;
    let a = World::new().auto(&[&v]);
    assert!(a.starts.is_empty());
    assert_eq!(a.budget_reached, ["v1"]);
    assert_eq!(hold_of(&a, "a"), Some(&Hold::Budget));

    let mut v = voyage(vec![
        item("a", "ACME-1", "m1", 1),
        item("b", "ACME-2", "m1", 2),
    ]);
    let mut w = World::new();
    w.default_budget = 100;
    v.tokens = 100;
    assert!(
        w.auto(&[&v]).starts.is_empty(),
        "the team default budget applies"
    );

    v.tokens = 0;
    v.settings.auto_run = false;
    let a = World::new().auto(&[&v]);
    assert!(a.starts.is_empty());
    assert_eq!(hold_of(&a, "a"), Some(&Hold::AutoRunOff));
    let a = World::new().run(
        &[&v],
        &Trigger::StartNext {
            voyage_id: "v1".into(),
        },
        &unknown,
    );
    assert_eq!(started(&a), ["ACME-1"], "start next starts one");
    let a = World::new().run(
        &[&v],
        &Trigger::Start {
            voyage_id: "v1".into(),
            item_id: "b".into(),
        },
        &unknown,
    );
    assert_eq!(started(&a), ["ACME-2"]);
}

#[test]
fn a_persons_item_never_runs() {
    let mut a1 = item("a", "ACME-1", "m1", 1);
    a1.run_where = Some(RunWhere::Person);
    a1.assignee = "Sam Lee".into();
    let a = World::new().auto(&[&voyage(vec![a1])]);
    assert!(a.starts.is_empty());
    assert_eq!(hold_of(&a, "a"), Some(&Hold::Person));
}

// ── Where it runs: the assignee, read at start time ─────────────────────────

fn on_dana(machines: Vec<Machine>) -> (World, Voyage) {
    let mut w = World::new();
    w.people = vec![dana(machines), sam()];
    let mut a1 = item("a", "ACME-1", "m1", 1);
    a1.assignee = "Dana Ortiz".into();
    (w, voyage(vec![a1]))
}

#[test]
fn an_online_machine_of_the_assignee_takes_it() {
    let (w, v) = on_dana(vec![laptop("dana-mbp", 5)]);
    let a = w.auto(&[&v]);
    assert_eq!(
        a.starts[0].placement,
        Placement::Machine {
            user_id: "USER#dana".into(),
            device_id: "dana-mbp".into(),
            reason: RouteReason::AssigneeRunner
        }
    );
    assert_eq!(
        a.starts[0].placement.label(&w.people),
        "Dana Ortiz's machine"
    );
}

#[test]
fn an_asleep_machine_is_waited_for_the_teams_wait_then_the_cloud() {
    // Nobody chose: it waits for her machine, with no timer to the cloud.
    let (w, v) = on_dana(vec![laptop("dana-mbp", 20 * 60)]);
    let a = w.auto(&[&v]);
    assert!(matches!(
        &a.starts[0].placement,
        Placement::WaitForMachine { user_id, wait_minutes: None, .. } if user_id == "USER#dana"
    ));
    // The team's saved 10 minutes is kept.
    let (mut w, v) = on_dana(vec![laptop("dana-mbp", 20 * 60)]);
    w.policy.fallback = Fallback::WaitThenCloud;
    assert!(matches!(
        &w.auto(&[&v]).starts[0].placement,
        Placement::WaitForMachine {
            wait_minutes: Some(10),
            ..
        }
    ));
    // A team that sends asleep work to the cloud at once.
    let (mut w, v) = on_dana(vec![laptop("dana-mbp", 20 * 60)]);
    w.policy.fallback = Fallback::CloudNow;
    assert_eq!(
        w.auto(&[&v]).starts[0].placement,
        Placement::Cloud {
            reason: RouteReason::AssigneeOfflineWaited
        }
    );
}

/// Nobody chose anything: items a teammate gives are accepted, so a
/// manager's assignment runs on the assignee's ready machine.
#[test]
fn by_default_a_teammates_item_is_accepted_and_runs_on_her_machine() {
    let mut w = World::new();
    w.people = vec![dana(vec![laptop("dana-mbp", 5)]), sam()];
    let mut a1 = item("a", "ACME-1", "m1", 1);
    a1.assignee = "Dana Ortiz".into();
    a1.assigned_by = "Sam Lee".into();
    let mut v = voyage(vec![a1]);
    v.owner = "USER#sam".into();
    assert!(matches!(
        w.auto(&[&v]).starts[0].placement,
        Placement::Machine { .. }
    ));
}

#[test]
fn no_machine_or_an_unlinked_assignee_is_the_cloud() {
    let (w, v) = on_dana(vec![]);
    assert_eq!(
        w.auto(&[&v]).starts[0].placement,
        Placement::Cloud {
            reason: RouteReason::NoRunner
        }
    );
    let (w, mut v) = on_dana(vec![laptop("dana-mbp", 5)]);
    v.items[0].assignee = "Someone Else".into();
    assert_eq!(
        w.auto(&[&v]).starts[0].placement,
        Placement::Cloud {
            reason: RouteReason::Unassigned
        }
    );
}

#[test]
fn the_assignee_is_read_at_start_time() {
    // Drafted for Sam (no machine); Dana took it before it started.
    let (w, mut v) = on_dana(vec![laptop("dana-mbp", 5)]);
    v.items[0].assignee = "Sam Lee".into();
    assert!(w.auto(&[&v]).starts[0].placement.is_cloud());
    v.items[0].assignee = "Dana Ortiz".into();
    assert!(!w.auto(&[&v]).starts[0].placement.is_cloud());
}

#[test]
fn only_the_assignee_can_pick_their_own_machine() {
    let mut w = World::new();
    let mut d = dana(vec![laptop("dana-mbp", 5)]);
    d.settings.on = false; // not "run my tickets", but a one-off pick
    w.people = vec![d, sam()];
    let mut a1 = item("a", "ACME-1", "m1", 1);
    a1.assignee = "Dana Ortiz".into();
    a1.run_where = Some(RunWhere::Machine);
    a1.run_where_by = "USER#sam".into();
    let v = voyage(vec![a1.clone()]);
    assert!(w.auto(&[&v]).starts[0].placement.is_cloud());
    a1.run_where_by = "USER#dana".into();
    let v = voyage(vec![a1]);
    let p = &w.auto(&[&v]).starts[0].placement;
    assert!(matches!(
        p,
        Placement::Machine {
            reason: RouteReason::OverrideLocal,
            ..
        }
    ));
    assert_eq!(p.route_override(&v.items[0]).as_deref(), Some("local"));
}

#[test]
fn run_in_cloud_is_kept_and_a_full_machine_waits() {
    let (w, mut v) = on_dana(vec![laptop("dana-mbp", 5)]);
    v.items[0].run_where = Some(RunWhere::Cloud);
    let p = &w.auto(&[&v]).starts[0].placement;
    assert_eq!(
        p,
        &Placement::Cloud {
            reason: RouteReason::OverrideCloud
        }
    );
    assert_eq!(p.route_override(&v.items[0]).as_deref(), Some("cloud"));

    // One slot: the second item of hers waits for it.
    let (w, mut v) = on_dana(vec![laptop("dana-mbp", 5)]);
    let mut b = item("b", "ACME-2", "m1", 2);
    b.assignee = "Dana Ortiz".into();
    v.items.push(b);
    let a = w.auto(&[&v]);
    assert!(matches!(a.starts[0].placement, Placement::Machine { .. }));
    assert!(matches!(
        a.starts[1].placement,
        Placement::WaitForMachine { .. }
    ));
    assert_eq!(
        mechanical_round(),
        Placement::Cloud {
            reason: RouteReason::RoundCloudOnly
        }
    );
}

// ── Approvals and drift ─────────────────────────────────────────────────────

fn files(fs: &[&str]) -> Vec<String> {
    fs.iter().map(|s| s.to_string()).collect()
}

#[test]
fn one_yes_covers_later_items_that_keep_the_shape() {
    let mut v = voyage(vec![
        item("a", "ACME-1", "m1", 1),
        item("b", "ACME-2", "m1", 2),
        item("c", "ACME-3", "m1", 3),
    ]);
    v.settings.plan_approval = PlanApproval::MilestoneFirst;
    let shape = PlanShape::of(
        "acme/web",
        4,
        &files(&["src/account/routes.ts", "src/account/AddressesPage.tsx"]),
    );
    let g = plan_gate(&v, &v.items[0], &shape, &[]);
    let PlanGate::Ask {
        covers,
        covers_text,
        ..
    } = g
    else {
        panic!("asks")
    };
    assert_eq!(covers, ["b", "c"]);
    assert_eq!(
        covers_text,
        "Your yes covers the 2 later items in milestone 1 too, as long as their plans keep this shape."
    );
    assert_eq!(position_text(&v, &v.items[0]), "first item of milestone 1");

    let yes = yes_for(
        &v,
        &v.items[0],
        &shape,
        &[],
        "USER#dana",
        "Dana Ortiz",
        "2026-12-14T09:00:00Z",
    );
    assert!(yes.milestone);
    let same = PlanShape::of("acme/web", 3, &files(&["src/account/AddressForm.tsx"]));
    assert_eq!(
        plan_gate(&v, &v.items[1], &same, std::slice::from_ref(&yes)),
        PlanGate::Go {
            covered_by: Some("Dana Ortiz".into())
        }
    );
}

#[test]
fn drift_past_the_shape_asks_again() {
    let mut v = voyage(vec![
        item("a", "ACME-1", "m1", 1),
        item("b", "ACME-2", "m1", 2),
    ]);
    v.settings.plan_approval = PlanApproval::MilestoneFirst;
    let shape = PlanShape::of("acme/web", 4, &files(&["src/account/AddressesPage.tsx"]));
    let yes = yes_for(&v, &v.items[0], &shape, &[], "USER#dana", "Dana Ortiz", "t");
    for (plan, why) in [
        (
            PlanShape::of("acme/api", 2, &files(&["src/account/x.ts"])),
            "acme/api",
        ),
        (
            PlanShape::of("acme/web", 2, &files(&["src/payments/Card.tsx"])),
            "src/payments",
        ),
        (
            PlanShape::of("acme/web", 2, &files(&[".github/workflows/ci.yml"])),
            "needs its own yes",
        ),
        (
            PlanShape::of("acme/web", 12, &files(&["src/account/x.ts"])),
            "12 steps",
        ),
    ] {
        let mut p = plan.clone();
        if why == "acme/api" {
            p.repos.insert("acme/api".into());
        }
        match plan_gate(&v, &v.items[1], &p, std::slice::from_ref(&yes)) {
            PlanGate::Ask { drift, covers, .. } => {
                assert!(covers.is_empty());
                assert!(drift.iter().any(|d| d.contains(why)), "{why}: {drift:?}");
            }
            g => panic!("{why}: {g:?}"),
        }
    }
    // The item's own breakdown folders keep the shape.
    v.items[1].touches = vec!["src/checkout/useDefaultAddress.ts".into()];
    let p = PlanShape::of(
        "acme/web",
        3,
        &files(&["src/checkout/useDefaultAddress.ts"]),
    );
    assert!(matches!(
        plan_gate(&v, &v.items[1], &p, &[yes]),
        PlanGate::Go { .. }
    ));
}

#[test]
fn every_item_asks_and_none_never_asks() {
    let mut v = voyage(vec![
        item("a", "ACME-1", "m1", 1),
        item("b", "ACME-2", "m1", 2),
    ]);
    let s = PlanShape::of("acme/web", 2, &files(&["src/a.ts"]));
    v.settings.plan_approval = PlanApproval::None;
    assert_eq!(
        plan_gate(&v, &v.items[0], &s, &[]),
        PlanGate::Go { covered_by: None }
    );
    v.settings.plan_approval = PlanApproval::Every;
    let yes = yes_for(&v, &v.items[0], &s, &[], "USER#dana", "Dana Ortiz", "t");
    assert!(!yes.milestone);
    assert!(matches!(
        plan_gate(&v, &v.items[1], &s, std::slice::from_ref(&yes)),
        PlanGate::Ask { .. }
    ));
    assert!(matches!(
        plan_gate(&v, &v.items[0], &s, &[yes]),
        PlanGate::Go { .. }
    ));
}

#[test]
fn question_defaults_are_taken_when_due_and_plans_have_none() {
    let mut v = voyage(vec![]);
    v.questions = vec![serde_json::from_value(serde_json::json!({
        "id": "q1", "text": "How far back should addresses be copied?",
        "options": [{"id": "o1", "label": "The last 12 months"}, {"id": "o2", "label": "All orders"}],
        "default_option": "o1", "default_at": "2026-12-16T10:00:00Z"
    }))
    .unwrap()];
    assert!(due_defaults(&v, "2026-12-16T09:59:00Z").is_empty());
    assert_eq!(
        due_defaults(&v, "2026-12-16T10:00:00Z"),
        [("q1".to_string(), "o1".to_string())]
    );
    assert!(default_text(&v, "q1").contains("The last 12 months"));
    v.questions[0].answer = Some("o2".into());
    assert!(due_defaults(&v, "2026-12-17T00:00:00Z").is_empty());
}

// ── Stuck, revert, replan ───────────────────────────────────────────────────

#[test]
fn stuck_after_the_voyages_limits() {
    let s = Settings::default();
    let mut it = item("a", "ACME-1", "m1", 1);
    it.state = ItemState::Running;
    assert_eq!(record_failure(&s, &mut it, Failure::Check), None);
    assert_eq!(record_failure(&s, &mut it, Failure::Check), None);
    let why = record_failure(&s, &mut it, Failure::Check).unwrap();
    assert!(why.contains("third failed check"));
    assert_eq!(it.state, ItemState::Stuck);

    let mut it = item("b", "ACME-2", "m1", 1);
    assert_eq!(record_failure(&s, &mut it, Failure::Run), None);
    assert!(record_failure(&s, &mut it, Failure::Run)
        .unwrap()
        .contains("second failed run"));
    let tight = Settings {
        fail_runs: 1,
        ..Settings::default()
    };
    let mut it = item("c", "ACME-3", "m1", 1);
    assert!(record_failure(&tight, &mut it, Failure::Run).is_some());
}

#[test]
fn a_revert_reopens_the_item_and_flags_merged_dependents() {
    let mut a1 = item("a", "ACME-1", "m1", 1);
    a1.state = ItemState::Merged;
    let mut b = item("b", "ACME-2", "m1", 2);
    b.depends_on = vec![dep("a")];
    b.state = ItemState::Merged;
    let mut c = item("c", "ACME-3", "m1", 3);
    c.depends_on = vec![dep("b")];
    c.state = ItemState::Running;
    let mut v = voyage(vec![a1, b, c]);
    assert_eq!(reverted(&mut v, "a"), ["b"]);
    assert_eq!(v.items[0].state, ItemState::Reverted);
}

fn stuck_voyage() -> Voyage {
    let mut a1 = item("a", "ACME-518", "m1", 1);
    a1.state = ItemState::Stuck;
    a1.failed_checks = 3;
    a1.covers = vec!["R4".into()];
    let mut b = item("b", "ACME-522", "m1", 2);
    b.depends_on = vec![dep("a")];
    let mut c = item("c", "ACME-523", "m1", 3);
    c.depends_on = vec![dep("b")];
    let mut v = voyage(vec![a1, b, c]);
    v.requirements = vec![serde_json::from_value(serde_json::json!({
        "id": "R4", "text": "Quote again when the address changes", "source_id": "s1", "anchor": "§4"
    }))
    .unwrap()];
    v
}

#[test]
fn the_replan_page_suggests_from_the_evidence_and_drop_shows_coverage_lost() {
    let v = stuck_voyage();
    let cs = choices(
        &v,
        &v.items[0],
        "Checks fail on cart_totals.spec.ts, a test this change doesn't touch.",
    );
    assert_eq!(cs[0].0, "fix");
    assert!(cs[0].3);
    let drop = cs.iter().find(|c| c.0 == "drop").unwrap();
    assert!(drop.2.contains("ACME-522, ACME-523"));
    assert!(drop.2.contains("§4"));
    assert_eq!(
        coverage_lost(&v, "a"),
        ["Quote again when the address changes (§4)"]
    );
    let cs = choices(&v, &v.items[0], "The plan's change broke the build.");
    assert_eq!(cs[0].0, "approach");
}

#[test]
fn each_replan_choice_is_logged_and_does_its_part() {
    for (choice, state, effect) in [
        ("fix", ItemState::Running, "fix_round"),
        ("approach", ItemState::Ready, "new_approach"),
        ("person", ItemState::NotStarted, "tell_person"),
        ("drop", ItemState::Dropped, "drop_rules_on"),
        ("split", ItemState::Stuck, "split"),
    ] {
        let mut v = stuck_voyage();
        let a = replan(&mut v, "a", choice, Some("Sam Lee"), "").unwrap();
        assert_eq!(v.items[0].state, state, "{choice}");
        let fx = serde_json::to_value(&a.effects).unwrap();
        assert!(
            fx.as_array().unwrap().iter().any(|e| e["do"] == effect),
            "{choice}: {fx}"
        );
        let d = decision(&a, "d1", "USER#dana", "Dana Ortiz", "t").unwrap();
        assert!(d.text.contains("ACME-518"));
        assert_eq!(d.affects, ["a"]);
        if choice == "drop" {
            assert_eq!(d.kind, DecisionKind::Drop);
            assert!(d.text.contains("§4"));
        }
    }
    let mut v = stuck_voyage();
    assert_eq!(
        replan(&mut v, "a", "person", None, ""),
        Err(Refused::Bad("Say who gets it.".into()))
    );
    assert!(matches!(
        replan(&mut v, "a", "wish", None, ""),
        Err(Refused::Bad(_))
    ));
    assert_eq!(
        replan(&mut v, "zz", "fix", None, ""),
        Err(Refused::NotFound)
    );
}

#[test]
fn the_one_click_actions() {
    let mut v = stuck_voyage();
    let a = act(&mut v, "a", "mark_flaky", None, "").unwrap();
    assert_eq!(v.items[0].state, ItemState::Running);
    assert!(a.effects.contains(&Effect::MarkFlaky {
        item_id: "a".into()
    }));
    let a = act(&mut v, "a", "send_to_cloud", None, "").unwrap();
    assert_eq!(v.items[0].run_where, Some(RunWhere::Cloud));
    assert!(a.effects.contains(&Effect::ToCloud {
        item_id: "a".into()
    }));
    act(&mut v, "b", "give", Some("Sam Lee"), "").unwrap();
    assert_eq!(v.items[1].assignee, "Sam Lee");
    assert_eq!(v.items[1].state, ItemState::NotStarted);
    let a = act(&mut v, "b", "start", None, "").unwrap();
    assert_eq!(v.items[1].state, ItemState::Ready);
    assert!(a.effects.contains(&Effect::StartItem {
        item_id: "b".into()
    }));
    v.items[2].state = ItemState::Draft;
    act(&mut v, "c", "reject_scope", None, "").unwrap();
    assert_eq!(v.items[2].state, ItemState::Dropped);
    let a = act(&mut v, "a", "keep_theirs", None, "").unwrap();
    assert!(a.effects.contains(&Effect::SettleConflict {
        item_id: "a".into(),
        keep: "tracker".into()
    }));
    assert!(matches!(
        act(&mut v, "a", "accept_scope", None, ""),
        Err(Refused::Conflict(_))
    ));
    assert!(matches!(
        act(&mut v, "a", "fly", None, ""),
        Err(Refused::Bad(_))
    ));
}

#[test]
fn pause_resume_and_the_budget() {
    let mut v = voyage(vec![]);
    pause(&mut v, "Waiting on finance sign-off.").unwrap();
    assert_eq!(v.state, VoyageState::Paused);
    assert!(matches!(
        resume(&mut v, "", true),
        Err(Refused::Conflict(_))
    ));
    let a = resume(&mut v, "", false).unwrap();
    assert_eq!(v.state, VoyageState::Running);
    assert_eq!(a.effects, [Effect::Advance]);
    let a = budget_reached(&mut v, 4_000_000, 4_000_000);
    assert_eq!(v.state, VoyageState::OverBudget);
    assert!(matches!(&a.effects[0], Effect::TellOwner { text } if text.contains("4M of 4M")));
    assert_eq!(
        budget_reached(&mut v, 1, 1),
        Applied::default(),
        "told once"
    );
    v.state = VoyageState::Done;
    assert!(pause(&mut v, "").is_err());
}

#[test]
fn abandon_undoes_open_work_and_keeps_merged_code() {
    let mut v = stuck_voyage();
    v.items[0].run_id = "run-1".into();
    v.items[0].pr_url = "https://github.com/acme/web/pull/846".into();
    v.items[0].runner = Some(Runner {
        kind: "machine".into(),
        label: "Dana's MacBook".into(),
        user: "USER#dana".into(),
        presence: "online".into(),
    });
    v.items[0].ticket = Some(TicketLink {
        tracker: "github".into(),
        key: "acme/web#212".into(),
        url: String::new(),
        linked: false,
    });
    v.items[1].state = ItemState::Merged;
    let u = undo_plan(&v);
    assert_eq!(u.stop_runs, ["run-1"]);
    assert_eq!(u.drop_worktrees, ["run-1"]);
    assert_eq!(u.close_prs.len(), 1);
    assert_eq!(u.comment_tickets, ["acme/web#212"]);
    assert_eq!(u.kept_merged, ["ACME-522"]);
    let s = undo_summary(&u, 2, 1).join(" ");
    assert!(s.contains("1 open pull request") && s.contains("2 order rules"));
    assert!(!abandon_comment(&v).to_ascii_lowercase().contains("voyage"));
}

#[test]
fn done_needs_every_item_finished_and_the_last_check() {
    let mut a1 = item("a", "ACME-1", "m2", 1);
    a1.state = ItemState::Merged;
    let mut v = voyage(vec![a1]);
    v.milestones.truncate(2);
    v.milestones[1].end_check.kind = EndCheckKind::RequestsStaging;
    assert!(!voyage_done(&v));
    v.milestones[1].state = MilestoneState::Checked;
    assert!(voyage_done(&v));
    assert_eq!(after_check(&v.settings, false), AfterCheck::FailedReplan);
    v.settings.stop_between_milestones = false;
    assert_eq!(after_check(&v.settings, false), AfterCheck::FailedGoOn);
}

#[test]
fn a_local_run_gets_the_goal_and_its_neighbours_kept_small() {
    let mut a1 = item("a", "ACME-1", "m1", 1);
    a1.brief = "Add the saved_addresses table.".into();
    let mut b = item("b", "ACME-2", "m1", 2);
    b.depends_on = vec![dep("a")];
    b.touches = vec!["src/api/addresses.ts".into()];
    let mut c = item("c", "ACME-3", "m1", 3);
    c.depends_on = vec![dep("b")];
    let mut d = item("d", "ACME-4", "m1", 4);
    d.touches = vec!["src/api/addresses.ts".into()];
    let mut v = voyage(vec![a1, b, c, d]);
    v.goal = "Signed-in shoppers check out without typing an address they used before.".into();
    let ctx = run_context(&v, "b").unwrap();
    let rel: Vec<(&str, &str)> = ctx
        .neighbours
        .iter()
        .map(|n| (n.key.as_str(), n.relation.as_str()))
        .collect();
    assert_eq!(
        rel,
        [
            ("ACME-1", "before"),
            ("ACME-3", "after"),
            ("ACME-4", "same_files")
        ]
    );
    assert_eq!(ctx.neighbours[0].summary, "Add the saved_addresses table.");
    for i in 0..10 {
        let mut x = item(&format!("x{i}"), &format!("ACME-{}", 10 + i), "m1", 9);
        x.depends_on = vec![dep("b")];
        v.items.push(x);
    }
    assert_eq!(
        run_context(&v, "b").unwrap().neighbours.len(),
        MAX_NEIGHBOURS
    );
    assert!(run_context(&v, "zz").is_none());
}

#[test]
fn an_item_with_no_ticket_runs_as_itself_and_never_as_an_alert() {
    let mut it = item("a", "HELM-7", "m1", 1);
    it.brief = "Preselect the shopper's default address on the shipping step.".into();
    it.done_when = vec![Check {
        text: "The default address is chosen when the page opens.".into(),
        source: String::new(),
        met: false,
    }];
    let mut v = voyage(vec![it.clone()]);
    v.goal = "Signed-in shoppers check out without typing an address they used before.".into();
    let m = item_ticket(
        "acme",
        7,
        &v,
        &it,
        "main",
        "run-1",
        Some("USER#dana".into()),
        None,
    );
    assert!(is_voyage_run(&m));
    assert_eq!(m.ticket_id, "HELM-7");
    assert_eq!(m.issue_number, 0);
    assert_eq!(
        (m.repo_owner.as_str(), m.repo_name.as_str()),
        ("acme", "web")
    );
    assert!(m.body.contains("## Done when") && m.body.contains("## The voyage"));
    assert_eq!(m.voyage_item.as_deref(), Some("v1/a"));
    assert_eq!(m.requester.as_ref().unwrap().key, "coderhelm:voyage");
    // An old queued message without the field still parses, and is no voyage run.
    let mut j = serde_json::to_value(&m).unwrap();
    j.as_object_mut().unwrap().remove("voyage_item");
    let old: crate::messages::TicketMessage = serde_json::from_value(j).unwrap();
    assert!(!is_voyage_run(&old));
    // The run record keeps it, so every rebuild reads it back.
    let rec: std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue> = [(
        FIELD_VOYAGE_ITEM.to_string(),
        aws_sdk_dynamodb::types::AttributeValue::S("v1/a".into()),
    )]
    .into();
    assert_eq!(voyage_item_of(&rec).as_deref(), Some("v1/a"));
    assert_eq!(voyage_item_of(&Default::default()), None);
}

#[test]
fn one_stuck_actions_the_project_managers() {
    let v = stuck_voyage();
    let a = stuck_actions(
        &v,
        &v.items[0],
        "Checks fail on cart_totals.spec.ts, a test this change doesn't touch.",
    );
    assert_eq!(a[0].id, "mark_flaky");
    assert!(a.iter().any(|o| o.id == "give"));
    let a = stuck_actions(&v, &v.items[0], "The build broke.");
    assert_eq!(a[0].id, "fix");
}

#[test]
fn a_persons_look_at_an_end_check() {
    let mut v = stuck_voyage();
    let a = act(
        &mut v,
        "m1",
        "check_passed",
        None,
        "Looks right on staging.",
    )
    .unwrap();
    assert!(
        matches!(&a.effects[0], Effect::EndChecked { milestone_id, passed: true, .. } if milestone_id == "m1")
    );
    let a = act(&mut v, "m1", "rerun_check", None, "").unwrap();
    assert_eq!(
        a.effects,
        [Effect::RerunCheck {
            milestone_id: "m1".into()
        }]
    );
    assert_eq!(
        act(&mut v, "zz", "check_failed", None, ""),
        Err(Refused::NotFound)
    );
    let a = act(&mut v, "a", "keep_tracker", None, "").unwrap();
    assert!(a.effects.contains(&Effect::SettleConflict {
        item_id: "a".into(),
        keep: "tracker".into()
    }));
}

// ── Someone else's assignment ───────────────────────────────────────────────

/// Sam owns the voyage and assigns an item to Dana: her ready laptop never
/// takes it. It runs in CoderHelm's cloud, saying who assigned it, until she
/// gives it to CoderHelm herself.
#[test]
fn an_item_a_manager_assigns_never_routes_to_the_assignees_machine() {
    let mut w = World::new();
    w.people = vec![dana(vec![laptop("dana-mbp", 5)]), sam()];
    // She asks to be asked each time, on a team whose laptops fall back to
    // the cloud.
    w.people[0].settings.accept_voyage_items = false;
    w.policy.fallback = Fallback::WaitThenCloud;
    let mut a1 = item("a", "ACME-1", "m1", 1);
    a1.assignee = "Dana Ortiz".into();
    a1.assigned_by = "Sam Lee".into();
    let mut v = voyage(vec![a1]);
    v.owner = "USER#sam".into();
    v.owner_name = "Sam Lee".into();
    let a = w.auto(&[&v]);
    let p = &a.starts[0].placement;
    assert_eq!(
        p,
        &Placement::Cloud {
            reason: RouteReason::AssignedByOther
        }
    );
    assert_eq!(
        p.route_override(&v.items[0]).as_deref(),
        Some("cloud_assigned:Sam Lee")
    );

    // Sam picking "her machine" for her is still not her giving it.
    v.items[0].run_where = Some(RunWhere::Machine);
    v.items[0].run_where_by = "USER#sam".into();
    assert!(w.auto(&[&v]).starts[0].placement.is_cloud());

    // From the tracker, with nobody in CoderHelm naming her: the cloud too.
    v.items[0].run_where = None;
    v.items[0].assigned_by = String::new();
    let p = &w.auto(&[&v]).starts[0].placement;
    assert_eq!(
        p.route_override(&v.items[0]).as_deref(),
        Some("cloud_assigned")
    );

    // She takes it herself: her laptop runs it.
    v.items[0].assigned_by = "Dana Ortiz".into();
    assert!(matches!(
        w.auto(&[&v]).starts[0].placement,
        Placement::Machine { .. }
    ));
}

/// A team whose laptops wait rather than fall back to the cloud: someone
/// else's assignment waits for the assignee, and never reaches her machine.
#[test]
fn with_laptops_that_wait_a_managers_assignment_waits_for_the_assignee() {
    let mut w = World::new();
    w.people = vec![dana(vec![laptop("dana-mbp", 5)]), sam()];
    w.people[0].settings.accept_voyage_items = false;
    w.policy.fallback = runner_api::policy::Fallback::Wait;
    let mut a1 = item("a", "ACME-1", "m1", 1);
    a1.assignee = "Dana Ortiz".into();
    a1.assigned_by = "Sam Lee".into();
    let mut v = voyage(vec![a1]);
    v.owner = "USER#sam".into();
    let a = w.auto(&[&v]);
    assert!(a.starts.is_empty());
    let h = hold_of(&a, "a").unwrap();
    assert_eq!(
        h,
        &Hold::AssigneeTakes {
            by: "Sam Lee".into(),
            assignee: "Dana Ortiz".into()
        }
    );
    assert_eq!(
        h.words(),
        "Assigned by Sam Lee: starts when Dana Ortiz accepts it"
    );
}

/// Sam assigns Dana an item. Her yes lets her laptop take it; an edit
/// after that yes sends it back to the cloud until she says yes again; her
/// standing "accept what others give me" covers it, never after a no.
#[test]
fn the_assignees_yes_is_what_lets_her_laptop_take_it() {
    use crate::voyage_assign::{self, Actor, Member};
    let now = "2026-12-15T09:00:00Z";
    let mut w = World::new();
    w.people = vec![dana(vec![laptop("dana-mbp", 5)]), sam()];
    w.people[0].settings.accept_voyage_items = false;
    w.policy.fallback = Fallback::WaitThenCloud;
    let mut a1 = item("a", "ACME-1", "m1", 1);
    a1.touches = vec!["src/checkout/ShippingStep.tsx".into()];
    let sam_a = Actor {
        id: "USER#sam".into(),
        name: "Sam Lee".into(),
    };
    let dana_a = Actor {
        id: "USER#dana".into(),
        name: "Dana Ortiz".into(),
    };
    let dana_m = Member {
        id: "USER#dana".into(),
        name: "Dana Ortiz".into(),
        role_level: 1,
        github_linked: true,
    };
    voyage_assign::assign(&mut a1, Some(&dana_m), Some(RunWhere::Machine), &sam_a, now).unwrap();
    let mut v = voyage(vec![a1]);
    v.owner = "USER#sam".into();
    v.owner_name = "Sam Lee".into();
    assert!(w.auto(&[&v]).starts[0].placement.is_cloud());

    voyage_assign::answer(&mut v.items[0], &dana_a, true, "", now).unwrap();
    assert!(matches!(
        w.auto(&[&v]).starts[0].placement,
        Placement::Machine { .. }
    ));

    // Sam edits the brief after her yes: the cloud again.
    v.items[0].brief = "Also preselect on the payment step.".into();
    assert_eq!(
        w.auto(&[&v]).starts[0].placement,
        Placement::Cloud {
            reason: RouteReason::AssignedByOther
        }
    );

    // Her standing yes covers it; a no is never overridden by it.
    w.people[0].settings.accept_voyage_items = true;
    assert!(!w.auto(&[&v]).starts[0].placement.is_cloud());
    voyage_assign::answer(&mut v.items[0], &dana_a, false, "Too much on now", now).unwrap();
    assert!(w.auto(&[&v]).starts[0].placement.is_cloud());
}

#[test]
fn run_on_a_chosen_machine_goes_with_the_run_and_an_item_choice_wins() {
    let (w, mut v) = on_dana(vec![laptop("dana-mbp", 5)]);
    let desk = crate::local_runs::team_route::machine_route("sam-desk", "Priya Shah");
    v.settings.run_on = desk.clone();
    v.settings.run_on_label = "Sam's workstation".into();
    let p = &w.auto(&[&v]).starts[0].placement;
    assert_eq!(
        p,
        &Placement::Chosen {
            route: desk.clone(),
            device_id: "sam-desk".into(),
            label: "Sam's workstation".into(),
        }
    );
    assert_eq!(p.route_override(&v.items[0]), Some(desk));

    // The item's own "cloud" wins over the voyage's machine.
    v.items[0].run_on = "cloud".into();
    let p = &w.auto(&[&v]).starts[0].placement;
    assert_eq!(
        p,
        &Placement::Cloud {
            reason: RouteReason::OverrideCloud
        }
    );
    assert_eq!(p.route_override(&v.items[0]).as_deref(), Some("cloud"));
}

#[test]
fn an_item_someone_works_on_in_jira_waits_for_them_unless_started_by_hand() {
    let mut busy = item("a", "ACME-1", "m1", 1);
    busy.tracker_in_progress = "In Progress".into();
    let mut v = voyage(vec![busy, item("b", "ACME-2", "m1", 2)]);
    let a = World::new().auto(&[&v]);
    assert_eq!(
        started(&a),
        ["ACME-2"],
        "the sweep leaves a person's work alone"
    );
    assert_eq!(
        hold_of(&a, "a"),
        Some(&Hold::InTracker("In Progress".into()))
    );
    assert_eq!(
        Hold::InTracker("In Progress".into()).words(),
        "In Progress in Jira: someone works on it there"
    );
    v.settings.auto_run = false;
    let a = World::new().run(
        &[&v],
        &Trigger::StartNext {
            voyage_id: "v1".into(),
        },
        &unknown,
    );
    assert_eq!(started(&a), ["ACME-2"], "Start next skips it too");
    let a = World::new().run(
        &[&v],
        &Trigger::Start {
            voyage_id: "v1".into(),
            item_id: "a".into(),
        },
        &unknown,
    );
    assert_eq!(
        started(&a),
        ["ACME-1"],
        "a person starting that item takes it"
    );
}

#[test]
fn an_item_held_for_a_question_starts_once_the_question_is_answered() {
    let mut a1 = item("a", "ACME-1", "m1", 1);
    a1.state = ItemState::NeedsAnswer;
    let a = World::new().auto(&[&voyage(vec![a1])]);
    assert_eq!(started(&a), ["ACME-1"], "nothing open holds it any more");
}

// ── Done is done, and the person's order ───────────────────────────────────

fn closed_in_jira(mut i: Item) -> Item {
    i.state = ItemState::Merged;
    i.status_line = crate::voyage_sync::epic::DONE_IN_JIRA.into();
    i
}

#[test]
fn an_item_waits_for_every_dependency_and_a_jira_close_counts_as_merged() {
    let a1 = closed_in_jira(item("a", "ACME-1", "m1", 1));
    assert!(a1.done_in_jira());
    let b = item("b", "ACME-2", "m1", 2);
    let mut c = item("c", "ACME-3", "m1", 3);
    c.depends_on = vec![dep("a"), dep("b")];
    let mut v = voyage(vec![a1, b, c]);
    v.settings.parallel = 3;
    let a = World::new().auto(&[&v]);
    // a is done (closed in Jira); b isn't merged yet: c waits on b only.
    assert_eq!(started(&a), ["ACME-2"]);
    assert_eq!(
        hold_of(&a, "c"),
        Some(&Hold::Order(vec!["ACME-2 to merge".into()]))
    );
    for i in v.items.iter_mut() {
        if i.id == "b" {
            i.state = ItemState::Merged;
            i.pr_number = 12;
            i.pr_url = "https://github.com/acme/web/pull/12".into();
        }
    }
    let a = World::new().auto(&[&v]);
    assert_eq!(started(&a), ["ACME-3"]);
}

#[test]
fn an_order_rule_on_a_key_closed_in_jira_is_met() {
    let a1 = closed_in_jira(item("a", "ACME-1", "m1", 1));
    let v = voyage(vec![a1, item("b", "ACME-2", "m1", 2)]);
    let mut w = World::new();
    w.rules = vec![Rule {
        id: "jira-ACME-2-ACME-1".into(),
        subject_key: "ACME-2".into(),
        kind: RuleKind::StartAfter,
        object_key: Some("ACME-1".into()),
        condition: Some(Condition::Merged),
        source: Source::Plan,
        binding: true,
        evidence: vec![],
        created_by: "plan".into(),
        created_at: NOW,
        accepted_by: String::new(),
        fallback_merged: false,
        jira_sync: String::new(),
    }];
    // The team's facts know nothing of ACME-1; the voyage knows it's done.
    let a = w.run(&[&v], &Trigger::Auto, &unknown);
    assert_eq!(started(&a), ["ACME-2"]);
}

#[test]
fn independent_ready_items_start_together_up_to_the_parallel_limit() {
    let mut v = voyage(vec![
        item("a", "ACME-1", "m1", 1),
        item("b", "ACME-2", "m1", 2),
        item("c", "ACME-3", "m1", 3),
        item("d", "ACME-4", "m1", 4),
    ]);
    v.settings.parallel = 3;
    let a = World::new().auto(&[&v]);
    assert_eq!(started(&a), ["ACME-1", "ACME-2", "ACME-3"]);
    assert_eq!(hold_of(&a, "d"), Some(&Hold::NoLane));
}

#[test]
fn among_ready_items_the_persons_order_decides_which_starts_first() {
    // In one milestone the person put x (no chain) before y (z waits on y).
    let x = item("x", "ACME-1", "m1", 1);
    let y = item("y", "ACME-2", "m1", 2);
    let mut z = item("z", "ACME-3", "m1", 3);
    z.depends_on = vec![dep("y")];
    let mut v = voyage(vec![y, z, x]);
    v.settings.parallel = 1;
    let a = World::new().auto(&[&v]);
    assert_eq!(started(&a), ["ACME-1"]);
    v.settings.parallel = 2;
    let a = World::new().auto(&[&v]);
    assert_eq!(started(&a), ["ACME-1", "ACME-2"]);
}

#[test]
fn milestone_one_items_start_before_milestone_two_when_slots_are_short() {
    let mut late = item("b", "ACME-7", "m2", 1);
    late.n = "2.1".into();
    let mut v = voyage(vec![late, item("a", "ACME-6", "m1", 2)]);
    v.settings.stop_between_milestones = false;
    v.settings.parallel = 1;
    let a = World::new().auto(&[&v]);
    assert_eq!(started(&a), ["ACME-6"]);
    assert_eq!(hold_of(&a, "b"), Some(&Hold::NoLane));
}
