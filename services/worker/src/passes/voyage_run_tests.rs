//! The auto-advance on fakes: a voyage that runs three items in order.

use std::sync::Mutex;

use super::*;
use common::course_model::Condition;
use common::local_runs::route::Machine;
use common::order_rules::Tri;
use common::voyage::{Dep, EndCheckKind, PlanApproval};

const NOW: i64 = 1_800_000_000;

#[derive(Default)]
struct Fake {
    voyages: Mutex<Vec<Voyage>>,
    facts: Mutex<TeamFacts>,
    started: Mutex<Vec<(String, Placement)>>,
    events: Mutex<Vec<Event>>,
    decisions: Mutex<Vec<Decision>>,
    told: Mutex<Vec<String>>,
    checks: Mutex<Vec<String>>,
    yeses: Mutex<Vec<PlanYes>>,
    cards: Mutex<Vec<String>>,
    undone: Mutex<Vec<String>>,
    runs: Mutex<std::collections::HashMap<String, vr::RunRead>>,
    /// Items another pass took first.
    taken: Mutex<Vec<String>>,
    /// An item its assignee accepts right after a pass reads the voyages.
    accepted_meanwhile: Mutex<Option<String>>,
}

impl Fake {
    fn with(v: Voyage) -> Self {
        let f = Fake::default();
        f.voyages.lock().unwrap().push(v);
        f.facts.lock().unwrap().cloud_free = 5;
        f
    }
    fn item(&self, id: &str) -> Item {
        self.voyages.lock().unwrap()[0]
            .items
            .iter()
            .find(|i| i.id == id)
            .unwrap()
            .clone()
    }
    /// The item's pull request merged.
    fn merge(&self, id: &str) {
        let mut vs = self.voyages.lock().unwrap();
        let it = vs[0].items.iter_mut().find(|i| i.id == id).unwrap();
        it.state = ItemState::Merged;
        let key = it.key.clone();
        self.facts.lock().unwrap().known.insert(
            key,
            Known {
                merged: Tri::Yes,
                on_staging: Tri::No,
                in_production: Tri::No,
                out: Tri::Yes,
            },
        );
    }
    fn started_keys(&self) -> Vec<String> {
        self.started
            .lock()
            .unwrap()
            .iter()
            .map(|s| s.0.clone())
            .collect()
    }
}

#[async_trait]
impl Ports for Fake {
    async fn voyages(&self, _: &str) -> Vec<Voyage> {
        let read = self.voyages.lock().unwrap().clone();
        if let Some(id) = self.accepted_meanwhile.lock().unwrap().take() {
            let mut vs = self.voyages.lock().unwrap();
            if let Some(it) = vs[0].items.iter_mut().find(|i| i.id == id) {
                it.accept = common::voyage::Accept::Accepted;
            }
        }
        read
    }
    async fn facts(&self, _: &str) -> TeamFacts {
        self.facts.lock().unwrap().clone()
    }
    async fn save_item(&self, _: &str, _: &str, item: &Item) -> Result<(), String> {
        let mut vs = self.voyages.lock().unwrap();
        let it = vs[0]
            .items
            .iter_mut()
            .find(|i| i.id == item.id)
            .ok_or("gone")?;
        *it = item.clone();
        Ok(())
    }
    async fn set_waiting(
        &self,
        _: &str,
        _: &str,
        item_id: &str,
        state: ItemState,
        line: &str,
    ) -> Result<(), String> {
        let mut vs = self.voyages.lock().unwrap();
        let it = vs[0]
            .items
            .iter_mut()
            .find(|i| i.id == item_id)
            .ok_or("gone")?;
        it.state = state;
        it.status_line = line.to_string();
        Ok(())
    }
    async fn claim_start(&self, _: &str, _: &str, item_id: &str, at: &str) -> bool {
        if self.taken.lock().unwrap().iter().any(|t| t == item_id) {
            return false;
        }
        let mut vs = self.voyages.lock().unwrap();
        let Some(it) = vs[0].items.iter_mut().find(|i| i.id == item_id) else {
            return false;
        };
        if !vr::startable(it.state) {
            return false;
        }
        it.state = ItemState::Running;
        it.started_at = at.to_string();
        true
    }
    async fn save_milestone(&self, _: &str, _: &str, m: &Milestone) -> Result<(), String> {
        let mut vs = self.voyages.lock().unwrap();
        let x = vs[0]
            .milestones
            .iter_mut()
            .find(|x| x.id == m.id)
            .ok_or("gone")?;
        *x = m.clone();
        Ok(())
    }
    async fn save_state(&self, _: &str, _: &str, s: VoyageState) -> Result<(), String> {
        self.voyages.lock().unwrap()[0].state = s;
        Ok(())
    }
    async fn answer(&self, _: &str, _: &str, qid: &str, opt: &str) -> Result<(), String> {
        let mut vs = self.voyages.lock().unwrap();
        if let Some(q) = vs[0].questions.iter_mut().find(|q| q.id == qid) {
            q.answer = Some(opt.into());
        }
        Ok(())
    }
    async fn log(&self, _: &str, _: &str, d: Decision) {
        self.decisions.lock().unwrap().push(d);
    }
    async fn event(&self, _: &str, _: &str, e: Event) {
        self.events.lock().unwrap().push(e);
    }
    async fn start(&self, _: &str, _: &Voyage, it: &Item, p: &Placement) -> Result<String, String> {
        self.started
            .lock()
            .unwrap()
            .push((it.key.clone(), p.clone()));
        Ok("Planning".into())
    }
    async fn end_check(&self, _: &str, _: &Voyage, m: &Milestone) -> Result<(), String> {
        self.checks.lock().unwrap().push(m.id.clone());
        Ok(())
    }
    async fn tell(&self, _: &str, _: &Voyage, _: &str, text: &str) {
        self.told.lock().unwrap().push(text.to_string());
    }
    async fn yeses(&self, _: &str, _: &str) -> Vec<PlanYes> {
        self.yeses.lock().unwrap().clone()
    }
    async fn ask_approval(
        &self,
        _: &str,
        _: &Voyage,
        it: &Item,
        _: &str,
        _: &PlanShape,
    ) -> Result<String, String> {
        self.cards.lock().unwrap().push(it.id.clone());
        Ok(format!("card-{}", it.id))
    }
    async fn effect(&self, _: &str, _: &Voyage, _: &Effect) -> Result<(), String> {
        Ok(())
    }
    async fn read_run_state(&self, _: &str, r: &str) -> vr::RunRead {
        self.runs
            .lock()
            .unwrap()
            .get(r)
            .cloned()
            .unwrap_or_default()
    }
    async fn stop_run(&self, _: &str, r: &str) {
        self.undone.lock().unwrap().push(format!("stop {r}"));
    }
    async fn close_pr(&self, _: &str, pr: &str, _: &str) -> bool {
        self.undone.lock().unwrap().push(format!("close {pr}"));
        true
    }
    async fn drop_worktree(&self, _: &str, r: &str) {
        self.undone.lock().unwrap().push(format!("worktree {r}"));
    }
    async fn comment_ticket(&self, _: &str, k: &str, _: &str) {
        self.undone.lock().unwrap().push(format!("comment {k}"));
    }
}

fn item(id: &str, key: &str, order: u32, after: Option<&str>) -> Item {
    let mut it: Item = serde_json::from_value(serde_json::json!({
        "id": id, "n": format!("1.{order}"), "key": key, "milestone_id": "m1",
        "title": format!("Item {key}"), "repo": "acme/web", "order": order, "state": "waiting"
    }))
    .unwrap();
    if let Some(a) = after {
        it.depends_on = vec![Dep {
            item: a.into(),
            condition: Condition::Merged,
            why: String::new(),
        }];
    }
    it
}

fn three_in_order() -> Voyage {
    let mut v: Voyage = serde_json::from_value(serde_json::json!({
        "id": "v1", "title": "Saved addresses at checkout", "state": "running",
        "owner": "USER#dana", "owner_name": "Dana Ortiz", "settings": {},
        "created_at": "2026-12-07T14:02:11Z",
        "milestones": [{"id": "m1", "n": 1, "title": "Store saved addresses",
                        "end_check": {"kind": "requests_staging"}}]
    }))
    .unwrap();
    v.settings.auto_run = true;
    v.settings.plan_approval = PlanApproval::None;
    v.items = vec![
        item("a", "ACME-512", 1, None),
        item("b", "ACME-513", 2, Some("a")),
        item("c", "ACME-514", 3, Some("b")),
    ];
    v
}

#[tokio::test]
async fn a_voyage_runs_three_items_in_order() {
    let f = Fake::with(three_in_order());
    let r = advance(&f, "acme", &Trigger::Auto, NOW).await;
    assert_eq!(r.started, ["ACME-512"]);
    assert_eq!(f.item("a").state, ItemState::Running);
    assert_eq!(f.item("a").runner.unwrap().label, "CoderHelm cloud");
    assert_eq!(f.item("b").state, ItemState::Waiting);
    assert_eq!(f.item("b").status_line, "After ACME-512 to merge");

    // Nothing new while the first runs.
    assert!(advance(&f, "acme", &Trigger::Auto, NOW)
        .await
        .started
        .is_empty());

    f.merge("a");
    assert_eq!(
        advance(&f, "acme", &Trigger::Auto, NOW).await.started,
        ["ACME-513"]
    );
    f.merge("b");
    assert_eq!(
        advance(&f, "acme", &Trigger::Auto, NOW).await.started,
        ["ACME-514"]
    );
    assert_eq!(f.started_keys(), ["ACME-512", "ACME-513", "ACME-514"]);

    // The last merges: the milestone's end check runs, then the voyage is done.
    f.merge("c");
    let r = advance(&f, "acme", &Trigger::Auto, NOW).await;
    assert_eq!(r.checks, 1);
    assert_eq!(*f.checks.lock().unwrap(), ["m1"]);
    end_checked(
        &f,
        "acme",
        "v1",
        "m1",
        true,
        "The requests suite passed on staging.",
        NOW,
    )
    .await;
    let v = f.voyages.lock().unwrap()[0].clone();
    assert_eq!(v.milestones[0].state, MilestoneState::Checked);
    assert_eq!(v.state, VoyageState::Done);
    let kinds: Vec<String> = f
        .events
        .lock()
        .unwrap()
        .iter()
        .map(|e| e.kind.clone())
        .collect();
    assert_eq!(
        kinds,
        ["started", "started", "started", "milestone_checked"]
    );
}

#[tokio::test]
async fn paused_and_auto_run_off_wait_for_a_press() {
    let mut v = three_in_order();
    v.settings.auto_run = false;
    let f = Fake::with(v);
    assert!(advance(&f, "acme", &Trigger::Auto, NOW)
        .await
        .started
        .is_empty());
    assert_eq!(f.item("a").state, ItemState::Ready);
    let next = Trigger::StartNext {
        voyage_id: "v1".into(),
    };
    assert_eq!(advance(&f, "acme", &next, NOW).await.started, ["ACME-512"]);
    f.voyages.lock().unwrap()[0].state = VoyageState::Paused;
    f.merge("a");
    assert!(advance(&f, "acme", &next, NOW).await.started.is_empty());
}

#[tokio::test]
async fn the_budget_reached_stops_new_starts_and_tells_the_owner_once() {
    let mut v = three_in_order();
    v.settings.token_budget = 1_000_000;
    v.tokens = 1_000_000;
    let f = Fake::with(v);
    let r = advance(&f, "acme", &Trigger::Auto, NOW).await;
    assert!(r.started.is_empty());
    assert_eq!(r.over_budget, ["v1"]);
    assert_eq!(f.voyages.lock().unwrap()[0].state, VoyageState::OverBudget);
    assert_eq!(f.told.lock().unwrap().len(), 1);
    advance(&f, "acme", &Trigger::Auto, NOW).await;
    assert_eq!(f.told.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn an_item_goes_to_its_assignees_online_machine() {
    let mut v = three_in_order();
    v.items[0].assignee = "Dana Ortiz".into();
    let f = Fake::with(v);
    {
        let mut facts = f.facts.lock().unwrap();
        facts.policy = Some(LocalRunsPolicy {
            mode: common::local_runs::api::policy::Mode::Allow,
            ..Default::default()
        });
        facts.people = vec![Person {
            user_id: "USER#dana".into(),
            name: "Dana Ortiz".into(),
            role: "member".into(),
            github_linked: true,
            readable: vec!["acme/web".into()],
            settings: Default::default(),
            machines: vec![Machine {
                device_id: "dana-mbp".into(),
                last_seen: NOW - 5,
                ready_repos: vec!["acme/web".into()],
                free_slots: 1,
                claude_version: "2.1.352".into(),
                runner_version: "0.1.0".into(),
                auth: common::local_runs::api::AuthKind::PersonalPlan,
                ..Default::default()
            }],
        }];
    }
    advance(&f, "acme", &Trigger::Auto, NOW).await;
    let runner = f.item("a").runner.unwrap();
    assert_eq!(
        (runner.kind.as_str(), runner.label.as_str()),
        ("machine", "Dana Ortiz's machine")
    );
}

#[tokio::test]
async fn a_question_default_is_taken_and_logged() {
    let mut v = three_in_order();
    v.questions = vec![serde_json::from_value(serde_json::json!({
        "id": "q1", "text": "How far back should addresses be copied?", "affects": ["a"],
        "options": [{"id": "o1", "label": "The last 12 months"}],
        "default_option": "o1", "default_at": "2020-01-01T00:00:00Z"
    }))
    .unwrap()];
    let f = Fake::with(v);
    let r = advance(&f, "acme", &Trigger::Auto, NOW).await;
    assert_eq!(r.defaults, 1);
    assert_eq!(r.started, ["ACME-512"]);
    let d = f.decisions.lock().unwrap()[0].clone();
    assert_eq!(d.kind, DecisionKind::Answer);
    assert!(d.text.contains("stated default"));
}

#[tokio::test]
async fn a_plan_waits_for_a_yes_and_one_yes_covers_the_milestone() {
    let mut v = three_in_order();
    v.settings.plan_approval = PlanApproval::MilestoneFirst;
    let f = Fake::with(v);
    advance(&f, "acme", &Trigger::Auto, NOW).await;
    let shape = PlanShape::of("acme/api", 3, &["src/addresses/model.rs".to_string()]);
    let g = plan_written(&f, "acme", "v1", "a", &shape, false).await;
    assert!(matches!(g, PlanGate::Ask { .. }));
    assert_eq!(f.item("a").state, ItemState::AwaitingApproval);
    assert_eq!(*f.cards.lock().unwrap(), ["a"]);

    let v = f.voyages.lock().unwrap()[0].clone();
    let yes = gates::yes_for(&v, &v.items[0], &shape, &[], "USER#dana", "Dana Ortiz", "t");
    f.yeses.lock().unwrap().push(yes);
    let g = plan_written(
        &f,
        "acme",
        "v1",
        "b",
        &PlanShape::of("acme/api", 2, &["src/addresses/api.rs".to_string()]),
        false,
    )
    .await;
    assert_eq!(
        g,
        PlanGate::Go {
            covered_by: Some("Dana Ortiz".into())
        }
    );
}

#[tokio::test]
async fn failures_make_an_item_stuck_and_a_revert_flags_merged_dependents() {
    let f = Fake::with(three_in_order());
    advance(&f, "acme", &Trigger::Auto, NOW).await;
    assert_eq!(
        failed(&f, "acme", "v1", "a", Failure::Run, "The run failed.", NOW).await,
        None
    );
    let why = failed(
        &f,
        "acme",
        "v1",
        "a",
        Failure::Run,
        "The run failed again.",
        NOW,
    )
    .await;
    assert!(why.unwrap().contains("second failed run"));
    assert_eq!(f.item("a").state, ItemState::Stuck);
    assert_eq!(
        f.told.lock().unwrap().len(),
        1,
        "on the longest chain: told at once"
    );

    f.merge("a");
    f.merge("b");
    assert_eq!(reverted(&f, "acme", "v1", "a", NOW).await, ["b"]);
    assert_eq!(f.item("a").state, ItemState::Reverted);
}

#[tokio::test]
async fn a_failed_end_check_with_stop_between_opens_a_replan() {
    let mut v = three_in_order();
    v.milestones[0].end_check.kind = EndCheckKind::E2ePreview;
    let f = Fake::with(v);
    end_checked(
        &f,
        "acme",
        "v1",
        "m1",
        false,
        "The checkout e2e suite failed on the preview.",
        NOW,
    )
    .await;
    assert_eq!(
        f.voyages.lock().unwrap()[0].milestones[0].state,
        MilestoneState::CheckFailed
    );
    assert!(f.told.lock().unwrap()[0].contains("the next one waits"));
}

#[tokio::test]
async fn abandon_undoes_open_work_and_writes_one_summary() {
    let f = Fake::with(three_in_order());
    let msg = common::messages::VoyageAbandonMessage {
        team_id: "acme".into(),
        voyage_id: "v1".into(),
        by: "USER#dana".into(),
        note: String::new(),
        items: vec![common::messages::VoyageAbandonItem {
            item_id: "a".into(),
            key: "ACME-512".into(),
            repo: "acme/web".into(),
            run_id: "run-1".into(),
            pr_number: 846,
        }],
        tickets: vec!["acme/web#212".into()],
        close_tickets: false,
    };
    let summary = abandon(&f, &msg, "Saved addresses at checkout", NOW).await;
    assert_eq!(
        *f.undone.lock().unwrap(),
        [
            "stop run-1",
            "worktree run-1",
            "close https://github.com/acme/web/pull/846",
            "comment acme/web#212"
        ]
    );
    let s = summary.join(" ");
    assert!(
        s.contains("1 open pull request") && s.contains("1 branch"),
        "{s}"
    );
    let e = f.events.lock().unwrap();
    assert_eq!(e.len(), 1);
    assert_eq!(e[0].kind, "abandoned");
}

// ── A voyage item with no ticket: the marker survives every rebuild, and
// the run never reads or counts as an alert fix ─────────────────────────────

fn voyage_run_record() -> std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>
{
    use aws_sdk_dynamodb::types::AttributeValue as A;
    [
        ("team_id", A::S("acme".into())),
        ("run_id", A::S("run-1".into())),
        ("status", A::S("failed".into())),
        ("ticket_source", A::S("alert".into())),
        ("ticket_id", A::S("HELM-7".into())),
        ("title", A::S("Preselect the default address".into())),
        ("repo", A::S("acme/web".into())),
        ("branch", A::S("coderhelm/helm-7-default-address".into())),
        ("sender", A::S("voyage".into())),
        ("installation_id", A::N("42".into())),
        ("run_step", A::N("2".into())),
        (common::voyage_run::FIELD_VOYAGE_ITEM, A::S("v1/i7".into())),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect()
}

#[test]
fn the_voyage_item_survives_every_rebuild_from_the_run_record() {
    let rec = voyage_run_record();
    let want = Some("v1/i7".to_string());
    assert_eq!(
        super::super::run_wake::retry_ticket(&rec)
            .unwrap()
            .voyage_item,
        want,
        "run_wake"
    );
    assert_eq!(
        super::super::stop_judge::restart_message(&rec, Vec::new())
            .unwrap()
            .voyage_item,
        want,
        "stop_judge"
    );
    match super::super::recover::resend_for(&rec) {
        Some(super::super::recover::Resend::Ticket(t)) => {
            assert_eq!(t.voyage_item, want, "recover")
        }
        _ => panic!("recover builds a ticket"),
    }
    assert_eq!(
        super::super::recheck::message_of(&rec)
            .unwrap()
            .0
            .voyage_item,
        want,
        "recheck"
    );
    assert_eq!(
        super::super::release_run::ticket_of_run("acme", "run-1", &rec)
            .unwrap()
            .voyage_item,
        want,
        "release_run"
    );
}

#[test]
fn a_voyage_items_run_is_the_coders_never_an_alert_fix() {
    let rec = voyage_run_record();
    let msg = super::super::run_wake::retry_ticket(&rec).unwrap();
    assert!(common::voyage_run::is_voyage_run(&msg));
    assert_eq!(
        super::super::earned::agent_for_ticket(&msg),
        common::rewards::event::AGENT_CODER
    );
    assert_eq!(
        super::super::no_change::origin_of(&msg),
        super::super::no_change::Origin::Neither
    );
    assert_ne!(
        crate::models::WorkerMessage::Ticket(msg.clone()).usage_feature(),
        common::usage::feature::ALERT
    );
    let mut alert = msg.clone();
    alert.voyage_item = None;
    assert_eq!(
        super::super::no_change::origin_of(&alert),
        super::super::no_change::Origin::Alert
    );
    assert_ne!(
        super::super::earned::agent_for_ticket(&alert),
        common::rewards::event::AGENT_CODER
    );
}

#[tokio::test]
async fn a_run_that_ended_failed_counts_and_the_item_goes_stuck_at_the_limit() {
    let f = Fake::with(three_in_order());
    advance(&f, "acme", &Trigger::Auto, NOW).await;
    {
        let mut vs = f.voyages.lock().unwrap();
        vs[0].items[0].run_id = "run-1".into();
        vs[0].settings.fail_runs = 1;
    }
    f.runs.lock().unwrap().insert(
        "run-1".into(),
        vr::RunRead {
            status: "failed".into(),
            error: "The build broke.".into(),
            ..vr::RunRead::default()
        },
    );
    advance(&f, "acme", &Trigger::Auto, NOW).await;
    assert_eq!(f.item("a").state, ItemState::Stuck);
    assert_eq!(f.item("a").failed_runs, 1);
    assert_eq!(f.item("a").status_line, "The build broke.");
}

#[tokio::test]
async fn a_runs_pull_request_moves_its_item_to_review_then_merged_and_the_next_starts() {
    let f = Fake::with(three_in_order());
    advance(&f, "acme", &Trigger::Auto, NOW).await;
    f.voyages.lock().unwrap()[0].items[0].run_id = "run-1".into();
    let read = |status: &str, outcome: &str| vr::RunRead {
        status: status.into(),
        pr_url: "https://github.com/acme/web/pull/846".into(),
        pr_number: 846,
        pr_outcome: outcome.into(),
        ..vr::RunRead::default()
    };

    // The pull request opened: in review, its lane is free, nothing waits less.
    f.runs
        .lock()
        .unwrap()
        .insert("run-1".into(), read("awaiting_ci", ""));
    let r = advance(&f, "acme", &Trigger::Auto, NOW).await;
    assert!(r.started.is_empty(), "ACME-513 waits for the merge");
    assert_eq!(f.item("a").state, ItemState::InReview);
    assert_eq!(f.item("a").pr_number, 846);
    assert_eq!(f.item("a").pr_url, "https://github.com/acme/web/pull/846");

    // It merged: the item is merged and the next one starts in the same pass.
    f.runs
        .lock()
        .unwrap()
        .insert("run-1".into(), read("merged", "merged"));
    let r = advance(&f, "acme", &Trigger::Auto, NOW).await;
    assert_eq!(f.item("a").state, ItemState::Merged);
    assert_eq!(r.started, ["ACME-513"]);
    let kinds: Vec<String> = f
        .events
        .lock()
        .unwrap()
        .iter()
        .map(|e| e.kind.clone())
        .collect();
    assert_eq!(kinds, ["started", "in_review", "merged", "started"]);

    // A pull request closed without merging makes the item stuck.
    f.voyages.lock().unwrap()[0].items[1].run_id = "run-2".into();
    f.voyages.lock().unwrap()[0].settings.fail_runs = 1;
    f.runs
        .lock()
        .unwrap()
        .insert("run-2".into(), read("completed", "closed"));
    advance(&f, "acme", &Trigger::Auto, NOW).await;
    assert_eq!(f.item("b").state, ItemState::Stuck);
    assert_eq!(
        f.item("b").status_line,
        "Its pull request was closed without merging."
    );
}

#[tokio::test]
async fn an_item_another_pass_took_is_not_started_twice() {
    let f = Fake::with(three_in_order());
    f.taken.lock().unwrap().push("a".into());
    let r = advance(&f, "acme", &Trigger::Auto, NOW).await;
    assert!(
        r.started.is_empty(),
        "the other pass starts it: {:?}",
        r.started
    );
    assert!(f.started_keys().is_empty());
}

#[tokio::test]
async fn a_pass_never_undoes_an_answer_given_while_it_ran() {
    let f = Fake::with(three_in_order());
    *f.accepted_meanwhile.lock().unwrap() = Some("b".into());
    advance(&f, "acme", &Trigger::Auto, NOW).await;
    assert_eq!(f.item("b").status_line, "After ACME-512 to merge");
    assert_eq!(
        f.item("b").accept,
        common::voyage::Accept::Accepted,
        "the held item's line is set on the item as it is now"
    );
}

#[tokio::test]
async fn a_start_that_never_became_a_run_is_said_after_two_hours() {
    let f = Fake::with(three_in_order());
    advance(&f, "acme", &Trigger::Auto, NOW).await;
    assert_eq!(f.item("a").state, ItemState::Running);
    assert_eq!(f.item("a").started_at, iso(NOW));
    // An hour on, it may still begin.
    advance(&f, "acme", &Trigger::Auto, NOW + 3600).await;
    assert_eq!(f.item("a").state, ItemState::Running);
    // Two hours on with no run: stuck, saying why, and the owner is told.
    advance(&f, "acme", &Trigger::Auto, NOW + 2 * 3600 + 60).await;
    let a = f.item("a");
    assert_eq!(a.state, ItemState::Stuck);
    assert_eq!(
        a.status_line,
        "No run began within 2 hours of its start. Start it again, or give it to a person."
    );
    assert!(f
        .told
        .lock()
        .unwrap()
        .iter()
        .any(|t| t.contains("ACME-512 is stuck")));
}

#[tokio::test]
async fn the_sweep_finds_teams_on_every_page_of_the_scan() {
    use aws_sdk_dynamodb::types::AttributeValue;
    // 120 pages (a scan reads 1 MB a page, filtered: many pages can be empty).
    let pages = 120;
    let teams = all_pages(|start| async move {
        let n: usize = start
            .and_then(|k| {
                k.get("n")
                    .and_then(|v| v.as_n().ok())
                    .and_then(|n| n.parse().ok())
            })
            .unwrap_or(0);
        let pks = if n % 40 == 39 {
            vec![format!("TEAM#t{n}")]
        } else {
            vec![]
        };
        let next = (n + 1 < pages).then(|| {
            std::collections::HashMap::from([(
                "n".to_string(),
                AttributeValue::N((n + 1).to_string()),
            )])
        });
        Ok((pks, next))
    })
    .await
    .unwrap();
    assert_eq!(teams, ["TEAM#t119", "TEAM#t39", "TEAM#t79"]);
}
