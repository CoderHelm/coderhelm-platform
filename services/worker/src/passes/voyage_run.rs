//! The voyage auto-advance: start what may start, take due question
//! defaults, run milestone end checks, and say what holds the rest.
//!
//! It runs on the release points that already exist (a pull request
//! merged: where `plan_dependents` releases plan tasks; a deploy or an order
//! rule changed: where `change_wait` reads waiting runs again), on a press
//! ("Start next", "Start", resume, a replan), and on the recovery sweep.
//! Every decision is the pure `common::voyage_run`; this pass reads the
//! facts and carries the decisions out through [`Ports`].
//!
//! Starting an item goes through the existing plan task path, one pull
//! request per item by default: a GitHub-tracked item gets its trigger
//! label from the sync builder's `voyage_sync::github::release_item`
//! ([`Ports::start`]), a Jira item its trigger label, and an item with no
//! ticket yet goes through `plan_execute::continue_tasks`. Where it runs
//! is decided again by the run's own hand-off (`local_run::hand_off`, the
//! same `route::decide`) with the assignee at that moment; the voyage's
//! [`Placement`] is what its lanes show and count.

use async_trait::async_trait;
use common::local_runs::api::policy::LocalRunsPolicy;
use common::order_rules::{ItemState as Known, Rule};
use common::voyage::{
    Decision, DecisionKind, Event, Item, ItemState, Milestone, MilestoneState, Runner, Voyage,
    VoyageState,
};
use common::voyage_run::gates::{self, AfterCheck, EndStep, Failure, PlanGate, PlanShape, PlanYes};
use common::voyage_run::replan::{self, Effect, Undo};
use common::voyage_run::{self as vr, Advance, Hold, Person, Placement, Team, Trigger};
use tracing::{info, warn};

/// What the team looks like now, for one advance.
#[derive(Debug, Clone, Default)]
pub(crate) struct TeamFacts {
    pub cloud_free: u32,
    pub tokens_refused: Option<String>,
    pub default_budget: u64,
    pub policy: Option<LocalRunsPolicy>,
    pub kill_switch: bool,
    pub people: Vec<Person>,
    pub busy_files: Vec<(String, Vec<String>)>,
    pub conflicts: Vec<(String, String)>,
    pub rules: Vec<Rule>,
    /// What is known about tickets (merged, on staging, in production).
    pub known: std::collections::HashMap<String, Known>,
}

/// What the advance reads and does. The live one is backed by the voyage
/// store, the order store, the local-runs tables and the plan task path.
#[async_trait]
pub(crate) trait Ports: Send + Sync {
    /// The team's voyages that may move: running, paused, over budget.
    async fn voyages(&self, team: &str) -> Vec<Voyage>;
    async fn facts(&self, team: &str) -> TeamFacts;
    async fn save_item(&self, team: &str, voyage_id: &str, item: &Item) -> Result<(), String>;
    /// Sets only an item's state and status line, on the item as it is now
    /// (never a copy read earlier, which would undo a person's change made
    /// in between, such as an accept), and only while it hasn't started.
    async fn set_waiting(
        &self,
        team: &str,
        voyage_id: &str,
        item_id: &str,
        state: ItemState,
        line: &str,
    ) -> Result<(), String>;
    /// Takes the item for one start: it is still waiting or ready in the
    /// store, and is marked running now. `false` when another pass (the
    /// sweep, a second press) took it first.
    async fn claim_start(&self, team: &str, voyage_id: &str, item_id: &str, at: &str) -> bool;
    async fn save_milestone(
        &self,
        team: &str,
        voyage_id: &str,
        m: &Milestone,
    ) -> Result<(), String>;
    async fn save_state(
        &self,
        team: &str,
        voyage_id: &str,
        state: VoyageState,
    ) -> Result<(), String>;
    async fn answer(
        &self,
        team: &str,
        voyage_id: &str,
        qid: &str,
        option: &str,
    ) -> Result<(), String>;
    async fn log(&self, team: &str, voyage_id: &str, d: Decision);
    async fn event(&self, team: &str, voyage_id: &str, e: Event);
    /// Start the item's run through the plan task path. Returns the run's
    /// status line ("Planning").
    async fn start(
        &self,
        team: &str,
        v: &Voyage,
        it: &Item,
        p: &Placement,
    ) -> Result<String, String>;
    /// Run a milestone's end check: e2e on the preview (`e2e.rs`,
    /// `preview.rs`), the requests suite on staging, or a person's look (a
    /// needs-you card).
    async fn end_check(&self, team: &str, v: &Voyage, m: &Milestone) -> Result<(), String>;
    /// Tell a person (the owner, by default): For you, and email or Slack
    /// for the moments that warrant it.
    async fn tell(&self, team: &str, v: &Voyage, who: &str, text: &str);
    /// The yeses on this voyage's plans.
    async fn yeses(&self, team: &str, voyage_id: &str) -> Vec<PlanYes>;
    /// Put an approval card (`agent_policy::approvals`) for a plan; its id.
    async fn ask_approval(
        &self,
        team: &str,
        v: &Voyage,
        it: &Item,
        text: &str,
        shape: &PlanShape,
    ) -> Result<String, String>;
    /// Carry out the other effects of a press (fix rounds, moves to the
    /// cloud, splits, rules dropped).
    async fn effect(&self, team: &str, v: &Voyage, e: &Effect) -> Result<(), String>;
    /// Abandon: stop a run at its next checkpoint.
    /// A run's status and why it ended, from its record: `(status, error)`.
    async fn read_run_state(&self, team: &str, run_id: &str) -> vr::RunRead;
    async fn stop_run(&self, team: &str, run_id: &str);
    /// Abandon: close a pull request with a comment and delete its branch;
    /// whether the branch went.
    async fn close_pr(&self, team: &str, pr_url: &str, comment: &str) -> bool;
    /// Abandon: tell the runner holding a run to drop its working copy.
    async fn drop_worktree(&self, team: &str, run_id: &str);
    async fn comment_ticket(&self, team: &str, key: &str, comment: &str);
}

fn iso(now: i64) -> String {
    chrono::DateTime::from_timestamp(now, 0)
        .unwrap_or_default()
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn ev(
    kind: &str,
    title: &str,
    detail: &str,
    item: &Item,
    runner: Option<Runner>,
    at: &str,
) -> Event {
    Event {
        at: at.to_string(),
        kind: kind.into(),
        title: title.to_string(),
        detail: detail.to_string(),
        runner,
        item_id: item.id.clone(),
    }
}

fn coderhelm_decision(
    kind: DecisionKind,
    text: String,
    affects: Vec<String>,
    at: &str,
) -> Decision {
    Decision {
        id: format!(
            "{at}-{}",
            affects.first().map(String::as_str).unwrap_or("voyage")
        ),
        kind,
        text,
        by: "coderhelm".into(),
        by_name: "CoderHelm".into(),
        approved_by: String::new(),
        at: at.to_string(),
        affects,
    }
}

/// The lane label of a placement.
pub(crate) fn runner_of(p: &Placement, people: &[Person]) -> Runner {
    match p {
        Placement::Cloud { .. } => Runner {
            kind: "cloud".into(),
            label: "CoderHelm cloud".into(),
            user: String::new(),
            presence: String::new(),
        },
        Placement::Chosen { label, .. } => Runner {
            kind: "machine".into(),
            label: label.clone(),
            user: String::new(),
            presence: String::new(),
        },
        Placement::Machine { user_id, .. } | Placement::WaitForMachine { user_id, .. } => Runner {
            kind: "machine".into(),
            label: p.label(people),
            user: user_id.clone(),
            presence: if matches!(p, Placement::Machine { .. }) {
                "online".into()
            } else {
                "asleep".into()
            },
        },
    }
}

/// What one advance did.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Report {
    pub started: Vec<String>,
    pub defaults: u32,
    pub checks: u32,
    pub done: Vec<String>,
    pub over_budget: Vec<String>,
}

/// The state a held item shows: waiting on order, or ready for a lane.
fn held_state(h: &Hold) -> ItemState {
    match h {
        Hold::Order(_) | Hold::Milestone(_) | Hold::Approval => ItemState::Waiting,
        Hold::Question(_) => ItemState::NeedsAnswer,
        Hold::Person => ItemState::NotStarted,
        // Read again on each pass: it starts once Jira says it's free.
        Hold::InTracker(_) => ItemState::Waiting,
        _ => ItemState::Ready,
    }
}

/// `WorkerMessage::VoyageAbandon`.
pub async fn on_abandon(state: &crate::WorkerState, msg: common::messages::VoyageAbandonMessage) {
    let ports = super::voyage_run_live::Live::new(state);
    let title = common::voyage_store::load_head(&ports.store, &msg.team_id, &msg.voyage_id)
        .await
        .ok()
        .flatten()
        .map(|(v, _)| v.title)
        .unwrap_or_default();
    let summary = abandon(&ports, &msg, &title, chrono::Utc::now().timestamp()).await;
    info!(team = %msg.team_id, voyage = %msg.voyage_id, summary = ?summary, "Voyage abandoned");
}

/// `WorkerMessage::VoyageAdvance`: the trigger, then one advance with the
/// live ports (the voyage store, the order store, the local-runs tables).
pub async fn on_message(state: &crate::WorkerState, msg: common::messages::VoyageAdvanceMessage) {
    let trigger = trigger_of(&msg);
    let now = chrono::Utc::now().timestamp();
    let ports = super::voyage_run_live::Live::new(state);
    // The gateway asks for a read of the team's Jira epics (the first look
    // at Voyages, or the setting just turned on).
    if msg.trigger == "discover_epics" {
        super::voyage_epic_sync::discover_team(state, &msg.team_id, true).await;
        return;
    }
    // A revert of a voyage item's merged pull request merged.
    if msg.trigger == "reverted" {
        if let Some((repo, n)) = msg
            .item_id
            .strip_prefix("pr:")
            .and_then(|r| r.rsplit_once('#'))
        {
            let n: u64 = n.parse().unwrap_or(0);
            for v in ports.voyages(&msg.team_id).await {
                if let Some(it) = v
                    .items
                    .iter()
                    .find(|i| i.pr_number == n && n > 0 && i.repo.eq_ignore_ascii_case(repo))
                {
                    reverted(&ports, &msg.team_id, &v.id, &it.id, now).await;
                }
            }
        }
    }
    if !msg.effects.is_empty() {
        if let Some(v) = ports
            .voyages(&msg.team_id)
            .await
            .into_iter()
            .find(|v| v.id == msg.voyage_id)
        {
            for e in &msg.effects {
                match e {
                    Effect::EndChecked {
                        milestone_id,
                        passed,
                        note,
                    } => {
                        end_checked(
                            &ports,
                            &msg.team_id,
                            &v.id,
                            milestone_id,
                            *passed,
                            note,
                            now,
                        )
                        .await;
                        continue;
                    }
                    Effect::RerunCheck { milestone_id } => {
                        if let Some(mut m) =
                            v.milestones.iter().find(|m| &m.id == milestone_id).cloned()
                        {
                            m.state = MilestoneState::Running;
                            m.end_check.status = "not_run".into();
                            let _ = ports.save_milestone(&msg.team_id, &v.id, &m).await;
                        }
                        continue;
                    }
                    _ => {}
                }
                if let Err(err) = ports.effect(&msg.team_id, &v, e).await {
                    warn!(team = %msg.team_id, effect = ?e, error = %err, "Voyage effect not carried out");
                }
            }
        }
    }
    let r = advance(&ports, &msg.team_id, &trigger, now).await;
    // A voyage synced with a Jira epic: its tickets move with the runs.
    if !msg.voyage_id.is_empty() {
        super::voyage_epic_sync::push(state, &msg.team_id, &msg.voyage_id).await;
    }
    for v in r.done.iter().filter(|v| **v != msg.voyage_id) {
        super::voyage_epic_sync::push(state, &msg.team_id, v).await;
    }
    if !r.started.is_empty() || !r.done.is_empty() || !r.over_budget.is_empty() {
        info!(team = %msg.team_id, started = ?r.started, done = ?r.done, over_budget = ?r.over_budget, "Voyages advanced");
    }
}

/// The recovery sweep: every team with a running voyage moves on (a deploy
/// or a rule change that no event reported, a question default due).
pub async fn sweep(state: &crate::WorkerState) {
    let teams = match teams_with_voyages(state).await {
        Ok(t) => t,
        Err(e) => {
            warn!(error = %e, "Voyage sweep: teams not read");
            return;
        }
    };
    let now = chrono::Utc::now().timestamp();
    let ports = super::voyage_run_live::Live::new(state);
    for team in &teams {
        advance(&ports, team, &Trigger::Auto, now).await;
        // Voyages synced with a Jira epic: what no webhook brought, and the
        // moves the tickets owe.
        super::voyage_epic_sync::sweep_team(state, team).await;
    }
    // Teams with Jira: their open epics brought into Voyages, and the
    // voyages not started yet that follow an epic.
    match super::voyage_epic_sync::teams_with_jira(state).await {
        Ok(jira_teams) => {
            for team in jira_teams {
                super::voyage_epic_sync::discover_team(state, &team, false).await;
                if !teams.contains(&team) {
                    super::voyage_epic_sync::sweep_team(state, &team).await;
                }
            }
        }
        Err(e) => warn!(error = %e, "Voyage sweep: Jira teams not read"),
    }
}

/// Teams with a voyage running, paused or over budget: a scan of the plans
/// table's voyage rows (`kind = voyage`).
type ScanKey = std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>;

/// Every page of a scan, however many there are: `page` reads one page from
/// a start key and gives its team keys and the next start key. It stops at
/// the last page, or if a page hands back the key it was given.
pub(crate) async fn all_pages<F, Fut>(mut page: F) -> Result<Vec<String>, String>
where
    F: FnMut(Option<ScanKey>) -> Fut,
    Fut: std::future::Future<Output = Result<(Vec<String>, Option<ScanKey>), String>>,
{
    let mut out = std::collections::BTreeSet::new();
    let mut start: Option<ScanKey> = None;
    loop {
        let (pks, next) = page(start.clone()).await?;
        out.extend(pks);
        match next {
            Some(k) if !k.is_empty() && Some(&k) != start.as_ref() => start = Some(k),
            _ => break,
        }
    }
    Ok(out.into_iter().collect())
}

async fn teams_with_voyages(state: &crate::WorkerState) -> Result<Vec<String>, String> {
    use aws_sdk_dynamodb::types::AttributeValue;
    all_pages(|start| async move {
        let r = state
            .dynamo
            .scan()
            .table_name(&state.config.plans_table_name)
            .filter_expression("#kind = :k AND voyage_state IN (:r, :p, :o)")
            .expression_attribute_names("#kind", "kind")
            .expression_attribute_values(":k", AttributeValue::S(common::voyage::KIND.into()))
            .expression_attribute_values(":r", AttributeValue::S("running".into()))
            .expression_attribute_values(":p", AttributeValue::S("paused".into()))
            .expression_attribute_values(":o", AttributeValue::S("over_budget".into()))
            .projection_expression("pk")
            .set_exclusive_start_key(start)
            .send()
            .await
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
        let pks = r
            .items()
            .iter()
            .filter_map(|i| i.get("pk").and_then(|v| v.as_s().ok()).cloned())
            .collect();
        Ok((pks, r.last_evaluated_key().cloned()))
    })
    .await
}

pub(crate) fn trigger_of(m: &common::messages::VoyageAdvanceMessage) -> Trigger {
    match (
        m.trigger.as_str(),
        m.voyage_id.is_empty(),
        m.item_id.is_empty(),
    ) {
        ("start", false, false) => Trigger::Start {
            voyage_id: m.voyage_id.clone(),
            item_id: m.item_id.clone(),
        },
        ("start_next", false, _) => Trigger::StartNext {
            voyage_id: m.voyage_id.clone(),
        },
        _ => Trigger::Auto,
    }
}

/// One advance for a team.
pub(crate) async fn advance(p: &dyn Ports, team: &str, trigger: &Trigger, now: i64) -> Report {
    let at = iso(now);
    let mut report = Report::default();
    let mut voyages = p.voyages(team).await;

    for v in voyages.iter_mut() {
        if !matches!(
            v.state,
            VoyageState::Running | VoyageState::Paused | VoyageState::OverBudget
        ) {
            continue;
        }
        // Questions whose stated default is due: taken and logged.
        for (qid, opt) in gates::due_defaults(v, &at) {
            if p.answer(team, &v.id, &qid, &opt).await.is_ok() {
                let text = gates::default_text(v, &qid);
                if let Some(q) = v.questions.iter_mut().find(|q| q.id == qid) {
                    q.answer = Some(opt.clone());
                    q.answered_by = "CoderHelm (the stated default)".into();
                }
                let affects = v
                    .questions
                    .iter()
                    .find(|q| q.id == qid)
                    .map(|q| q.affects.clone())
                    .unwrap_or_default();
                p.log(
                    team,
                    &v.id,
                    coderhelm_decision(DecisionKind::Answer, text, affects, &at),
                )
                .await;
                report.defaults += 1;
            }
        }
        // Milestones whose items all finished: their end check.
        for i in 0..v.milestones.len() {
            let step = gates::end_step(v, &v.milestones[i]);
            let m = &mut v.milestones[i];
            match step {
                EndStep::Nothing => {}
                EndStep::Done => {
                    m.state = MilestoneState::Checked;
                    m.done_at = at.clone();
                    let _ = p.save_milestone(team, &v.id, m).await;
                }
                EndStep::RunCheck(_) => {
                    m.state = MilestoneState::Checking;
                    m.end_check.status = "running".into();
                    m.end_check.at = at.clone();
                    let m = m.clone();
                    let _ = p.save_milestone(team, &v.id, &m).await;
                    if let Err(e) = p.end_check(team, v, &m).await {
                        warn!(team, voyage = %v.id, error = %e, "Milestone end check did not start");
                    }
                    report.checks += 1;
                }
            }
        }
        if gates::voyage_done(v) && v.state == VoyageState::Running {
            v.state = VoyageState::Done;
            let _ = p.save_state(team, &v.id, VoyageState::Done).await;
            report.done.push(v.id.clone());
        }
    }

    // Started, but no run ever began (the hand-off went nowhere): a person
    // is told why instead of the item showing Running for ever.
    let stalled: Vec<(String, Item, String)> = voyages
        .iter()
        .flat_map(|v| {
            v.items.iter().filter_map(move |i| {
                vr::start_stalled(i, now).map(|w| (v.id.clone(), i.clone(), w))
            })
        })
        .collect();
    for (vid, it, why) in stalled {
        let mut s = it.clone();
        s.state = ItemState::Stuck;
        s.status_line = why.clone();
        let _ = p.save_item(team, &vid, &s).await;
        p.event(
            team,
            &vid,
            ev(
                "stuck",
                &format!("{} never started", it.key),
                &why,
                &s,
                None,
                &at,
            ),
        )
        .await;
        if let Some(v) = voyages.iter_mut().find(|v| v.id == vid) {
            if let Some(x) = v.items.iter_mut().find(|i| i.id == it.id) {
                *x = s;
            }
            let v = v.clone();
            p.tell(team, &v, &v.owner, &format!("{} is stuck: {why}", it.key))
                .await;
        }
    }

    // What each run's record says now: its pull request opened (in
    // review), merged, or closed; or the run failed, after its own retries
    // and fix rounds (counted against the voyage's limits, stuck at
    // `fail_runs`). Merged items free their lane and release what waits on
    // them in this same pass.
    let watched: Vec<(String, String, String)> = voyages
        .iter()
        .flat_map(|v| {
            v.items
                .iter()
                .filter(|i| {
                    matches!(i.state, ItemState::Running | ItemState::InReview)
                        && !i.run_id.is_empty()
                })
                .map(move |i| (v.id.clone(), i.id.clone(), i.run_id.clone()))
        })
        .collect();
    for (vid, iid, run) in watched {
        let read = p.read_run_state(team, &run).await;
        let Some(it) = voyages
            .iter()
            .find(|v| v.id == vid)
            .and_then(|v| v.items.iter().find(|i| i.id == iid))
            .cloned()
        else {
            continue;
        };
        let Some(m) = vr::run_move(&it, &read) else {
            continue;
        };
        let what = match m {
            vr::RunMove::Failed(what) => Some(what),
            vr::RunMove::Closed => Some("Its pull request was closed without merging.".to_string()),
            m @ (vr::RunMove::InReview { .. } | vr::RunMove::Merged { .. }) => {
                let (merged, url, number) = match m {
                    vr::RunMove::Merged { url, number } => (true, url, number),
                    vr::RunMove::InReview { url, number } => (false, url, number),
                    _ => unreachable!("matched above"),
                };
                let mut now_it = it.clone();
                now_it.pr_url = url;
                now_it.pr_number = number;
                now_it.status_line = String::new();
                now_it.state = if merged {
                    ItemState::Merged
                } else {
                    ItemState::InReview
                };
                let _ = p.save_item(team, &vid, &now_it).await;
                let (kind, title) = if merged {
                    ("merged", format!("{} merged", it.key))
                } else {
                    ("in_review", format!("{} is in review", it.key))
                };
                p.event(
                    team,
                    &vid,
                    ev(
                        kind,
                        &title,
                        &now_it.pr_url,
                        &now_it,
                        now_it.runner.clone(),
                        &at,
                    ),
                )
                .await;
                if let Some(x) = voyages
                    .iter_mut()
                    .find(|v| v.id == vid)
                    .and_then(|v| v.items.iter_mut().find(|i| i.id == iid))
                {
                    *x = now_it;
                }
                None
            }
        };
        if let Some(what) = what {
            failed(p, team, &vid, &iid, Failure::Run, &what, now).await;
            if let Some(x) = voyages
                .iter_mut()
                .find(|v| v.id == vid)
                .and_then(|v| v.items.iter_mut().find(|i| i.id == iid))
            {
                // Not started again in this pass; the next advance reads it.
                x.state = ItemState::Stuck;
            }
        }
    }
    let facts = p.facts(team).await;
    let known = facts.known.clone();
    let state_of = move |k: &str| known.get(k).cloned().unwrap_or_else(|| vr::unknown(k));
    let t = Team {
        cloud_free: facts.cloud_free,
        tokens_refused: facts.tokens_refused.clone(),
        default_budget: facts.default_budget,
        local: facts.policy.as_ref(),
        kill_switch: facts.kill_switch,
        people: &facts.people,
        busy_files: &facts.busy_files,
        conflicts: &facts.conflicts,
        rules: &facts.rules,
        state_of: &state_of,
        now,
    };
    let refs: Vec<&Voyage> = voyages.iter().collect();
    let Advance {
        starts,
        held,
        budget_reached,
    } = vr::next_to_start(&refs, &t, trigger);

    for id in &budget_reached {
        let Some(v) = voyages.iter_mut().find(|v| &v.id == id) else {
            continue;
        };
        let (used, cap) = vr::budget(v, facts.default_budget);
        let a = replan::budget_reached(v, used, cap);
        let _ = p.save_state(team, id, v.state).await;
        for e in &a.effects {
            if let Effect::TellOwner { text } = e {
                p.tell(team, v, &v.owner.clone(), text).await;
            }
        }
        report.over_budget.push(id.clone());
    }

    for s in &starts {
        let Some(v) = voyages.iter().find(|v| v.id == s.voyage_id) else {
            continue;
        };
        let Some(it) = v.items.iter().find(|i| i.id == s.item_id) else {
            continue;
        };
        // One start per item: a sweep and a press at once both pick it.
        if !p.claim_start(team, &v.id, &it.id, &at).await {
            info!(team, voyage = %v.id, item = %it.key, "Voyage item already taken by another pass");
            continue;
        }
        match p.start(team, v, it, &s.placement).await {
            Ok(line) => {
                let mut it = it.clone();
                let runner = runner_of(&s.placement, &facts.people);
                it.state = ItemState::Running;
                it.status_line = line;
                it.started_at = at.clone();
                it.run_id = String::new();
                it.runner = Some(runner.clone());
                if let Err(e) = p.save_item(team, &v.id, &it).await {
                    warn!(team, item = %it.id, error = %e, "Started item not saved");
                }
                let title = format!("{} started", it.key);
                p.event(
                    team,
                    &v.id,
                    ev("started", &title, &it.title, &it, Some(runner), &at),
                )
                .await;
                info!(team, voyage = %v.id, item = %it.key, on = ?s.placement, "Voyage item started");
                report.started.push(it.key.clone());
            }
            Err(e) => {
                warn!(team, item = %it.key, error = %e, "Voyage item did not start");
                // Free the claim, saying why, so the next pass can try again.
                let _ = p
                    .set_waiting(team, &v.id, &it.id, it.state, &format!("Didn't start: {e}"))
                    .await;
            }
        }
    }

    // What the others wait on, for the lanes and the item rows.
    for h in &held {
        let Some(v) = voyages.iter().find(|v| v.id == h.voyage_id) else {
            continue;
        };
        let Some(it) = v.items.iter().find(|i| i.id == h.item_id) else {
            continue;
        };
        let (state, line) = (held_state(&h.hold), h.hold.words());
        if state != it.state || line != it.status_line {
            let _ = p.set_waiting(team, &v.id, &it.id, state, &line).await;
        }
    }
    report
}

/// A run of a voyage item wrote its plan: code on, or wait for a yes. No
/// timer ever approves it.
pub(crate) async fn plan_written(
    p: &dyn Ports,
    team: &str,
    voyage_id: &str,
    item_id: &str,
    shape: &PlanShape,
    force: bool,
) -> PlanGate {
    let Some(v) = p
        .voyages(team)
        .await
        .into_iter()
        .find(|v| v.id == voyage_id)
    else {
        return PlanGate::Go { covered_by: None };
    };
    let Some(it) = v.items.iter().find(|i| i.id == item_id) else {
        return PlanGate::Go { covered_by: None };
    };
    let yeses = p.yeses(team, voyage_id).await;
    let gate = match gates::plan_gate(&v, it, shape, &yeses) {
        // A new approach always waits for a yes, as does a plan nobody saw.
        PlanGate::Go { .. } if force => PlanGate::Ask {
            covers: Vec::new(),
            covers_text: "A new plan: your yes covers this item only.".into(),
            drift: Vec::new(),
        },
        g => g,
    };
    if let PlanGate::Ask { covers_text, .. } = &gate {
        let mut it = it.clone();
        it.state = ItemState::AwaitingApproval;
        it.status_line = "Its plan waits for a yes".into();
        let _ = p.save_item(team, voyage_id, &it).await;
        match p.ask_approval(team, &v, &it, covers_text, shape).await {
            Ok(_) => {
                let text = format!("The plan for {} waits for your yes. {covers_text}", it.key);
                p.tell(team, &v, &v.owner, &text).await;
            }
            Err(e) => warn!(team, item = %it.key, error = %e, "Approval card not made"),
        }
    }
    gate
}

/// A check or a run of the item failed after the run's own retries.
pub(crate) async fn failed(
    p: &dyn Ports,
    team: &str,
    voyage_id: &str,
    item_id: &str,
    f: Failure,
    what: &str,
    now: i64,
) -> Option<String> {
    let v = p
        .voyages(team)
        .await
        .into_iter()
        .find(|v| v.id == voyage_id)?;
    let mut it = v.items.iter().find(|i| i.id == item_id)?.clone();
    let why = gates::record_failure(&v.settings, &mut it, f);
    if why.is_some() {
        it.status_line = what.to_string();
    }
    let _ = p.save_item(team, voyage_id, &it).await;
    if let Some(w) = &why {
        let at = iso(now);
        p.event(
            team,
            voyage_id,
            ev(
                "stuck",
                &format!("{} marked stuck", it.key),
                w,
                &it,
                it.runner.clone(),
                &at,
            ),
        )
        .await;
        // Immediate only when it holds up the longest chain.
        let chains = vr::chains(&v);
        let longest = chains.values().copied().max().unwrap_or(1);
        if chains.get(&it.id).copied().unwrap_or(1) >= longest {
            p.tell(team, &v, &v.owner, &format!("{} is stuck: {w}", it.key))
                .await;
        }
    }
    why
}

/// A merged item's change was reverted.
pub(crate) async fn reverted(
    p: &dyn Ports,
    team: &str,
    voyage_id: &str,
    item_id: &str,
    now: i64,
) -> Vec<String> {
    let Some(mut v) = p
        .voyages(team)
        .await
        .into_iter()
        .find(|v| v.id == voyage_id)
    else {
        return Vec::new();
    };
    let flagged = gates::reverted(&mut v, item_id);
    let at = iso(now);
    if let Some(it) = v.items.iter().find(|i| i.id == item_id).cloned() {
        let _ = p.save_item(team, voyage_id, &it).await;
        let keys: Vec<String> = v
            .items
            .iter()
            .filter(|i| flagged.contains(&i.id))
            .map(|i| i.key.clone())
            .collect();
        let detail = if keys.is_empty() {
            String::new()
        } else {
            format!(
                "Already merged and built on it: {}. Take a look.",
                keys.join(", ")
            )
        };
        p.event(
            team,
            voyage_id,
            ev(
                "reverted",
                &format!("{} was reverted", it.key),
                &detail,
                &it,
                None,
                &at,
            ),
        )
        .await;
        if !keys.is_empty() {
            p.tell(
                team,
                &v,
                &v.owner,
                &format!("{} was reverted. {detail}", it.key),
            )
            .await;
        }
    }
    flagged
}

/// A milestone's end check finished.
pub(crate) async fn end_checked(
    p: &dyn Ports,
    team: &str,
    voyage_id: &str,
    milestone_id: &str,
    passed: bool,
    detail: &str,
    now: i64,
) {
    let Some(v) = p
        .voyages(team)
        .await
        .into_iter()
        .find(|v| v.id == voyage_id)
    else {
        return;
    };
    let Some(mut m) = v.milestones.iter().find(|m| m.id == milestone_id).cloned() else {
        return;
    };
    let at = iso(now);
    m.end_check.status = if passed { "passed" } else { "failed" }.into();
    m.end_check.at = at.clone();
    let after = gates::after_check(&v.settings, passed);
    m.state = match after {
        AfterCheck::Passed => MilestoneState::Checked,
        _ => MilestoneState::CheckFailed,
    };
    if passed {
        m.done_at = at.clone();
    }
    let _ = p.save_milestone(team, voyage_id, &m).await;
    let kind = if passed {
        "milestone_checked"
    } else {
        "milestone_failed"
    };
    p.event(
        team,
        voyage_id,
        Event {
            at: at.clone(),
            kind: kind.into(),
            title: format!("Milestone {}: {}", m.n, m.title),
            detail: detail.to_string(),
            runner: None,
            item_id: String::new(),
        },
    )
    .await;
    match after {
        AfterCheck::Passed => {
            advance(p, team, &Trigger::Auto, now).await;
        }
        AfterCheck::FailedReplan => {
            p.tell(
                team,
                &v,
                &v.owner,
                &format!(
                    "Milestone {} failed its end check, so the next one waits. {detail} Open the replan to choose what to do.",
                    m.n
                ),
            )
            .await;
        }
        AfterCheck::FailedGoOn => {
            p.tell(
                team,
                &v,
                &v.owner,
                &format!("Milestone {} failed its end check. {detail}", m.n),
            )
            .await;
            advance(p, team, &Trigger::Auto, now).await;
        }
    }
}

/// Abandon a voyage (`WorkerMessage::VoyageAbandon`): the gateway already
/// set the states, removed the order rules and logged the decision. Here:
/// stop the running items at their next checkpoint, close their open pull
/// requests with a comment and delete their branches, tell local runners to
/// drop their working copies, and comment on the tickets (left open).
/// Merged code stays. Returns the summary, also kept as one event.
pub(crate) async fn abandon(
    p: &dyn Ports,
    msg: &common::messages::VoyageAbandonMessage,
    title: &str,
    now: i64,
) -> Vec<String> {
    let team = msg.team_id.as_str();
    let mut branches = 0usize;
    let comment = format!(
        "The project \"{title}\" was stopped in CoderHelm, so this work stops here. Nothing that already merged changes."
    );
    for it in &msg.items {
        if !it.run_id.is_empty() {
            p.stop_run(team, &it.run_id).await;
            p.drop_worktree(team, &it.run_id).await;
        }
        if it.pr_number > 0 && !it.repo.is_empty() {
            let url = format!("https://github.com/{}/pull/{}", it.repo, it.pr_number);
            if p.close_pr(team, &url, &comment).await {
                branches += 1;
            }
        }
    }
    for k in &msg.tickets {
        p.comment_ticket(team, k, &comment).await;
    }
    let u = Undo {
        stop_runs: msg
            .items
            .iter()
            .filter(|i| !i.run_id.is_empty())
            .map(|i| i.run_id.clone())
            .collect(),
        close_prs: msg
            .items
            .iter()
            .filter(|i| i.pr_number > 0)
            .map(|i| (i.item_id.clone(), i.pr_number.to_string()))
            .collect(),
        drop_worktrees: Vec::new(),
        comment_tickets: msg.tickets.clone(),
        kept_merged: Vec::new(),
    };
    let mut summary = replan::undo_summary(&u, 0, branches);
    summary.retain(|l| !l.starts_with("Removed "));
    p.event(
        team,
        &msg.voyage_id,
        Event {
            at: iso(now),
            kind: "abandoned".into(),
            title: "Voyage abandoned".into(),
            detail: summary.join(" "),
            runner: None,
            item_id: String::new(),
        },
    )
    .await;
    summary
}

#[cfg(test)]
#[path = "voyage_run_tests.rs"]
mod tests;
