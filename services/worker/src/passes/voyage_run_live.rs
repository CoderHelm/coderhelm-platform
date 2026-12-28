//! The live [`Ports`] of the voyage auto-advance: the voyage store on the
//! plans table, the order store, the local-runs tables, the plan task path
//! and GitHub.

use std::collections::{BTreeSet, HashMap};

use async_trait::async_trait;
use aws_sdk_dynamodb::types::AttributeValue;
use common::order_rules::{ItemState as Known, RuleStore, Tri};
use common::voyage::{Decision, Event, Item, ItemState, Milestone, Voyage, VoyageState};
use common::voyage_run::gates::PlanYes;
use common::voyage_run::replan::Effect;
use common::voyage_run::{rows, Person, Placement};
use common::voyage_store::{self as store, DynamoVoyages, VoyageStore};
use tracing::{info, warn};

use super::voyage_run::{Ports, TeamFacts};
use crate::WorkerState;

/// Cloud runs one team's voyages hold at once when the team set no other.
pub(crate) const CLOUD_SLOTS: u32 = 5;

pub(crate) struct Live<'a> {
    pub state: &'a WorkerState,
    pub store: DynamoVoyages,
}

impl<'a> Live<'a> {
    pub(crate) fn new(state: &'a WorkerState) -> Self {
        Live {
            state,
            store: DynamoVoyages {
                dynamo: state.dynamo.clone(),
                plans_table: state.config.plans_table_name.clone(),
                settings_table: state.config.settings_table_name.clone(),
                jira_config_table: state.config.jira_config_table_name.clone(),
            },
        }
    }

    /// Another round of the item's run, from its record as Retry builds it,
    /// with the direction to follow: `keep_plan` takes up the last plan and
    /// branch (a fix), otherwise it plans afresh (a new approach). Fix
    /// rounds are mechanical, so they stay in the cloud.
    async fn round_again(
        &self,
        team: &str,
        v: &Voyage,
        item_id: &str,
        direction: &str,
        // A person's own note, not what CoderHelm tells the round itself.
        theirs: bool,
        keep_plan: bool,
    ) -> Result<(), String> {
        let it = v
            .items
            .iter()
            .find(|i| i.id == item_id)
            .ok_or("no such item")?;
        if it.run_id.is_empty() {
            return Err(format!("{} has no run to go on from", it.key));
        }
        let rec = self
            .state
            .dynamo
            .get_item()
            .table_name(&self.state.config.runs_table_name)
            .key("team_id", AttributeValue::S(team.into()))
            .key("run_id", AttributeValue::S(it.run_id.clone()))
            .send()
            .await
            .map_err(|e| e.to_string())?
            .item
            .ok_or("the item's run is gone")?;
        let mut msg =
            super::run_wake::retry_ticket(&rec).ok_or("the run can't be started again")?;
        msg.new_run_id = Some(ulid::Ulid::new().to_string());
        msg.continuation_run_id = None;
        msg.person_direction = Some(direction.to_string());
        msg.requester = Some(common::requester::Requester::coderhelm(
            common::requester::VOYAGE,
        ));
        // The run's planner reads it, or its coder beside the plan.
        use common::steer::{Message, Route, Source};
        let (who, name) = match theirs {
            true => self.pressed(team, &v.id, item_id).await,
            false => Default::default(),
        };
        let source = if theirs { Source::Voyage } else { Source::Own };
        let word = Message::new(&who, &name, source, direction, Route::Carried);
        msg.words.push(word);
        if !keep_plan {
            msg.resume_from = None;
            let at = chrono::Utc::now().to_rfc3339();
            let told = common::ticket_comments::told("voyage-direction", "", direction, &at);
            msg.answers.push(told);
        }
        if keep_plan {
            msg.route_override = Some("cloud".into());
        }
        self.send(crate::models::WorkerMessage::Ticket(msg)).await
    }

    /// Who last decided something about the item, which a press writes down
    /// before its round starts: their id and name. Nobody when that was
    /// CoderHelm.
    async fn pressed(&self, team: &str, voyage_id: &str, item_id: &str) -> (String, String) {
        let made = store::decisions(&self.store, team, voyage_id, None, 20).await;
        let made = made.unwrap_or_else(|e| {
            warn!(voyage = voyage_id, error = %e, "Who pressed isn't known");
            Vec::new()
        });
        let of_item = |d: &common::voyage::Decision| d.affects.iter().any(|a| a == item_id);
        let last = made.into_iter().find(of_item);
        last.filter(|d| d.by != "coderhelm")
            .map(|d| (d.by, d.by_name))
            .unwrap_or_default()
    }

    fn rules(&self) -> common::order_rules::DynamoRules {
        common::order_rules::DynamoRules {
            dynamo: self.state.dynamo.clone(),
            settings_table: self.state.config.settings_table_name.clone(),
        }
    }

    async fn github(&self, team: &str) -> Option<crate::clients::github::GitHubClient> {
        let install = super::plan_execute::get_install_id(self.state, team)
            .await
            .ok()??;
        crate::clients::github::GitHubClient::new(
            &self.state.secrets.github_app_id,
            &self.state.secrets.github_private_key,
            install,
            &self.state.http,
        )
        .ok()
    }

    async fn send(&self, msg: crate::models::WorkerMessage) -> Result<(), String> {
        let body = serde_json::to_string(&msg).map_err(|e| e.to_string())?;
        self.state
            .sqs
            .send_message()
            .queue_url(&self.state.config.ticket_queue_url)
            .message_body(body)
            .send()
            .await
            .map(|_| ())
            .map_err(|e| aws_sdk_sqs::error::DisplayErrorContext(&e).to_string())
    }

    /// The team's members, for the assignee read at start time.
    async fn members(&self, team: &str) -> Vec<(String, String, String, String)> {
        let mut out = Vec::new();
        let mut start = None;
        for _ in 0..20 {
            let Ok(r) = self
                .state
                .dynamo
                .query()
                .table_name(&self.state.config.users_table_name)
                .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
                .expression_attribute_values(":pk", AttributeValue::S(team.into()))
                .expression_attribute_values(":p", AttributeValue::S("USER#".into()))
                .set_exclusive_start_key(start.take())
                .send()
                .await
            else {
                break;
            };
            for i in r.items() {
                let g = |k: &str| {
                    i.get(k)
                        .and_then(|v| v.as_s().ok())
                        .cloned()
                        .unwrap_or_default()
                };
                if g("status") == "invited" {
                    continue;
                }
                let email = g("email");
                let name = [g("name"), g("display_name")]
                    .into_iter()
                    .find(|v| !v.trim().is_empty())
                    .unwrap_or_else(|| email.split('@').next().unwrap_or("").to_string());
                let role = Some(g("role"))
                    .filter(|r| !r.is_empty())
                    .unwrap_or_else(|| "member".into());
                out.push((g("sk"), name, role, g("github_login")));
            }
            match r.last_evaluated_key() {
                Some(k) => start = Some(k.clone()),
                None => break,
            }
        }
        out
    }

    /// A one-off route for the item's run, as Give records it: the run's
    /// hand-off takes it once (`local_runs::take_give_route`).
    async fn remember_route(&self, team: &str, key: &str, owner: &str, route: &str) {
        let _ = self
            .state
            .dynamo
            .put_item()
            .table_name(&self.state.config.settings_table_name)
            .item("pk", AttributeValue::S(team.into()))
            .item("sk", AttributeValue::S(format!("LOCAL_GIVE#{key}")))
            .item("owner", AttributeValue::S(owner.into()))
            .item("route", AttributeValue::S(route.into()))
            .item(
                "ttl",
                AttributeValue::N(
                    (chrono::Utc::now().timestamp() + common::foryou::GIVE_WINDOW_SECS).to_string(),
                ),
            )
            .send()
            .await;
    }
}

fn split(repo: &str) -> (&str, &str) {
    repo.split_once('/').unwrap_or(("", repo))
}

fn pr_of(url: &str) -> Option<(String, u64)> {
    let rest = url.split("github.com/").nth(1)?;
    let mut p = rest.split('/');
    let (o, r, kind, n) = (p.next()?, p.next()?, p.next()?, p.next()?);
    (kind == "pull").then(|| n.parse().ok().map(|n| (format!("{o}/{r}"), n)))?
}

#[async_trait]
impl Ports for Live<'_> {
    async fn voyages(&self, team: &str) -> Vec<Voyage> {
        let heads = store::list(&self.store, team).await.unwrap_or_default();
        let mut out = Vec::new();
        for h in heads.iter().filter(|h| {
            matches!(
                h.state,
                VoyageState::Running | VoyageState::Paused | VoyageState::OverBudget
            )
        }) {
            if let Ok(Some(v)) = store::load(&self.store, team, &h.id).await {
                out.push(v);
            }
        }
        out
    }

    async fn facts(&self, team: &str) -> TeamFacts {
        let st = self.state;
        let voyages = self.voyages(team).await;
        let mut f = TeamFacts {
            default_budget: self
                .store
                .team_settings(team)
                .await
                .map(|t| t.default_budget())
                .unwrap_or(0),
            ..Default::default()
        };
        // Cloud room: the voyages' own cloud runs count against it.
        let cloud_running = voyages
            .iter()
            .flat_map(|v| v.items.iter())
            .filter(|i| {
                i.state == ItemState::Running && i.runner.as_ref().is_none_or(|r| r.kind == "cloud")
            })
            .count() as u32;
        f.cloud_free = CLOUD_SLOTS.saturating_sub(cloud_running);
        // A team token limit reached: nothing new starts.
        if let Ok(limits) =
            common::token_limits::load(&st.dynamo, &st.config.settings_table_name, team).await
        {
            let month = chrono::Utc::now().format("%Y-%m").to_string();
            if let Ok(used) = common::token_limits::load_month_usage(
                &st.dynamo,
                &st.config.analytics_table_name,
                team,
                &month,
            )
            .await
            {
                f.tokens_refused = limits
                    .reached(&used)
                    .map(|hit| common::token_limits::call_refused_reason(&hit));
            }
        }
        // Local runs: the policy, the kill switch, people and their machines.
        let policy = super::local_run::team_policy(st, team).await;
        f.kill_switch = policy.as_ref().is_some_and(super::local_run::paused);
        f.policy = policy.map(|p| p.local_runs);
        let tables = super::local_run::tables(st);
        let devices = tables.devices(team).await.unwrap_or_default();
        let works = tables.team_works(team).await.unwrap_or_default();
        let repos: Vec<String> = voyages
            .iter()
            .flat_map(|v| v.items.iter().map(|i| i.repo.clone()))
            .collect();
        let assignees: BTreeSet<String> = voyages
            .iter()
            .flat_map(|v| v.items.iter())
            .filter(|i| common::voyage_run::startable(i.state))
            .map(|i| i.assignee.trim().to_ascii_lowercase())
            .filter(|a| !a.is_empty())
            .collect();
        for (user_id, name, role, login) in self.members(team).await {
            if !assignees.contains(&name.to_ascii_lowercase())
                && !assignees.contains(&user_id.to_ascii_lowercase())
            {
                continue;
            }
            f.people.push(Person {
                settings: tables.settings_of(team, &user_id).await.unwrap_or_default(),
                machines: super::local_run::machines_of(&devices, &works, &user_id),
                // Read access is checked again with GitHub at the run's own
                // hand-off; here a linked login reads the voyage's repos.
                readable: if login.is_empty() {
                    Vec::new()
                } else {
                    repos.clone()
                },
                github_linked: !login.is_empty(),
                user_id,
                name,
                role,
            });
        }
        f.rules = self
            .rules()
            .read(team)
            .await
            .map(|s| s.rules)
            .unwrap_or_default();
        // What is known: merged items by key (deploys are read by the
        // run's own order gate; an unknown deploy holds the item).
        let mut known: HashMap<String, Known> = HashMap::new();
        for it in voyages.iter().flat_map(|v| v.items.iter()) {
            let m = if it.state == ItemState::Merged {
                Tri::Yes
            } else {
                Tri::No
            };
            for k in std::iter::once(&it.key).chain(it.aliases.iter()) {
                known.insert(
                    k.clone(),
                    Known {
                        merged: m.clone(),
                        on_staging: Tri::No,
                        in_production: Tri::No,
                        out: m.clone(),
                    },
                );
            }
        }
        // Deploys: an item that waits for another to reach staging or
        // production reads that ticket's deploys (the deploy watcher's marks,
        // `course_state`), so a merge alone never releases it.
        let deploy_keys: Vec<String> = voyages
            .iter()
            .flat_map(|v| {
                v.items
                    .iter()
                    .filter(|i| common::voyage_run::startable(i.state))
                    .flat_map(move |i| {
                        i.depends_on
                            .iter()
                            .filter(|d| d.condition != common::course_model::Condition::Merged)
                            .filter_map(move |d| v.items.iter().find(|o| o.id == d.item))
                            .map(|o| o.key.clone())
                    })
            })
            .chain(
                f.rules
                    .iter()
                    .filter(|r| {
                        r.condition
                            .is_some_and(|c| c != common::course_model::Condition::Merged)
                    })
                    .filter_map(|r| r.object_key.clone()),
            )
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if !deploy_keys.is_empty() {
            let gh = self.github(team).await;
            let cmp = super::order_gate::GithubCompare(gh.as_ref());
            let facts = super::order_gate::facts(st);
            let seen =
                common::course_state::states_for(&facts, &cmp, team, &deploy_keys, &[]).await;
            for (k, v) in seen {
                if v.merged.is_yes() {
                    known.insert(k, v);
                }
            }
        }
        f.known = known;
        f
    }

    async fn save_item(&self, team: &str, voyage_id: &str, item: &Item) -> Result<(), String> {
        store::save_item(&self.store, team, voyage_id, item)
            .await
            .map_err(|e| e.to_string())
    }

    async fn set_waiting(
        &self,
        team: &str,
        voyage_id: &str,
        item_id: &str,
        state: ItemState,
        line: &str,
    ) -> Result<(), String> {
        store::patch_item(&self.store, team, voyage_id, item_id, |i| {
            // A start claimed in between, or a run under way: leave it be.
            if i.state == ItemState::Running && i.status_line != "Starting" {
                return;
            }
            if common::voyage_run::startable(i.state)
                || matches!(i.state, ItemState::NotStarted | ItemState::Running)
            {
                i.state = state;
                i.status_line = line.to_string();
            }
        })
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
    }

    async fn claim_start(&self, team: &str, voyage_id: &str, item_id: &str, at: &str) -> bool {
        // Revision-checked: of two passes, only one sees it still startable.
        store::patch_item(&self.store, team, voyage_id, item_id, |i| {
            if common::voyage_run::startable(i.state) {
                i.state = ItemState::Running;
                i.status_line = "Starting".into();
                i.started_at = at.to_string();
                i.run_id = String::new();
                true
            } else {
                false
            }
        })
        .await
        .map(|(_, took)| took)
        .unwrap_or(false)
    }

    async fn save_milestone(
        &self,
        team: &str,
        voyage_id: &str,
        m: &Milestone,
    ) -> Result<(), String> {
        store::save_milestone(&self.store, team, voyage_id, m)
            .await
            .map_err(|e| e.to_string())
    }

    async fn save_state(&self, team: &str, voyage_id: &str, s: VoyageState) -> Result<(), String> {
        store::patch(&self.store, team, voyage_id, |v| {
            v.state = s;
            if s == VoyageState::Done {
                v.done_at = chrono::Utc::now().to_rfc3339();
            }
        })
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
    }

    async fn answer(
        &self,
        team: &str,
        voyage_id: &str,
        qid: &str,
        option: &str,
    ) -> Result<(), String> {
        store::patch_question(&self.store, team, voyage_id, qid, |q| {
            if q.answer.is_none() {
                q.answer = Some(option.to_string());
                q.answered_by = "CoderHelm (the stated default)".into();
            }
        })
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
    }

    async fn log(&self, team: &str, voyage_id: &str, d: Decision) {
        if let Err(e) = store::add_decision(&self.store, team, voyage_id, d).await {
            warn!(team, voyage_id, error = %e, "Voyage decision not logged");
        }
    }

    async fn event(&self, team: &str, voyage_id: &str, e: Event) {
        let _ = store::add_event(&self.store, team, voyage_id, e).await;
    }

    async fn start(
        &self,
        team: &str,
        v: &Voyage,
        it: &Item,
        p: &Placement,
    ) -> Result<String, String> {
        // A one-off route the voyage chose (run in the cloud, or the
        // assignee's own pick of their machine) reaches the run's hand-off
        // the way Give's does.
        if let (Some(route), Some(t)) = (p.route_override(it), &it.ticket) {
            let owner = if route == "local" {
                it.run_where_by.clone()
            } else {
                "coderhelm".into()
            };
            self.remember_route(team, &t.key, &owner, &route).await;
        }
        match &it.ticket {
            Some(t) if t.tracker == "github" => release_github(self, team, it, &t.key).await,
            Some(t) => release_jira(self, team, &t.key).await,
            None if !it.tracker(&v.settings).is_coderhelm_only() => {
                // No ticket yet: the plan task path files it with the
                // trigger label (`plan_execute::continue_tasks`).
                self.send(crate::models::WorkerMessage::PlanTaskContinue(
                    crate::models::PlanTaskContinueMessage {
                        team_id: team.to_string(),
                        plan_id: v.id.clone(),
                        tasks: vec![it.id.clone()],
                    },
                ))
                .await?;
                Ok("Filing its ticket".into())
            }
            None => start_ticketless(self, team, v, it, p).await,
        }
    }

    async fn end_check(&self, team: &str, v: &Voyage, m: &Milestone) -> Result<(), String> {
        use common::voyage::EndCheckKind;
        match m.end_check.kind {
            EndCheckKind::Person | EndCheckKind::None => {
                self.tell(
                    team,
                    v,
                    &v.owner,
                    &format!(
                    "Milestone {} is merged and waits for your look before the next one starts.",
                    m.n
                ),
                )
                .await;
                Ok(())
            }
            // The e2e suite on the preview (`e2e.rs`, `preview.rs`) and the
            // requests suite on staging report back through
            // `voyage_run::end_checked`.
            k => Err(format!("the {k:?} end check is started by the e2e pass")),
        }
    }

    async fn tell(&self, team: &str, v: &Voyage, who: &str, text: &str) {
        info!(team, voyage = %v.id, who, "Voyage note");
        // The project manager's notifications: the moment posts now to the
        // team's chat channels, once (`voyage_digest`); For you and the
        // digest read the same needs.
        super::voyage_digest::moments_now(self.state, team, &v.id).await;
        let _ = store::add_event(
            &self.store,
            team,
            &v.id,
            Event {
                at: String::new(),
                kind: "told".into(),
                title: text.to_string(),
                detail: who.to_string(),
                runner: None,
                item_id: String::new(),
            },
        )
        .await;
    }

    async fn yeses(&self, team: &str, voyage_id: &str) -> Vec<PlanYes> {
        rows::yeses(&self.store, team, voyage_id).await
    }

    async fn ask_approval(
        &self,
        team: &str,
        v: &Voyage,
        it: &Item,
        text: &str,
        shape: &common::voyage_run::gates::PlanShape,
    ) -> Result<String, String> {
        use common::agent_policy::approvals::{self, Approval, Status};
        use common::agent_policy::model::{Agent, CallKind, DecidedBy, Risk};
        use common::agent_policy::store::PolicyStore;
        let now = chrono::Utc::now();
        let args = serde_json::json!({ "voyage": v.id, "item": it.key, "covers": text });
        let card = Approval {
            id: store::new_id(),
            status: Status::Pending,
            agent: Agent::Planner,
            kind: CallKind::Outbound,
            tool: "voyage_plan".into(),
            server: None,
            repo: Some(it.repo.clone()),
            command: None,
            run_id: it.run_id.clone(),
            thread_id: String::new(),
            requested_for: v.owner.clone(),
            args_hash: approvals::args_hash("voyage_plan", None, &args),
            args,
            risk: Some(Risk::Write),
            why: format!("The plan for {} waits for a yes before any code.", it.key),
            asked_because: DecidedBy::Default { risk: Risk::Write },
            reason: text.to_string(),
            created_at: now.to_rfc3339(),
            // A card that expires approves nothing: the plan keeps waiting.
            expires_at: (now + chrono::Duration::days(90)).to_rfc3339(),
            decided_by: String::new(),
            decided_via: None,
            decided_at: None,
            choice: None,
            note: String::new(),
            rule_id: String::new(),
        };
        let ps = common::agent_policy::store::DynamoStore::new(
            self.state.dynamo.clone(),
            self.state.config.settings_table_name.clone(),
        );
        ps.put_approval(team, &card).await?;
        let pending = rows::Pending {
            item_id: it.id.clone(),
            shape: shape.clone(),
            steps: Vec::new(),
            tokens: it.tokens,
            runs_on: it
                .runner
                .as_ref()
                .map(|r| r.label.clone())
                .unwrap_or_else(|| "CoderHelm cloud".into()),
            covers_text: text.to_string(),
            card_id: card.id.clone(),
            asked_at: now.to_rfc3339(),
        };
        rows::put_pending(&self.store, team, &v.id, &pending).await?;
        Ok(card.id)
    }

    async fn effect(&self, team: &str, v: &Voyage, e: &Effect) -> Result<(), String> {
        match e {
            Effect::ToCloud { item_id } => {
                let Some(it) = v.items.iter().find(|i| &i.id == item_id) else {
                    return Ok(());
                };
                self.send(crate::models::WorkerMessage::LocalTick(
                    common::local_runs::TickMessage {
                        team_id: team.to_string(),
                        run_id: it.run_id.clone(),
                        round: super::local_run::hand_off::FIRST_ROUND,
                        tick: common::local_runs::Tick::ToCloud {
                            reason: "override_cloud".into(),
                            epoch: None,
                        },
                    },
                ))
                .await
            }
            Effect::FixRound { item_id, note } => {
                let direction = if note.trim().is_empty() {
                    "Fix what made the checks fail, from the failing check's evidence.".to_string()
                } else {
                    note.clone()
                };
                let theirs = !note.trim().is_empty();
                self.round_again(team, v, item_id, &direction, theirs, true)
                    .await
            }
            Effect::MarkFlaky { item_id } => {
                self.round_again(
                    team,
                    v,
                    item_id,
                    common::voyage_run::replan::FLAKY_DIRECTION,
                    false,
                    true,
                )
                .await
            }
            Effect::NewApproach { item_id, note } => {
                // A new plan: it waits for a yes whatever the voyage's
                // approval setting says (`rows::force_yes`).
                common::voyage_run::rows::put_force(&self.store, team, &v.id, item_id).await?;
                let direction = format!(
                    "Plan a different approach from the last run's. {}",
                    note.trim()
                );
                let theirs = !note.trim().is_empty();
                self.round_again(team, v, item_id, direction.trim(), theirs, false)
                    .await
            }
            Effect::TellPerson { item_id, person } => {
                let Some(it) = v.items.iter().find(|i| &i.id == item_id) else {
                    return Ok(());
                };
                if !it.run_id.is_empty() && it.state != ItemState::Merged {
                    self.stop_run(team, &it.run_id).await;
                }
                let text = common::voyage_run::replan::handover_text(it, person);
                if let Some(t) = &it.ticket {
                    self.comment_ticket(team, &t.key, &text).await;
                }
                self.tell(team, v, person, &text).await;
                Ok(())
            }
            other => {
                info!(team, voyage = %v.id, effect = ?other, "Voyage effect done by the gateway");
                Ok(())
            }
        }
    }

    async fn read_run_state(&self, team: &str, run_id: &str) -> common::voyage_run::RunRead {
        let item = self
            .state
            .dynamo
            .get_item()
            .table_name(&self.state.config.runs_table_name)
            .key("team_id", AttributeValue::S(team.into()))
            .key("run_id", AttributeValue::S(run_id.into()))
            .projection_expression("#s, error_message, pr_url, pr_number, pr_outcome")
            .expression_attribute_names("#s", "status")
            .send()
            .await
            .ok()
            .and_then(|r| r.item);
        let g = |k: &str| {
            item.as_ref()
                .and_then(|i| i.get(k))
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default()
        };
        let pr_number = item
            .as_ref()
            .and_then(|i| i.get("pr_number"))
            .and_then(|v| v.as_n().ok().or_else(|| v.as_s().ok()))
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        common::voyage_run::RunRead {
            status: g("status"),
            error: g("error_message"),
            pr_url: g("pr_url"),
            pr_number,
            pr_outcome: g("pr_outcome"),
        }
    }

    async fn stop_run(&self, team: &str, run_id: &str) {
        use common::run_ending::EndWrite;
        let r = self
            .state
            .dynamo
            .update_item()
            .table_name(&self.state.config.runs_table_name)
            .key("team_id", AttributeValue::S(team.into()))
            .key("run_id", AttributeValue::S(run_id.into()))
            .update_expression("SET #s = :s, status_run_id = :sri, updated_at = :t, cancelled_by = :cb, cancel_reason = :cr")
            .expression_attribute_names("#s", "status")
            .condition_expression("#s = :running")
            .run_status(
                ":s",
                &common::run_ending::gate(
                    run_id,
                    &common::run_ending::RunEnd::Stopped(common::run_ending::Stopped {
                        reason: common::run_ending::Stop::CancelledBy {
                            who: "the voyage's owner (abandoned)".into(),
                        },
                        tried: Default::default(),
                    }),
                ),
            )
            .expression_attribute_values(":t", AttributeValue::S(chrono::Utc::now().to_rfc3339()))
            .expression_attribute_values(":cb", AttributeValue::S("voyage".into()))
            .expression_attribute_values(":cr", AttributeValue::S("voyage_abandoned".into()))
            .expression_attribute_values(":running", AttributeValue::S("running".into()))
            .send()
            .await;
        if let Err(e) = r {
            warn!(team, run_id, error = %e, "Abandon: run not stopped (it may have ended)");
        }
    }

    async fn close_pr(&self, team: &str, pr_url: &str, comment: &str) -> bool {
        let (Some((repo, n)), Some(gh)) = (pr_of(pr_url), self.github(team).await) else {
            return false;
        };
        let (o, r) = split(&repo);
        let say = common::conversation::Say::note("voyage-abandoned", comment);
        let _ = super::conversation::github(&gh, o, r, n, say).await;
        let Ok(pr) = gh.close_pull_request(o, r, n).await else {
            return false;
        };
        match pr["head"]["ref"].as_str() {
            Some(branch) if branch.starts_with("coderhelm/") => {
                let base = pr["base"]["ref"].as_str().unwrap_or("");
                let at = (o, r, n);
                match super::pr_holder::drop_branch(self.state, &gh, team, at, (branch, base)).await
                {
                    Ok(()) => true,
                    Err(e) => {
                        info!(pr = n, branch, why = %e, "Abandon: the branch stays");
                        false
                    }
                }
            }
            _ => false,
        }
    }

    async fn drop_worktree(&self, team: &str, run_id: &str) {
        // The runner drops a run's working copy when its run is no longer
        // its own: moving it to the cloud ends the machine's lease.
        let _ = self
            .send(crate::models::WorkerMessage::LocalTick(
                common::local_runs::TickMessage {
                    team_id: team.to_string(),
                    run_id: run_id.to_string(),
                    round: super::local_run::hand_off::FIRST_ROUND,
                    tick: common::local_runs::Tick::ToCloud {
                        reason: "voyage_abandoned".into(),
                        epoch: None,
                    },
                },
            ))
            .await;
    }

    async fn comment_ticket(&self, team: &str, key: &str, comment: &str) {
        if let Some((repo, n)) = common::voyage::parse_github_key(key) {
            if let Some(gh) = self.github(team).await {
                let (o, r) = split(&repo);
                let say = common::conversation::Say::note("voyage-note", comment);
                let _ = super::conversation::github(&gh, o, r, n, say).await;
            }
        }
        // A Jira ticket's comment goes through the sync builder's Jira writes.
    }
}

/// The team's trigger label (`coderhelm` unless it set another).
async fn trigger_label(l: &Live<'_>, team: &str) -> String {
    jira_config(l, team)
        .await
        .and_then(|i| i.get("trigger_label").and_then(|v| v.as_s().ok()).cloned())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "coderhelm".into())
}

async fn jira_config(
    l: &Live<'_>,
    team: &str,
) -> Option<std::collections::HashMap<String, AttributeValue>> {
    l.state
        .dynamo
        .get_item()
        .table_name(&l.state.config.jira_config_table_name)
        .key("pk", AttributeValue::S(team.into()))
        .key("sk", AttributeValue::S("JIRA#config".into()))
        .send()
        .await
        .ok()?
        .item
}

/// A GitHub-tracked item: the sync builder's release adds the trigger
/// label, which starts its run through the usual issue event.
async fn release_github(l: &Live<'_>, team: &str, it: &Item, key: &str) -> Result<String, String> {
    use common::voyage_sync::github::{release_item, Github, Released};
    let gh = l.github(team).await.ok_or("GitHub is not connected")?;
    let token = gh.installation_token().await.map_err(|e| e.to_string())?;
    let api = Github::new(
        std::sync::Arc::new(common::voyage_sync::Reqwest::default()),
        &token,
    );
    let label = trigger_label(l, team).await;
    match release_item(&api, it, Some(key), &label)
        .await
        .map_err(|e| e.to_string())?
    {
        Released::NoIssue => Err(format!("{key} is not a GitHub issue")),
        Released::Labelled { .. } | Released::AlreadyLabelled { .. } => {
            info!(team, item = %it.key, "Voyage item released");
            Ok("Planning".into())
        }
    }
}

/// A Jira item: the team's Jira app adds the trigger label, the way Give to
/// CoderHelm does (`foryou_give`), and the run starts through the label path.
async fn release_jira(l: &Live<'_>, team: &str, key: &str) -> Result<String, String> {
    use common::jira_connection::{Connection, TicketReads};
    let item = jira_config(l, team).await;
    let webhook = l
        .state
        .dynamo
        .get_item()
        .table_name(&l.state.config.jira_config_table_name)
        .key("pk", AttributeValue::S(team.into()))
        .key("sk", AttributeValue::S("JIRA_SECRET".into()))
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .is_some();
    let TicketReads::Ready {
        issues_url, secret, ..
    } = Connection::from_config(item.as_ref(), webhook).ticket_reads()
    else {
        return Err("the team's Jira app isn't connected".into());
    };
    let label = trigger_label(l, team).await;
    let body = jira_give_body(&secret, key, &label);
    let r = l
        .state
        .http
        .post(&issues_url)
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("Jira couldn't be reached ({e})"))?;
    let status = r.status().as_u16();
    let v: serde_json::Value = r.json().await.unwrap_or_default();
    jira_given(status, &v)?;
    info!(team, item = key, "Voyage item released in Jira");
    Ok("Planning".into())
}

/// What the Jira app is asked to do: add the trigger label (Give's request).
pub(crate) fn jira_give_body(secret: &str, key: &str, label: &str) -> serde_json::Value {
    serde_json::json!({"forge_secret": secret, "give": {"key": key, "label": label, "account_id": ""}})
}

/// Whether the Jira app added the label, from its answer.
pub(crate) fn jira_given(status: u16, v: &serde_json::Value) -> Result<(), String> {
    if status != 200 {
        return Err(format!("Jira's app answered {status}"));
    }
    if !v["given"].is_object() {
        return Err("the team's Jira app is too old to add the label; update it".into());
    }
    if v["given"]["ok"] == true {
        Ok(())
    } else {
        Err(v["given"]["why"]
            .as_str()
            .unwrap_or("it gave no reason")
            .to_string())
    }
}

/// An item with no ticket: its own run, keyed by its `HELM-<n>` key, with
/// no ticket made anywhere. The link row lets the run record name its plan
/// task, so the merge release and the voyage's nudge see it.
async fn start_ticketless(
    l: &Live<'_>,
    team: &str,
    v: &Voyage,
    it: &Item,
    p: &Placement,
) -> Result<String, String> {
    let install = super::plan_execute::get_install_id(l.state, team)
        .await
        .ok()
        .flatten()
        .ok_or("GitHub is not connected")?;
    let (owner, repo) = split(&it.repo);
    let base = match l.github(team).await {
        Some(gh) => gh
            .get_default_branch(owner, repo)
            .await
            .unwrap_or_else(|_| "main".into()),
        None => "main".into(),
    };
    super::plan_execute::link_ticket_to_plan(
        l.state,
        team,
        &v.id,
        &it.id,
        super::plan_execute::PlanTicket::Helm(&it.key),
        None,
    )
    .await;
    let assignee = match p {
        Placement::Machine { user_id, .. } | Placement::WaitForMachine { user_id, .. } => {
            Some(user_id.clone()).filter(|u| !u.is_empty())
        }
        Placement::Cloud { .. } | Placement::Chosen { .. } => None,
    };
    let run_id = ulid::Ulid::new().to_string();
    let msg = common::voyage_run::item_ticket(
        team,
        install,
        v,
        it,
        &base,
        &run_id,
        assignee,
        p.route_override(it).as_deref(),
    );
    l.send(crate::models::WorkerMessage::Ticket(msg)).await?;
    Ok("Planning".into())
}

/// The voyage item a run works, from its ticket's plan link: `(voyage, item)`.
pub(crate) async fn item_of_run(
    state: &WorkerState,
    msg: &crate::models::TicketMessage,
) -> Option<(String, String)> {
    use super::plan_execute::PlanTicket;
    use crate::models::TicketSource;
    if let Some((v, i)) = msg.voyage_item.as_deref().and_then(|r| r.split_once('/')) {
        return Some((v.to_string(), i.to_string()));
    }
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let ticket = match msg.source {
        TicketSource::Github if msg.issue_number > 0 => PlanTicket::Github {
            repo: &repo,
            issue_number: msg.issue_number,
        },
        TicketSource::Jira if !msg.ticket_id.is_empty() => PlanTicket::Jira(&msg.ticket_id),
        _ => return None,
    };
    let (plan, _, _, task) =
        super::plan_execute::plan_of_ticket(state, &msg.team_id, &ticket).await?;
    (!task.is_empty()).then_some((plan, task))
}

/// A planned run of a voyage item: whether its plan waits for a person's yes
/// (`voyage_run::plan_written`). `Some(name)`: hold the run for that person.
/// `unseen`: the yes that is there was to another plan, so it asks anyway.
pub(crate) async fn plan_hold(
    state: &WorkerState,
    msg: &crate::models::TicketMessage,
    run_id: &str,
    plan: &crate::passes::plan::PlanResult,
    unseen: bool,
) -> Option<String> {
    let (voyage_id, item_id) = item_of_run(state, msg).await?;
    let live = Live::new(state);
    // The approve page answers this run's question: the item names it.
    let _ = store::patch_item(&live.store, &msg.team_id, &voyage_id, &item_id, |i| {
        i.run_id = run_id.to_string();
    })
    .await;
    let v = store::load(&live.store, &msg.team_id, &voyage_id)
        .await
        .ok()??;
    let tasks = super::local_run::hand_off::plan_tasks(&plan.tasks);
    let files = super::local_run::hand_off::plan_scope(&tasks);
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let shape = common::voyage_run::gates::PlanShape::of(&repo, tasks.len() as u32, &files);
    let force =
        common::voyage_run::rows::take_force(&live.store, &msg.team_id, &voyage_id, &item_id).await
            || unseen;
    match super::voyage_run::plan_written(&live, &msg.team_id, &voyage_id, &item_id, &shape, force)
        .await
    {
        common::voyage_run::gates::PlanGate::Go { .. } => None,
        common::voyage_run::gates::PlanGate::Ask { .. } => Some(v.owner_name.clone()),
    }
}
