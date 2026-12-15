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
        f.known = known;
        f
    }

    async fn save_item(&self, team: &str, voyage_id: &str, item: &Item) -> Result<(), String> {
        store::save_item(&self.store, team, voyage_id, item)
            .await
            .map_err(|e| e.to_string())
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
        if let (Some(route), Some(t)) = (p.route_override(), &it.ticket) {
            let owner = if route == "local" {
                it.run_where_by.clone()
            } else {
                "coderhelm".into()
            };
            self.remember_route(team, &t.key, &owner, route).await;
        }
        match &it.ticket {
            Some(t) if t.tracker == "github" => release_github(self, team, it, &t.key).await,
            Some(t) => Err(format!(
                "{} is a Jira ticket: its trigger label is added by the sync builder's release (voyage_sync::jira)",
                t.key
            )),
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
            None => Err(format!(
                "{} has no ticket, and a run starts only from a ticket today",
                it.key
            )),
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

    async fn save_yes(&self, team: &str, voyage_id: &str, y: &PlanYes) -> Result<(), String> {
        rows::put_yes(&self.store, team, voyage_id, y).await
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
                        },
                    },
                ))
                .await
            }
            other => {
                info!(team, voyage = %v.id, effect = ?other, "Voyage effect left to its pass");
                Ok(())
            }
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
        let _ = gh.create_issue_comment(o, r, n, comment).await;
        let Ok(pr) = gh.close_pull_request(o, r, n).await else {
            return false;
        };
        match pr["head"]["ref"].as_str() {
            Some(branch) if branch.starts_with("coderhelm/") => {
                gh.delete_branch(o, r, branch).await.is_ok()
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
                    },
                },
            ))
            .await;
    }

    async fn comment_ticket(&self, team: &str, key: &str, comment: &str) {
        if let Some((repo, n)) = common::voyage::parse_github_key(key) {
            if let Some(gh) = self.github(team).await {
                let (o, r) = split(&repo);
                let _ = gh.create_issue_comment(o, r, n, comment).await;
            }
        }
        // A Jira ticket's comment goes through the sync builder's Jira writes.
    }

    async fn drop_rules(&self, team: &str, voyage_id: &str) -> usize {
        store::drop_rules(&self.rules(), team, voyage_id)
            .await
            .unwrap_or(0)
    }
}

/// A GitHub-tracked item: its trigger label starts its run. The sync
/// builder's `voyage_sync::github::release_item` takes this over when it
/// lands; until then the label is added here.
async fn release_github(l: &Live<'_>, team: &str, it: &Item, key: &str) -> Result<String, String> {
    let (repo, n) = common::voyage::parse_github_key(key).ok_or("not a GitHub key")?;
    let gh = l.github(team).await.ok_or("GitHub is not connected")?;
    let (o, r) = split(&repo);
    let _ = gh.ensure_label(o, r, "coderhelm").await;
    gh.add_label(o, r, n, "coderhelm")
        .await
        .map_err(|e| e.to_string())?;
    info!(team, item = %it.key, "Voyage item released");
    Ok("Planning".into())
}
