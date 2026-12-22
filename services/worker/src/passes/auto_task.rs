//! An automatic task's trigger in the worker (`common::auto_tasks`), and
//! starting work from words from here (`common::start_work`) with the
//! worker's GitHub client.

use chrono::Utc;
use common::agent_policy::audit::{ActorKind, Event};
use common::agent_policy::store::{DynamoStore, PolicyStore};
use common::auto_tasks::{self as at, Around, AutoTask, Fire, Fired, RunState};
use common::plugins::schedule::{EventBridge, Scheduler};
use common::run_status as st;
use common::start_work::live::{ask_can_read, ask_can_write, GitHub, Live, Places};
use tracing::{info, warn};

use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// GitHub as the team's app, for [`Live`].
pub struct Hub<'a>(pub &'a WorkerState);

impl Hub<'_> {
    async fn token(&self, installation: u64) -> Result<String, String> {
        GitHubClient::new(
            &self.0.secrets.github_app_id,
            &self.0.secrets.github_private_key,
            installation,
            &self.0.http,
        )
        .map_err(|e| e.to_string())?
        .installation_token()
        .await
        .map_err(|e| e.to_string())
    }
}

#[async_trait::async_trait]
impl GitHub for Hub<'_> {
    async fn can_read(&self, installation: u64, login: &str, repo: &str) -> Result<bool, String> {
        ask_can_read(&self.0.http, &self.token(installation).await?, login, repo).await
    }

    async fn can_write(&self, installation: u64, login: &str, repo: &str) -> Result<bool, String> {
        ask_can_write(&self.0.http, &self.token(installation).await?, login, repo).await
    }

    async fn readable(
        &self,
        _team: &str,
        installation: u64,
        login: &str,
        repos: &[String],
    ) -> Result<Vec<String>, String> {
        use futures::StreamExt;
        let token = self.token(installation).await?;
        let mut asked = futures::stream::iter(repos.to_vec())
            .map(|r| {
                let (http, token) = (self.0.http.clone(), token.clone());
                let login = login.to_string();
                async move {
                    let ok = ask_can_read(&http, &token, &login, &r).await?;
                    Ok::<_, String>(ok.then_some(r))
                }
            })
            .buffered(8);
        let mut out = Vec::new();
        while let Some(r) = asked.next().await {
            out.extend(r?);
        }
        Ok(out)
    }
}

/// Starting work from the worker. A repository nobody named is asked for,
/// never guessed, when no `judge` is given.
pub fn world<'a>(
    state: &WorkerState,
    hub: &'a Hub<'a>,
    judge: Option<&'a (dyn common::log_repo::live::Judge + 'a)>,
) -> Live<'a> {
    let c = &state.config;
    Live::new(
        state.dynamo.clone(),
        state.sqs.clone(),
        Places {
            main: c.table_name.clone(),
            users: c.users_table_name.clone(),
            repos: c.repos_table_name.clone(),
            runs: c.runs_table_name.clone(),
            analytics: c.analytics_table_name.clone(),
            settings: c.settings_table_name.clone(),
            ticket_queue: c.ticket_queue_url.clone(),
        },
        hub,
        judge,
    )
}

struct Rest<'a> {
    state: &'a WorkerState,
    sched: EventBridge,
}

/// What a run's status says to the task that started it.
pub fn state_of(status: &str) -> RunState {
    match status {
        s if st::IN_FLIGHT.contains(&s) => RunState::Going,
        st::FAILED => RunState::Failed,
        _ => RunState::Ended,
    }
}

#[async_trait::async_trait]
impl Around for Rest<'_> {
    async fn run_state(&self, team: &str, run_id: &str) -> Result<RunState, String> {
        let item = self
            .state
            .dynamo
            .get_item()
            .table_name(&self.state.config.runs_table_name)
            .key("team_id", super::attr_s(team))
            .key("run_id", super::attr_s(run_id))
            .projection_expression("#s")
            .expression_attribute_names("#s", "status")
            .send()
            .await
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?
            .item;
        Ok(item
            .as_ref()
            .and_then(|i| i.get("status")?.as_s().ok())
            .map_or(RunState::Ended, |s| state_of(s)))
    }

    fn scheduler(&self) -> &dyn Scheduler {
        &self.sched
    }

    async fn turned_off(&self, team: &str, t: &AutoTask) {
        let mut e = Event::new("system", ActorKind::System, "auto_task.turned_off", "ok");
        e.detail = format!("{}: {}", t.name, t.off_why);
        DynamoStore::new(
            self.state.dynamo.clone(),
            self.state.config.settings_table_name.clone(),
        )
        .audit(team, e)
        .await;
        self.tell_owner(team, t).await;
    }
}

impl Rest<'_> {
    /// One email: the task needs its owner, and nothing else tells them.
    async fn tell_owner(&self, team: &str, t: &AutoTask) {
        use common::mail::templates::fit;
        let item = self
            .state
            .dynamo
            .get_item()
            .table_name(&self.state.config.users_table_name)
            .key("pk", super::attr_s(team))
            .key("sk", super::attr_s(&t.owner))
            .send()
            .await
            .ok()
            .and_then(|o| o.item);
        // Someone who left the team is not written to.
        let Some(to) = item
            .as_ref()
            .and_then(|i| i.get("email")?.as_s().ok())
            .filter(|e| e.contains('@'))
        else {
            return;
        };
        let link = format!(
            "{}/automatic-tasks?task={}",
            common::public_urls::app_url_from_env(),
            t.id
        );
        let mail = common::mail::Mail {
            kind: "auto_task_off".into(),
            to: to.clone(),
            template: "auto_task_off",
            params: serde_json::json!({
                "task": fit(&t.name, 80),
                "why": fit(&t.off_why, 300),
                "link": link,
            })
            .as_object()
            .cloned()
            .unwrap_or_default(),
            ses: common::mail::SesBody::Simple {
                subject: format!("{} was turned off", t.name),
                text: format!(
                    "CoderHelm turned off your automatic task {}.\n\n{}\n\nIt starts nothing until you turn it on again: {link}",
                    t.name, t.off_why
                ),
                html: None,
                headers: vec![],
            },
        };
        let clock = common::deliveries::Clock::start();
        let sent = common::mail::send(&crate::clients::email::sender(self.state), &mail).await;
        common::deliveries::record(
            &self.state.dynamo,
            &self.state.config.settings_table_name,
            team,
            &common::mail::delivery("auto_task_off", to, &sent, clock.ms()),
        )
        .await;
        if let Err(e) = sent {
            warn!(team, code = %e.code, error = %e.message, "Couldn't tell a task's owner it was turned off");
        }
    }
}

/// One trigger of one task.
pub async fn run(state: &WorkerState, f: Fire) -> Result<(), String> {
    let hub = Hub(state);
    let w = world(state, &hub, None);
    let rest = Rest {
        state,
        sched: super::plugins::scheduler(state),
    };
    match at::fire(&w, &rest, &f, Utc::now()).await? {
        Fired::Nothing => {
            info!(team_id = %f.team_id, task = %f.task_id, "Automatic task: nothing to start")
        }
        Fired::Noted(e) => {
            info!(team_id = %f.team_id, task = %f.task_id, did = ?e.did, run_id = %e.run_id, why = %e.why, "Automatic task handled")
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_failed_run_counts_against_its_task() {
        assert_eq!(state_of("failed"), RunState::Failed);
        for going in ["queued", "running", "awaiting_ci"] {
            assert_eq!(state_of(going), RunState::Going, "{going}");
        }
        for over in [
            "completed",
            "merged",
            "cancelled",
            "needs_input",
            "no_change",
        ] {
            assert_eq!(state_of(over), RunState::Ended, "{over}");
        }
    }
}
