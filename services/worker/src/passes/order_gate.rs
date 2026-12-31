//! A run about to start, under the team's order rules (`common::order_rules`).
//!
//! A person's rule ("ACME-12 starts after ACME-9 merges", "after the sprint
//! is out") holds a ticket that has no run yet. The hold is the wait every
//! other run already has: the run is written, set `awaiting_change` with the
//! rule it waits on, and the ticket hears one note. It goes on by itself when
//! the ticket's rules are met (`change_wait::check_all`, read again on every
//! pull request event of the team, on every deploy event, and by the
//! 15-minute sweep), and a person who removes the rule releases it the same
//! way. There is no second wait.
//!
//! A rule that can't be judged (no deploy signal, a sprint nobody has read)
//! holds the run and says so. A failure to read the rules at all holds
//! nothing: CoderHelm's own trouble never stops a person's ticket.

use common::course_state::{self, Compare, DynamoFacts};
use common::order_rules::{self, Blocker, Ctx, DynamoRules, Gate, ItemState, RuleStore};
use tracing::warn;

use crate::clients::github::GitHubClient;
use crate::models::{TicketMessage, TokenUsage};
use crate::WorkerState;

/// GitHub's compare, for "does this deploy contain that merge".
pub(crate) struct GithubCompare<'a>(pub(crate) Option<&'a GitHubClient>);

#[async_trait::async_trait]
impl Compare for GithubCompare<'_> {
    async fn contains(&self, repo: &str, ancestor: &str, descendant: &str) -> Result<bool, String> {
        let gh = self
            .0
            .as_ref()
            .ok_or("GitHub isn't reachable for this team")?;
        let (owner, name) = repo.split_once('/').ok_or("not a repository")?;
        let v = gh
            .get_diff(owner, name, ancestor, descendant)
            .await
            .map_err(|e| e.to_string())?;
        match v["status"].as_str() {
            Some("ahead" | "identical") => Ok(true),
            Some("behind" | "diverged") => Ok(false),
            other => Err(format!("GitHub's compare said {other:?}")),
        }
    }
}

pub fn rules(state: &WorkerState) -> DynamoRules {
    DynamoRules {
        dynamo: state.dynamo.clone(),
        settings_table: state.config.settings_table_name.clone(),
    }
}

pub fn facts(state: &WorkerState) -> DynamoFacts {
    DynamoFacts {
        dynamo: state.dynamo.clone(),
        settings_table: state.config.settings_table_name.clone(),
        runs_table: state.config.runs_table_name.clone(),
    }
}

/// The binding rules that hold `ticket`'s start now. Empty when none do, or
/// when the rules can't be read.
pub async fn start_blockers(
    state: &WorkerState,
    team_id: &str,
    installation_id: u64,
    ticket: &str,
) -> Vec<Blocker> {
    let Some(subject) = order_rules::valid_key(ticket) else {
        return Vec::new();
    };
    let all = match rules(state).read(team_id).await {
        Ok(s) => s.rules,
        Err(e) => {
            warn!(team_id, ticket, error = %e, "Order rules couldn't be read: not holding the run");
            return Vec::new();
        }
    };
    // A ticket given with the sprint (`give_queue`) also hears its queue.
    let held = rule_blockers(state, team_id, installation_id, &subject, &all).await;
    super::give_queue::gate(state, team_id, &subject, &all, held).await
}

/// What the binding rules alone hold `subject` on now.
async fn rule_blockers(
    state: &WorkerState,
    team_id: &str,
    installation_id: u64,
    subject: &str,
    all: &[order_rules::Rule],
) -> Vec<Blocker> {
    if !all
        .iter()
        .any(|r| r.subject_key == subject && order_rules::holds_start(r))
    {
        return Vec::new();
    }
    let github = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        installation_id,
        &state.http,
    )
    .ok();
    let now = chrono::Utc::now().timestamp();
    course_state::start_blockers(
        &facts(state),
        &GithubCompare(github.as_ref()),
        team_id,
        all,
        subject,
        now,
    )
    .await
}

/// What the ticket and the run page say about a wait on order rules.
pub fn wait_line(blockers: &[Blocker]) -> String {
    let what = blockers
        .iter()
        .map(|b| b.text.clone())
        .collect::<Vec<_>>()
        .join("; ");
    format!("{what}. CoderHelm starts this run by itself when that holds.")
}

/// What the pages say after "Waiting for": "ACME-9 to merge and ACME-7 to
/// reach staging".
pub fn waits_for(blockers: &[Blocker]) -> String {
    blockers
        .iter()
        .map(|b| b.waits_for.clone())
        .collect::<Vec<_>>()
        .join(" and ")
}

/// A fresh run whose ticket has binding rules not yet met waits (true: the
/// run waits, the caller ends here; false also when the wait could not be
/// written, and the run then starts). Never a failure.
pub async fn hold(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    usage: &TokenUsage,
) -> bool {
    let held = start_blockers(state, &msg.team_id, msg.installation_id, &msg.ticket_id).await;
    let Some(first) = held.first() else {
        return false;
    };
    let dep = common::change_wait::Dependency {
        ticket: first.object_key.clone().unwrap_or_default(),
        since: chrono::Utc::now().to_rfc3339(),
        rule_id: first.rule_id.clone(),
        line: wait_line(&held),
        waits_for: waits_for(&held),
        ..Default::default()
    };
    // A wait that could not be written is no wait: the run starts normally
    // (CoderHelm's own trouble never stops a person's ticket).
    super::change_wait::begin(state, msg, run_id, dep, usage).await
}

/// The ticket of one of CoderHelm's own pull requests, from its run. The
/// repository's runs are read newest first, a page at a time, until the one
/// for this pull request is found (a filter applies after a page's limit, so
/// one page can miss it). An error when there are more runs than are read.
async fn run_ticket_of_pr(
    state: &WorkerState,
    team_id: &str,
    repo: &str,
    number: u64,
) -> Result<Option<String>, String> {
    use aws_sdk_dynamodb::types::AttributeValue as A;
    let mut start = None;
    for _ in 0..RUN_PAGES {
        let out = match state
            .dynamo
            .query()
            .table_name(&state.config.runs_table_name)
            .index_name("repo-index")
            .key_condition_expression("team_repo = :tr")
            .filter_expression(format!("pr_number = :pn AND {}", common::pr_care::NOT_KEPT))
            .expression_attribute_values(":tr", A::S(format!("{team_id}#{repo}")))
            .expression_attribute_values(":pn", A::N(number.to_string()))
            .scan_index_forward(false)
            .limit(50)
            .set_exclusive_start_key(start.take())
            .send()
            .await
        {
            Ok(o) => o,
            Err(e) => {
                warn!(team_id, repo, number, error = %e, "The run of a pull request couldn't be read");
                return Err(e.to_string());
            }
        };
        if let Some(t) = out
            .items()
            .iter()
            .find_map(|i| i.get("ticket_id").and_then(|v| v.as_s().ok()).cloned())
            .filter(|t| !t.is_empty())
        {
            return Ok(Some(t));
        }
        start = out.last_evaluated_key().cloned();
        if start.is_none() {
            return Ok(None);
        }
    }
    warn!(
        team_id,
        repo, number, "The run of a pull request wasn't among the runs read"
    );
    Err("the repository has more runs than are read for one pull request".to_string())
}

/// Pages of a repository's runs read to find one pull request's run.
const RUN_PAGES: usize = 20;

/// A pull request about to merge (or enter the merge queue): when a binding
/// deploy rule on one of its tickets is not met, or not known, the words that
/// say what it waits on. `None`: nothing holds it. What can't be read is an
/// error, never "no order". The pull request is read only when the team has a
/// deploy rule at all.
pub async fn merge_hold(
    state: &WorkerState,
    msg: &common::messages::AwaitMergeMessage,
    github: &GitHubClient,
) -> Result<Option<String>, String> {
    let team_id = msg.team_id.as_str();
    let unread = |e: String| {
        warn!(team_id, error = %e, "Order rules couldn't be read: not merging yet");
        "couldn't read whether the deploy order holds this pull request".to_string()
    };
    let all = rules(state).read(team_id).await.map_err(unread)?.rules;
    let deploys =
        |r: &order_rules::Rule| r.binding && r.kind == common::course_model::RuleKind::DeployAfter;
    if !all.iter().any(deploys) {
        return Ok(None);
    }
    let pr = github
        .get_pull_request(&msg.repo_owner, &msg.repo_name, msg.pr_number)
        .await
        .map_err(|e| unread(e.to_string()))?;
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let mut keys = course_state::keys_of_pr(
        pr["title"].as_str().unwrap_or(""),
        pr["head"]["ref"].as_str().unwrap_or(""),
    );
    let ticket = run_ticket_of_pr(state, team_id, &repo, msg.pr_number).await;
    if let Some(t) = ticket.map_err(unread)? {
        if let Some(k) = order_rules::valid_key(&t) {
            if !keys.contains(&k) {
                keys.push(k);
            }
        }
    }
    let f = facts(state);
    let cmp = GithubCompare(Some(github));
    let mut lines: Vec<String> = Vec::new();
    for subject in &keys {
        if !all.iter().any(|r| deploys(r) && r.subject_key == *subject) {
            continue;
        }
        let read = course_state::keys_to_read(&all, subject, &[]);
        let states = course_state::states_for(&f, &cmp, team_id, &read, &[]).await;
        let state_of = |k: &str| {
            states
                .get(k)
                .cloned()
                .unwrap_or_else(|| ItemState::unknown("it wasn't read"))
        };
        let ctx = Ctx {
            state_of: &state_of,
            sprint: None,
        };
        for b in order_rules::blockers(&all, subject, Gate::Merge, &ctx) {
            lines.push(format!("{subject}: {}", b.text));
        }
    }
    Ok((!lines.is_empty()).then(|| {
        format!(
            "Held to deploy order. {}. CoderHelm merges this pull request when that holds.",
            lines.join("; ")
        )
    }))
}
