use aws_sdk_dynamodb::types::AttributeValue;
use tracing::{error, info};

use crate::models::{PlanExecuteMessage, PlanTaskContinueMessage};
use crate::WorkerState;

/// Execute a plan: iterate through approved tasks in order, creating GitHub issues or Jira tickets.
pub async fn run(
    state: &WorkerState,
    msg: PlanExecuteMessage,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!(team_id = %msg.team_id, plan_id = %msg.plan_id, tasks = msg.tasks.len(), "Starting plan execution");

    // Get team install_id
    let install_id = get_install_id(state, &msg.team_id).await?;
    let Some(install_id) = install_id else {
        error!(team_id = %msg.team_id, "Team not found for plan execute");
        return Ok(());
    };

    // Get the plan to find the repo
    let plan_repo = get_plan_repo(state, &msg.team_id, &msg.plan_id).await?;

    let github = crate::clients::github::GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        install_id,
        &state.http,
    )?;

    // Load Jira config for create-ticket URL (only needed if any task targets Jira)
    let jira_create_url = load_jira_create_url(state, &msg.team_id).await;
    let jira_default_project = load_jira_default_project(state, &msg.team_id).await;
    let jira_site_url = load_jira_site_url(state, &msg.team_id).await;

    // Ensure the "coderhelm" label exists in each repo we'll use (GitHub only)
    let mut ensured_repos = std::collections::HashSet::new();
    for task_id in &msg.tasks {
        if let Ok(Some(task)) = get_task(state, &msg.team_id, &msg.plan_id, task_id).await {
            if task.destination.as_deref() == Some("jira") {
                continue;
            }
            let r = task
                .repo
                .as_deref()
                .filter(|r| !r.is_empty())
                .unwrap_or(&plan_repo);
            if !r.is_empty() && ensured_repos.insert(r.to_string()) {
                let (owner, repo) = split_repo(r);
                if let Err(e) = github.ensure_label(owner, repo, "coderhelm").await {
                    error!(repo = r, error = %e, "Failed to ensure coderhelm label");
                }
            }
        }
    }

    // Execute tasks in order
    for task_id in &msg.tasks {
        let task = get_task(state, &msg.team_id, &msg.plan_id, task_id).await?;
        let Some(task) = task else {
            error!(task_id, "Task not found");
            continue;
        };

        // Idempotency: SQS is at-least-once and a mid-batch crash redelivers
        // the whole PlanExecute message — without this, already-completed
        // tasks were re-run, creating duplicate GitHub issues/Jira tickets
        // (each duplicate then triggering a full duplicate agent run).
        if matches!(
            task.status.as_str(),
            "running" | "done" | "issue_created" | FILED
        ) {
            info!(task_id, status = %task.status, "Task already processed — skipping (redelivery)");
            continue;
        }

        // If task has a dependency, mark as waiting instead of processing
        if let Some(ref dep) = task.depends_on {
            if !dep.is_empty() {
                info!(task_id, depends_on = %dep, "Task has dependency — marking as waiting");
                set_task_status(state, &msg.team_id, &msg.plan_id, task_id, "waiting").await?;
                continue;
            }
        }

        // Update task status to "running"
        set_task_status(state, &msg.team_id, &msg.plan_id, task_id, "running").await?;

        if task.destination.as_deref() == Some("jira") {
            // ── Create Jira ticket via Forge web trigger ──
            let project_key = task
                .jira_project
                .as_deref()
                .filter(|s| !s.is_empty())
                .or(jira_default_project.as_deref())
                .unwrap_or("");

            if project_key.is_empty() {
                error!(task_id, "No Jira project configured for task");
                set_task_failed(state, &msg.team_id, &msg.plan_id, task_id, NO_JIRA_PROJECT)
                    .await?;
                continue;
            }

            let Some(ref url) = jira_create_url else {
                error!(task_id, "No Jira create-ticket URL configured");
                set_task_failed(state, &msg.team_id, &msg.plan_id, task_id, NO_JIRA_APP).await?;
                continue;
            };

            let description = format_issue_body(&task.description, &task.acceptance_criteria);
            let jira_repo = task
                .repo
                .as_deref()
                .filter(|r| !r.is_empty())
                .unwrap_or(&plan_repo);
            let mut jira_labels = vec!["coderhelm".to_string()];
            if !jira_repo.is_empty() {
                jira_labels.push(format!("coderhelm:{jira_repo}"));
            }
            let payload = common::left_out::clean(&serde_json::json!({
                "projectKey": project_key,
                "summary": task.title,
                "description": description,
                "labels": jira_labels,
            }));

            match state
                .http
                .post(url)
                .header("Content-Type", "application/json")
                .body(payload.to_string())
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    let body: serde_json::Value = resp.json().await.unwrap_or_default();
                    let ticket_key = body["key"].as_str().unwrap_or("UNKNOWN");
                    link_ticket_to_plan(
                        state,
                        &msg.team_id,
                        &msg.plan_id,
                        task_id,
                        PlanTicket::Jira(ticket_key),
                        None,
                    )
                    .await;
                    let ticket_url = if let Some(ref site) = jira_site_url {
                        format!("{}/browse/{}", site.trim_end_matches('/'), ticket_key)
                    } else {
                        // No site URL stored — just use the ticket key without a link
                        String::new()
                    };

                    update_task_with_jira(
                        state,
                        &msg.team_id,
                        &msg.plan_id,
                        task_id,
                        ticket_key,
                        &ticket_url,
                    )
                    .await?;

                    info!(task_id, ticket_key, "Created Jira ticket for task");
                }
                Ok(resp) => {
                    let status = resp.status().as_u16();
                    let body = resp.text().await.unwrap_or_default();
                    error!(task_id, status, body = %body, "Failed to create Jira ticket");
                    let reason = jira_refused(status, &body);
                    set_task_failed(state, &msg.team_id, &msg.plan_id, task_id, &reason).await?;
                }
                Err(e) => {
                    error!(task_id, error = %e, "Failed to call Forge create-ticket");
                    let reason =
                        format!("CoderHelm could not reach the Jira app to file the ticket: {e}");
                    set_task_failed(state, &msg.team_id, &msg.plan_id, task_id, &reason).await?;
                }
            }
        } else {
            // ── Create GitHub issue (default) ──
            let task_repo = task
                .repo
                .as_deref()
                .filter(|r| !r.is_empty())
                .unwrap_or(&plan_repo);
            if task_repo.is_empty() {
                error!(task_id, "No repo configured for task or plan");
                set_task_failed(state, &msg.team_id, &msg.plan_id, task_id, NO_REPO).await?;
                continue;
            }

            // A task written for a ticket that already has a live run is
            // that run's work: no issue of its own, so no second run.
            let named = common::one_run::named_ticket(&task.title, &task.description);
            if let Some(key) = named.as_deref() {
                if let Some(live) =
                    super::one_run::live_run(state, &msg.team_id, key, task_repo).await
                {
                    link_to_live_run(
                        state,
                        &msg.team_id,
                        &msg.plan_id,
                        task_id,
                        key,
                        task_repo,
                        &live,
                    )
                    .await?;
                    continue;
                }
            }
            let (owner, repo) = split_repo(task_repo);
            let issue_body = with_ticket_marker(
                format_issue_body(&task.description, &task.acceptance_criteria),
                named.as_deref(),
            );

            match github
                .create_issue(owner, repo, &task.title, &issue_body)
                .await
            {
                Ok((issue_number, issue_url)) => {
                    // Before the label: the label starts the run, and the
                    // run reads this to say it came from the plan.
                    link_ticket_to_plan(
                        state,
                        &msg.team_id,
                        &msg.plan_id,
                        task_id,
                        PlanTicket::Github {
                            repo: task_repo,
                            issue_number,
                        },
                        named.as_deref(),
                    )
                    .await;
                    // Label the issue FIRST to trigger the ticket pipeline
                    if let Err(e) = github
                        .add_label(owner, repo, issue_number, "coderhelm")
                        .await
                    {
                        error!(task_id, issue_number, error = %e, "Failed to add coderhelm label — issue won't auto-run");
                        let reason = format!("Issue #{issue_number} was opened, but GitHub refused the coderhelm label that starts its run: {e}");
                        set_task_failed(state, &msg.team_id, &msg.plan_id, task_id, &reason)
                            .await?;
                        continue;
                    }

                    // Only mark done after label is confirmed
                    update_task_with_issue(
                        state,
                        &msg.team_id,
                        &msg.plan_id,
                        task_id,
                        issue_number,
                        &issue_url,
                    )
                    .await?;

                    info!(task_id, issue_number, "Created GitHub issue for task");
                }
                Err(e) => {
                    error!(task_id, error = %e, "Failed to create GitHub issue");
                    let reason = format!("GitHub refused the issue for this task: {e}");
                    set_task_failed(state, &msg.team_id, &msg.plan_id, task_id, &reason).await?;
                }
            }
        }
    }

    // The plan's state follows its tasks' work: filing tickets ends
    // nothing (see `common::plan_state`).
    super::plan_sync::refresh(state, &msg.team_id, &msg.plan_id).await;
    if let Err(e) = mark_started(state, &msg.team_id, &msg.plan_id, &msg.triggered_by).await {
        error!(plan_id = %msg.plan_id, error = %e, "Could not record when the plan started");
    }
    Ok(())
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/// The ticket a plan's task opened.
pub(crate) enum PlanTicket<'a> {
    /// A GitHub issue in `owner/name`.
    Github { repo: &'a str, issue_number: u64 },
    /// A Jira ticket key.
    Jira(&'a str),
    /// A voyage item with no ticket, by its `HELM-<n>` key.
    Helm(&'a str),
}

impl PlanTicket<'_> {
    /// Settings-table sort key of the link from the ticket to its plan task.
    pub(crate) fn sk(&self) -> String {
        match self {
            PlanTicket::Github { repo, issue_number } => {
                common::plan_dependents::github_link_sk(repo, *issue_number)
            }
            PlanTicket::Jira(key) => common::plan_dependents::jira_link_sk(key),
            PlanTicket::Helm(key) => helm_link_sk(key),
        }
    }

    /// The ticket id runs of this ticket carry.
    fn ticket_id(&self) -> String {
        match self {
            PlanTicket::Github { issue_number, .. } => format!("GH-{issue_number}"),
            PlanTicket::Jira(key) | PlanTicket::Helm(key) => key.to_string(),
        }
    }

    /// The repo a run must be in to be this ticket's (GitHub numbers repeat
    /// across repos; a Jira ticket's run can be in any repo).
    fn repo(&self) -> Option<String> {
        match self {
            PlanTicket::Github { repo, .. } => Some(repo.to_lowercase()),
            PlanTicket::Jira(_) | PlanTicket::Helm(_) => None,
        }
    }
}

/// Settings-table sort key of the link from a voyage item's `HELM-<n>` key
/// to its plan task (an item with no ticket).
pub(crate) fn helm_link_sk(key: &str) -> String {
    format!(
        "{}helm#{}",
        common::plan_dependents::LINK_SK_PREFIX,
        key.trim().to_uppercase()
    )
}

/// An issue body with the marker naming the ticket it is opened for, so
/// its run resolves to that ticket's key (`common::one_run`).
pub(crate) fn with_ticket_marker(body: String, ticket: Option<&str>) -> String {
    match ticket {
        Some(k) if common::one_run::marked_ticket(&body).is_none() => {
            format!("{}\n\n{}", body.trim_end(), common::one_run::marker(k))
        }
        _ => body,
    }
}

/// A plan task whose ticket a live run already works: the task is linked to
/// that ticket and done, and the live run's page says so. No issue opens.
async fn link_to_live_run(
    state: &WorkerState,
    team_id: &str,
    plan_id: &str,
    task_id: &str,
    key: &str,
    repo: &str,
    live: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let number = key
        .to_ascii_uppercase()
        .strip_prefix("GH-")
        .and_then(|n| n.parse::<u64>().ok());
    let ticket = match number {
        Some(issue_number) => PlanTicket::Github { repo, issue_number },
        None => PlanTicket::Jira(key),
    };
    link_ticket_to_plan(state, team_id, plan_id, task_id, ticket, None).await;
    update_task_with_jira(state, team_id, plan_id, task_id, key, "").await?;
    info!(
        task_id,
        key, live, "Plan task's ticket already has a live run: linked, no issue"
    );
    super::add_progress_note(
        state,
        team_id,
        live,
        &format!(
            "A plan task was written for this ticket (`{key}`): it is this run's work, so \
             CoderHelm opened no second issue and started no second run."
        ),
    )
    .await;
    Ok(())
}

/// The plan a run's ticket came from: `(plan_id, plan_title, plan_by,
/// task_id)`.
pub(crate) async fn plan_of_ticket(
    state: &WorkerState,
    team_id: &str,
    ticket: &PlanTicket<'_>,
) -> Option<(String, String, String, String)> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(ticket.sk()))
        .send()
        .await
        .ok()?
        .item?;
    let s = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let plan_id = s("plan_id");
    (!plan_id.is_empty()).then(|| (plan_id, s("plan_title"), s("plan_by"), s("task_id")))
}

/// Records that a ticket came from a plan's task, so the runs it starts say
/// "Plan · <title>" instead of naming the bot that opened the issue. Also
/// marks a run that already started for it (a Jira webhook can beat this).
/// Best effort: a failure leaves the run labelled by its ticket's source.
pub(crate) async fn link_ticket_to_plan(
    state: &WorkerState,
    team_id: &str,
    plan_id: &str,
    task_id: &str,
    ticket: PlanTicket<'_>,
    source: Option<&str>,
) {
    if matches!(ticket, PlanTicket::Jira(k) if k.is_empty() || k == "UNKNOWN") {
        return;
    }
    let plan = state
        .dynamo
        .get_item()
        .table_name(&state.config.plans_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(format!("PLAN#{plan_id}")))
        .projection_expression("title, executed_by")
        .send()
        .await
        .ok()
        .and_then(|r| r.item);
    let field = |k: &str| {
        plan.as_ref()
            .and_then(|i| i.get(k))
            .and_then(|v| v.as_s().ok())
            .map(|s| common::truncate_str(s, 300).to_string())
            .unwrap_or_default()
    };
    let (title, by) = (field("title"), field("executed_by"));
    let mut put = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", AttributeValue::S(team_id.to_string()))
        .item("sk", AttributeValue::S(ticket.sk()))
        .item("plan_id", AttributeValue::S(plan_id.to_string()))
        .item("task_id", AttributeValue::S(task_id.to_string()));
    if !title.is_empty() {
        put = put.item("plan_title", AttributeValue::S(title.clone()));
    }
    if !by.is_empty() {
        put = put.item("plan_by", AttributeValue::S(by.clone()));
    }
    // The ticket this one was opened for: its run is that ticket's run
    // (`common::one_run`).
    if let Some(src) = source.filter(|k| common::one_run::is_key(k)) {
        put = put.item("source_ticket", AttributeValue::S(src.to_ascii_uppercase()));
    }
    if let Err(e) = put.send().await {
        tracing::warn!(team_id, plan_id, task_id, error = %e, "Could not link the ticket to its plan");
        return;
    }
    // A run that started before the link was written.
    let Ok(found) = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .index_name("ticket-index")
        .key_condition_expression("team_id = :tid AND ticket_id = :ticket")
        .expression_attribute_values(":tid", AttributeValue::S(team_id.to_string()))
        .expression_attribute_values(":ticket", AttributeValue::S(ticket.ticket_id()))
        .send()
        .await
    else {
        return;
    };
    let want_repo = ticket.repo();
    for item in found.items() {
        let s = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).map(|s| s.as_str());
        if want_repo
            .as_deref()
            .is_some_and(|r| s("repo").map(str::to_lowercase).as_deref() != Some(r))
        {
            continue;
        }
        let Some(run_id) = s("run_id") else { continue };
        let mut update = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", AttributeValue::S(team_id.to_string()))
            .key("run_id", AttributeValue::S(run_id.to_string()))
            .condition_expression("attribute_exists(run_id)")
            .expression_attribute_values(":p", AttributeValue::S(plan_id.to_string()))
            .expression_attribute_values(":t", AttributeValue::S(task_id.to_string()));
        let mut set = vec!["plan_id = :p", "plan_task_id = :t"];
        if !title.is_empty() {
            set.push("plan_title = :pt");
            update = update.expression_attribute_values(":pt", AttributeValue::S(title.clone()));
        }
        if !by.is_empty() {
            set.push("plan_by = :pb");
            update = update.expression_attribute_values(":pb", AttributeValue::S(by.clone()));
        }
        if let Err(e) = update
            .update_expression(format!("SET {}", set.join(", ")))
            .send()
            .await
        {
            tracing::warn!(team_id, run_id, error = %e, "Could not mark the run as the plan's");
        }
    }
}

pub(crate) async fn get_install_id(
    state: &WorkerState,
    team_id: &str,
) -> Result<Option<u64>, Box<dyn std::error::Error + Send + Sync>> {
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S("META".to_string()))
        .send()
        .await?;

    Ok(result.item().and_then(|item| {
        item.get("github_install_id")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
    }))
}

async fn get_plan_repo(
    state: &WorkerState,
    team_id: &str,
    plan_id: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.plans_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(format!("PLAN#{plan_id}")))
        .send()
        .await?;

    Ok(result
        .item()
        .and_then(|item| item.get("repo").and_then(|v| v.as_s().ok()).cloned())
        .unwrap_or_default())
}

struct TaskData {
    status: String,
    title: String,
    description: String,
    acceptance_criteria: String,
    repo: Option<String>,
    destination: Option<String>,
    jira_project: Option<String>,
    depends_on: Option<String>,
}

async fn get_task(
    state: &WorkerState,
    team_id: &str,
    plan_id: &str,
    task_id: &str,
) -> Result<Option<TaskData>, Box<dyn std::error::Error + Send + Sync>> {
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.plans_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key(
            "sk",
            AttributeValue::S(format!("PLAN#{plan_id}#TASK#{task_id}")),
        )
        .send()
        .await?;

    let str_field = |item: &std::collections::HashMap<String, AttributeValue>, key: &str| {
        item.get(key).and_then(|v| v.as_s().ok()).cloned()
    };

    Ok(result.item().map(|item| TaskData {
        status: str_field(item, "status").unwrap_or_default(),
        title: str_field(item, "title").unwrap_or_default(),
        description: str_field(item, "description").unwrap_or_default(),
        acceptance_criteria: str_field(item, "acceptance_criteria").unwrap_or_default(),
        repo: str_field(item, "repo"),
        destination: str_field(item, "destination"),
        jira_project: str_field(item, "jira_project"),
        depends_on: str_field(item, "depends_on"),
    }))
}

/// A task whose ticket is filed. Its state comes from the ticket's runs
/// from here on (`common::plan_state`); filing it finishes nothing. Older
/// rows say `done`.
pub(crate) const FILED: &str = "filed";

const NO_JIRA_PROJECT: &str =
    "No Jira project is set for this task or as the team's default, so its ticket could not be filed.";
const NO_JIRA_APP: &str =
    "The CoderHelm Jira app is not connected (no create-ticket address), so the ticket could not be filed.";
const NO_REPO: &str =
    "Neither the task nor the plan names a repository, so no issue could be opened.";

/// Why the Jira app refused the ticket, in words.
fn jira_refused(status: u16, body: &str) -> String {
    let body = body.split_whitespace().collect::<Vec<_>>().join(" ");
    let body = common::truncate_str(&body, 300);
    if body.is_empty() {
        format!("The Jira app refused the ticket (HTTP {status}).")
    } else {
        format!("The Jira app refused the ticket (HTTP {status}): {body}")
    }
}

/// A task that could not be filed, with why.
async fn set_task_failed(
    state: &WorkerState,
    team_id: &str,
    plan_id: &str,
    task_id: &str,
    reason: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.plans_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key(
            "sk",
            AttributeValue::S(format!("PLAN#{plan_id}#TASK#{task_id}")),
        )
        .update_expression("SET #s = :s, failure_reason = :r")
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":s", AttributeValue::S("failed".to_string()))
        .expression_attribute_values(":r", AttributeValue::S(reason.to_string()))
        .send()
        .await?;
    Ok(())
}

/// Records who started the plan and when it first ran (kept from the first
/// time: drift is measured from it).
async fn mark_started(
    state: &WorkerState,
    team_id: &str,
    plan_id: &str,
    by: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let now = chrono::Utc::now().to_rfc3339();
    state
        .dynamo
        .update_item()
        .table_name(&state.config.plans_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(format!("PLAN#{plan_id}")))
        .condition_expression("attribute_exists(sk)")
        .update_expression("SET executed_at = if_not_exists(executed_at, :ea), executed_by = if_not_exists(executed_by, :eb)")
        .expression_attribute_values(":ea", AttributeValue::S(now))
        .expression_attribute_values(":eb", AttributeValue::S(by.to_string()))
        .send()
        .await?;
    Ok(())
}

async fn set_task_status(
    state: &WorkerState,
    team_id: &str,
    plan_id: &str,
    task_id: &str,
    status: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.plans_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key(
            "sk",
            AttributeValue::S(format!("PLAN#{plan_id}#TASK#{task_id}")),
        )
        .update_expression("SET #s = :s")
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":s", AttributeValue::S(status.to_string()))
        .send()
        .await?;
    Ok(())
}

async fn update_task_with_issue(
    state: &WorkerState,
    team_id: &str,
    plan_id: &str,
    task_id: &str,
    issue_number: u64,
    issue_url: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let now = chrono::Utc::now().to_rfc3339();
    state
        .dynamo
        .update_item()
        .table_name(&state.config.plans_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key(
            "sk",
            AttributeValue::S(format!("PLAN#{plan_id}#TASK#{task_id}")),
        )
        .update_expression(
            "SET #s = :s, issue_number = :in, issue_url = :iu, filed_at = :ca REMOVE failure_reason",
        )
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":s", AttributeValue::S(FILED.to_string()))
        .expression_attribute_values(":in", AttributeValue::N(issue_number.to_string()))
        .expression_attribute_values(":iu", AttributeValue::S(issue_url.to_string()))
        .expression_attribute_values(":ca", AttributeValue::S(now))
        .send()
        .await?;
    Ok(())
}

fn format_issue_body(description: &str, acceptance_criteria: &str) -> String {
    let mut body = description.to_string();
    if !acceptance_criteria.is_empty() {
        body.push_str("\n\n## Acceptance Criteria\n\n");
        body.push_str(acceptance_criteria);
    }
    body
}

fn split_repo(repo_full: &str) -> (&str, &str) {
    let mut parts = repo_full.splitn(2, '/');
    let owner = parts.next().unwrap_or("");
    let repo = parts.next().unwrap_or("");
    (owner, repo)
}

async fn load_jira_create_url(state: &WorkerState, team_id: &str) -> Option<String> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S("JIRA#config".to_string()))
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|item| {
            item.get("create_ticket_url")
                .and_then(|v| v.as_s().ok())
                .filter(|s| !s.is_empty())
                .cloned()
        })
}

async fn load_jira_default_project(state: &WorkerState, team_id: &str) -> Option<String> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S("JIRA#config".to_string()))
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|item| {
            item.get("default_project")
                .and_then(|v| v.as_s().ok())
                .filter(|s| !s.is_empty())
                .cloned()
        })
}

async fn load_jira_site_url(state: &WorkerState, team_id: &str) -> Option<String> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S("JIRA#config".to_string()))
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|item| {
            item.get("site_url")
                .and_then(|v| v.as_s().ok())
                .filter(|s| !s.is_empty())
                .cloned()
        })
}

async fn update_task_with_jira(
    state: &WorkerState,
    team_id: &str,
    plan_id: &str,
    task_id: &str,
    ticket_key: &str,
    ticket_url: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let now = chrono::Utc::now().to_rfc3339();
    state
        .dynamo
        .update_item()
        .table_name(&state.config.plans_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key(
            "sk",
            AttributeValue::S(format!("PLAN#{plan_id}#TASK#{task_id}")),
        )
        .update_expression(
            "SET #s = :s, jira_ticket_key = :jk, jira_ticket_url = :ju, filed_at = :ca REMOVE failure_reason",
        )
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":s", AttributeValue::S(FILED.to_string()))
        .expression_attribute_values(":jk", AttributeValue::S(ticket_key.to_string()))
        .expression_attribute_values(":ju", AttributeValue::S(ticket_url.to_string()))
        .expression_attribute_values(":ca", AttributeValue::S(now))
        .send()
        .await?;
    Ok(())
}

/// Process waiting tasks whose dependencies have been met (triggered by PR merge).
pub async fn continue_tasks(
    state: &WorkerState,
    msg: PlanTaskContinueMessage,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!(team_id = %msg.team_id, plan_id = %msg.plan_id, tasks = msg.tasks.len(), "Continuing waiting plan tasks");

    let install_id = get_install_id(state, &msg.team_id).await?;
    let Some(install_id) = install_id else {
        error!(team_id = %msg.team_id, "Team not found for plan task continue");
        return Ok(());
    };

    let plan_repo = get_plan_repo(state, &msg.team_id, &msg.plan_id).await?;

    let github = crate::clients::github::GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        install_id,
        &state.http,
    )?;

    let jira_create_url = load_jira_create_url(state, &msg.team_id).await;
    let jira_default_project = load_jira_default_project(state, &msg.team_id).await;
    let jira_site_url = load_jira_site_url(state, &msg.team_id).await;

    // Ensure labels
    let mut ensured_repos = std::collections::HashSet::new();
    for task_id in &msg.tasks {
        if let Ok(Some(task)) = get_task(state, &msg.team_id, &msg.plan_id, task_id).await {
            if task.destination.as_deref() == Some("jira") {
                continue;
            }
            let r = task
                .repo
                .as_deref()
                .filter(|r| !r.is_empty())
                .unwrap_or(&plan_repo);
            if !r.is_empty() && ensured_repos.insert(r.to_string()) {
                let (owner, repo) = split_repo(r);
                let _ = github.ensure_label(owner, repo, "coderhelm").await;
            }
        }
    }

    for task_id in &msg.tasks {
        let task = get_task(state, &msg.team_id, &msg.plan_id, task_id).await?;
        let Some(task) = task else {
            error!(task_id, "Task not found");
            continue;
        };

        set_task_status(state, &msg.team_id, &msg.plan_id, task_id, "running").await?;

        if task.destination.as_deref() == Some("jira") {
            let project_key = task
                .jira_project
                .as_deref()
                .filter(|s| !s.is_empty())
                .or(jira_default_project.as_deref())
                .unwrap_or("");

            if project_key.is_empty() {
                error!(task_id, "No Jira project configured for task");
                set_task_failed(state, &msg.team_id, &msg.plan_id, task_id, NO_JIRA_PROJECT)
                    .await?;
                continue;
            }

            let Some(ref url) = jira_create_url else {
                error!(task_id, "No Jira create-ticket URL configured");
                set_task_failed(state, &msg.team_id, &msg.plan_id, task_id, NO_JIRA_APP).await?;
                continue;
            };

            let description = format_issue_body(&task.description, &task.acceptance_criteria);
            let jira_repo = task
                .repo
                .as_deref()
                .filter(|r| !r.is_empty())
                .unwrap_or(&plan_repo);
            let mut jira_labels = vec!["coderhelm".to_string()];
            if !jira_repo.is_empty() {
                jira_labels.push(format!("coderhelm:{jira_repo}"));
            }
            let payload = common::left_out::clean(&serde_json::json!({
                "projectKey": project_key,
                "summary": task.title,
                "description": description,
                "labels": jira_labels,
            }));

            match state
                .http
                .post(url)
                .header("Content-Type", "application/json")
                .body(payload.to_string())
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    let body: serde_json::Value = resp.json().await.unwrap_or_default();
                    let ticket_key = body["key"].as_str().unwrap_or("UNKNOWN");
                    link_ticket_to_plan(
                        state,
                        &msg.team_id,
                        &msg.plan_id,
                        task_id,
                        PlanTicket::Jira(ticket_key),
                        None,
                    )
                    .await;
                    let ticket_url = if let Some(ref site) = jira_site_url {
                        format!("{}/browse/{}", site.trim_end_matches('/'), ticket_key)
                    } else {
                        String::new()
                    };
                    update_task_with_jira(
                        state,
                        &msg.team_id,
                        &msg.plan_id,
                        task_id,
                        ticket_key,
                        &ticket_url,
                    )
                    .await?;
                    info!(task_id, ticket_key, "Created Jira ticket for waiting task");
                }
                Ok(resp) => {
                    let status = resp.status().as_u16();
                    let body = resp.text().await.unwrap_or_default();
                    error!(task_id, status, body = %body, "Failed to create Jira ticket for waiting task");
                    let reason = jira_refused(status, &body);
                    set_task_failed(state, &msg.team_id, &msg.plan_id, task_id, &reason).await?;
                }
                Err(e) => {
                    error!(task_id, error = %e, "Failed to call Forge create-ticket for waiting task");
                    let reason =
                        format!("CoderHelm could not reach the Jira app to file the ticket: {e}");
                    set_task_failed(state, &msg.team_id, &msg.plan_id, task_id, &reason).await?;
                }
            }
        } else {
            let task_repo = task
                .repo
                .as_deref()
                .filter(|r| !r.is_empty())
                .unwrap_or(&plan_repo);
            if task_repo.is_empty() {
                error!(task_id, "No repo configured for task or plan");
                set_task_failed(state, &msg.team_id, &msg.plan_id, task_id, NO_REPO).await?;
                continue;
            }

            // A task written for a ticket that already has a live run is
            // that run's work: no issue of its own, so no second run.
            let named = common::one_run::named_ticket(&task.title, &task.description);
            if let Some(key) = named.as_deref() {
                if let Some(live) =
                    super::one_run::live_run(state, &msg.team_id, key, task_repo).await
                {
                    link_to_live_run(
                        state,
                        &msg.team_id,
                        &msg.plan_id,
                        task_id,
                        key,
                        task_repo,
                        &live,
                    )
                    .await?;
                    continue;
                }
            }
            let (owner, repo) = split_repo(task_repo);
            let issue_body = with_ticket_marker(
                format_issue_body(&task.description, &task.acceptance_criteria),
                named.as_deref(),
            );

            match github
                .create_issue(owner, repo, &task.title, &issue_body)
                .await
            {
                Ok((issue_number, issue_url)) => {
                    // Before the label: the label starts the run, and the
                    // run reads this to say it came from the plan.
                    link_ticket_to_plan(
                        state,
                        &msg.team_id,
                        &msg.plan_id,
                        task_id,
                        PlanTicket::Github {
                            repo: task_repo,
                            issue_number,
                        },
                        named.as_deref(),
                    )
                    .await;
                    if let Err(e) = github
                        .add_label(owner, repo, issue_number, "coderhelm")
                        .await
                    {
                        error!(task_id, issue_number, error = %e, "Failed to add coderhelm label");
                        let reason = format!("Issue #{issue_number} was opened, but GitHub refused the coderhelm label that starts its run: {e}");
                        set_task_failed(state, &msg.team_id, &msg.plan_id, task_id, &reason)
                            .await?;
                        continue;
                    }
                    update_task_with_issue(
                        state,
                        &msg.team_id,
                        &msg.plan_id,
                        task_id,
                        issue_number,
                        &issue_url,
                    )
                    .await?;
                    info!(
                        task_id,
                        issue_number, "Created GitHub issue for waiting task"
                    );
                }
                Err(e) => {
                    error!(task_id, error = %e, "Failed to create GitHub issue for waiting task");
                    let reason = format!("GitHub refused the issue for this task: {e}");
                    set_task_failed(state, &msg.team_id, &msg.plan_id, task_id, &reason).await?;
                }
            }
        }
    }

    super::plan_sync::refresh(state, &msg.team_id, &msg.plan_id).await;

    Ok(())
}
