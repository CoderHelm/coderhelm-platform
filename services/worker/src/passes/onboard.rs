use aws_sdk_dynamodb::types::AttributeValue;
use tracing::{error, info, warn};

use crate::agent::anthropic;
use crate::agent::provider::{ModelProvider, NoModelKey};
use crate::clients::github::GitHubClient;
use crate::models::{OnboardMessage, TokenUsage};
use crate::WorkerState;
use common::agent_file::Reason;

/// A repository's onboard state while its team has no model key: not
/// failed, waiting on a setting a person makes.
pub const NEEDS_MODEL_KEY: &str = "needs_model_key";

/// Run onboard pass: analyze each repo and commit .coderhelm/AGENTS.md.
pub async fn run(
    state: &WorkerState,
    msg: OnboardMessage,
    usage: &mut TokenUsage,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let reason = Reason::parse(&msg.reason).unwrap_or(Reason::Install);
    if reason.automatic() {
        // The sweep's regeneration: the agent file only, under its own
        // claim and checks (`passes::agent_file`).
        return super::agent_file::regenerate(state, msg, reason, usage).await;
    }
    info!(
        team_id = %msg.team_id,
        repos = msg.repos.len(),
        reason = reason.as_str(),
        "Starting onboard"
    );

    // Load team's Anthropic API key (required). A team without one yet
    // isn't a failure: each repository says it waits for the key, and
    // turning it on again after the key is added reads it.
    let provider = match ModelProvider::load_for_team(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
    )
    .await
    {
        Ok(p) => p,
        Err(e) => {
            let Some(missing) = NoModelKey::of(&*e) else {
                return Err(e);
            };
            info!(team_id = %msg.team_id, ?missing, repos = msg.repos.len(), "Onboard waits for a model key");
            for repo in &msg.repos {
                let full_name = format!("{}/{}", repo.owner, repo.name);
                set_onboard_status(
                    state,
                    &msg.team_id,
                    &full_name,
                    NEEDS_MODEL_KEY,
                    Some(NoModelKey::STATE),
                )
                .await;
            }
            return Ok(());
        }
    };

    let github = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    )?;

    // Load custom global instructions from DynamoDB (if any)
    let global_instructions = load_instructions(state, &msg.team_id, "INSTRUCTIONS#GLOBAL").await;

    for repo in &msg.repos {
        let mut repo = repo.clone();
        if repo.default_branch.is_empty() {
            repo.default_branch = github
                .get_default_branch(&repo.owner, &repo.name)
                .await
                .unwrap_or_else(|_| "main".to_string());
        }
        let repo = &repo;
        let repo_instructions = load_instructions(
            state,
            &msg.team_id,
            &format!("INSTRUCTIONS#REPO#{}/{}", repo.owner, repo.name),
        )
        .await;

        let full_name = format!("{}/{}", repo.owner, repo.name);
        // A repo turned on for the team gets its code graph built (once;
        // unless the graph was turned off for it), so the planner, coder and
        // reviewer have it from the first piece of work. A repo the
        // installation merely lists (not turned on) is not indexed.
        if repo_turned_on(state, &msg.team_id, &full_name).await {
            super::code_graph::availability(state, &msg.team_id, &full_name, msg.installation_id)
                .await;
        }
        match onboard_repo(
            state,
            &github,
            repo,
            &msg.team_id,
            &global_instructions,
            &repo_instructions,
            &provider,
            reason,
            usage,
        )
        .await
        {
            Ok(()) => {
                set_onboard_status(state, &msg.team_id, &full_name, "ready", None).await;
                // Store default branch for use by worker runs
                if !repo.default_branch.is_empty() {
                    let _ = state
                        .dynamo
                        .update_item()
                        .table_name(&state.config.repos_table_name)
                        .key(
                            "pk",
                            aws_sdk_dynamodb::types::AttributeValue::S(msg.team_id.clone()),
                        )
                        .key(
                            "sk",
                            aws_sdk_dynamodb::types::AttributeValue::S(format!("REPO#{full_name}")),
                        )
                        .update_expression("SET default_branch = :b")
                        .expression_attribute_values(
                            ":b",
                            aws_sdk_dynamodb::types::AttributeValue::S(repo.default_branch.clone()),
                        )
                        .send()
                        .await;
                }
            }
            Err(e) => {
                error!(repo = %full_name, error = %e, "Failed to onboard repo");
                set_onboard_status(
                    state,
                    &msg.team_id,
                    &full_name,
                    "failed",
                    Some(&e.to_string()),
                )
                .await;
            }
        }
    }

    refresh_global(state, &msg.team_id, &provider, usage).await;

    info!(team_id = %msg.team_id, "Onboard complete");

    Ok(())
}

/// Writes the team's overview (`AGENTS#GLOBAL`) again from every enabled
/// repository's agent file.
pub(crate) async fn refresh_global(
    state: &WorkerState,
    team_id: &str,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
) {
    // Update global agents overview from all enabled repos in DynamoDB
    let enabled_repos = state
        .dynamo
        .query()
        .table_name(&state.config.repos_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :prefix)")
        .expression_attribute_values(":pk", AttributeValue::S(team_id.to_string()))
        .expression_attribute_values(":prefix", AttributeValue::S("REPO#".to_string()))
        .send()
        .await
        .ok()
        .map(|r| {
            r.items()
                .iter()
                .filter(|item| {
                    item.get("enabled")
                        .and_then(|v| v.as_bool().ok())
                        .copied()
                        .unwrap_or(false)
                })
                .filter_map(|item| item.get("repo_name").and_then(|v| v.as_s().ok()).cloned())
                .collect::<Vec<String>>()
        })
        .unwrap_or_default();

    if !enabled_repos.is_empty() {
        // Pull each repo's AGENTS.md for context
        let mut repo_summaries: Vec<String> = Vec::new();
        for repo_name in &enabled_repos {
            let agents_md =
                load_instructions(state, team_id, &format!("AGENTS#REPO#{repo_name}")).await;
            if !agents_md.is_empty() {
                // Take first ~500 chars (overview + tech stack, not full file)
                let summary = if agents_md.len() > 500 {
                    format!("{}...", common::truncate_str(&agents_md, 500))
                } else {
                    agents_md
                };
                repo_summaries.push(format!("### {repo_name}\n{summary}"));
            }
        }

        // Use Anthropic to generate a proper org-level summary
        let global_content = if !repo_summaries.is_empty() {
            match generate_global_context(state, provider, &enabled_repos, &repo_summaries, usage)
                .await
            {
                Ok(content) => content,
                Err(e) => {
                    warn!(error = %e, "Failed to generate global context via Anthropic, using fallback");
                    fallback_global_context(&enabled_repos)
                }
            }
        } else {
            fallback_global_context(&enabled_repos)
        };

        if let Err(e) = state
            .dynamo
            .put_item()
            .table_name(&state.config.settings_table_name)
            .item("pk", AttributeValue::S(team_id.to_string()))
            .item("sk", AttributeValue::S("AGENTS#GLOBAL".to_string()))
            .item("content", AttributeValue::S(global_content))
            .item(
                "updated_at",
                AttributeValue::S(chrono::Utc::now().to_rfc3339()),
            )
            .send()
            .await
        {
            warn!(error = %e, "Failed to store global AGENTS.md");
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn onboard_repo(
    state: &WorkerState,
    github: &GitHubClient,
    repo: &crate::models::OnboardRepo,
    team_id: &str,
    global_instructions: &str,
    repo_instructions: &str,
    provider: &ModelProvider,
    reason: Reason,
    usage: &mut TokenUsage,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let full_name = format!("{}/{}", repo.owner, repo.name);
    info!(repo = %full_name, "Onboarding repo");

    // A repository turned on again keeps an agent file someone saved by
    // hand; it is marked out of date instead. Only the regenerate button
    // (which asks first) replaces it.
    let edited = reason == Reason::Install
        && super::agent_file::load_record(state, team_id, &full_name)
            .await
            .is_some_and(|r| r.edited);
    if edited {
        let why = vec!["the repository was turned on again".to_string()];
        if let Err(e) = common::agent_file::mark_out_of_date(
            &state.dynamo,
            &state.config.settings_table_name,
            team_id,
            &full_name,
            &why,
        )
        .await
        {
            warn!(repo = %full_name, error = %e, "Could not mark the agent file out of date");
        }
    } else {
        let started = chrono::Utc::now();
        let (agents_md, top_dirs) = generate_agents_md(
            github,
            repo,
            global_instructions,
            repo_instructions,
            provider,
            usage,
        )
        .await?;
        store_agents_md(
            state,
            team_id,
            &full_name,
            &agents_md,
            reason,
            &[],
            &top_dirs,
            started,
        )
        .await?;
    }

    // Generate and store VOICE.md in DynamoDB
    if let Err(e) = generate_voice_md(state, github, repo, team_id, provider, usage).await {
        warn!(repo = %full_name, error = %e, "Failed to generate VOICE.md");
    }

    Ok(())
}

/// Reads the repository (its tree and the files that shape the agent file,
/// `common::agent_file::files_to_read`) and writes its AGENTS.md. Returns
/// the text and the tree's top-level folders.
pub(crate) async fn generate_agents_md(
    github: &GitHubClient,
    repo: &crate::models::OnboardRepo,
    global_instructions: &str,
    repo_instructions: &str,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
) -> Result<(String, Vec<String>), Box<dyn std::error::Error + Send + Sync>> {
    let full_name = format!("{}/{}", repo.owner, repo.name);
    let tree = github
        .get_tree(&repo.owner, &repo.name, &repo.default_branch)
        .await?;
    let paths: Vec<String> = tree
        .iter()
        .filter(|e| e.entry_type == "blob")
        .map(|e| e.path.clone())
        .collect();
    let top_dirs = common::agent_file::top_dirs(&paths);

    let tree_str: String = tree
        .iter()
        .map(|e| format!("{} {}", e.entry_type, e.path))
        .collect::<Vec<_>>()
        .join("\n");
    let mut context_parts: Vec<String> =
        vec![format!("Repository: {full_name}\n\nTree:\n{tree_str}")];

    // The files that shape the file: the same list a push is checked
    // against, so a change to any of them makes it stale.
    for path in common::agent_file::files_to_read(&paths) {
        if let Ok(content) = github
            .read_file(&repo.owner, &repo.name, &path, &repo.default_branch)
            .await
        {
            // Limit each file to ~4KB to stay within context window
            let truncated = if content.len() > 4096 {
                format!("{}...(truncated)", common::truncate_str(&content, 4096))
            } else {
                content
            };
            context_parts.push(format!("--- {path} ---\n{truncated}"));
        }
    }

    let repo_context = context_parts.join("\n\n");

    // Build prompt
    let mut system = String::from(
        "You are an expert at analyzing code repositories. \
         Given a repo's file tree and key config files, generate a concise AGENTS.md file that describes:\n\
         1. Project overview (1-2 sentences). CRITICAL: Describe what THIS SPECIFIC REPO does — its unique role, what it deploys, what it serves. \
            Do NOT describe the overall product/organization. \
            BAD: 'CoderHelm is an AI coding platform...' \
            GOOD: 'Next.js dashboard that provides repo management and infrastructure visualization for the CoderHelm platform.' \
            GOOD: 'Rust Lambda backend (gateway + worker) that processes GitHub webhooks and runs AI agents.'\n\
         2. Tech stack and key dependencies\n\
         3. Directory structure with brief descriptions\n\
         4. Build and test commands, including every test suite (unit, integration, end-to-end) and how CI runs them\n\
         5. Code style and conventions observed (lint and format config)\n\
         6. Review and contribution guidance the repo states (agent guidance files, review guidelines, the pull request template)\n\
         7. Key files an AI agent should know about\n\n\
         Output ONLY the markdown content for AGENTS.md, no code fences.",
    );

    if !global_instructions.is_empty() {
        system.push_str(&format!(
            "\n\nGlobal custom instructions from the user:\n{global_instructions}"
        ));
    }
    if !repo_instructions.is_empty() {
        system.push_str(&format!(
            "\n\nRepo-specific custom instructions from the user:\n{repo_instructions}"
        ));
    }

    let client = provider.client();
    let agents_md = anthropic::converse_simple(
        &client,
        provider.primary_model_id(),
        &system,
        &repo_context,
        usage,
    )
    .await
    .map_err(|e| format!("Anthropic converse failed: {e:#}"))?;
    Ok((agents_md, top_dirs))
}

/// Stores a generated AGENTS.md (in DynamoDB, not committed to the repo)
/// with why it was written, and lists the team for the sweep.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn store_agents_md(
    state: &WorkerState,
    team_id: &str,
    full_name: &str,
    agents_md: &str,
    reason: Reason,
    after: &[String],
    top_dirs: &[String],
    started: chrono::DateTime<chrono::Utc>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let table = &state.config.settings_table_name;
    common::agent_file::store_generated(
        &state.dynamo,
        table,
        team_id,
        full_name,
        &common::agent_file::Generated {
            content: agents_md,
            reason,
            after,
            top_dirs,
            started,
        },
    )
    .await
    .map_err(|e| format!("DynamoDB put AGENTS.md failed: {e}"))?;
    if let Err(e) =
        common::settings_index::add(&state.dynamo, table, common::agent_file::INDEX, team_id).await
    {
        warn!(error = %e, "Could not list the team for the agent file sweep");
    }
    info!(repo = %full_name, reason = reason.as_str(), "Stored AGENTS.md in DynamoDB");
    Ok(())
}

async fn generate_voice_md(
    state: &WorkerState,
    github: &GitHubClient,
    repo: &crate::models::OnboardRepo,
    team_id: &str,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let full_name = format!("{}/{}", repo.owner, repo.name);

    // Collect recent PR descriptions and review comments for voice analysis
    let prs = github
        .list_pull_requests(&repo.owner, &repo.name, "closed", 10)
        .await
        .unwrap_or_default();

    let mut samples: Vec<String> = Vec::new();

    for pr in prs.as_array().unwrap_or(&vec![]).iter().take(10) {
        if let Some(body) = pr.get("body").and_then(|b| b.as_str()) {
            if !body.is_empty() {
                let truncated = if body.len() > 2048 {
                    common::truncate_str(body, 2048)
                } else {
                    body
                };
                samples.push(format!("--- PR description ---\n{truncated}"));
            }
        }
    }

    // Get recent commit messages
    let commits = github
        .list_commits(&repo.owner, &repo.name, &repo.default_branch, 20)
        .await
        .unwrap_or_default();

    for commit in commits.as_array().unwrap_or(&vec![]).iter().take(20) {
        if let Some(message) = commit.pointer("/commit/message").and_then(|m| m.as_str()) {
            samples.push(format!("--- Commit message ---\n{message}"));
        }
    }

    if samples.is_empty() {
        info!(repo = %full_name, "No PR/commit samples found, skipping VOICE.md");
        return Ok(());
    }

    let system = "You analyze code repository communication patterns (PR descriptions, commit messages, review comments) \
                  and generate a concise style guide. Output ONLY the markdown content, no code fences.";

    let prompt = format!(
        "Analyze these PR descriptions and commit messages from {full_name} and create a VOICE.md style guide.\n\n\
         {samples}\n\n\
         Generate a VOICE.md with these sections:\n\
         1. **Tone** — Formal/casual/terse? Emoji usage?\n\
         2. **Commit Messages** — Convention (conventional commits, imperative, etc.), typical length\n\
         3. **PR Descriptions** — Structure, level of detail, typical sections\n\
         4. **Language** — Technical jargon level, abbreviation patterns\n\
         5. **Examples** — 2-3 short examples of commit messages and PR titles matching this voice\n\n\
         Keep it under 80 lines. Be specific about observed patterns, not generic advice.\n\
         IMPORTANT: Do not use dashes (-) as list markers. Use numbered lists, asterisks (*), or plain prose instead.",
        samples = samples.join("\n\n")
    );

    let client = provider.client();
    let voice_md =
        anthropic::converse_simple(&client, provider.primary_model_id(), system, &prompt, usage)
            .await?;

    // Store VOICE.md in DynamoDB (not committed to repo)
    let voice_sk = format!("VOICE#REPO#{full_name}");
    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", AttributeValue::S(team_id.to_string()))
        .item("sk", AttributeValue::S(voice_sk))
        .item("content", AttributeValue::S(voice_md))
        .item(
            "updated_at",
            AttributeValue::S(chrono::Utc::now().to_rfc3339()),
        )
        .send()
        .await?;

    info!(repo = %full_name, "Stored VOICE.md in DynamoDB");
    Ok(())
}

/// Use Anthropic to generate a meaningful org-level context that explains how repos relate.
async fn generate_global_context(
    _state: &WorkerState,
    provider: &ModelProvider,
    repo_names: &[String],
    repo_summaries: &[String],
    usage: &mut TokenUsage,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let system = "You generate a concise Organization Agent Context document. \
                  Given summaries of each repository, produce a markdown document that:\n\
                  1. Starts with '# Organization Agent Context'\n\
                  2. Has a 2-3 sentence overview of what this organization builds\n\
                  3. Lists each repo with:\n\
                     - Its UNIQUE role (e.g. 'Next.js dashboard', 'Rust API + worker backend', 'CDK infrastructure')\n\
                     - ONE sentence describing what it does that the OTHER repos don't\n\
                     - Key tech (compact, e.g. 'Rust, CDK, DynamoDB')\n\
                  4. Ends with a 'Cross-repo conventions' section noting shared patterns (monorepo? shared infra? same CI?)\n\n\
                  CRITICAL: Each repo description must be UNIQUE and DIFFERENTIATED. Never describe two repos the same way. \
                  Focus on what makes each repo distinct from the others.\n\
                  Keep the entire document under 40 lines. Output markdown only, no code fences.";

    let prompt = format!(
        "Generate an Organization Agent Context for {} repositories:\n\n{}",
        repo_names.len(),
        repo_summaries.join("\n\n")
    );

    let client = provider.client();
    anthropic::converse_simple(&client, provider.primary_model_id(), system, &prompt, usage).await
}

/// Fallback when Anthropic call fails — simple list without AI enrichment.
fn fallback_global_context(repo_names: &[String]) -> String {
    let entries: Vec<String> = repo_names
        .iter()
        .map(|name| format!("- **{name}**"))
        .collect();
    format!(
        "# Organization Agent Context\n\n\
         This organization has {} repositories configured with CoderHelm:\n\n\
         {}\n",
        repo_names.len(),
        entries.join("\n")
    )
}

pub(crate) async fn load_instructions(state: &WorkerState, team_id: &str, sk: &str) -> String {
    match state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(sk.to_string()))
        .send()
        .await
    {
        Ok(output) => output
            .item()
            .and_then(|item| item.get("content"))
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default(),
        Err(e) => {
            warn!(error = %e, "Failed to load instructions");
            String::new()
        }
    }
}

async fn set_onboard_status(
    state: &WorkerState,
    team_id: &str,
    repo: &str,
    status: &str,
    error_msg: Option<&str>,
) {
    let now = chrono::Utc::now().to_rfc3339();
    let mut update = state
        .dynamo
        .update_item()
        .table_name(&state.config.repos_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(format!("REPO#{repo}")))
        .update_expression(if error_msg.is_some() {
            "SET onboard_status = :s, onboard_error = :e, updated_at = :t"
        } else {
            "SET onboard_status = :s, updated_at = :t REMOVE onboard_error"
        })
        .expression_attribute_values(":s", AttributeValue::S(status.to_string()))
        .expression_attribute_values(":t", AttributeValue::S(now));

    if let Some(err) = error_msg {
        update = update.expression_attribute_values(":e", AttributeValue::S(err.to_string()));
    }

    if let Err(e) = update.send().await {
        warn!(error = %e, repo = %repo, "Failed to update onboard status");
    }
}

/// Whether the team turned `repo` on (its REPO# item says `enabled`).
async fn repo_turned_on(state: &WorkerState, team_id: &str, repo: &str) -> bool {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.repos_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(format!("REPO#{repo}")))
        .projection_expression("enabled")
        .send()
        .await
        .ok()
        .and_then(|o| o.item().cloned())
        .and_then(|it| it.get("enabled").and_then(|v| v.as_bool().ok()).copied())
        .unwrap_or(false)
}
