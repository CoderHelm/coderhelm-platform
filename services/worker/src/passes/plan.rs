use serde_json::json;
use tracing::{info, warn};

use crate::agent::llm::{self, ToolDefinition, ToolExecutor};
use crate::agent::mcp;
use crate::agent::provider;
use crate::agent::provider::ModelProvider;
use crate::clients::github::GitHubClient;
use crate::models::{TicketMessage, TokenUsage};
use crate::WorkerState;

/// The planner's logic version. Part of every cached plan's key: bump it on
/// any change to how plans are made or what a plan must carry, so a plan
/// written by an older planner is never reused.
pub const PLANNER_VERSION: &str =
    "2026-11-15.intent-history-env-near-match-stop-rules-data-rules-cross-repo-asking-reproduce-decision-reask-series-habits-sections";

/// The openspec file holding the plan's end-to-end checklist, readable.
pub const END_TO_END_FILE: &str = "end_to_end.md";

/// What the planner reads that was written for a person's machine, and
/// what it writes for after the pull request.
pub const PLANNER_READERS: [common::host_steps::Reader; 5] = [
    common::host_steps::Reader::Plan,
    common::host_steps::Reader::OutsideSteps,
    common::host_steps::Reader::RepoGuidance,
    common::host_steps::Reader::TeamItems,
    common::host_steps::Reader::TicketText,
];

/// The cached plan's file holding its key.
pub const PLAN_KEY_FILE: &str = "plan_key.txt";

/// The cached plan's file naming the run that made it (or took it up): a
/// continuation of that run reuses the plan whatever its key now says.
pub const PLAN_RUN_FILE: &str = "plan_run.txt";

/// Records `run_id` as the run whose plan the cached files are.
/// The tools the outside steps use, whose health the planner is told.
const OUTSIDE_TOOLS: &[&str] = &[
    "check_url",
    "query_content",
    "github_history",
    "start_workflow",
    "write_content",
];

pub async fn mark_plan_run(state: &WorkerState, msg: &TicketMessage, run_id: &str) {
    write_plan_run(state, msg, run_id).await;
    // This plan is the run's now, whatever it dropped before.
    if is_dropped(state, &msg.team_id, run_id).await {
        say_dropped(state, msg, run_id, "").await;
    }
}

/// The cached plan belongs to no run: the run's next step plans again
/// instead of taking up a plan that was not usable.
pub async fn unmark_plan_run(state: &WorkerState, msg: &TicketMessage) {
    write_plan_run(state, msg, "").await
}

/// The run field that says its saved plan is not to be built.
const PLAN_DROPPED: &str = "plan_dropped";

/// The saved plan is not to be built: neither the run that starts next (by
/// its run or by its key) nor a later step of this one takes it up. Said on
/// the run as well as on the plan's files, so that one write that fails
/// doesn't bring the plan back ([`is_dropped`]).
pub async fn drop_saved_plan(state: &WorkerState, msg: &TicketMessage, run_id: &str) {
    say_dropped(state, msg, run_id, "yes").await;
    unmark_plan_run(state, msg).await;
    let prefix = crate::passes::openspec_prefix(
        &msg.team_id,
        &msg.ticket_id,
        &msg.repo_owner,
        &msg.repo_name,
    );
    if let Err(e) = state
        .s3
        .delete_object()
        .bucket(&state.config.bucket_name)
        .key(format!("{prefix}/{PLAN_KEY_FILE}"))
        .send()
        .await
    {
        warn!(error = %e, "Could not drop the saved plan's key");
    }
}

async fn say_dropped(state: &WorkerState, msg: &TicketMessage, run_id: &str, said: &str) {
    let sets = [(PLAN_DROPPED, crate::passes::attr_s(said))];
    let runs = crate::passes::local_run::tables(state);
    if let Err(e) = runs.set_run(&msg.team_id, run_id, &sets).await {
        warn!(run_id, error = %e, "Could not say on the run whether its plan is dropped");
    }
}

/// Whether the plan whose run file names `owner` was dropped: it belongs to
/// no run ([`unmark_plan_run`]), or that run dropped it.
pub async fn is_dropped(state: &WorkerState, team_id: &str, owner: &str) -> bool {
    let owner = owner.trim();
    owner.is_empty()
        || !crate::passes::local_run::land::rec_text(state, team_id, owner, PLAN_DROPPED)
            .await
            .is_empty()
}

async fn write_plan_run(state: &WorkerState, msg: &TicketMessage, run_id: &str) {
    let prefix = crate::passes::openspec_prefix(
        &msg.team_id,
        &msg.ticket_id,
        &msg.repo_owner,
        &msg.repo_name,
    );
    if let Err(e) = state
        .s3
        .put_object()
        .bucket(&state.config.bucket_name)
        .key(format!("{prefix}/{PLAN_RUN_FILE}"))
        .body(run_id.as_bytes().to_vec().into())
        .content_type("text/plain")
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not record which run the plan belongs to");
    }
}

/// The key a plan is cached under: everything that can change the plan.
/// The ticket's content (title, body, images; a Jira comment that re-runs
/// the ticket rides in the body), what memory recalled for it (team lessons
/// included), the ticket's history (earlier runs, how their PRs ended,
/// lessons, people's notes), the planner's version, and the plan review it
/// goes through (`skills::plan_review_key`: the review's version and each
/// reviewing team agent's text), so a reused plan never skips a review.
pub fn plan_cache_key(
    context_hash: &str,
    memory_context: &str,
    history_digest: &str,
    team_instructions: &str,
    review_key: &str,
) -> String {
    let memory = common::sha256_hex(&[memory_context]);
    let instructions = common::sha256_hex(&[team_instructions]);
    common::sha256_hex(&[
        PLANNER_VERSION,
        context_hash,
        &memory,
        history_digest,
        &instructions,
        review_key,
    ])
}

/// Whether a draft plan is one the team's agents review: a plan of work,
/// not a finding that nothing is needed or a question back, and one that
/// parsed.
pub fn reviewable(files: &PlanResult) -> bool {
    let tasks = files.tasks.trim_start();
    !tasks.is_empty()
        && !files.proposal.trim().is_empty()
        && !tasks.starts_with("NO_CHANGES_NEEDED")
        && !tasks.starts_with("CLARIFICATION_NEEDED")
}

/// The draft as the reviewing agents read it: proposal, spec and tasks.
pub fn review_draft(files: &PlanResult) -> String {
    let mut out = format!("## proposal.md\n{}\n", files.proposal.trim());
    if !files.spec.trim().is_empty() {
        out.push_str(&format!("\n## spec.md\n{}\n", files.spec.trim()));
    }
    out.push_str(&format!("\n## tasks.md\n{}\n", files.tasks.trim()));
    out
}

/// What the planner is told after the review: the notes as advice, and to
/// answer with only the files the notes change (see
/// `common::run_questions::CHANGED_FILES_ONLY`).
pub fn revision_prompt(advice: &str) -> String {
    format!(
        "{advice}\n\nRevise your plan once with these notes: change it only where a note points \
         to a real gap for this change. {}",
        common::run_questions::CHANGED_FILES_ONLY
    )
}

/// The draft with the revision's files over it (see `plan_sections::merge`):
/// a file the revision wrote in full replaces the draft's, anything else
/// keeps the draft's. A revision that turns the plan into a directive
/// (nothing needed, a question) is not taken from a review's notes. The
/// decision on where the fix belongs stays the draft's: it was checked
/// against the planner's trace, and a review doesn't move it. True when the
/// revision changed a file.
pub fn take_revision(
    draft: PlanResult,
    text: &str,
    intent: super::triage::TicketIntent,
) -> (PlanResult, bool) {
    use super::plan_sections::{read, valid, State, FILES};
    let answer = read(text);
    let wrote = |n: &str| answer.state(n) == State::Complete && valid(n, answer.complete(n));
    if wrote("tasks.md") && super::plan_sections::directive(answer.complete("tasks.md")) {
        return (draft, false);
    }
    let took = FILES.iter().any(|n| wrote(n));
    let fix = draft.fix.clone();
    let (mut out, _) = super::plan_sections::merge(draft, plan_of(&answer, intent), &answer);
    out.fix = fix;
    (out, took)
}

/// Reads a revision's reply over the plan before it (see
/// `plan_sections::merge`): a reply that failed, or came back empty, cut
/// off or malformed, never replaces a valid file. `answer` becomes the
/// reply's own blocks.
fn revise(
    files: &mut PlanResult,
    answer: &mut super::plan_sections::Answer,
    reply: Result<String, Box<dyn std::error::Error + Send + Sync>>,
    intent: super::triage::TicketIntent,
    ticket_id: &str,
    what: &str,
) {
    let text = match reply {
        Ok(t) => t,
        Err(e) => {
            warn!(ticket_id = %ticket_id, error = %e, what, "Plan revision failed; the plan before it stands");
            return;
        }
    };
    let read = super::plan_sections::read(&text);
    let revised = plan_of(&read, intent);
    let (merged, lost) = super::plan_sections::merge(std::mem::take(files), revised, &read);
    if !lost.is_empty() {
        warn!(ticket_id = %ticket_id, files = ?lost, what, "Plan revision lost files (cut off or empty); the earlier ones stand");
    }
    *files = merged;
    *answer = read;
}

/// A repair's options: the planner's own, a few turns to finish the files
/// (a cut file continues where it stopped); the second repair with twice
/// the output budget (up to what the model accepts) and more effort.
fn repair_opts(plan_opts: llm::ConverseOptions, repair: u32) -> llm::ConverseOptions {
    if repair <= 1 {
        llm::ConverseOptions {
            max_turns: 3,
            ..plan_opts
        }
    } else {
        llm::ConverseOptions {
            max_turns: 3,
            max_tokens: plan_opts.max_tokens.saturating_mul(2),
            effort: Some("xhigh"),
            ..plan_opts
        }
    }
}

/// Result of the plan pass: the four openspec files.
#[derive(Clone, Default)]
pub struct PlanResult {
    pub proposal: String,
    pub design: String,
    pub tasks: String,
    pub spec: String,
    /// Per-repo task breakdown. Empty = single-repo (use msg.repo_owner/repo_name).
    pub repo_tasks: Vec<RepoTasks>,
    /// Where the fix belongs, as the planner decided it. `None` for plans
    /// written before the decision existed: those are code plans.
    pub fix: Option<super::fix_location::FixDecision>,
}

/// Records which model wrote the run's plan, and why when it isn't the
/// planning model the team chose.
pub async fn record_plan_model(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    model: &str,
    note: &str,
) {
    if run_id.is_empty() {
        return;
    }
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", super::attr_s(team))
        .key("run_id", super::attr_s(run_id))
        .condition_expression("attribute_exists(run_id)")
        .update_expression("SET planned_with = :m, plan_model_note = :n")
        .expression_attribute_values(":m", super::attr_s(model))
        .expression_attribute_values(":n", super::attr_s(note))
        .send()
        .await;
}

/// Tasks scoped to a specific repo for multi-repo orchestration.
#[derive(Clone, Debug)]
pub struct RepoTasks {
    pub owner: String,
    pub name: String,
    pub tasks: String,
}

/// The approach a person saw before giving the ticket, as the planner is
/// told it: its starting point. Empty when none was made.
pub fn starting_approach(given: Option<&common::foryou::Given>) -> String {
    given
        .map(|g| common::ticket_approach::planner_block(&g.approach))
        .unwrap_or_default()
}

/// A hash of the starting approach on the ticket's give (empty without
/// one), for the plan's cache key: a plan made without it is not reused
/// once there is one.
pub async fn approach_digest(state: &WorkerState, msg: &TicketMessage) -> String {
    common::foryou::read_given(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
        &msg.ticket_id,
    )
    .await
    .map(|g| g.approach)
    .filter(|a| !a.trim().is_empty())
    .map(|a| common::sha256_hex(&[&a]))
    .unwrap_or_default()
}

#[allow(clippy::too_many_arguments)]
pub async fn run(
    state: &WorkerState,
    msg: &TicketMessage,
    github: &GitHubClient,
    triage: &super::triage::TriageResult,
    repo_instructions: &str,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
    run_id: &str,
    ticket_history: &super::ticket_history::TicketHistory,
    check_files: bool,
) -> Result<PlanResult, Box<dyn std::error::Error + Send + Sync>> {
    let intent = triage.intent;
    // Fetch all enabled repos for this team so the planner can explore cross-repo
    let team_repos = fetch_team_repos(state, &msg.team_id).await;
    let default_repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let repos_list = if team_repos.is_empty() {
        format!("- {default_repo} (this repo)")
    } else {
        team_repos
            .iter()
            .map(|r| {
                if r == &default_repo {
                    format!("- {r} (this repo — default)")
                } else {
                    format!("- {r}")
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
    };

    let team_block = super::team_instructions_block(&msg.team_instructions);
    let instructions_block = if repo_instructions.is_empty() {
        String::new()
    } else {
        format!(
            "\n\n## Repository Context (AGENTS.md)\nUse this to understand the repo structure and conventions. \
             This should reduce or eliminate the need to browse the file tree:\n\n{repo_instructions}"
        )
    };

    // Repos with "Require tests" on: the checklist carries the test tasks, so the
    // implementation pass (which works task by task) writes them.
    let tests_block =
        if super::review_pr::tests_required(state, &msg.team_id, &msg.repo_owner, &msg.repo_name)
            .await
        {
            "\n\n## Tests are required in this repo\n\
         tasks.md MUST include the test work: for every task that adds or changes behavior, add a \
         task that adds or updates the tests covering it, at the exact test file path, following \
         the repo's test conventions from AGENTS.md / CLAUDE.md (and nested ones such as \
         `e2e/CLAUDE.md`) — find the nearest existing test for the same code with your tools. \
         Include any e2e coverage bookkeeping the repo documents (e.g. adding a new spec to its \
         test map). No test tasks for pure refactors, docs, copy, styling, config values, \
         dependency bumps or generated files."
        } else {
            ""
        };
    // Every repository: a change a person sees, where the repository has an
    // end-to-end suite, plans its spec (enforced after the build by
    // `common::preview::e2e_need`).
    let tests_block = format!(
        "{tests_block}\n\n## End-to-end tests\n\
         When the change alters what a person sees in the browser and the repository has an \
         end-to-end suite, tasks.md MUST include a task that writes or updates the end-to-end spec \
         for the new behaviour, at its exact path in the suite, following the suite's conventions \
         (page objects, tags, area labels, test map)."
    );
    // The repository's code map, brought to this run's base: only the
    // sections the changes since its stamp touched are written again
    // (`common::code_map`). The planner starts from it instead of
    // exploring the layout again.
    let code_map = match super::code_map::refresh(
        state,
        github,
        provider,
        usage,
        &msg.team_id,
        &msg.repo_owner,
        &msg.repo_name,
        &msg.base_branch,
    )
    .await
    {
        Some(m) => {
            super::code_map::record_refresh(state, &msg.team_id, run_id, &m.record).await;
            m.block
        }
        None => String::new(),
    };
    // How CoderHelm would do it, when a person asked for that before giving
    // the ticket (`common::ticket_approach`): the plan starts from it.
    let given = common::foryou::read_given(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
        &msg.ticket_id,
    )
    .await;
    let system = planner_system(&PlannerSystem {
        owner: &msg.repo_owner,
        repo: &msg.repo_name,
        repos_list: &repos_list,
        many_repos: team_repos.len() > 1,
        instructions_block: &instructions_block,
        code_map: &code_map,
        team_block: &team_block,
        tests_block: &tests_block,
        approach_block: &starting_approach(given.as_ref()),
        intent,
    });
    // The planner's strategy (a prompt variant picked by settled value per
    // dollar) and its budget brief. A plan that continues or is redone keeps
    // the strategy it started with.
    let planner_pick = super::earned::pick_for_run(
        state,
        &msg.team_id,
        run_id,
        common::rewards::event::AGENT_PLANNER,
        &default_repo,
        super::earned::work_kind(&triage.complexity),
    )
    .await;
    // The plan's calls are held to its budget while it is written.
    let _planner_budget = super::earned::bind_unit_budget(
        common::rewards::event::AGENT_PLANNER,
        planner_pick.budget_tokens,
    );
    let system = format!("{system}{}", planner_pick.block(_planner_budget.is_some()));
    // Later texts are made from the plan, and its files may go on the branch.
    let system = format!("{system}\n\n{}", common::steer::STAYS_HERE);

    let has_images = !msg.image_attachments.is_empty();
    let image_hint = if has_images {
        "\n\n**Note:** This issue includes image attachments (screenshots, mockups, or designs) below the text. \
         Study them carefully — they may show UI designs to replicate, error messages to fix, \
         or visual specifications that define what to build. Use the images as primary context alongside the text."
    } else {
        ""
    };

    let prompt = planner_prompt(&PlannerAsk {
        title: &msg.title,
        summary: &triage.summary,
        body: &msg.body,
        image_hint,
        intent,
        complexity: &triage.complexity,
    });
    // The ticket's history comes right after the issue's own text, then
    // the answers people gave to an earlier run's questions, word for word.
    let prompt = match msg.ticket_history_note.as_deref() {
        Some(h) if !h.trim().is_empty() => format!("{prompt}{h}"),
        _ => prompt,
    };
    // The tickets linked to this one: their acceptance criteria are part
    // of the change (`related_tickets`).
    let prompt = format!(
        "{prompt}{}{}",
        common::run_questions::answers_note(&msg.answers),
        common::related_tickets::plan_note(&msg.related)
    );
    // One part of a numbered series: the other parts' pull requests, so
    // the plan builds on them (see `series`).
    let series_part = super::series::of_ticket(&msg.title, &msg.body);
    let siblings = if series_part.is_some() {
        super::series::find(
            github,
            &msg.repo_owner,
            &msg.repo_name,
            &msg.ticket_id,
            &msg.title,
            &msg.body,
        )
        .await
    } else {
        Vec::new()
    };
    let prompt = format!(
        "{prompt}{}",
        super::series::planner_note(series_part, &default_repo, &siblings)
    );

    let mut tools = read_only_tools();

    // Only load MCP plugins if the issue body contains URLs or external references
    let has_external_refs = msg.body.contains("http://")
        || msg.body.contains("https://")
        || msg.body.contains("notion.so")
        || msg.body.contains("jira")
        || msg.body.contains("confluence");

    // Load MCP plugins and their cached tool schemas
    let mut loaded_mcp_plugins = Vec::new();
    if has_external_refs {
        let mcp_table = if state.config.mcp_configs_table_name.is_empty() {
            &state.config.settings_table_name
        } else {
            &state.config.mcp_configs_table_name
        };
        let mcp_plugins = mcp::merge_plugins(
            mcp::load_team_plugins(
                &state.dynamo,
                &state.kms,
                mcp_table,
                &state.config.secrets_key_id,
                &msg.team_id,
            )
            .await,
            mcp::load_remote_plugins(
                &state.dynamo,
                &state.kms,
                &msg.team_id,
                &mcp::RemoteScope {
                    table: mcp_table,
                    key_id: &state.config.secrets_key_id,
                    user: super::requester_email(msg),
                    actor: format!("planner, run {run_id}"),
                    read_only: true,
                },
            )
            .await,
        );

        for plugin in &mcp_plugins {
            // Try S3 cache first, then invoke proxy to list tools
            let Some(schemas) = mcp::schemas_for(
                &state.s3,
                &state.config.bucket_name,
                &state.lambda,
                &state.config.mcp_proxy_function_name,
                plugin,
            )
            .await
            else {
                continue;
            };

            let mcp_tool_defs = mcp::to_tool_definitions(&plugin.server_id, &schemas);
            tools.extend(mcp_tool_defs);
            loaded_mcp_plugins.push(plugin.clone());
        }

        // Filter MCP tools for plan pass — only keep read-only tools.
        // Remote servers were already filtered by what each tool says it does.
        let hinted = mcp::hint_filtered(&loaded_mcp_plugins);
        tools.retain(|t| {
            // Keep all built-in tools (no server_id__ prefix)
            if !t.name.contains("__") {
                return true;
            }
            if t.name
                .split_once("__")
                .is_some_and(|(sid, _)| hinted.contains(sid))
            {
                return true;
            }
            // Everything else keeps its risk from the one tool registry:
            // only read-only connection tools stay.
            common::tool_registry::is_read_only(&t.name)
        });
    }

    // Add MCP context to system prompt if we have active plugins
    let mut full_system = system.clone();
    if !loaded_mcp_plugins.is_empty() {
        let plugin_lines: Vec<String> = loaded_mcp_plugins
            .iter()
            .map(|p| format!("- {}", p.server_id))
            .collect();
        full_system.push_str(&format!(
            "\n\nYou have tool-call access to these MCP servers. \
             Only use them if the issue description contains URLs or explicit references \
             to external sources:\n{}",
            plugin_lines.join("\n")
        ));
    }
    for plugin in &loaded_mcp_plugins {
        if let Some(ref prompt) = plugin.custom_prompt {
            full_system.push_str(&format!(
                "\n\n## MCP Server: {}\n{}",
                plugin.server_id, prompt
            ));
        }
    }

    // Live systems the team connected for this repo, if any: read-only lookups
    // so the plan and the code rest on the system's real shape.
    let live = super::live_sources::LiveSources::load(
        state,
        super::live_sources::Role::Planner,
        &msg.team_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        0,
    )
    .await
    .map(|l| {
        l.with_run(
            run_id,
            super::skills::ticket_origin(
                &msg.repo_owner,
                &msg.repo_name,
                &msg.ticket_id,
                msg.issue_number,
            ),
        )
    });
    if let Some(l) = &live {
        tools.extend(l.tools());
        full_system.push_str(&l.prompt_section());
    }
    // Repository history through the GitHub App: no setup.
    let history = super::github_history::GithubHistory::new(
        &msg.team_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        team_repos.clone(),
        "planner",
        0,
    )
    .with_run(
        run_id,
        super::skills::ticket_origin(
            &msg.repo_owner,
            &msg.repo_name,
            &msg.ticket_id,
            msg.issue_number,
        ),
    );
    tools.push(super::github_history::tool());
    full_system.push_str(super::github_history::prompt_line());
    // The code graph: what a change reaches, so the plan names every
    // affected file and repository. A repo without a graph yet gets its
    // first build queued here.
    let graphs = super::code_graph::RepoGraphs::load(
        state,
        &msg.team_id,
        msg.installation_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        team_repos.clone(),
        "planner",
        0,
    )
    .await
    .with_run(
        run_id,
        super::skills::ticket_origin(
            &msg.repo_owner,
            &msg.repo_name,
            &msg.ticket_id,
            msg.issue_number,
        ),
    )
    // The app map: what the planned files are to the team's other
    // repositories, screens and services (`run_map`).
    .load_map(state)
    .await;
    super::code_graph::offer(
        &graphs,
        super::code_graph::Role::Planner,
        &mut tools,
        &mut full_system,
    );
    // What the repository lets the run do itself (its CMS read API, deploy
    // and end-to-end workflows, migrations and fixtures folders): the
    // planner decides each outside step against it, and queries content
    // before writing about it.
    let abilities = {
        let env =
            super::load_codegen_env(state, &msg.team_id, &msg.repo_owner, &msg.repo_name).await;
        let staging_write = super::feature::load_connection(
            state,
            &msg.team_id,
            &format!("{}/{}", msg.repo_owner, msg.repo_name),
        )
        .await
        .is_some();
        super::outside_work::load(
            github,
            &msg.repo_owner,
            &msg.repo_name,
            &msg.base_branch,
            &env,
            staging_write,
        )
        .await
    };
    if let Some(s) = &abilities.source {
        let mut t = super::outside_work::tool(s);
        super::release_plan::add_dataset_param(&mut t, &abilities.datasets);
        tools.push(t);
    }
    full_system.push_str(&abilities.prompt_section());
    // Tools that failed on this installation in the last few minutes: the
    // plan goes around them, never through a person.
    full_system.push_str(&common::tool_health::prompt_section(
        &common::tool_health::degraded_now(msg.installation_id, OUTSIDE_TOOLS),
    ));
    // Instructions written for a person's machine, and the steps the plan
    // writes for after the pull request: one rule for every step.
    // The team's ticket tracker is among them: a step on Jira (filing the
    // follow-up tickets an audit drafts) is CoderHelm's, never "connect Jira".
    full_system.push_str(&common::host_steps::section(
        &PLANNER_READERS,
        &super::followups::planner_caps(state, msg, github).await,
    ));
    // How it releases: each environment's deploy trigger, the migration
    // workflow, each environment's dataset, expand and contract.
    full_system.push_str(&abilities.release.prompt_section());
    // `check_url` on the team's own public pages.
    let web = super::web_check::WebCheck::load(
        state,
        &msg.team_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        "planner",
        0,
        &format!("{}\n{}", msg.title, msg.body),
    )
    .await
    .with_run(
        run_id,
        super::skills::ticket_origin(
            &msg.repo_owner,
            &msg.repo_name,
            &msg.ticket_id,
            msg.issue_number,
        ),
    );
    tools.push(super::web_check::tool());
    full_system.push_str(&web.prompt_section());
    // A bug is reproduced on the base before code is planned: the planner
    // runs the ticket's inputs through the current code (`reproduce`).
    let is_bug = intent == super::triage::TicketIntent::Bug;
    let reproducer = super::reproduce::Reproducer::new(
        super::test_bug::Runner {
            state,
            github,
            owner: &msg.repo_owner,
            repo: &msg.repo_name,
            team_id: &msg.team_id,
            run_id,
            provider,
        },
        &msg.base_branch,
    );
    if is_bug {
        if reproducer.can_run() {
            tools.push(super::reproduce::tool());
        }
        full_system.push_str(&super::reproduce::prompt_section(reproducer.can_run()));
    }
    let ops = super::ops_tools::OpsTools::load(
        state,
        &msg.team_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        "planner",
        0,
    )
    .await
    .map(|o| {
        o.with_run(
            run_id,
            super::skills::ticket_origin(
                &msg.repo_owner,
                &msg.repo_name,
                &msg.ticket_id,
                msg.issue_number,
            ),
        )
    });
    if let Some(o) = &ops {
        tools.extend(o.tools());
        full_system.push_str(&o.prompt_section());
    }
    // The team's own written skills, read-only guidance.
    let skills = super::skills::TeamSkills::load(
        state,
        &msg.team_id,
        super::skills::Reader::Planner,
        super::skills::ticket_origin(
            &msg.repo_owner,
            &msg.repo_name,
            &msg.ticket_id,
            msg.issue_number,
        ),
        // The files aren't known before the plan: an item scoped to paths
        // is named for the planner to read if the plan touches them.
        super::skills::Work::new(
            format!("{}/{}", msg.repo_owner, msg.repo_name),
            &["planner"],
            Vec::new(),
        ),
    )
    .await
    .map(|s| {
        s.with_run(Some(run_id))
            .with_task(&format!("Planning: {}", msg.title))
    });
    if let Some(s) = &skills {
        tools.extend(s.tools());
        s.offer(&tools);
        full_system.push_str(&s.prompt_section());
        s.record_applied(state).await;
    }

    // Knowledge bases the team attached to the planner.
    let knowledge = super::knowledge::KnowledgeTools::load(
        state,
        &msg.team_id,
        "planner",
        super::requester_email(msg),
    )
    .await
    .map(|k| k.for_run(run_id));
    if let Some(k) = &knowledge {
        tools.extend(k.tools());
        full_system.push_str(&k.prompt_section());
    }

    let executor = CombinedToolExecutor {
        read_only: ReadOnlyToolExecutor {
            github,
            default_owner: &msg.repo_owner,
            default_repo: &msg.repo_name,
            base_branch: &msg.base_branch,
            allowed_repos: &team_repos,
            read_paths: std::sync::Mutex::new(Vec::new()),
            consulted: Default::default(),
            branches: Default::default(),
            team: Some((state, &msg.team_id)),
        },
        mcp_plugins: &loaded_mcp_plugins,
        lambda: &state.lambda,
        mcp_proxy_function_name: &state.config.mcp_proxy_function_name,
        history: Some(&history),
        graphs: Some(&graphs),
        ops: ops.as_ref(),
        live: live.as_ref(),
        skills: skills.as_ref(),
        knowledge: knowledge.as_ref(),
        web: Some(&web),
        abilities: Some(&abilities),
        repro: is_bug.then_some(&reproducer),
        state,
    };

    // Explore before planning: what the ticket's own words find in the
    // repository goes to the planner with the ticket, so the plan extends
    // it (a plan once added a second map beside the one it needed).
    let found = super::plan_shape::existing_for_ticket(
        &executor.read_only,
        &default_repo,
        &msg.title,
        &msg.body,
    )
    .await;
    let existing_names = super::plan_shape::existing_names(&found);
    // Whether the repository has an end-to-end suite: a criterion a person
    // sees is then planned with a test in it (`plan_shape::criteria_gaps`).
    let e2e_suite = github
        .get_tree(&msg.repo_owner, &msg.repo_name, &msg.base_branch)
        .await
        .map(|t| {
            let paths: Vec<String> = t.into_iter().map(|e| e.path).collect();
            common::preview::e2e_suite(&paths).is_some()
        })
        .unwrap_or(false);
    let prompt = format!("{prompt}{}", super::plan_shape::existing_block(&found));
    // The app map in short, and where the ticket's likely files sit on it.
    let prompt = match graphs.map() {
        Some(m) => {
            let likely: Vec<String> = found
                .iter()
                .flat_map(|(_, hits)| hits.iter())
                .filter_map(|h| h.lines().next().map(|p| p.trim().to_string()))
                .collect();
            format!(
                "{prompt}{}{}",
                m.planner_section(&likely),
                m.data_writer_block(&msg.title, &msg.body)
            )
        }
        // No map: a ticket about data shown wrongly still names no frontend
        // filter in place of the writer (`common::data_writer`).
        None => format!(
            "{prompt}{}",
            common::data_writer::planner_block(
                &msg.title,
                &msg.body,
                None,
                &format!("{}/{}", msg.repo_owner, msg.repo_name)
            )
        ),
    };
    // The installation's contract index in short: what the likely files
    // expose to the team's other repositories and use from them (`xrepo`).
    let prompt = match graphs.contracts() {
        Some(c) => {
            let likely: Vec<String> = found
                .iter()
                .flat_map(|(_, hits)| hits.iter())
                .filter_map(|h| h.lines().next().map(|p| p.trim().to_string()))
                .collect();
            format!("{prompt}{}", c.planner_section(&likely))
        }
        None => prompt,
    };
    let mut content_blocks = vec![serde_json::json!({"type": "text", "text": prompt})];
    for img in &msg.image_attachments {
        if let Some(b64) =
            super::download_image_as_base64(&state.s3, &state.config.bucket_name, &img.s3_key).await
        {
            content_blocks.push(serde_json::json!({
                "type": "image",
                "source": { "type": "base64", "media_type": img.media_type, "data": b64 }
            }));
        }
    }

    let mut messages = vec![("user".to_string(), content_blocks)];

    let plan_opts = llm::ConverseOptions {
        // A planner reads the code before it plans; 5 and 8 steps ran out in
        // seconds on ordinary tickets (16 failed runs). The last step is
        // always an answer from what it read (see the agent loop).
        max_turns: planner_turns(
            &triage.complexity,
            live.as_ref().is_some_and(|l| !l.tools().is_empty()),
        ),
        max_tokens: common::model_caps::long_reply_tokens(provider.plan_model_id()),
        deadline: None,
        effort: None,
    };

    let can_look_up = live.as_ref().is_some_and(|l| !l.tools().is_empty());
    // Every lookup the planner made counts: the data sources' and the
    // monitoring tools' (metrics, New Relic, AWS WAF, Airflow). A decision
    // backed by five NRQL and metric lookups was once marked "no lookups
    // were made" because only the data sources' were counted.
    let lookups = || {
        super::fix_location::lookups_made(
            live.as_ref().map_or(0, |l| l.lookups_made()),
            ops.as_ref().map_or(0, |o| o.lookups().len()),
        )
    };
    // Where the plan is written: the person's own machine first when it
    // takes plans (`local_run::plan_here`), else here. A machine's plan is
    // checked by rule and sent back to the machine, never planned again here
    // (`from_machine`).
    let ask_text = prompt.clone();
    let from_mac = match super::local_run::plan_here::before_plan(
        state,
        msg,
        run_id,
        github,
        provider,
        &full_system,
        &ask_text,
        &team_repos,
    )
    .await
    {
        super::local_run::plan_here::Before::Offered => {
            return Err(Box::new(super::local_run::plan_here::OfferedToMac))
        }
        super::local_run::plan_here::Before::Draft(d) => Some(d),
        super::local_run::plan_here::Before::Cloud => None,
    };
    let from_machine = from_mac.clone();
    // What this server's own lookups and reads show of the plan. A machine's
    // plan was looked up and read there: it is held to writing them down,
    // never to a count this server can't have.
    let can_look_up = can_look_up && from_machine.is_none();
    // The planning model (Settings, AI models, Planning), whatever the run
    // was triaged as and whatever the earned budget chose for other steps.
    // A model the key refuses moves the plan to the next one, said on the
    // run (`common::plan_model`).
    let (response, plan_model) = match from_mac {
        Some(d) => (d.text, provider.plan_model_id().to_string()),
        None => {
            let ladder = provider.plan_ladder();
            let mut last: Option<Box<dyn std::error::Error + Send + Sync>> = None;
            let mut answered: Option<(String, String)> = None;
            for m in &ladder {
                let before = messages.clone();
                match provider::converse_document(
                    state,
                    provider,
                    common::agent_policy::Agent::Planner,
                    m,
                    &full_system,
                    &mut messages,
                    &tools,
                    &executor,
                    usage,
                    plan_opts,
                )
                .await
                {
                    Ok(r) => {
                        answered = Some((r, m.clone()));
                        break;
                    }
                    Err(e) if common::plan_model::refuses_model(&e.to_string()) => {
                        warn!(run_id, model = %m, error = %e, "The key refused the planning model; the next one plans");
                        messages = before;
                        last = Some(e);
                    }
                    Err(e) => return Err(e),
                }
            }
            match answered {
                Some((r, used)) => {
                    let note = if used != ladder[0] {
                        common::plan_model::refused_note(&ladder[0], &used)
                    } else {
                        String::new()
                    };
                    record_plan_model(state, &msg.team_id, run_id, &used, &note).await;
                    if !note.is_empty() {
                        super::add_progress_note(state, &msg.team_id, run_id, &note).await;
                    }
                    (r, used)
                }
                None => {
                    return Err(last
                        .unwrap_or_else(|| "No planning model the key can use".to_string().into()))
                }
            }
        }
    };
    let model_id: &str = &plan_model;
    // A decision about data that skipped part of the trace (no lookups, no
    // producer, a producer it never opened, no scope) goes back once.
    let read = || {
        executor
            .read_only
            .read_paths
            .lock()
            .map(|r| r.clone())
            .unwrap_or_default()
    };
    let mut answer = super::plan_sections::read(&response);
    let mut draft = plan_of(&answer, intent);
    // A machine's planner read the ticket; here its kind was read by rule.
    let intent = match (&from_machine, draft.fix.as_mut()) {
        (Some(_), Some(d)) => {
            d.intent = super::triage::as_planned(intent, msg, d.evidence.basis.trim());
            d.intent
        }
        _ => intent,
    };
    let is_bug = intent == super::triage::TicketIntent::Bug;
    info!(
        ticket_id = %msg.ticket_id,
        consulted = ?executor.read_only.consulted.repos(),
        "Planner's first pass done"
    );
    let opened = match &from_machine {
        Some(_) => super::fix_location::opened_as_written(draft.fix.as_ref()),
        None => read(),
    };
    let gaps = super::fix_location::gaps(draft.fix.as_ref(), can_look_up, lookups(), &opened);
    // The plan's own check (see plan_judge): its history, the environments
    // its lookups hit, and anything close to what the ticket names.
    let history_note = msg.ticket_history_note.as_deref().unwrap_or("");
    let judge_prompt = |files: &PlanResult| {
        super::plan_judge::prompt(
            &msg.title,
            &format!(
                "{}{}{}",
                msg.body,
                common::run_questions::answers_note(&msg.answers),
                common::related_tickets::plan_note(&msg.related)
            ),
            history_note,
            &live.as_ref().map(|l| l.connected()).unwrap_or_default(),
            &live
                .as_ref()
                .map(|l| l.lookups().into_iter().map(|x| x.line).collect::<Vec<_>>())
                .unwrap_or_default(),
            files,
        )
    };
    let judged =
        if from_machine.is_none() && super::plan_judge::worth_judging(ticket_history, lookups()) {
            super::plan_judge::judge(state, provider, usage, &judge_prompt(&draft)).await
        } else {
            Vec::new()
        };
    let judge_found = !judged.is_empty();
    let plan_findings = super::plan_judge::merge(
        super::plan_judge::structural(&draft, ticket_history, can_look_up),
        judged,
    );
    let mut back = gaps.clone();
    back.extend(
        plan_findings
            .iter()
            .map(super::plan_judge::PlanFinding::line),
    );
    // The new-feature rules' plan sections (see feature): earlier attempts,
    // reuse and the closest sibling.
    let feature_gaps = super::feature::plan_gaps(&draft, intent, &ticket_history.prior);
    back.extend(feature_gaps.iter().cloned());
    // The smallest correct change (see plan_shape): its five sections, no
    // parallel structure, no widening the ticket doesn't ask for, outside
    // systems measured, the product changed before a test.
    let ticket_words = format!(
        "{}\n{}{}",
        msg.title,
        msg.body,
        common::run_questions::answers_note(&msg.answers)
    );
    let is_feature = intent == super::triage::TicketIntent::Feature;
    let mut shape_gaps =
        super::plan_shape::plan_gaps(&draft, &ticket_words, is_feature, &existing_names);
    // Each criterion a person sees is mapped to an end-to-end test of its
    // page (`common::e2e_proof`).
    shape_gaps.extend(super::plan_shape::criteria_gaps(
        &draft, &msg.title, &msg.body, e2e_suite,
    ));
    // What the reused helpers do to stored rows, read from their bodies: a
    // replacing helper on a path that only inserts deleted rows nobody asked
    // about.
    let write_facts = super::plan_shape::read_write_facts(
        &executor.read_only,
        github,
        (&msg.repo_owner, &msg.repo_name, &msg.base_branch),
        &draft,
    )
    .await;
    shape_gaps.extend(super::plan_shape::write_gaps(
        &draft,
        &ticket_words,
        &write_facts,
    ));
    // Reproduced on the base, fixed in the mechanism the reproduction lands
    // in, questions looked up first (`reproduce`, `common::repro_first`).
    let attempts = match &from_machine {
        Some(_) => common::repro_first::as_written(&draft.design),
        None => reproducer.attempts(),
    };
    shape_gaps.extend(super::reproduce::plan_gaps(
        &draft,
        is_bug,
        &ticket_words,
        &attempts,
        reproducer.can_run() && from_machine.is_none(),
        can_look_up,
    ));
    back.extend(shape_gaps.iter().cloned());
    // A decision that stops without a fix names the one step a person takes.
    back.extend(super::fix_location::next_step_gaps(draft.fix.as_ref()));
    // What a careful engineer settles before code (see habits): the worker
    // reads the planned files' history and what depends on them itself, and
    // the draft must answer what it found.
    let habit_reader = super::habits::Reader {
        state,
        github,
        graph: graphs.ready(),
        search: &executor.read_only,
        owner: &msg.repo_owner,
        repo: &msg.repo_name,
        team_repos: &team_repos,
    };
    let habit_facts = habit_reader.facts(&draft).await;
    let habit_gaps = super::habits::plan_gaps(&draft, &habit_facts);
    back.extend(habit_gaps.iter().cloned());
    // The outside steps: decided in order (the change, CoderHelm, a person
    // with a reason), looked up before claimed, ordered, valued, confirmable.
    let note_gaps = super::outside_work::plan_gaps(&draft, &abilities);
    back.extend(note_gaps.iter().cloned());
    // A data migration: expand and contract against the real deploy
    // triggers, a fallback and its test, counts in every environment.
    let release_gaps = super::release_plan::plan_gaps(&draft, &abilities.release);
    back.extend(release_gaps.iter().cloned());
    // The non-functional checklists (`common::nfr_check`): a change that
    // reaches infrastructure, CI, auth, data, a hot path or observability
    // answers its area's items from the code and lookups. A plan gap like
    // the others: no stop, no approval.
    let nfr_gaps = common::nfr_check::plan_gaps(
        &draft.design,
        &super::feature::plan_files::planned_files(&draft.tasks)
            .into_iter()
            .map(|f| f.path)
            .collect::<Vec<_>>(),
        &ticket_words,
    );
    back.extend(nfr_gaps.iter().cloned());
    // What the planned files reach on the app map beyond this repository
    // is in the plan (`run_map`).
    if let Some(m) = graphs.map() {
        let groups: Vec<(String, String)> = draft
            .repo_tasks
            .iter()
            .map(|r| (format!("{}/{}", r.owner, r.name), r.tasks.clone()))
            .collect();
        let sent = m.plan_gaps(
            &super::run_map::planned(&default_repo, &draft.tasks, &groups),
            &draft.design,
        );
        super::map_use::plan_sent_back(state, &graphs.work(), &sent);
        back.extend(sent);
    }
    // A plan whose files carry contracts other repositories use changes
    // those repositories too, or says how it stays compatible (`xrepo`).
    if let Some(c) = graphs.contracts() {
        let groups: Vec<(String, String)> = draft
            .repo_tasks
            .iter()
            .map(|r| (format!("{}/{}", r.owner, r.name), r.tasks.clone()))
            .collect();
        let mut work: Vec<String> = vec![default_repo.clone()];
        work.extend(groups.iter().map(|(r, _)| r.clone()));
        back.extend(c.plan_gaps(
            &super::run_map::planned(&default_repo, &draft.tasks, &groups),
            &draft.design,
            &work,
        ));
    }
    // The repository's files, once the repository is settled (`check_files`:
    // a re-plan after a switch or a file mismatch): a task whose tag doesn't
    // match the repository goes back in this same send-back, never in a
    // whole plan of its own (a run once planned three times and ran out of
    // time, one re-plan per check).
    if check_files && !draft.tasks.trim().is_empty() {
        back.extend(
            super::plan_file_gaps(github, &msg.repo_owner, &msg.repo_name, &draft.tasks).await,
        );
    }
    // A machine's plan ends its checks here: what is missing goes back to
    // that machine, once, and no model runs on this server for it.
    if let Some(d) = &from_machine {
        if draft
            .tasks
            .trim_start()
            .starts_with(super::no_change::SENTINEL)
        {
            // Nothing to build: only what shows it counts, never what a plan
            // of work owes.
            back = super::no_change::proof_gaps(&draft.tasks, draft.fix.as_ref());
        } else {
            back.extend(machine_format_gaps(&draft, &answer, &msg.answers));
        }
        let mut again = back.clone();
        let mut advised = false;
        // The team's own plan reviewers read it on the machine, each on its
        // own, right after it was written.
        let team = skills.as_ref().map(|s| s.reviewers_for("plan"));
        let theirs = super::skills::reviews_of_machine_for(&d.reviews, &team.unwrap_or_default());
        // A reviewer that gave no answer approved nothing.
        let not_reviewed = super::skills::not_reviewed(&theirs);
        if !super::local_run::plan_here::may_ask_again(state, msg, run_id).await {
            info!(ticket_id = %msg.ticket_id, left = back.len(), "The machine's second plan stands");
        } else if let Some(s) = skills.as_ref().filter(|_| reviewable(&draft)) {
            // Their advice goes to the machine with the rest, once. A runner
            // too old to run them leaves them to the cloud.
            if !theirs.is_empty() {
                super::add_progress_note(
                    state,
                    &msg.team_id,
                    run_id,
                    &super::skills::machine_review_note(&theirs),
                )
                .await;
                let advice = super::skills::advice_block(&theirs);
                advised = !advice.is_empty();
                if advised {
                    again.push(advice);
                }
            } else if !s.reviewers_for("plan").is_empty() {
                let host = s.host(
                    &executor,
                    Some(super::agent_tools::RepoReads {
                        github,
                        owner: &msg.repo_owner,
                        repo: &msg.repo_name,
                        git_ref: &msg.base_branch,
                        http: &state.http,
                    }),
                );
                let reviews = s
                    .review(state, "plan", "draft plan", &review_draft(&draft), &host)
                    .await;
                s.drain_usage_into(usage);
                let advice = super::skills::advice_block(&reviews);
                advised = !advice.is_empty();
                if advised {
                    again.push(advice);
                }
            }
        }
        info!(
            ticket_id = %msg.ticket_id,
            gaps = back.len(),
            advised,
            "The machine's plan was checked by rule"
        );
        if super::local_run::plan_here::ask_again(
            state,
            msg,
            run_id,
            github,
            provider,
            &full_system,
            &ask_text,
            &team_repos,
            d,
            &again,
        )
        .await
        {
            return Err(Box::new(super::local_run::plan_here::OfferedToMac));
        }
        back.extend(not_reviewed.iter().cloned());
        let files = machine_plan_stands(draft, intent, back);
        if let Some(left) = files
            .fix
            .as_ref()
            .map(|d| d.open_gaps.clone())
            .filter(|left| !left.is_empty())
        {
            super::add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!(
                    "The plan from the person's machine stands, with this left open:\n{}",
                    super::local_run::plan_here::named(&left)
                ),
            )
            .await;
        }
        if !not_reviewed.is_empty() {
            // Never reused by a later run as a plan that went through them.
            let mut unkeyed = msg.clone();
            unkeyed.plan_cache_key = None;
            return keep(state, &unkeyed, run_id, &graphs, files).await;
        }
        return keep(state, msg, run_id, &graphs, files).await;
    }
    // The plan as it stands: the draft, then each revision over it (see
    // `plan_sections::merge`). A revision that comes back empty, cut off or
    // malformed never replaces a file of a valid plan.
    let mut files = draft.clone();
    if !back.is_empty() {
        info!(
            ticket_id = %msg.ticket_id,
            trace_gaps = gaps.len(),
            plan_gaps = plan_findings.len(),
            "Plan is incomplete — sending it back"
        );
        messages.push((
            "user".to_string(),
            vec![
                serde_json::json!({"type": "text", "text": super::fix_location::send_back(&back)}),
            ],
        ));
        revise(
            &mut files,
            &mut answer,
            provider::converse_document(
                state,
                provider,
                common::agent_policy::Agent::Planner,
                model_id,
                &full_system,
                &mut messages,
                &tools,
                &executor,
                usage,
                plan_opts,
            )
            .await,
            intent,
            &msg.ticket_id,
            "plan check",
        );
    }
    if let Some(s) = &skills {
        s.drain_usage_into(usage);
    }

    let asked = clarification_of(&files.tasks);
    let verdicts = super::resolved::judge(state, provider, &asked, &msg.answers, usage).await;
    let repeats: Vec<(common::run_questions::Question, super::resolved::Verdict)> = asked
        .iter()
        .cloned()
        .zip(verdicts)
        .filter(|(_, v)| !v.may_ask())
        .collect();
    if !repeats.is_empty() {
        info!(
            ticket_id = %msg.ticket_id,
            repeated = repeats.len(),
            "Plan asks a settled question again — sending it back"
        );
        messages.push((
            "user".to_string(),
            vec![serde_json::json!({
                "type": "text",
                "text": super::resolved::send_back(&repeats, &msg.answers),
            })],
        ));
        revise(
            &mut files,
            &mut answer,
            provider::converse_document(
                state,
                provider,
                common::agent_policy::Agent::Planner,
                model_id,
                &full_system,
                &mut messages,
                &tools,
                &executor,
                usage,
                plan_opts,
            )
            .await,
            intent,
            &msg.ticket_id,
            "settled questions",
        );
    }
    // The stop rules (see stop_gate): a question about the run's own
    // tooling is never asked, one resting on a difference between
    // environments is refused, and when the ticket states its own diagnosis
    // only a contradiction backed by evidence that checks out is asked.
    // Held-back questions send the plan back once; what is still not
    // admissible after that never reaches a person.
    let lookup_lines = || {
        let mut lines: Vec<String> = live
            .as_ref()
            .map(|l| l.lookups().into_iter().map(|x| x.line).collect::<Vec<_>>())
            .unwrap_or_default();
        lines.extend(
            ops.as_ref()
                .map(|o| o.lookups().into_iter().map(|x| x.line).collect::<Vec<_>>())
                .unwrap_or_default(),
        );
        lines
    };
    let reads = can_read(&team_repos, &tools);
    let asked = clarification_of(&files.tasks);
    if !asked.is_empty() {
        let s = super::stop_gate::screen_questions(
            state,
            provider,
            usage,
            msg,
            github,
            run_id,
            &asked,
            &lookup_lines(),
            &reads,
            common::stop_rules::screen::Form::Stop,
        )
        .await;
        if s.changed() {
            let diagnosis = super::stop_gate::cached_diagnosis(run_id);
            messages.push((
                "user".to_string(),
                vec![serde_json::json!({
                    "type": "text",
                    "text": common::stop_rules::screen::send_back(&s, diagnosis.as_ref()),
                })],
            ));
            revise(
                &mut files,
                &mut answer,
                provider::converse_document(
                    state,
                    provider,
                    common::agent_policy::Agent::Planner,
                    model_id,
                    &full_system,
                    &mut messages,
                    &tools,
                    &executor,
                    usage,
                    plan_opts,
                )
                .await,
                intent,
                &msg.ticket_id,
                "stop rules",
            );
            let again = clarification_of(&files.tasks);
            if !again.is_empty() {
                let s = super::stop_gate::screen_questions(
                    state,
                    provider,
                    usage,
                    msg,
                    github,
                    run_id,
                    &again,
                    &lookup_lines(),
                    &reads,
                    common::stop_rules::screen::Form::Stop,
                )
                .await;
                if s.changed() {
                    if s.ask.is_empty() {
                        if let Some(f) = s.tooling_failure() {
                            return Err(f.reason().into());
                        }
                        // Asked too early, twice: report the findings and
                        // the next step instead of asking or failing.
                        if !stop_on_findings(&mut files, &s) {
                            return Err(format!(
                                "The planner stopped only on questions the stop rules refuse, \
                                 even after it was sent back to plan: {}",
                                s.person_notes().join(" ")
                            )
                            .into());
                        }
                        super::add_progress_note(
                            state,
                            &msg.team_id,
                            run_id,
                            "Plan check (asking): the plan's questions could be answered without \
                             a person, or didn't say what was checked, even after it was sent \
                             back. Reporting what it found and the next step instead of asking.",
                        )
                        .await;
                    } else {
                        files.tasks = common::stop_rules::screen::clarification(&s.ask);
                    }
                }
            }
        }
    }
    // Files still missing or cut off after the send-backs (the output limit,
    // a revision that wrote only its last block): the planner is asked for
    // just those files, at most `plan_sections::MAX_REPAIRS` times, the
    // second with twice the output budget and more effort. Each answer is
    // read file by file and merged; a valid file is never replaced by a
    // worse one.
    let mut repairs: u32 = 0;
    let mut repaired: Vec<&'static str> = Vec::new();
    while repairs < super::plan_sections::MAX_REPAIRS {
        let names = super::plan_sections::to_repair(&files);
        if names.is_empty() {
            break;
        }
        repairs += 1;
        warn!(
            ticket_id = %msg.ticket_id,
            files = ?names,
            repair = repairs,
            "Plan files missing or cut off — asking the planner for just those"
        );
        for n in &names {
            if !repaired.contains(n) {
                repaired.push(n);
            }
        }
        messages.push((
            "user".to_string(),
            vec![serde_json::json!({
                "type": "text",
                "text": super::plan_sections::repair_prompt(&names, &answer),
            })],
        ));
        let opts = repair_opts(plan_opts, repairs);
        revise(
            &mut files,
            &mut answer,
            provider::converse_document(
                state,
                provider,
                common::agent_policy::Agent::Planner,
                model_id,
                &full_system,
                &mut messages,
                &tools,
                &executor,
                usage,
                opts,
            )
            .await,
            intent,
            &msg.ticket_id,
            "repair",
        );
    }
    if repairs > 0 {
        let left = super::plan_sections::missing(&files);
        let outcome = if left.is_empty() {
            "got them".to_string()
        } else {
            format!("still missing {}", left.join(", "))
        };
        super::add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &format!(
                "Plan check (format): {} missing or cut off; asked the planner for just those \
                 ({repairs} time(s)): {outcome}.",
                repaired.join(", ")
            ),
        )
        .await;
    }
    // A plan whose answer carried no decision that reads is a format
    // failure, never a question for a person: the planner is asked once
    // more for only the block (one small call, no tools), and when that
    // still gives none, the plan itself decides (see `fix_location::fallback`).
    let mut block_failure: Option<String> = None;
    if files.fix.is_none() && needs_decision(&files.tasks) {
        let problem = match super::fix_location::parse_detailed(&answer.decision_text()) {
            Err(p) => p,
            Ok(_) => super::fix_location::BlockProblem::Missing,
        };
        let spent = usage.input_tokens
            + usage.output_tokens
            + usage.cache_read_tokens
            + usage.cache_write_tokens;
        warn!(
            ticket_id = %msg.ticket_id,
            problem = %problem.describe(),
            tokens_so_far = spent,
            "Planner gave no readable decision — asking again for the block only"
        );
        // The re-ask carries what the plan's checks still need in the block
        // (a data migration's `release`), so asking for the block alone
        // never drops it.
        let also = super::release_plan::plan_gaps(&files, &abilities.release);
        let again =
            reask_decision(state, provider, usage, msg, intent, &problem, &files, &also).await;
        let outcome = if again.is_some() {
            "asked the planner again for the block: got it"
        } else {
            "asked the planner again for the block: still none"
        };
        let line = format!("{}; {outcome}", problem.describe());
        record_planner_failure(state, msg, run_id, problem.kind(), &line, spent).await;
        super::add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &format!("Plan check (format): {line}."),
        )
        .await;
        files.fix = again.map(|mut d| {
            d.planner_failure = line.clone();
            d
        });
        block_failure = Some(line);
    }
    // The decision's own questions (where the fix belongs) are held to the
    // same rules: what may not stop the run is left out.
    if let Some(d) = files.fix.as_mut().filter(|d| !d.questions.is_empty()) {
        let qs = common::run_questions::from_lines(&d.questions);
        let s = super::stop_gate::screen_questions(
            state,
            provider,
            usage,
            msg,
            github,
            run_id,
            &qs,
            &lookup_lines(),
            &reads,
            common::stop_rules::screen::Form::Line,
        )
        .await;
        if s.changed() {
            d.questions = s.ask.into_iter().map(|q| q.question).collect();
        }
    }
    let gaps = super::fix_location::gaps(files.fix.as_ref(), can_look_up, lookups(), &read());
    if !gaps.is_empty() && msg.person_direction.is_some() {
        // A person told CoderHelm where the fix is and to go ahead: their
        // call stands; what the trace didn't show is noted, not blocking.
        warn!(ticket_id = %msg.ticket_id, gaps = ?gaps, "Plan's trace incomplete — proceeding as a person directed");
        super::add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &format!(
                "Proceeding as directed ({}). Not shown by the plan's own trace: {}",
                common::truncate_str(msg.person_direction.as_deref().unwrap_or(""), 200),
                gaps.join(" ")
            ),
        )
        .await;
    } else if !gaps.is_empty() {
        warn!(ticket_id = %msg.ticket_id, gaps = ?gaps, "Plan's trace still incomplete — no code on it");
        files.fix = files.fix.take().map(|d| {
            if super::fix_location::needs_lookup(Some(&d), can_look_up, lookups(), &read()) {
                super::fix_location::mark_unchecked(d)
            } else {
                super::fix_location::mark_untraced(d, &gaps)
            }
        });
    }
    // Still no decision after asking again: the plan itself decides. A plan
    // with nothing to decide from is a planner failure, reported as one.
    if let Some(line) = block_failure.as_deref().filter(|_| files.fix.is_none()) {
        match super::fix_location::fallback(intent, &files.tasks, line) {
            Some(d) => {
                info!(
                    ticket_id = %msg.ticket_id,
                    fix_location = d.fix_location.as_str(),
                    "Planner's decision settled from the plan itself"
                );
                super::add_progress_note(
                    state,
                    &msg.team_id,
                    run_id,
                    &format!(
                        "Plan check (format): decided from the plan itself: the fix is `{}` ({}).",
                        d.fix_location.as_str(),
                        d.cause
                    ),
                )
                .await;
                files.fix = Some(d);
            }
            None => {
                // No decision and no tasks to decide from: the plan is not
                // usable, and the run plans again in a fresh step (see
                // `plan_sections::unusable` where the run reads it).
                warn!(ticket_id = %msg.ticket_id, problem = %line, "Plan has no decision and no tasks to decide from");
            }
        }
    }
    // Every check sent its gaps back in the one send-back above; what each
    // still finds goes on the decision's open gaps (never another plan), and
    // planning moves on. Only the checks' own findings count as open gaps.
    if let Some(d) = files.fix.as_mut() {
        d.open_gaps.clear();
    }
    if !note_gaps.is_empty() {
        let left = super::outside_work::plan_gaps(&files, &abilities);
        if !left.is_empty() {
            warn!(ticket_id = %msg.ticket_id, gaps = ?left, "Outside steps still incomplete after one send-back");
            super::add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!("Plan check (outside steps): {}", left.join(" ")),
            )
            .await;
            if let Some(d) = files.fix.as_mut() {
                d.add_gaps(left);
            }
        }
    }
    if !release_gaps.is_empty() {
        let left = super::release_plan::plan_gaps(&files, &abilities.release);
        if !left.is_empty() {
            warn!(ticket_id = %msg.ticket_id, gaps = ?left, "Release plan still incomplete after one send-back");
            super::add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!("Plan check (release): {}", left.join(" ")),
            )
            .await;
            if let Some(d) = files.fix.as_mut() {
                d.add_gaps(left);
            }
        }
    }
    // A step still handed to a person with no reason after the send-back
    // is never shipped silently: the run stops on a question naming it.
    if let Some(ask) = unjustified_stop(&files) {
        warn!(ticket_id = %msg.ticket_id, steps = ask.len(), "Outside steps handed to a person with no reason — asking");
        super::add_progress_note(
            state,
            &msg.team_id,
            run_id,
            "Plan check (outside steps): a step is handed to a person with no recorded reason, even after the plan was sent back. Asking instead of opening a pull request without it.",
        )
        .await;
        files.tasks = common::stop_rules::screen::clarification(&ask);
    }
    if !feature_gaps.is_empty() {
        let left = super::feature::plan_gaps(&files, intent, &ticket_history.prior);
        if !left.is_empty() {
            warn!(ticket_id = %msg.ticket_id, gaps = ?left, "Feature plan sections still missing after one send-back");
            super::add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!("Plan check (new-feature rules): {}", left.join(" ")),
            )
            .await;
            if let Some(d) = files.fix.as_mut() {
                d.add_gaps(left);
            }
        }
    }
    if !shape_gaps.is_empty() {
        let mut left =
            super::plan_shape::plan_gaps(&files, &ticket_words, is_feature, &existing_names);
        left.extend(super::plan_shape::criteria_gaps(
            &files, &msg.title, &msg.body, e2e_suite,
        ));
        let facts = super::plan_shape::read_write_facts(
            &executor.read_only,
            github,
            (&msg.repo_owner, &msg.repo_name, &msg.base_branch),
            &files,
        )
        .await;
        left.extend(super::plan_shape::write_gaps(&files, &ticket_words, &facts));
        left.extend(super::reproduce::plan_gaps(
            &files,
            is_bug,
            &ticket_words,
            &reproducer.attempts(),
            reproducer.can_run(),
            can_look_up,
        ));
        // Each check reads line by line: one finding is said once.
        let left = common::scope_ledger::unique(left);
        if !left.is_empty() {
            warn!(ticket_id = %msg.ticket_id, gaps = ?left, "Plan is still not the smallest change after one send-back");
            super::add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!("Plan check (smallest change): {}", left.join(" ")),
            )
            .await;
            if let Some(d) = files.fix.as_mut() {
                d.add_gaps(left);
            }
        }
    }
    // The habits, read again on the plan as it now stands (a revision names
    // new files and new names to search for).
    {
        let names = |p: &PlanResult| p.fix.as_ref().map(|d| d.habits.surfaces.clone());
        let facts = if draft.tasks == files.tasks && names(&draft) == names(&files) {
            habit_facts
        } else {
            habit_reader.facts(&files).await
        };
        let left = super::habits::plan_gaps(&files, &facts);
        if !left.is_empty() {
            warn!(ticket_id = %msg.ticket_id, gaps = left.len(), "Plan habits still open after one send-back");
            super::add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!(
                    "Plan check (reproduction, history, dependents, early questions): {} left open",
                    left.len()
                ),
            )
            .await;
        }
        if let Some(d) = files.fix.as_mut() {
            super::habits::keep_open(d, &facts, &left);
        }
        // The reproducing test is written before the fix.
        let test = files
            .fix
            .as_ref()
            .map(|d| d.habits.repro.test.clone())
            .unwrap_or_default();
        if let Some(tasks) = super::habits::put_repro_first(&files.tasks, &test) {
            files.tasks = tasks;
            files.repo_tasks = parse_repo_tasks(&files.tasks);
        }
    }
    // What the plan's own check still finds after the send-back stays on
    // the decision: the ticket, the PR and the reviewer see it.
    if !plan_findings.is_empty() {
        let mut left = super::plan_judge::structural(&files, ticket_history, can_look_up);
        if judge_found {
            let again =
                super::plan_judge::judge(state, provider, usage, &judge_prompt(&files)).await;
            left = super::plan_judge::merge(left, again);
        }
        if !left.is_empty() {
            warn!(ticket_id = %msg.ticket_id, gaps = ?left, "Plan check still finds gaps after one send-back");
            let lines: Vec<String> = left
                .iter()
                .map(super::plan_judge::PlanFinding::line)
                .collect();
            // The note is a person's: each gap on its own line, without the
            // planner's internal key.
            let shown: Vec<String> = left.iter().map(|f| format!("- {}", f.shown())).collect();
            super::add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!(
                    "Plan check: {} left open:\n{}",
                    if shown.len() == 1 {
                        "1 point".to_string()
                    } else {
                        format!("{} points", shown.len())
                    },
                    shown.join("\n")
                ),
            )
            .await;
            if let Some(d) = files.fix.as_mut() {
                d.add_gaps(lines);
            }
        }
    }

    // The team's plan-review agents read the draft before it's kept; with
    // gaps, the planner gets one revision turn on the same conversation.
    if let Some(s) = skills.as_ref().filter(|_| reviewable(&files)) {
        if !s.reviewers_for("plan").is_empty() {
            let started = std::time::Instant::now();
            let before = usage.clone();
            let host = s.host(
                &executor,
                Some(super::agent_tools::RepoReads {
                    github,
                    owner: &msg.repo_owner,
                    repo: &msg.repo_name,
                    git_ref: &msg.base_branch,
                    http: &state.http,
                }),
            );
            let reviews = s
                .review(state, "plan", "draft plan", &review_draft(&files), &host)
                .await;
            s.drain_usage_into(usage);
            let advice = super::skills::advice_block(&reviews);
            let mut revised = false;
            if !advice.is_empty() {
                messages.push((
                    "user".to_string(),
                    vec![serde_json::json!({"type": "text", "text": revision_prompt(&advice)})],
                ));
                // The revision answers the advice in one turn, at the
                // review's effort (high: a judgment step).
                let one_turn = llm::ConverseOptions {
                    max_turns: 1,
                    effort: Some(super::skills::review_effort("plan")),
                    ..plan_opts
                };
                match provider::converse_document(
                    state,
                    provider,
                    common::agent_policy::Agent::Planner,
                    model_id,
                    &full_system,
                    &mut messages,
                    &tools,
                    &executor,
                    usage,
                    one_turn,
                )
                .await
                {
                    Ok(text) => {
                        let (kept, took) = take_revision(files.clone(), &text, intent);
                        files = kept;
                        revised = took;
                        if !took {
                            warn!(ticket_id = %msg.ticket_id, "Plan revision after review didn't parse; the draft stands");
                        }
                    }
                    Err(e) => {
                        warn!(ticket_id = %msg.ticket_id, error = %e, "Plan revision after review failed; the draft stands")
                    }
                }
            }
            let cost = (usage.cost_usd - before.cost_usd).max(0.0);
            info!(
                ticket_id = %msg.ticket_id,
                reviewers = reviews.len(),
                with_gaps = reviews.iter().filter(|r| r.gaps.is_some()).count(),
                revised,
                cost_usd = cost,
                "Plan reviewed by team agents"
            );
            super::write_pass_trace_with(
                state,
                &msg.team_id,
                run_id,
                "plan_review",
                started,
                &before,
                usage,
                None,
                Some(&super::skills::review_detail("plan", &reviews, revised)),
            )
            .await;
            super::add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &super::skills::review_note(
                    "plan",
                    &reviews,
                    revised,
                    super::skills::reviews_tokens(&reviews),
                ),
            )
            .await;
        }
    }

    // Never ask a person what is settled, or what CoderHelm decides itself:
    // the decision's questions and a clarification are checked once more.
    if !msg.answers.is_empty() {
        let asked = clarification_of(&files.tasks);
        if !asked.is_empty() {
            let v = super::resolved::judge(state, provider, &asked, &msg.answers, usage).await;
            if v.iter().any(|v| !v.may_ask()) {
                files.tasks = super::resolved::keep_open(&asked, &v);
            }
        }
    }
    // The decision's questions don't stop the run; each is checked against
    // everything that settles it on the ticket: the answers, the ticket's
    // own text (a ticket that says it replaces earlier work answers a
    // question about that work) and what people wrote on it. A settled one
    // is dropped here, so it is neither asked on the ticket nor listed in
    // the pull request again.
    if let Some(d) = files.fix.as_mut().filter(|d| !d.questions.is_empty()) {
        let notes = super::open_pr_choice::load_record(state, &msg.team_id, &msg.ticket_id)
            .await
            .notes;
        let settled = super::resolved::settled_on_ticket(
            &msg.answers,
            &ticket_text(&msg.title, &msg.body),
            &notes,
        );
        let qs = common::run_questions::from_lines(&d.questions);
        let v = super::resolved::judge(state, provider, &qs, &settled, usage).await;
        if v.iter().any(|v| !v.may_ask()) {
            info!(
                ticket_id = %msg.ticket_id,
                dropped = v.iter().filter(|v| !v.may_ask()).count(),
                "The ticket already settles some of the plan's questions — not asking them"
            );
            d.questions = super::resolved::open_only(qs, &v)
                .into_iter()
                .map(|q| q.question)
                .collect();
        }
    }

    keep(state, msg, run_id, &graphs, files).await
}

/// What the planner's system prompt is built from.
pub(super) struct PlannerSystem<'a> {
    pub owner: &'a str,
    pub repo: &'a str,
    pub repos_list: &'a str,
    pub many_repos: bool,
    pub instructions_block: &'a str,
    pub code_map: &'a str,
    pub team_block: &'a str,
    pub tests_block: &'a str,
    pub approach_block: &'a str,
    pub intent: super::triage::TicketIntent,
}

/// The planner's system prompt, before the sections of the tools this team
/// has. The planner's eval (`effort_eval`) sends the same one.
pub(super) fn planner_system(p: &PlannerSystem) -> String {
    format!(
        "You are the planning engineer for the {owner}/{repo} repository. {stance}\
         Research the codebase using the provided tools, then generate an implementation plan \
         that CoderHelm carries out to the end, verification included.\n\n\
         You have access to these repos:\n{repos_list}\n\n\
         All tools default to {owner}/{repo} when the `repo` parameter is omitted. \
         To explore another repo, pass `repo` as `owner/name` (e.g. `\"{default_repo}\"`).{cross_repo}{instructions_block}{code_map}{team_block}{tests_block}{feature_block}{smallest}{criteria_map}{nfr}{approach_block}",
        nfr = common::nfr_check::planner_section(),
        approach_block = p.approach_block,
        owner = p.owner,
        repo = p.repo,
        stance = super::ownership::planner_stance(),
        feature_block = super::feature::planner_block(p.intent),
        smallest = super::plan_shape::PLANNER,
        criteria_map = common::e2e_proof::PLANNER,
        cross_repo = if p.many_repos {
            super::cross_repo::PLANNER_LINE
        } else {
            ""
        },
        repos_list = p.repos_list,
        default_repo = format!("{}/{}", p.owner, p.repo),
        instructions_block = p.instructions_block,
        code_map = p.code_map,
        team_block = p.team_block,
        tests_block = p.tests_block,
    )
}

/// What the planner is asked: the ticket and what triage read it as.
pub(super) struct PlannerAsk<'a> {
    pub title: &'a str,
    pub summary: &'a str,
    pub body: &'a str,
    pub image_hint: &'a str,
    pub intent: super::triage::TicketIntent,
    pub complexity: &'a str,
}

/// The planner's first message, before the ticket's history, answers and
/// linked tickets.
pub(super) fn planner_prompt(p: &PlannerAsk) -> String {
    let complexity_guidance = match p.complexity {
        "simple" => {
            r#"## Complexity: SIMPLE (1-3 files)

This is a simple change. Be efficient, but read what the change extends:
- Use `search_code` to locate the relevant file(s), and once more for the structure the change would add (an existing map, helper or config that already does part of it)
- Use `read_file_lines` on that structure in full (the whole map, function or query) and on its writers
- You should need 3-6 tool calls, then output the plan
- The plan usually has 1-2 tasks; when the change needs more files, list every one"#
        }
        "medium" => {
            r#"## Complexity: MEDIUM (4-10 files)

This is a medium-sized change. Be efficient:
- Start with `search_code` to find relevant files, symbols, and line numbers
- Use `read_file_lines` for targeted reads (max 100 lines each)
- You should need 4-8 tool calls total
- One task per file the change needs"#
        }
        _ => {
            r#"## Complexity: COMPLEX (10+ files)

This is a complex change. Research thoroughly but stay focused:
- Start with `search_code` to find relevant symbols and entry points
- Use `list_directory` only if you need to understand a module's structure
- Use `read_file_lines` for targeted reads (max 100 lines each)
- Map out the affected code paths before planning
- One task per file the change needs, however many that is"#
        }
    };
    format!(
        r#"Generate an implementation plan (openspec) for this issue.

## Issue
Title: {title}
Summary: {summary}

## Original Issue Body
{body}{image_hint}

## What the ticket asks for
Triage read this ticket as: **{intent}** (bug: something is wrong; feature: something new to build; chore: upkeep; question: a request for information). Plan accordingly; the guidance below is for this kind of ticket.

{complexity_guidance}

## Research Instructions

**Start with `search_code`** to find relevant files, symbols, and line numbers.
Then use `read_file_lines` for targeted reads (max 100 lines per call).
Do NOT read entire files. Do NOT browse the file tree unless you need module structure.
Be surgical — search, read the exact lines you need, then output the plan.

**Verify before planning:** Check if the requested change is ALREADY in place. If it is,
set tasks.md to EXACTLY `NO_CHANGES_NEEDED: <reason>`.

**Ambiguous values:** If the issue asks to change a value but does NOT include the new value:
1. Check if the issue body contains URLs. If so, call the appropriate MCP tool to fetch them.
2. Do NOT proactively search external tools unless a URL is present.
3. If you cannot determine the value, set tasks.md to `CLARIFICATION_NEEDED:` followed by one
   block per question a person must answer (a short plain question; why it blocks the change;
   candidate answers you found in the code or the data, separated by `|`, when you have any):
   ```
   CLARIFICATION_NEEDED:
   - question: Which environments get the new limit?
     why: config/limits.yml holds one value per environment.
     options: production only | every environment
     evidence: config/limits.yml:12
     checked: config/limits.yml:12 has one value per environment | the ticket names no environment
     changes: production only edits one value; every environment edits all three
   ```
{asking_rules}
   Ask only what blocks the change, at most a few questions, and never a question the ticket or
   the resolved decisions below already settle. Never ask a person to decide what is CoderHelm's
   own call: closing or replacing a pull request someone else opened is never asked; when told to
   open its own, it leaves the other one open.
   Never ask about CoderHelm's own tooling (missing modules or dependencies, a command not found,
   an install, type-check or lint that can't run): the checks install and retry on their own.
   Never ask about a difference between environments (production content differs from staging):
   the tests run in their own environment with their own data, and that is not a contradiction.
   When the ticket states the root cause, a fix plan and acceptance criteria, follow them; ask only
   when the code or the data contradicts the ticket, with an `evidence:` line citing it
   (`path/to/file.ts:42`, or the lookup id such as `L2`). A question without evidence that checks
   out is dropped and the run follows the ticket's plan.

Otherwise, generate four openspec files:

1. **proposal.md** — Problem statement, proposed approach, scope boundaries, risks
2. **design.md** — Technical design: which files to modify/create (use full paths from repo root e.g. `src/services/payments.ts`), patterns to follow, data flow
3. **tasks.md** — Step-by-step implementation checklist. Each task MUST follow this format:
   {task_format}
   Tasks should be atomic and ordered. Include the full file path from the repo root in every task. \
Only include tasks that can be accomplished by writing code (creating files, editing files, updating config). \
Do NOT include manual verification tasks, post-deploy checks, browser testing, or anything requiring human interaction.

   **Scope:** a task changes a file the ticket names or the change needs (including its tests, \
migrations and generated output). Every file the ticket names gets its task, and there is no \
limit on how many files a plan changes: never leave a needed file out to keep the plan small. \
Leave out padding: refactors, renames, cleanups or optional follow-ups the ticket didn't ask for \
and the change doesn't need.

   **Multi-repo:** If the issue requires changes in MORE THAN ONE repo, group tasks under `## owner/repo` headers:
   ```
   ## owner/repo-a
   - [ ] src/file.rs: Change something
   ## owner/repo-b
   - [ ] src/other.ts: Change something else
   ```
   Only use multi-repo headers when changes span 2+ repos. For single-repo issues, omit headers.
   List the repo groups in the order their pull requests must merge: each PR names the others in that order.
4. **spec.md** — Acceptance criteria as Given/When/Then scenarios

{fix_guidance}

After researching, output the four files using this exact format:

```proposal.md
(content)
```

```design.md
(content)
```

```tasks.md
(content)
```

```spec.md
(content)
```

Then the ```fix_location.json block described above."#,
        fix_guidance = super::fix_location::planner_guidance(p.intent),
        asking_rules = ASKING_GUIDANCE,
        task_format = super::feature::plan_files::PLANNER_FORMAT,
        intent = p.intent.as_str(),
        title = p.title,
        summary = p.summary,
        body = p.body,
        image_hint = p.image_hint,
        complexity_guidance = complexity_guidance,
    )
}

/// Keeps the final plan: its questions and dependents in the files people
/// read, the files in storage, and what a continuation of the run needs to
/// take it up again.
async fn keep(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    graphs: &super::code_graph::RepoGraphs,
    mut files: PlanResult,
) -> Result<PlanResult, Box<dyn std::error::Error + Send + Sync>> {
    // The questions only a person can answer are part of the plan people read.
    if let Some(d) = files.fix.as_ref() {
        files.proposal = with_questions(&files.proposal, d);
        // What the coder holds to: the test first, the defaults being
        // built, the dependents to update, the plan's own files.
        files.design = super::habits::with_design_section(&files.design, d, &files.tasks);
    }
    // Every place `## Affected elsewhere` cites is a real one on the map.
    if let Some(m) = graphs.map() {
        let (design, dropped) = m.checked_design(&files.design);
        if dropped > 0 {
            info!(ticket_id = %msg.ticket_id, dropped, "Plan cited places the app map doesn't have; those lines were left out");
        }
        files.design = design;
        super::map_use::affected_elsewhere(state, &graphs.work(), &files.design);
    }

    // Write openspec to S3
    let prefix = crate::passes::openspec_prefix(
        &msg.team_id,
        &msg.ticket_id,
        &msg.repo_owner,
        &msg.repo_name,
    );
    for (name, content) in [
        ("proposal.md", &files.proposal),
        ("design.md", &files.design),
        ("tasks.md", &files.tasks),
        ("spec.md", &files.spec),
    ] {
        let key = format!("{prefix}/{name}");
        state
            .s3
            .put_object()
            .bucket(&state.config.bucket_name)
            .key(&key)
            .body(content.as_bytes().to_vec().into())
            .content_type("text/markdown")
            .send()
            .await?;
    }

    // The whole job end to end, as an openspec file people can read; the
    // structured steps ride in the decision's JSON below.
    let end_to_end = files
        .fix
        .as_ref()
        .map(super::fix_location::end_to_end_markdown)
        .unwrap_or_default();
    let _ = state
        .s3
        .put_object()
        .bucket(&state.config.bucket_name)
        .key(format!("{prefix}/{END_TO_END_FILE}"))
        .body(end_to_end.trim().as_bytes().to_vec().into())
        .content_type("text/markdown")
        .send()
        .await;

    // The decision on where the fix belongs, so a reused plan keeps it.
    if let Some(fix) = &files.fix {
        if let Ok(json) = serde_json::to_string(fix) {
            let _ = state
                .s3
                .put_object()
                .bucket(&state.config.bucket_name)
                .key(format!("{prefix}/{}", super::fix_location::FILE))
                .body(json.into_bytes().into())
                .content_type("application/json")
                .send()
                .await;
        }
        info!(
            fix_location = fix.effective_location().as_str(),
            "Planner decided where the fix belongs"
        );
    } else {
        // No decision this time: an older one must not ride along with it.
        let _ = state
            .s3
            .delete_object()
            .bucket(&state.config.bucket_name)
            .key(format!("{prefix}/{}", super::fix_location::FILE))
            .send()
            .await;
    }
    // The key this plan is cached under; without it the plan is never reused.
    match msg.plan_cache_key.as_deref() {
        Some(k) => {
            let _ = state
                .s3
                .put_object()
                .bucket(&state.config.bucket_name)
                .key(format!("{prefix}/{PLAN_KEY_FILE}"))
                .body(k.as_bytes().to_vec().into())
                .content_type("text/plain")
                .send()
                .await;
        }
        None => {
            let _ = state
                .s3
                .delete_object()
                .bucket(&state.config.bucket_name)
                .key(format!("{prefix}/{PLAN_KEY_FILE}"))
                .send()
                .await;
        }
    }

    // This run's plan now: its continuation picks it up as is.
    mark_plan_run(state, msg, run_id).await;

    info!("Plan openspec written to S3");

    // Store context hash so we can detect when ticket content changes
    let context_hash = compute_ticket_context_hash(msg);
    let hash_key = format!("{prefix}/context_hash.txt");
    let _ = state
        .s3
        .put_object()
        .bucket(&state.config.bucket_name)
        .key(&hash_key)
        .body(context_hash.as_bytes().to_vec().into())
        .content_type("text/plain")
        .send()
        .await;
    // And the ticket text itself, so a later edit can show the agent exactly
    // what changed (old → new) instead of only the new text.
    let _ = state
        .s3
        .put_object()
        .bucket(&state.config.bucket_name)
        .key(format!("{prefix}/{TICKET_TEXT_FILE}"))
        .body(ticket_text(&msg.title, &msg.body).into_bytes().into())
        .content_type("text/markdown")
        .send()
        .await;

    Ok(files)
}

/// What a machine's plan lacks in its form: files missing or cut off, no
/// decision that reads, and a question the ticket's answers settled already.
fn machine_format_gaps(
    draft: &PlanResult,
    answer: &super::plan_sections::Answer,
    settled: &[common::run_questions::Answer],
) -> Vec<String> {
    let mut out: Vec<String> = super::plan_sections::missing(draft)
        .into_iter()
        .map(|n| {
            let or = match n {
                "tasks.md" => format!(
                    " When nothing needs changing, write only `{} <what shows it>` in it.",
                    super::no_change::SENTINEL
                ),
                _ => String::new(),
            };
            format!("`{n}` is missing, empty or cut off. Write it in full.{or}")
        })
        .collect();
    if draft.fix.is_none() && needs_decision(&draft.tasks) {
        let problem = match super::fix_location::parse_detailed(&answer.decision_text()) {
            Err(p) => p,
            Ok(_) => super::fix_location::BlockProblem::Missing,
        };
        out.push(format!(
            "The `fix_location.json` block can't be used: {}. Write it as asked.",
            problem.describe()
        ));
    }
    let asked = clarification_of(&draft.tasks);
    let repeats: Vec<_> = asked
        .iter()
        .cloned()
        .zip(super::resolved::by_words(&asked, settled))
        .filter(|(_, v)| !v.may_ask())
        .collect();
    if !repeats.is_empty() {
        out.push(super::resolved::send_back(&repeats, settled));
    }
    out
}

/// A machine's plan as the run takes it when it isn't asked again: a decision
/// it left out is read from its own tasks, and what the rules still miss is
/// kept on the plan, where the ticket and the pull request show it.
fn machine_plan_stands(
    mut files: PlanResult,
    intent: super::triage::TicketIntent,
    gaps: Vec<String>,
) -> PlanResult {
    if files.fix.is_none() && needs_decision(&files.tasks) {
        files.fix = super::fix_location::fallback(
            intent,
            &files.tasks,
            "the plan from the person's machine carried no decision that reads",
        );
    }
    if let Some(d) = files.fix.as_mut() {
        d.open_gaps.clear();
        d.add_gaps(gaps);
    }
    files
}

/// Whether a plan needs a decision on where the fix belongs: everything
/// but a plan that says the work is done or stops on a question.
fn needs_decision(tasks: &str) -> bool {
    let t = tasks.trim_start();
    !t.starts_with("NO_CHANGES_NEEDED:") && !t.starts_with("CLARIFICATION_NEEDED:")
}

/// Asks the planner once more for only its decision block: a fresh, small
/// call with the plan it wrote, no tools, low effort. `None` when the reply
/// still has no block that reads or the call fails. `also`: what the plan's
/// checks need in the block too (see `fix_location::reask_prompt`).
#[allow(clippy::too_many_arguments)]
async fn reask_decision(
    state: &WorkerState,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
    msg: &TicketMessage,
    intent: super::triage::TicketIntent,
    problem: &super::fix_location::BlockProblem,
    files: &PlanResult,
    also: &[String],
) -> Option<super::fix_location::FixDecision> {
    let prompt = super::fix_location::reask_prompt(
        &msg.title,
        intent,
        problem,
        &files.proposal,
        &files.design,
        &files.tasks,
        also,
    );
    let mut messages = vec![(
        "user".to_string(),
        vec![json!({"type": "text", "text": prompt})],
    )];
    let reply = provider::converse(
        state,
        provider,
        common::agent_policy::Agent::Planner,
        provider.plan_model_id(),
        "You write one JSON block for a plan that already exists. Return only the block.",
        &mut messages,
        &[],
        &super::triage::NoOpExecutor,
        usage,
        llm::ConverseOptions {
            max_turns: 1,
            max_tokens: 8192,
            deadline: None,
            effort: Some(common::stop_judge::JUDGMENT_EFFORT),
        },
        None,
        None,
    )
    .await;
    match reply {
        Ok(text) => super::fix_location::parse_for(&text, intent),
        Err(e) => {
            warn!(ticket_id = %msg.ticket_id, error = %e, "Asking the planner again for its decision failed");
            None
        }
    }
}

/// Records a planner format failure on the run and in the team's analytics
/// (`planner_format_failures`), so a model that spent its budget and then
/// left out its decision shows as a planner failure, not as a question.
async fn record_planner_failure(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    kind: &str,
    line: &str,
    tokens_before: u64,
) {
    use aws_sdk_dynamodb::types::AttributeValue;
    let s = |v: &str| AttributeValue::S(v.to_string());
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(&msg.team_id))
        .key("run_id", s(run_id))
        .update_expression(
            "SET planner_failure = :pf, planner_failure_kind = :k, planner_failure_tokens = :t",
        )
        .expression_attribute_values(":pf", s(line))
        .expression_attribute_values(":k", s(kind))
        .expression_attribute_values(":t", AttributeValue::N(tokens_before.to_string()))
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not record the planner failure on the run");
    }
    let month = chrono::Utc::now().format("%Y-%m").to_string();
    for period in [month.as_str(), "ALL_TIME"] {
        let _ = state
            .dynamo
            .update_item()
            .table_name(&state.config.analytics_table_name)
            .key("team_id", s(&msg.team_id))
            .key("period", s(period))
            .update_expression("ADD planner_format_failures :one")
            .expression_attribute_values(":one", AttributeValue::N("1".to_string()))
            .send()
            .await;
    }
}

/// The questions a plan stops on when its outside note (fix `both` or
/// `outside_code`) still gives a person a step with no reason. `None` when
/// every person step has its reason, or the plan already asks.
fn unjustified_stop(files: &PlanResult) -> Option<Vec<common::run_questions::Question>> {
    if files
        .tasks
        .trim_start()
        .starts_with("CLARIFICATION_NEEDED:")
    {
        return None;
    }
    let d = files.fix.as_ref()?;
    if !matches!(
        d.effective_location(),
        super::fix_location::FixLocation::Both | super::fix_location::FixLocation::OutsideCode
    ) {
        return None;
    }
    let ask = super::outside_work::unjustified_questions(d.outside_change.as_ref()?);
    (!ask.is_empty()).then_some(ask)
}

/// What a question to a person must carry, in the planner's prompt (held
/// to `stop_rules::screen::asking_rule` before anyone is asked).
const ASKING_GUIDANCE: &str =
    "   A question to a person is one only a person can answer: your tools, the team's \
repositories, data sources and the team's own tools can't answer it, and the fix differs depending \
on the answer. Every question lists what you already checked (`checked:`, the facts and the \
lookups or files behind them) and how each answer changes the fix (`changes:`). A question that \
rests on what a field means also says where that field is written (`written_at:`, the \
`owner/repo:path:line` of the code that writes it, or the lookup id), read in this run: a field's \
name is not its meaning. When your findings disagree about the same record (the same record under \
two ids, two values for one field), settle that first; never ask while they do. When the next step \
is one only a person can take (run a job, grant access), don't ask: decide `unknown` and fill \
`next_step` (see below).";

/// What the run can read itself, for the question reader: the team's
/// repositories and every tool the planner has beyond code reads.
fn can_read(team_repos: &[String], tools: &[ToolDefinition]) -> super::stop_gate::CanRead {
    super::stop_gate::CanRead {
        repos: team_repos.to_vec(),
        sources: tools
            .iter()
            .filter(|t| {
                !matches!(
                    t.name.as_str(),
                    "search_code" | "read_file_lines" | "list_directory"
                )
            })
            .map(|t| {
                let first = t.description.split(". ").next().unwrap_or("").trim();
                format!("tool {}: {}", t.name, common::truncate_str(first, 160))
            })
            .collect(),
    }
}

/// When every question the plan stopped on broke the asking rules even
/// after it was sent back, the plan stops without a fix: the run reports
/// what it found and the next step (`unknown`) instead of failing or asking.
/// False, changing nothing, when the questions were held back for another
/// reason or the plan has no decision to report.
fn stop_on_findings(files: &mut PlanResult, s: &common::stop_rules::screen::Screened) -> bool {
    let asking = s
        .dropped
        .iter()
        .any(|(_, why)| common::stop_rules::screen::is_asking_rule(why));
    let Some(d) = files.fix.as_mut().filter(|_| asking && s.ask.is_empty()) else {
        return false;
    };
    d.fix_location = super::fix_location::FixLocation::Unknown;
    d.questions.clear();
    files.tasks = format!(
        "{} {}",
        super::fix_location::NO_CODE_CHANGE,
        s.person_notes().join(" ")
    );
    true
}

/// The questions in a `CLARIFICATION_NEEDED:` tasks file; none otherwise.
fn clarification_of(tasks: &str) -> Vec<common::run_questions::Question> {
    tasks
        .trim_start()
        .strip_prefix("CLARIFICATION_NEEDED:")
        .map(common::run_questions::parse)
        .unwrap_or_default()
}

/// The proposal with the decision's questions for a person after it, once.
fn with_questions(proposal: &str, d: &super::fix_location::FixDecision) -> String {
    let qs = super::fix_location::questions_markdown(d);
    if qs.is_empty() || proposal.contains(QUESTIONS_HEADING) {
        return proposal.to_string();
    }
    let list = qs.split_once('\n').map_or("", |(_, rest)| rest).trim_end();
    format!("{}\n\n{QUESTIONS_HEADING}\n{list}", proposal.trim_end())
}

/// The proposal's heading for what only a person can answer.
const QUESTIONS_HEADING: &str = "## Questions only a person can answer";

/// The plan in an answer: each openspec file the answer wrote in full (a
/// file cut off before its fence closed reads as empty, never as complete;
/// see `plan_sections`), and the decision block.
#[cfg(test)]
pub(super) fn parse_openspec_files(
    response: &str,
    intent: super::triage::TicketIntent,
) -> PlanResult {
    plan_of(&super::plan_sections::read(response), intent)
}

fn plan_of(
    answer: &super::plan_sections::Answer,
    intent: super::triage::TicketIntent,
) -> PlanResult {
    let tasks = answer.complete("tasks.md").to_string();
    PlanResult {
        proposal: answer.complete("proposal.md").to_string(),
        design: answer.complete("design.md").to_string(),
        repo_tasks: parse_repo_tasks(&tasks),
        tasks,
        spec: answer.complete("spec.md").to_string(),
        // A doubt asked early is one of the decision's questions from the
        // start, so every check of them reads it (see habits).
        fix: super::fix_location::parse_for(&answer.decision_text(), intent).map(|mut d| {
            super::habits::fold_questions(&mut d);
            d
        }),
    }
}

/// The per-repo task breakdown of a task list (see [`parse_repo_tasks`]).
pub(super) fn repo_tasks_of(tasks: &str) -> Vec<RepoTasks> {
    parse_repo_tasks(tasks)
}

/// Parse `## owner/repo` headers in tasks.md for multi-repo support.
/// Returns empty vec if no repo headers found (single-repo mode).
fn parse_repo_tasks(tasks: &str) -> Vec<RepoTasks> {
    let mut result = Vec::new();
    let mut current_owner = String::new();
    let mut current_name = String::new();
    let mut current_tasks = String::new();

    for line in tasks.lines() {
        if let Some(repo_str) = line.strip_prefix("## ") {
            // Save previous repo if any
            if !current_owner.is_empty() {
                result.push(RepoTasks {
                    owner: current_owner.clone(),
                    name: current_name.clone(),
                    tasks: current_tasks.trim().to_string(),
                });
            }
            // Parse owner/name
            let repo_str = repo_str.trim();
            if let Some((owner, name)) = repo_str.split_once('/') {
                current_owner = owner.to_string();
                current_name = name.to_string();
                current_tasks = String::new();
            }
        } else if !current_owner.is_empty() {
            current_tasks.push_str(line);
            current_tasks.push('\n');
        }
    }

    // Save last repo
    if !current_owner.is_empty() && !current_tasks.trim().is_empty() {
        result.push(RepoTasks {
            owner: current_owner,
            name: current_name,
            tasks: current_tasks.trim().to_string(),
        });
    }

    // Only return multi-repo if we found 2+ repos
    if result.len() < 2 {
        return vec![];
    }

    result
}

// ─── Read-only tools for plan pass ──────────────────────────

pub(super) fn read_only_tools() -> Vec<ToolDefinition> {
    let repo_prop = json!({"type": "string", "description": "Repository as owner/name. Omit to use the default (issue) repo."});
    vec![
        ToolDefinition {
            name: "search_code".to_string(),
            description: "Search for code by keyword, function name, type, or symbol. Returns matching file paths with line numbers and code fragments. Always start here.".to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Search query (e.g. function name, type, import, error message)"},
                    "repo": repo_prop
                },
                "required": ["query"]
            }),
        },
        ToolDefinition {
            name: "read_file_lines".to_string(),
            description: "Read specific lines from a file (1-indexed, inclusive). Use search_code first to find the right file and line numbers.".to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "File path relative to repo root"},
                    "start_line": {"type": "integer", "description": "First line to read (1-indexed)"},
                    "end_line": {"type": "integer", "description": "Last line to read (inclusive, max 100 lines per call)"},
                    "repo": repo_prop
                },
                "required": ["path", "start_line", "end_line"]
            }),
        },
        ToolDefinition {
            name: "list_directory".to_string(),
            description: "List contents of a directory. Use to understand module structure.".to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "Directory path relative to repo root"},
                    "repo": repo_prop
                },
                "required": ["path"]
            }),
        },
    ]
}

struct ReadOnlyToolExecutor<'a> {
    github: &'a GitHubClient,
    default_owner: &'a str,
    default_repo: &'a str,
    base_branch: &'a str,
    allowed_repos: &'a [String],
    /// `owner/repo:path` of every file read, to check a decision cites code
    /// the planner actually opened.
    read_paths: std::sync::Mutex<Vec<String>>,
    /// The team's other repositories read so far: the first read of each
    /// brings its own instructions (see `cross_repo`).
    consulted: super::cross_repo::Consulted,
    /// Each other repository's default branch, looked up once.
    branches: std::sync::Mutex<std::collections::HashMap<String, String>>,
    /// For the team's instructions for a consulted repository.
    team: Option<(&'a WorkerState, &'a str)>,
}

impl<'a> ReadOnlyToolExecutor<'a> {
    /// Resolve owner/repo from the optional `repo` param in tool input.
    /// Falls back to default (issue) repo. Returns an error if the repo isn't in the allowed list.
    fn resolve_repo(
        &self,
        input: &serde_json::Value,
    ) -> Result<(String, String), Box<dyn std::error::Error + Send + Sync>> {
        let repo_param = input.get("repo").and_then(|v| v.as_str());
        match repo_param {
            Some(full) => {
                let parts: Vec<&str> = full.splitn(2, '/').collect();
                if parts.len() != 2 {
                    return Err(format!("Invalid repo format: {full}. Use owner/name.").into());
                }
                // If we have an allowed list, check it; otherwise allow any (fallback for empty list)
                if !self.allowed_repos.is_empty() && !self.allowed_repos.iter().any(|r| r == full) {
                    return Err(format!("Repo {full} is not in the connected repos list.").into());
                }
                Ok((parts[0].to_string(), parts[1].to_string()))
            }
            None => Ok((
                self.default_owner.to_string(),
                self.default_repo.to_string(),
            )),
        }
    }

    fn own(&self) -> String {
        format!("{}/{}", self.default_owner, self.default_repo)
    }

    /// The branch to read a repository at: the run's base branch for its own
    /// repository, each other repository's default branch (the run's branch
    /// name may not exist there).
    async fn branch_of(&self, owner: &str, repo: &str) -> String {
        let full = format!("{owner}/{repo}");
        if full.eq_ignore_ascii_case(&self.own()) {
            return self.base_branch.to_string();
        }
        if let Some(b) = self
            .branches
            .lock()
            .ok()
            .and_then(|m| m.get(&full).cloned())
        {
            return b;
        }
        let b = self
            .github
            .get_default_branch(owner, repo)
            .await
            .unwrap_or_else(|_| "main".to_string());
        if let Ok(mut m) = self.branches.lock() {
            m.insert(full, b.clone());
        }
        b
    }

    /// The instructions of each repository in `repos` read for the first
    /// time in this run (never the run's own: the planner has those).
    async fn first_read_notes(&self, repos: &[String]) -> String {
        let mut out = String::new();
        for full in repos {
            if full.eq_ignore_ascii_case(&self.own()) || !self.consulted.first(full) {
                continue;
            }
            let Some((owner, name)) = full.split_once('/') else {
                continue;
            };
            let files = super::load_repo_instructions(self.github, owner, name).await;
            let team = match self.team {
                Some((state, team_id)) => {
                    super::load_content(state, team_id, &format!("INSTRUCTIONS#REPO#{full}")).await
                }
                None => String::new(),
            };
            info!(repo = %full, files = files.len(), team = team.len(), "Planner consulted another repository");
            out.push_str(&super::cross_repo::instructions_note(full, &files, &team));
        }
        out
    }
}

/// Each search hit as the planner reads it: the path, then its lines.
fn hit_lines(results: &[crate::clients::github::SearchResult]) -> Vec<String> {
    results
        .iter()
        .map(|r| {
            if r.matches.is_empty() {
                r.path.clone()
            } else {
                format!("{}\n{}", r.path, r.matches.join("\n"))
            }
        })
        .collect()
}

#[async_trait::async_trait]
impl<'a> super::cross_repo::RepoSearch for ReadOnlyToolExecutor<'a> {
    async fn search(&self, repo: &str, query: &str) -> Result<Vec<String>, String> {
        let (owner, name) = repo.split_once('/').ok_or("not owner/name")?;
        let branch = self.branch_of(owner, name).await;
        self.github
            .search_code(owner, name, &branch, query)
            .await
            .map(|r| hit_lines(&r))
            .map_err(|e| e.to_string())
    }
}

#[async_trait::async_trait]
impl<'a> ToolExecutor for ReadOnlyToolExecutor<'a> {
    async fn execute(
        &self,
        name: &str,
        input: &serde_json::Value,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let (owner, repo) = self.resolve_repo(input)?;
        let branch = self.branch_of(&owner, &repo).await;
        let mut consulted = vec![format!("{owner}/{repo}")];
        let out = match name {
            "read_file_lines" => {
                let path = input
                    .get("path")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing path")?;
                let start = input
                    .get("start_line")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(1) as usize;
                let end = input
                    .get("end_line")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(start as u64 + 100) as usize;
                // Cap at 100 lines per call to limit token usage
                let end = end.min(start + 100);
                let content = self
                    .github
                    .read_file_lines(&owner, &repo, path, &branch, start, end)
                    .await?;
                if let Ok(mut r) = self.read_paths.lock() {
                    r.push(format!("{owner}/{repo}:{}", path.trim_start_matches('/')));
                }
                content
            }
            "search_code" => {
                let query = input
                    .get("query")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing query")?;
                let results = self
                    .github
                    .search_code(&owner, &repo, &branch, query)
                    .await?;
                let here = format!("{owner}/{repo}");
                // Nothing in the run's own repository: the code that
                // produces the data is often in another of the team's.
                let fallback = if results.is_empty()
                    && input.get("repo").is_none()
                    && here.eq_ignore_ascii_case(&self.own())
                {
                    super::cross_repo::search_others(self, &here, self.allowed_repos, query).await
                } else {
                    None
                };
                match fallback {
                    Some((text, hit_repos)) => {
                        consulted = hit_repos;
                        text
                    }
                    None => hit_lines(&results).join("\n---\n"),
                }
            }
            "list_directory" => {
                let path = input
                    .get("path")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing path")?;
                let entries = self
                    .github
                    .list_directory(&owner, &repo, path, &branch)
                    .await?;
                let lines: Vec<String> = entries
                    .iter()
                    .map(|e| format!("{}: {}", e.entry_type, e.name))
                    .collect();
                lines.join("\n")
            }
            _ => return Err(format!("Unknown tool: {name}").into()),
        };
        let notes = self.first_read_notes(&consulted).await;
        Ok(json!(format!("{notes}{out}")))
    }
}

/// Fetch enabled repos for a team from DynamoDB.
pub async fn fetch_team_repos(state: &WorkerState, team_id: &str) -> Vec<String> {
    fetch_team_repo_list(state, team_id)
        .await
        .into_iter()
        .filter(|r| r.enabled)
        .map(|r| r.full_name)
        .collect()
}

/// Every repo connected to the team (a REPO# row), enabled for runs or not.
/// Jira repo selection needs the disabled ones too, so a ticket that names a
/// connected-but-disabled repo stops out loud instead of being re-routed.
pub async fn fetch_team_repo_list(
    state: &WorkerState,
    team_id: &str,
) -> Vec<super::repo_pick::TeamRepo> {
    let result = state
        .dynamo
        .query()
        .table_name(&state.config.repos_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :prefix)")
        .expression_attribute_values(
            ":pk",
            aws_sdk_dynamodb::types::AttributeValue::S(team_id.to_string()),
        )
        .expression_attribute_values(
            ":prefix",
            aws_sdk_dynamodb::types::AttributeValue::S("REPO#".to_string()),
        )
        .send()
        .await;

    match result {
        Ok(output) => output
            .items()
            .iter()
            .filter_map(|item| {
                let full_name = item.get("repo_name").and_then(|v| v.as_s().ok())?.clone();
                let enabled = item
                    .get("enabled")
                    .and_then(|v| v.as_bool().ok())
                    .copied()
                    .unwrap_or(false);
                Some(super::repo_pick::TeamRepo { full_name, enabled })
            })
            .collect(),
        Err(e) => {
            tracing::warn!(error = %e, "Failed to fetch team repos for planner");
            Vec::new()
        }
    }
}

/// Fetch human-assigned repo roles (repo_name → role) for a team. Only repos
/// that have a role set are returned. Used by Jira repo selection to resolve
/// ambiguous tickets to the team's designated repo for that domain.
pub async fn fetch_team_repo_roles(
    state: &WorkerState,
    team_id: &str,
) -> std::collections::HashMap<String, String> {
    let result = state
        .dynamo
        .query()
        .table_name(&state.config.repos_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :prefix)")
        .expression_attribute_values(
            ":pk",
            aws_sdk_dynamodb::types::AttributeValue::S(team_id.to_string()),
        )
        .expression_attribute_values(
            ":prefix",
            aws_sdk_dynamodb::types::AttributeValue::S("REPO#".to_string()),
        )
        .send()
        .await;

    match result {
        Ok(output) => output
            .items()
            .iter()
            .filter_map(|item| {
                let name = item.get("repo_name").and_then(|v| v.as_s().ok())?;
                let role = item
                    .get("role")
                    .and_then(|v| v.as_s().ok())
                    .filter(|s| !s.is_empty())?;
                Some((name.clone(), role.clone()))
            })
            .collect(),
        Err(e) => {
            tracing::warn!(error = %e, "Failed to fetch repo roles");
            std::collections::HashMap::new()
        }
    }
}

// ─── Combined tool executor (read-only + MCP) ──────────────

struct CombinedToolExecutor<'a> {
    read_only: ReadOnlyToolExecutor<'a>,
    mcp_plugins: &'a [mcp::McpPlugin],
    lambda: &'a aws_sdk_lambda::Client,
    mcp_proxy_function_name: &'a str,
    /// Repository history (commits, blame, pull requests, releases, deploys).
    history: Option<&'a super::github_history::GithubHistory>,
    /// The code graph, shared with every agent that reads code.
    graphs: Option<&'a super::code_graph::RepoGraphs>,
    /// Monitoring, docs and pipeline connections (New Relic, Confluence,
    /// CloudWatch metrics, Airflow) and the AWS identity check.
    ops: Option<&'a super::ops_tools::OpsTools>,
    /// The team's connected live systems, read-only.
    live: Option<&'a super::live_sources::LiveSources>,
    /// `check_url` on the team's own public pages.
    web: Option<&'a super::web_check::WebCheck>,
    /// `query_content` on the repository's CMS read API.
    abilities: Option<&'a super::outside_work::Abilities>,
    /// The team's written skills, read-only.
    skills: Option<&'a super::skills::TeamSkills>,
    /// Knowledge bases attached to the planner.
    knowledge: Option<&'a super::knowledge::KnowledgeTools>,
    /// `reproduce_on_base`, for a bug.
    repro: Option<&'a super::reproduce::Reproducer<'a>>,
    state: &'a WorkerState,
}

#[async_trait::async_trait]
impl<'a> ToolExecutor for CombinedToolExecutor<'a> {
    async fn execute(
        &self,
        name: &str,
        input: &serde_json::Value,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        if let Some(r) = self.repro {
            if let Some(out) = r.handle(name, input).await {
                return Ok(serde_json::json!(out));
            }
        }
        if let Some(k) = self.knowledge {
            if let Some(out) = k.handle(self.state, name, input).await {
                return Ok(serde_json::json!(out));
            }
        }
        if let Some(graphs) = self.graphs {
            if let Some(out) = graphs.handle(self.state, name, input).await {
                return Ok(serde_json::json!(out));
            }
        }
        if let Some(history) = self.history {
            if let Some(out) = history
                .handle(self.state, self.read_only.github, name, input)
                .await
            {
                return Ok(serde_json::json!(out));
            }
        }
        if let Some(a) = self.abilities {
            if let Some(out) = super::outside_work::handle(&self.state.http, a, name, input).await {
                return Ok(serde_json::json!(out));
            }
        }
        if let Some(web) = self.web {
            if let Some(out) = web
                .handle(self.state, self.read_only.github, name, input)
                .await
            {
                return Ok(serde_json::json!(out));
            }
        }
        if let Some(ops) = self.ops {
            if let Some(out) = ops.handle(self.state, name, input).await {
                return Ok(serde_json::json!(out));
            }
        }
        if let Some(live) = self.live {
            if let Some(out) = live.handle(self.state, name, input).await {
                return Ok(serde_json::json!(out));
            }
        }
        if let Some(skills) = self.skills {
            if let Some(out) = skills
                .handle(
                    self.state,
                    name,
                    input,
                    &skills.host(
                        self,
                        Some(super::agent_tools::RepoReads {
                            github: self.read_only.github,
                            owner: self.read_only.default_owner,
                            repo: self.read_only.default_repo,
                            git_ref: self.read_only.base_branch,
                            http: &self.state.http,
                        }),
                    ),
                )
                .await
            {
                return Ok(serde_json::json!(out));
            }
        }
        // Check if this is an MCP tool (prefixed with server_id__)
        if let Some((server_id, tool_name)) = name.split_once("__") {
            let plugin = self
                .mcp_plugins
                .iter()
                .find(|p| p.server_id == server_id)
                .ok_or_else(|| format!("No MCP plugin found for server: {server_id}"))?;

            return mcp::call_tool(
                self.lambda,
                self.mcp_proxy_function_name,
                plugin,
                tool_name,
                input,
            )
            .await;
        }

        // Fall through to read-only tools
        self.read_only.execute(name, input).await
    }
}

/// S3 file (next to the openspec) holding the ticket text a plan was built from.
pub const TICKET_TEXT_FILE: &str = "ticket.md";

/// Steps the planner may take. With live data to look up, a ticket triaged
/// as simple can still be a data question that takes several lookups to
/// trace, so it always gets room to follow the data.
pub(super) fn planner_turns(complexity: &str, can_look_up_data: bool) -> usize {
    let by_size = match complexity {
        "simple" => 8,
        "medium" => 15,
        _ => 25,
    };
    if can_look_up_data {
        by_size.max(20)
    } else {
        by_size
    }
}

/// The ticket text as stored next to its plan and compared on an update.
pub fn ticket_text(title: &str, body: &str) -> String {
    format!("# {title}\n\n{body}")
}

/// Compute a hash of ticket content (title + body + image attachment keys)
/// for change detection. Delegates to the shared crate so the gateway's
/// webhook gate and the worker's plan cache / run records all agree.
/// (Existing S3 plan caches keyed by the old DefaultHasher format are
/// invalidated once by this change — plans simply regenerate.)
pub fn compute_ticket_context_hash(msg: &TicketMessage) -> String {
    let image_keys: Vec<String> = msg
        .image_attachments
        .iter()
        .map(|img| img.s3_key.clone())
        .collect();
    common::ticket_context_hash(&msg.title, &msg.body, &image_keys)
}

#[cfg(test)]
mod planner_turns_tests {
    use super::planner_turns;

    #[test]
    fn live_data_gives_room_to_trace_it() {
        assert_eq!(planner_turns("simple", false), 8);
        assert_eq!(planner_turns("simple", true), 20);
        assert_eq!(planner_turns("medium", true), 20);
        assert_eq!(planner_turns("complex", true), 25);
    }
}

#[cfg(test)]
mod plan_review_tests {
    use super::*;

    fn plan(tasks: &str) -> PlanResult {
        PlanResult {
            proposal: "Add a rollback path".into(),
            design: "Design".into(),
            tasks: tasks.into(),
            spec: "Spec".into(),
            repo_tasks: vec![],
            fix: None,
        }
    }

    #[test]
    fn only_a_plan_of_work_is_reviewed() {
        assert!(reviewable(&plan("- [ ] 1. Add the path")));
        assert!(!reviewable(&plan("NO_CHANGES_NEEDED: already there")));
        assert!(!reviewable(&plan("  CLARIFICATION_NEEDED: which env?")));
        assert!(!reviewable(&plan("")));
        let d = review_draft(&plan("- [ ] 1. Add the path"));
        assert!(d.contains("## proposal.md\nAdd a rollback path"));
        assert!(d.contains("## spec.md\nSpec"));
        assert!(d.contains("## tasks.md\n- [ ] 1. Add the path"));
        assert!(
            !d.contains("design.md"),
            "the reviewers read proposal, spec and tasks"
        );
    }

    #[test]
    fn a_revision_that_doesnt_parse_keeps_the_draft() {
        let draft = plan("- [ ] 1. Add the path");
        let (kept, took) = take_revision(draft, "Sorry, here are my thoughts.", Default::default());
        assert!(!took);
        assert_eq!(kept.tasks, "- [ ] 1. Add the path");

        let revised = "```proposal.md\nAdd a rollback path, tested\n```\n```design.md\nD2\n```\n\
                       ```tasks.md\n- [ ] 1. Add the path\n- [ ] 2. Test the rollback\n```\n\
                       ```spec.md\nS2\n```";
        let (kept, took) =
            take_revision(plan("- [ ] 1. Add the path"), revised, Default::default());
        assert!(took);
        assert!(kept.tasks.contains("Test the rollback"));
        assert!(revision_prompt("## notes").contains("only the openspec files your changes touch"));
    }

    #[test]
    fn a_revision_of_one_file_keeps_the_others() {
        // The notes changed only the tasks: the design, proposal and spec
        // stay the draft's, and the decision stays the draft's.
        let mut draft = plan("- [ ] 1. Add the path");
        draft.fix = Some(crate::passes::fix_location::FixDecision {
            cause: "draft".into(),
            ..Default::default()
        });
        let (kept, took) = take_revision(
            draft,
            "```tasks.md\n- [ ] 1. Add the path\n- [ ] 2. Test it\n```\n```fix_location.json\n{\"fix_location\":\"code\",\"cause\":\"moved\"}\n```",
            Default::default(),
        );
        assert!(took);
        assert!(kept.tasks.contains("Test it"));
        assert_eq!(kept.proposal, "Add a rollback path");
        assert_eq!(kept.fix.unwrap().cause, "draft");
        // A revision cut off in its only file changes nothing.
        let (kept, took) = take_revision(
            plan("- [ ] 1. Add the path"),
            "```tasks.md\n- [ ] 1. Add the path\n- [ ] 2. Te",
            Default::default(),
        );
        assert!(!took);
        assert_eq!(kept.tasks, "- [ ] 1. Add the path");
        // Nor does one that turns the plan into "nothing needed".
        let (kept, took) = take_revision(
            plan("- [ ] 1. Add the path"),
            "```tasks.md\nNO_CHANGES_NEEDED: done\n```",
            Default::default(),
        );
        assert!(!took);
        assert_eq!(kept.tasks, "- [ ] 1. Add the path");
    }

    #[test]
    fn a_cached_plan_is_keyed_to_the_review_it_went_through() {
        let k = |review: &str| plan_cache_key("ctx", "mem", "hist", "team", review);
        assert_ne!(k("no-reviewers"), k("one-reviewer"));
        assert_eq!(k("same"), k("same"));
    }
}

#[cfg(test)]
mod questions_tests {
    use super::*;
    use crate::passes::triage::TicketIntent;

    #[test]
    fn the_plans_questions_go_in_the_proposal_once() {
        let reply = "```proposal.md\nCreate the reporting user.\n```\n```design.md\nD\n```\n\
                     ```tasks.md\n- [ ] a.tf: add the secret\n```\n```spec.md\nS\n```\n\
                     ```fix_location.json\n{\"fix_location\":\"code\",\"questions\":[\"Use the existing schema?\"]}\n```";
        let files = parse_openspec_files(reply, TicketIntent::Feature);
        let d = files.fix.as_ref().unwrap();
        assert_eq!(d.intent, TicketIntent::Feature);
        let p = with_questions(&files.proposal, d);
        assert_eq!(
            p,
            "Create the reporting user.\n\n## Questions only a person can answer\n1. Use the existing schema?"
        );
        assert_eq!(with_questions(&p, d), p, "added once");
        let none = crate::passes::fix_location::FixDecision::default();
        assert_eq!(with_questions("P", &none), "P");
    }

    #[test]
    fn the_planner_is_versioned_for_intent_and_history() {
        assert!(PLANNER_VERSION.contains("intent-history"));
        assert!(PLANNER_VERSION.contains("cross-repo-asking"));
    }

    #[test]
    fn a_question_for_a_person_must_say_what_was_checked_and_what_it_changes() {
        for want in [
            "`checked:`",
            "`changes:`",
            "`written_at:`",
            "`next_step`",
            "settle that first",
        ] {
            assert!(ASKING_GUIDANCE.contains(want), "{want}");
        }
    }

    #[test]
    fn the_question_reader_knows_every_tool_the_planner_has() {
        let mut tools = read_only_tools();
        tools.push(ToolDefinition {
            name: "check_url".into(),
            description: "Find a record by its id. Returns every copy.".into(),
            input_schema: json!({}),
        });
        let r = can_read(&["acme/web".into(), "acme/pipelines".into()], &tools);
        assert_eq!(r.repos, vec!["acme/web", "acme/pipelines"]);
        assert_eq!(r.sources, vec!["tool check_url: Find a record by its id"]);
    }

    #[test]
    fn questions_asked_too_early_twice_end_on_the_findings_not_a_failure() {
        use common::stop_rules::screen::{Screened, WHY_ENVIRONMENT, WHY_NOT_CHECKED};
        let q = common::run_questions::Question {
            question: "Is published_at the go-live date?".into(),
            ..Default::default()
        };
        let mut files = plan("CLARIFICATION_NEEDED:\n- question: q");
        files.fix = Some(crate::passes::fix_location::FixDecision {
            fix_location: crate::passes::fix_location::FixLocation::Code,
            questions: vec!["q".into()],
            ..Default::default()
        });
        let early = Screened {
            dropped: vec![(q.clone(), WHY_NOT_CHECKED.to_string())],
            ..Default::default()
        };
        assert!(stop_on_findings(&mut files, &early));
        let d = files.fix.as_ref().unwrap();
        assert_eq!(
            d.fix_location,
            crate::passes::fix_location::FixLocation::Unknown
        );
        assert!(d.questions.is_empty());
        assert!(
            files.tasks.starts_with("NO_CODE_CHANGE:"),
            "{}",
            files.tasks
        );
        // Another stop rule still fails the run, as before.
        let mut other = plan("CLARIFICATION_NEEDED:\n- question: q");
        other.fix = Some(Default::default());
        let env = Screened {
            dropped: vec![(q, WHY_ENVIRONMENT.to_string())],
            ..Default::default()
        };
        assert!(!stop_on_findings(&mut other, &env));
        assert!(other.tasks.starts_with("CLARIFICATION_NEEDED:"));
    }

    fn plan(tasks: &str) -> PlanResult {
        PlanResult {
            proposal: String::new(),
            design: String::new(),
            tasks: tasks.into(),
            spec: String::new(),
            repo_tasks: vec![],
            fix: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_planner_starts_from_the_approach_the_person_saw() {
        let given = common::foryou::Given {
            ticket: "ACME-12".into(),
            approach: "Summary: Show the balance.\n\nSteps:\n1. Add the row.\n".into(),
            ..Default::default()
        };
        let block = starting_approach(Some(&given));
        assert!(block.contains("## A starting approach"));
        assert!(block.contains("1. Add the row."));
        // No approach made, or no give: the planner is told nothing.
        assert_eq!(starting_approach(None), "");
        assert_eq!(
            starting_approach(Some(&common::foryou::Given::default())),
            ""
        );
    }

    #[test]
    fn the_planner_gets_the_graph_tools() {
        use super::super::code_graph::{offer, Avail, RepoGraphs, Role, TOOLS};
        let graphs = RepoGraphs::with(
            "t",
            1,
            "acme/app",
            Avail::Building(common::code_graph::Shown::Queued),
            vec!["acme/api".into()],
            "planner",
            0,
        );
        let mut tools = read_only_tools();
        let mut system = String::new();
        assert!(offer(&graphs, Role::Planner, &mut tools, &mut system));
        for name in TOOLS {
            let t = tools.iter().find(|t| t.name == name).expect(name);
            // The planner may look at the team's other repositories.
            assert!(t.input_schema["properties"].get("repo").is_some());
        }
        assert!(system.contains("graph_impact"));
    }
}

#[cfg(test)]
mod unjustified_tests {
    use super::*;
    use crate::passes::fix_location::{FixDecision, FixLocation, OutsideChange};
    use crate::passes::outside_work::NoteStep;

    fn files(tasks: &str, why: &str) -> PlanResult {
        PlanResult {
            proposal: String::new(),
            design: String::new(),
            tasks: tasks.to_string(),
            spec: String::new(),
            repo_tasks: Vec::new(),
            fix: Some(FixDecision {
                fix_location: FixLocation::Both,
                outside_change: Some(OutsideChange {
                    system: "the CMS".into(),
                    change: "Publish the hero".into(),
                    steps: vec![NoteStep {
                        step: "Publish the hero on production".into(),
                        by: "person".into(),
                        owner: "an editor".into(),
                        why_person: why.into(),
                        grant: if why.is_empty() {
                            ""
                        } else {
                            "add a write token"
                        }
                        .into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }),
        }
    }

    #[test]
    fn a_person_step_still_without_a_reason_stops_the_plan_on_a_question() {
        let ask = unjustified_stop(&files("- [ ] a.rs: x", "")).expect("asks");
        assert_eq!(ask.len(), 1);
        let text = common::stop_rules::screen::clarification(&ask);
        assert!(text.starts_with("CLARIFICATION_NEEDED:"));
        assert!(text.contains("Publish the hero on production"));
        // With its reason it doesn't stop: the run opens the PR and reports
        // the requirement as not done.
        assert!(unjustified_stop(&files(
            "- [ ] a.rs: x",
            "no production CMS write connection"
        ))
        .is_none());
        // A plan that already asks keeps its own question.
        assert!(unjustified_stop(&files("CLARIFICATION_NEEDED:\n- question: q", "")).is_none());
    }
}
