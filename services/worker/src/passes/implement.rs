use common::run_state::TaskMarks;
use serde_json::json;
use std::collections::HashSet;
use tracing::warn;

use crate::agent::llm::{self, ToolDefinition, ToolExecutor};
use crate::agent::mcp;
use crate::agent::provider;
use crate::agent::provider::ModelProvider;
use crate::agent::tool_outcome::{note, ToolOutcome as LogOutcome};
use crate::clients::github::{FileOp, GitHubClient};
use crate::models::{TicketMessage, TokenUsage};
use crate::passes::checks::CheckKind;
use crate::passes::plan::PlanResult;
use crate::passes::syntax_check;
use crate::passes::FileCache;
use crate::WorkerState;

/// Cap on sandbox check runs per implement pass — bounds cost/time and forces
/// the agent to converge within a handful of real verifications.
const MAX_CHECKS_PER_RUN: usize = 6;
/// Commands the coder may run with `bash` in one pass: each is a sandbox
/// build of minutes.
const MAX_COMMANDS_PER_PASS: usize = 8;
/// How long one `bash` command may run in the sandbox before it is stopped.
const COMMAND_SECS: u64 = 480;

/// The steps run_checks runs, each on its own: each changed package's
/// install, type-check or build and changed unit tests, in its folder with
/// the scripts its manifest has (`check_plan`, the planner the review uses
/// too), then the repo's own CI format and lint commands and Terraform's
/// checks (`extra`). A command already planned runs once. Lint and format
/// run because CI gates on them; as their own steps, a failure is reported
/// without hiding the type-check or test result.
fn check_steps(
    plan: &super::review_verify::Plan,
    extra: &[super::checks::Step],
) -> Vec<super::checks::Step> {
    let mut steps = super::check_plan::steps(plan);
    for e in extra {
        if !steps.iter().any(|s| s.cmd == e.cmd) {
            steps.push(e.clone());
        }
    }
    steps
}

/// The steps run_checks adds to the planned ones: CI's own format and lint
/// commands, and for a repository with Terraform, a format check when CI's
/// isn't among them and a validate of its root modules.
fn extra_steps(
    ci: &[super::checks::CiCommand],
    tf: Option<&super::terraform::TfRepo>,
) -> Vec<super::checks::Step> {
    use super::checks::Step;
    let mut steps = super::checks::mirrored_steps(ci);
    if let Some(tf) = tf {
        let ci_formats_tf = ci.iter().any(|c| c.sandbox && c.tool == "terraform fmt");
        if !ci_formats_tf {
            steps.push(Step {
                kinds: vec![CheckKind::Format],
                cmd: super::terraform::FMT_CHECK.to_string(),
                scope: Some("Terraform formatting".into()),
            });
        }
        steps.push(Step {
            kinds: vec![CheckKind::Typecheck],
            cmd: tf.validate_cmd(),
            scope: Some("each Terraform root module, without its backend".into()),
        });
    }
    steps
}

/// The red steps of a check run that were red the same way before the fix.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Known {
    /// For the coder: which, and that they are settled.
    note: String,
    /// Every red step that could hold the fix is one of them.
    settled: bool,
}

/// Reads [`Known`] from the comparison runs the run already has.
fn known_before(
    record: &super::proof::SandboxRecord,
    seen: &common::whose_failure::Seen,
    held: &super::held_fix::HeldFix,
) -> Known {
    use common::whose_failure::{before_line, whose, Whose};
    let holding = record.holding();
    let lines: Vec<String> = holding
        .iter()
        .filter(|s| {
            whose(
                &s.run,
                seen.before(&s.run.cmd),
                &held.asked,
                held.asked_known,
            ) == Whose::Before
        })
        .map(|s| format!("- {}", before_line(&s.run)))
        .collect();
    if lines.is_empty() {
        return Known::default();
    }
    Known {
        settled: lines.len() == holding.len(),
        note: format!(
            "Settled, and not this change's: CoderHelm ran these on the code before this fix and \
             they failed the same way. Don't change code for them and don't call run_checks \
             again for them; they don't hold the fix, and CI decides.\n{}",
            lines.join("\n")
        ),
    }
}

/// What run_checks tells the agent: the verdict, each command that ran with
/// its result, why the full test suite didn't run, then the real output.
fn checks_report(
    lines: &[String],
    passed: bool,
    exit_code: Option<i32>,
    no_tests_ran: bool,
    output: &str,
) -> String {
    let verdict = if passed {
        "PASSED ✅ — no check below failed because of the change"
    } else {
        "FAILED ❌ — fix the errors below (build, types, lint OR a failing test), then run_checks again"
    };
    let tests_note = if no_tests_ran {
        "\nNo tests ran: this change touched no test files (or the repo's CI runs no unit tests). \
         The full app suite needs services the sandbox lacks, so CI runs it on the PR.\n"
    } else {
        ""
    };
    format!(
        "Sandbox checks {verdict} (exit {exit_code:?}).\nEach check ran on its own, as follows:\n{}\n{tests_note}\n\
         --- real output (tail) ---\n{output}",
        lines.join("\n"),
    )
}

pub struct ImplementResult {
    pub files_modified: Vec<String>,
    /// The pass reached its deadline before the agent finished: what it
    /// wrote is committed on the branch, the rest of the work is not done.
    pub timed_out: bool,
    /// The coder closed the step with its own account, not cut off by the
    /// loop's deadline marker: a step that ended in its wrap-up window this
    /// way finished what it was doing (`round::time_up`).
    pub ended_by_itself: bool,
    pub conversation_log: Vec<serde_json::Value>,
    /// What the pass could read, looked up, and wrote as its evidence.
    pub evidence: super::proof::RunEvidence,
    /// The writes GitHub refused or rejected: a pass that wrote no file
    /// because GitHub refused it did write (see `run_end`).
    pub writes: super::run_end::Writes,
    /// Existing files outside the plan's files the round edited, with why
    /// (`write_guard`): recorded on the pull request.
    pub outside_plan: Vec<(String, String)>,
    /// Edits the round was refused and never made.
    pub refused: Vec<super::write_guard::Refusal>,
    /// Writes CoderHelm's own live guard refused (`live_guard`: a reformat,
    /// a selector no probe saw) and the round never made. A round that
    /// changed no file but has some didn't find nothing to change.
    pub guarded: Vec<super::write_guard::Refusal>,
    /// Commands (and `run_checks`) the coder asked for that this step had
    /// too little time left to start: owed, never dropped. The pass then
    /// counts as cut short, and the round continues in a fresh step that
    /// runs them first ([`owed_first`]).
    pub owed: Vec<String>,
    /// A fix round asked for the pull request's description to be rebuilt
    /// (`update_pr_description`): the round's caller rebuilds it from the
    /// branch, whether or not the round pushed code.
    pub description_rebuild: bool,
}

/// The checks a branch's changes need (`plan_checks`).
struct PlannedChecks {
    plan: super::review_verify::Plan,
    changed: Vec<String>,
    /// Fewer files than the branch changes: the quick checks of a step
    /// ([`checks_scope`]), with the full set still owed at its end.
    narrowed: bool,
    browser: Vec<String>,
    steps: Vec<super::checks::Step>,
    effective_cmd: String,
}

/// What a `run_checks` call covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CheckScope {
    /// The files this step wrote, when it wrote any: a quick answer while
    /// the step works. The full set runs once before the step ends
    /// (`WriteToolExecutor::full_checks_at_end`).
    Step,
    /// Every file the branch changes: what the pull request needs.
    Branch,
}

/// The files a check covers, and whether that is fewer than the branch
/// changes. `this_step`: what this step wrote; `branch`: every file the
/// branch changes, this step's writes included. A step that wrote nothing
/// yet, or wrote every file the branch changes, checks the whole branch.
pub(crate) fn checks_scope(
    scope: CheckScope,
    this_step: &[String],
    branch: &[String],
) -> (Vec<String>, bool) {
    let mut all: Vec<String> = branch.to_vec();
    for f in this_step {
        if !all.contains(f) {
            all.push(f.clone());
        }
    }
    all.sort();
    all.dedup();
    if scope == CheckScope::Branch || this_step.is_empty() {
        return (all, false);
    }
    let mut mine: Vec<String> = this_step.to_vec();
    mine.sort();
    mine.dedup();
    let narrowed = mine.len() < all.len();
    (if narrowed { mine } else { all }, narrowed)
}

/// What the coder is told after quick checks: which files they covered and
/// that the full set still runs before the step ends.
pub(crate) fn quick_checks_note(covered: usize, branch: usize) -> String {
    format!(
        "These checks covered the {covered} file(s) this step changed, of the {branch} the \
         branch changes. CoderHelm runs the full checks on the whole branch once before this \
         step ends, and a fix is pushed only when those pass."
    )
}

/// The name an owed `run_checks` call carries in [`ImplementResult::owed`].
pub const OWED_CHECKS: &str = "run_checks (the repository's checks)";
/// Told to a step whose round had a fix that is no longer on its branch.
const FIX_GONE: &str = "\n\n## The fix is gone\nThe fix an earlier step made is not on this \
     branch any more, whatever is said above: make it again.";
const OWED_START: &str = common::run_round::OWED_HEADING;

/// A continuing round's instructions with the checks its last step was too
/// short to start, to run first. Replaces an earlier such section, so a
/// round continued twice carries the newest list once.
pub fn owed_first(feedback: &str, owed: &[String]) -> String {
    let put = |section: &str| common::run_round::with_section(feedback, OWED_START, section);
    if owed.is_empty() {
        return put("");
    }
    let list: Vec<String> = owed.iter().map(|c| format!("- `{c}`")).collect();
    put(&format!(
        "{OWED_START}The step before this one was too short to start these. Run each \
         first, as its own call, with this step's full time, then go on. Write a result only \
         from output you have here:\n{}",
        list.join("\n")
    ))
}

/// What a step left owed, in a person's words ("" when nothing): what a
/// round that stops still had to run.
pub fn owed_line(owed: &[String]) -> String {
    owed.iter()
        .map(|c| format!("`{c}`"))
        .collect::<Vec<_>>()
        .join("; ")
}

#[allow(clippy::too_many_arguments)]
pub async fn run(
    state: &WorkerState,
    msg: &TicketMessage,
    github: &GitHubClient,
    plan: &PlanResult,
    branch: &str,
    rules: &[String],
    repo_instructions: &str,
    review_feedback: Option<&str>,
    complexity: &str,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
    file_cache: &FileCache,
    run_id: Option<&str>,
    deadline: Option<std::time::Instant>,
    // What the round is for: it decides which existing files the round may
    // edit (`write_guard`). The build and a person's ask have no file
    // boundary; a round CoderHelm started for a gap, a finding or a failing
    // check may edit the pull request's files, the plan's, and the ones its
    // instructions (`review_feedback`) name. Never inferred from
    // review_feedback alone: that parameter also carries a person's comments.
    round_for: super::write_guard::RoundFor,
) -> Result<ImplementResult, Box<dyn std::error::Error + Send + Sync>> {
    // Every code-writing round goes through here, so a run the guard stopped
    // writes nothing more, whoever asked.
    if let Some(run_id) = run_id {
        super::run_guard::check(state, &msg.team_id, run_id).await?;
    }
    // A person's lines on the branch stay theirs (`GitHubClient::
    // hold_for_people`) unless a person asked for this round: their ask is
    // their answer.
    let _person_asked =
        github.person_asked_round(round_for == super::write_guard::RoundFor::PersonAsk);
    // Nor does it take out a fix the checks passed with
    // (`green_fix::refuses_write`).
    let _holding = github.holding(round_for.holds());
    let rules_block = super::format_rules_block(rules);
    // Trim repo instructions for simple issues to reduce per-turn token cost
    let trimmed_instructions = if complexity == "simple" && repo_instructions.len() > 2000 {
        let head = common::truncate_str(repo_instructions, 2000);
        &head[..head.rfind('\n').unwrap_or(head.len())]
    } else {
        repo_instructions
    };
    let instructions_block = super::format_instructions_block(trimmed_instructions);
    // How the repository's CI installs and runs its tests, found once per
    // run and reused by every round's sandbox builds (`test_setup`).
    let test_env = match run_id {
        Some(rid) => {
            super::test_setup::for_run(
                state,
                github,
                &msg.team_id,
                &msg.repo_owner,
                &msg.repo_name,
                &msg.base_branch,
                branch,
                rid,
                // The CI job chosen is the one whose tests run for the
                // plan's files, never another package's.
                &super::feature::plan_files::planned_files(&plan.tasks)
                    .into_iter()
                    .map(|f| f.path)
                    .collect::<Vec<_>>(),
            )
            .await
        }
        None => None,
    };
    let tests_block = format!(
        "{}{}{}",
        if super::review_pr::tests_required(state, &msg.team_id, &msg.repo_owner, &msg.repo_name)
            .await
        {
            super::TESTS_REQUIRED_CODER_SECTION
        } else {
            ""
        },
        super::E2E_CODER_SECTION,
        test_env
            .as_ref()
            .map(|(e, _)| e.coder_note())
            .unwrap_or_default()
    );
    // The team's instructions are never trimmed: they are its working rules.
    // What outcomes taught the coder here (lessons naming what people
    // changed, and the prompt variant its bandit picked) sits with the
    // repository's own instructions, capped by `rewards::implement_block`.
    // The repository's code map (`code_map`), brought to the base when the
    // run planned: the coder starts from it instead of exploring the layout.
    let (code_map_block, code_map_commit) = match run_id {
        Some(_) => (
            super::code_map::block(state, &msg.team_id, &msg.repo_owner, &msg.repo_name).await,
            super::code_map::commit(state, &msg.team_id, &msg.repo_owner, &msg.repo_name).await,
        ),
        None => (String::new(), None),
    };
    let system = coder_system(
        &msg.repo_owner,
        &msg.repo_name,
        &format!(
            "{rules_block}{instructions_block}{code_map_block}{}",
            msg.coder_learning
        ),
        &msg.team_instructions,
        &tests_block,
    );

    let feedback_section = match review_feedback {
        Some(fb) => format!(
            "\n\n## Review Feedback (from previous cycle)\nThe reviewer found issues with the previous implementation. Fix ALL of the following:\n{fb}\n\n## The pull request's description\n{}",
            common::description_handoff::ROUND_NOTE
        ),
        None => String::new(),
    };

    // Extract file paths mentioned in backticks from plan tasks
    let file_paths = extract_file_paths(&plan.tasks);
    let files_hint = if !file_paths.is_empty() && complexity == "simple" {
        format!(
            "\n\n## Target Files\nThe plan references these files — go directly to them:\n{}",
            file_paths
                .iter()
                .map(|p| format!("- `{p}`"))
                .collect::<Vec<_>>()
                .join("\n")
        )
    } else {
        String::new()
    };

    // For simple issues, only send tasks (not full proposal/design/spec)
    let openspec_block = if complexity == "simple" {
        let mut block = String::from("\n\n## Tasks\n");
        block.push_str(&plan.tasks);
        block
    } else {
        super::format_openspec_block(plan)
    };

    // A continuation resumes a run whose prior attempt already committed partial
    // work to this branch. Tell the agent so it finishes rather than restarting
    // (the snapshot reflects the branch, so the partial code is already visible).
    // A ticket update on an open PR uses the same slot: the branch already
    // holds work, and the agent must change it to match the new ticket.
    // What people answered on the ticket is settled for every round, the
    // build and each fix: never built against, never asked again.
    let others = common::steer::other_answers(&msg.answers);
    let answers_note = common::run_questions::answers_note(&others);
    // What was written after the plan was made stands before the plan, in
    // every round of the run: a fix never takes it out again.
    let beside_plan = common::steer::beside_plan(&msg.answers);
    let continuation_note = if let Some(note) = msg.ticket_update_note.as_deref() {
        note
    } else if msg.continuation > 0 || msg.retry_of_run {
        "\n## CONTINUATION — a PRIOR attempt already committed partial work to THIS branch. \
         Do NOT start over. Read the files you intend to touch to see what is already done, then \
         complete ONLY the remaining work. Reuse existing correct code; never rewrite or restore it. \
         Move quickly to finish and verify.\n"
    } else {
        ""
    };
    // Design mockups attached to the ticket are passed to the agent as IMAGES
    // (below) — the plan's text tasks lose visual nuance (e.g. "mobile uses a
    // different structure"), which produced desktop-only layouts that a human
    // then had to rebuild for mobile.
    let design_note = if msg.image_attachments.is_empty() {
        ""
    } else {
        "\n## DESIGN MOCKUPS ATTACHED\nThe attached image(s) are the design source of truth — \
         match them exactly, at BOTH breakpoints. Audit your implementation against the design \
         at mobile (~375px) AND desktop. If the design shows DIFFERENT structures for mobile vs \
         desktop (different element order, a separate mobile header/trigger, stacked vs inline \
         layouts), build DISTINCT per-breakpoint structures (e.g. `md:hidden` + `hidden md:flex`) \
         — never one structure with only responsive class tweaks. Match per-breakpoint sizing \
         from the design (e.g. full-width, taller tap targets on mobile where shown).\n"
    };
    // The plan is a STRATEGY summary — what to change and where — and cannot
    // losslessly carry inline DATA the ticket supplies (id→value mappings,
    // config values, copy blocks, JSON, long lists). The planner routinely
    // writes tasks like "merge the mappings provided in the issue", but the
    // implement agent never saw msg.body, so it concluded the data "wasn't
    // provided" and gave up with zero changes. Give implement the
    // ORIGINAL ticket text as the authoritative data source so it transcribes
    // real values instead of refusing to fabricate them. Bounded via head_tail
    // so a pathological body can't blow the context (the head+tail keep the
    // instruction framing and the bulk of a data table).
    let issue_source_block = if msg.body.trim().is_empty() {
        String::new()
    } else {
        format!(
            "\n\n## Original issue — source of truth for any data/values\n\
             The tasks above may reference data \"from the issue\"; the authoritative text is \
             below. Transcribe these EXACT values (ids, URLs, config, copy) — never treat \
             referenced data as missing, and never invent substitutes.\n\n{}",
            common::head_tail_str(&msg.body, 32_000)
        )
    };

    // The team's commit convention and this run's ticket: every commit the
    // agent makes follows them, and the agent is told the real key.
    let conventions = super::load_git_conventions(state, &msg.team_id, &msg.ticket_id).await;
    let tokens = super::ticket_tokens(msg);
    let commit_hint = conventions.commit_hint(&tokens);
    let issue_with_answers = format!("{issue_source_block}{answers_note}");
    let prompt = task_prompt(&TaskPrompt {
        simple: complexity == "simple",
        number: msg.issue_number,
        title: &msg.title,
        design: &format!("{design_note}{beside_plan}"),
        continuation: continuation_note,
        openspec: &openspec_block,
        files_hint: &files_hint,
        feedback: &feedback_section,
        issue: &issue_with_answers,
        commit: &commit_hint,
    });

    // Execution sandbox: construct the driver (if configured) and derive the
    // repo's real check command ONCE, up front, so the agent can verify against
    // ground truth via the run_checks tool.
    let sandbox = if !state.config.sandbox_bucket_name.is_empty()
        && !state.config.sandbox_project_name.is_empty()
    {
        // Where the team's apps are served, from the default branch, so the
        // sandbox's network reaches its own staging site and previews.
        crate::agent::policy::learn_repo_hosts(
            state,
            github,
            &msg.team_id,
            &msg.repo_owner,
            &msg.repo_name,
        )
        .await;
        let sb = crate::clients::sandbox::SandboxClient::new(
            &state.codebuild,
            &state.s3,
            &state.logs,
            &state.config.sandbox_bucket_name,
            &state.config.sandbox_project_name,
        )
        .with_egress(crate::agent::policy::sandbox_egress(state, &msg.team_id).await)
        .with_test_env(test_env.clone());
        // A check build stopped while it waited is said on the run page.
        Some(match run_id {
            Some(r) => sb.with_run_page(state, &msg.team_id, r),
            None => sb,
        })
    } else {
        None
    };
    // Every check the repo's CI runs on a pull request, with its command:
    // the sandbox mirrors the format and lint ones, and the proof check
    // reads them all.
    let ci =
        super::checks::detect_ci(github, &msg.repo_owner, &msg.repo_name, &msg.base_branch).await;
    let terraform = if sandbox.is_some() {
        super::terraform::detect(
            github,
            &msg.repo_owner,
            &msg.repo_name,
            &msg.base_branch,
            &ci,
        )
        .await
    } else {
        None
    };
    // What run_checks can check: each package the change touches is planned
    // when the checks run (`check_plan`), in its own folder. Here only
    // whether the repository has a package (or Terraform) at all, and the
    // root package's install for the commands the coder runs from the root.
    let base_tree = if sandbox.is_some() {
        github
            .get_tree(&msg.repo_owner, &msg.repo_name, &msg.base_branch)
            .await
            .map(|t| super::check_plan::Repo {
                tree: t.into_iter().map(|e| e.path).collect(),
                ..Default::default()
            })
            .ok()
    } else {
        None
    };
    let checks_on = sandbox.is_some()
        && (base_tree.as_ref().is_some_and(|r| r.has_packages()) || terraform.is_some());
    let setup_install = base_tree.as_ref().and_then(|r| r.root_install());
    // The repo's own CI format and lint commands (and Terraform's checks):
    // run_checks runs each as its own step so the sandbox runs what CI gates
    // on, without a lint failure hiding the type-check or test result.
    let ci_steps = if sandbox.is_some() {
        extra_steps(&ci, terraform.as_ref())
    } else {
        Vec::new()
    };
    let terraform_version = terraform.map(|t| t.version);
    let node_version = if sandbox.is_some() {
        super::detect_node_version(github, &msg.repo_owner, &msg.repo_name, &msg.base_branch).await
    } else {
        None
    };
    let codegen_cmd = if sandbox.is_some() {
        match super::detect_codegen_command(
            github,
            &msg.repo_owner,
            &msg.repo_name,
            &msg.base_branch,
        )
        .await
        {
            Some(cmd) => Some(cmd),
            // Generators found from their configs and the repo's docs
            // (GraphQL codegen, Prisma, buf, documented rules): run_codegen
            // runs every one of them.
            None => {
                let repo =
                    super::generators::load(github, &msg.repo_owner, &msg.repo_name, branch).await;
                super::generators::all_command(&repo)
            }
        }
    } else {
        None
    };
    // Public per-repo codegen env (e.g. Sanity projectId/dataset) so codegen that
    // needs project config the tarball lacks can run in the sandbox.
    let codegen_env = if sandbox.is_some() && codegen_cmd.is_some() {
        super::load_codegen_env(state, &msg.team_id, &msg.repo_owner, &msg.repo_name).await
    } else {
        Vec::new()
    };
    // The hosts the repository's generators reach (a CMS API, a remote
    // schema): codegen builds, and checks that run a generator, may reach
    // them on top of the team's list.
    let sandbox = match sandbox {
        Some(sb) if codegen_cmd.is_some() => {
            let repo =
                super::generators::load(github, &msg.repo_owner, &msg.repo_name, branch).await;
            // The registries too: run_codegen writes lockfiles with their
            // package managers.
            let mut hosts = super::generators::required_hosts(&repo, &codegen_env);
            for h in super::generators::lockfile_hosts() {
                if !hosts.contains(&h) {
                    hosts.push(h);
                }
            }
            Some(sb.with_generator_hosts(hosts, super::generators::generator_commands(&repo)))
        }
        Some(sb) => Some(sb.with_generator_hosts(super::generators::lockfile_hosts(), Vec::new())),
        None => None,
    };

    // A round CoderHelm started for a gap, a finding or a failing check may
    // edit the files the pull request changes, the plan's task files and
    // dependents, and the files its instructions name (`write_guard`): a
    // lint warning in a file none of those name was there before the change,
    // and fixing it is the unrelated churn the guard stops. The build and a
    // person's ask have no boundary. Listing failure: no boundary (fail
    // open; never brick a fix round on an API hiccup).
    let scope_guard = if round_for.bounded() {
        match github
            .compare_changed_files(&msg.repo_owner, &msg.repo_name, &msg.base_branch, branch)
            .await
        {
            Ok(files) => {
                // A round on the pull request carries no plan of its own:
                // the run's cached plan says which files are its tasks'.
                let cached = if plan.tasks.trim().is_empty() {
                    super::run_plan_files(state, msg).await
                } else {
                    None
                };
                super::write_guard::ScopeGuard::for_round(
                    round_for,
                    &files,
                    Some(cached.as_ref().unwrap_or(plan)),
                    &format!("{}/{}", msg.repo_owner, msg.repo_name),
                    review_feedback.unwrap_or_default(),
                )
            }
            Err(e) => {
                warn!(error = %e, "Could not list PR files — fix cycle runs unscoped");
                super::write_guard::ScopeGuard::unscoped()
            }
        }
    } else {
        super::write_guard::ScopeGuard::unscoped()
    };

    let mut tools = if complexity == "simple" {
        // Simple issues: no read_tree or list_directory — plan already says which files to edit
        all_tools()
            .into_iter()
            .filter(|t| t.name != "read_tree" && t.name != "list_directory")
            .collect()
    } else {
        all_tools()
    };

    // The build searches before its first write and names what it reuses;
    // every round explains a new structure beside an existing one
    // (`explore_guard`).
    let explore = if round_for == super::write_guard::RoundFor::Build {
        super::explore_guard::ExploreGuard::for_build()
    } else {
        super::explore_guard::ExploreGuard::for_fix()
    };
    for t in tools
        .iter_mut()
        .filter(|t| matches!(t.name.as_str(), "write_file" | "edit_file" | "batch_write"))
    {
        super::explore_guard::offer_fields(&mut t.input_schema);
    }
    // Selectors on another company's page come from a probe of it, and a
    // write carries only the lines the change needs (`live_guard`).
    let live_guard = super::live_guard::LiveGuard::new(
        super::live_guard::format_cmds(&ci, &ci_steps),
        super::web_check::team_domains(state, &msg.team_id).await,
        super::live_guard::branch_records(github, &msg.repo_owner, &msg.repo_name, branch).await,
    )
    // A round that turns a red check green is never refused the change that
    // does it.
    .for_round(round_for.is_ci_fix(), review_feedback.unwrap_or_default());

    // A bounded round's write tools take the reason for an edit outside
    // its files.
    if scope_guard.bounded() {
        for t in tools.iter_mut().filter(|t| is_write_tool(&t.name)) {
            super::write_guard::offer_reason(&t.name, &mut t.input_schema);
        }
    }

    // Offer the sandbox verifier only when it can actually run for this repo.
    if checks_on {
        tools.push(run_checks_tool());
    }
    // Offer regeneration whenever there is a sandbox: the repository's
    // codegen when it has one, and always its lockfiles (a lockfile is
    // written by its package manager, never by the coder).
    if sandbox.is_some() {
        tools.push(run_codegen_tool());
    }
    // The shell the model expects: its reads always work, its commands
    // when there is a sandbox.
    tools.push(bash_tool(sandbox.is_some()));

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
                    actor: format!("coder, run {}", run_id.unwrap_or("-")),
                    read_only: false,
                },
            )
            .await,
        );

        for plugin in &mcp_plugins {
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
    }

    // The coder's rules and the repository's and team's instructions are the
    // same for every pass of the run (first implement, plan rounds, review,
    // proof and CI fixes): they are the shared prefix, cached for an hour.
    // Everything after it (the tools' sections, which read the plan) is the
    // pass's own; the pass's task and feedback are in its first message.
    let mut full_system = format!("{system}{}", crate::agent::anthropic::SHARED_PREFIX_END);
    // Add MCP context to system prompt
    if !loaded_mcp_plugins.is_empty() {
        let plugin_lines: Vec<String> = loaded_mcp_plugins
            .iter()
            .map(|p| format!("- {}", p.server_id))
            .collect();
        full_system.push_str(&format!(
            "\n\nYou have tool-call access to these MCP servers. \
             Only use them if the issue or plan explicitly references URLs or external resources:\n{}",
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
        super::live_sources::Role::Coder,
        &msg.team_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        0,
    )
    .await
    .map(|l| {
        l.with_run(
            run_id.unwrap_or_default(),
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
    let team_repos = super::plan::fetch_team_repos(state, &msg.team_id).await;
    let script_repos = team_repos.clone();
    let history = super::github_history::GithubHistory::new(
        &msg.team_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        team_repos.clone(),
        "coder",
        0,
    )
    .with_run(
        run_id.unwrap_or_default(),
        super::skills::ticket_origin(
            &msg.repo_owner,
            &msg.repo_name,
            &msg.ticket_id,
            msg.issue_number,
        ),
    );
    tools.push(super::github_history::tool());
    full_system.push_str(super::github_history::prompt_line());
    // A fix round on the pull request has the same description tool a
    // person's comment round has, with the same guard: a round CoderHelm
    // started (no person's wording) gets the description rebuilt from the
    // branch, never an edit a person has to paste in.
    let description = review_feedback.map(|_| {
        tools.push(super::feedback::update_description_tool());
        super::feedback::DescriptionRequests::for_round(false, false)
    });
    // The code graph: exact structural lookups so the coder (and CI fixes,
    // which run through here) KNOWS who calls what it's changing. A repo
    // without a graph yet gets its first build queued here.
    let graphs = super::code_graph::RepoGraphs::load(
        state,
        &msg.team_id,
        msg.installation_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        team_repos,
        "coder",
        0,
    )
    .await
    .with_run(
        run_id.unwrap_or_default(),
        super::skills::ticket_origin(
            &msg.repo_owner,
            &msg.repo_name,
            &msg.ticket_id,
            msg.issue_number,
        ),
    )
    // The app map's lookups (`run_map`): who else calls what it changes.
    .load_map(state)
    .await;
    super::code_graph::offer(
        &graphs,
        super::code_graph::Role::Coder,
        &mut tools,
        &mut full_system,
    );
    // The code in the team's other repositories that uses what this work
    // changes, read up front (`xrepo`): the coder, and every CI and fix
    // round through here, starts knowing its consumers.
    let related = match graphs.contracts() {
        Some(c) => {
            let groups: Vec<(String, String)> = plan
                .repo_tasks
                .iter()
                .map(|r| (format!("{}/{}", r.owner, r.name), r.tasks.clone()))
                .collect();
            let files = super::run_map::planned(
                &format!("{}/{}", msg.repo_owner, msg.repo_name),
                &plan.tasks,
                &groups,
            );
            c.coder_context(github, &files).await
        }
        None => String::new(),
    };
    // `check_url` on the team's own public pages.
    let web = super::web_check::WebCheck::load(
        state,
        &msg.team_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        "coder",
        0,
        &format!("{}\n{}\n{}", msg.title, msg.body, plan.tasks),
    )
    .await
    .with_run(
        run_id.unwrap_or_default(),
        super::skills::ticket_origin(
            &msg.repo_owner,
            &msg.repo_name,
            &msg.ticket_id,
            msg.issue_number,
        ),
    );
    tools.push(super::web_check::tool());
    tools.push(super::web_check::probe_tool());
    full_system.push_str(&web.prompt_section());
    full_system.push_str(super::link_checks::CODER_NOTE);
    let ops = super::ops_tools::OpsTools::load(
        state,
        &msg.team_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        "coder",
        0,
    )
    .await
    .map(|o| {
        o.with_run(
            run_id.unwrap_or_default(),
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
        super::skills::Reader::Coder,
        super::skills::ticket_origin(
            &msg.repo_owner,
            &msg.repo_name,
            &msg.ticket_id,
            msg.issue_number,
        ),
        // The files the plan names, for items scoped to paths.
        super::skills::Work::new(
            format!("{}/{}", msg.repo_owner, msg.repo_name),
            &["coder"],
            extract_file_paths(&plan.tasks),
        ),
    )
    .await
    .map(|s| {
        s.with_run(run_id)
            .with_task(&format!("Coding: {}", msg.title))
    });
    if let Some(s) = &skills {
        tools.extend(s.tools());
        s.offer(&tools);
        full_system.push_str(&s.prompt_section());
        s.record_applied(state).await;
    }

    // A team skill's own work: its script in the sandbox, its files kept as
    // the run's outputs (only a run has outputs).
    if run_id.is_some() {
        let ready = sandbox.is_some() && super::skill_run::sandbox_ready(&state.config);
        tools.extend(super::skill_run::tools(ready));
        full_system.push_str(&super::skill_run::prompt_section(ready));
    }
    // Instructions written for a person's machine (the repository's guidance,
    // the team's skills, the ticket): one rule for every step.
    full_system.push_str(&common::host_steps::section(
        &[
            common::host_steps::Reader::RepoGuidance,
            common::host_steps::Reader::TeamItems,
            common::host_steps::Reader::TicketText,
        ],
        &super::skill_run::standard_caps(),
    ));

    // When the execution sandbox is available, tell the agent to actually use
    // it — otherwise simple/quick changes finish without ever verifying (the
    // regression canary shipped a file with zero run_checks calls). Cheap
    // insurance: one real build/type-check before finishing.
    if tools.iter().any(|t| t.name == "run_checks") {
        full_system.push_str(VERIFY_NOTE);
    }

    let tasks_key = format!(
        "{}/tasks.md",
        crate::passes::openspec_prefix(
            &msg.team_id,
            &msg.ticket_id,
            &msg.repo_owner,
            &msg.repo_name
        )
    );
    // The checklist as saved, whole: a plan check's result and the plan's
    // other repositories stay, and this round only ticks its own tasks.
    // A list that can't be read is left alone: nothing is ticked.
    let saved_tasks = match super::read_saved(state, &tasks_key).await {
        Ok(saved) => saved
            .filter(|t| !t.trim().is_empty())
            .unwrap_or_else(|| plan.tasks.clone()),
        Err(()) => String::new(),
    };
    let task_tracker = TaskTracker::new(
        &state.s3,
        &state.config.bucket_name,
        &tasks_key,
        &saved_tasks,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        &plan.tasks,
    );
    // Knowledge bases the team attached to the coder.
    let knowledge = super::knowledge::KnowledgeTools::load(
        state,
        &msg.team_id,
        "coder",
        super::requester_email(msg),
    )
    .await
    .map(|k| k.for_run(run_id.unwrap_or_default()));
    if let Some(k) = &knowledge {
        tools.extend(k.tools());
        full_system.push_str(&k.prompt_section());
    }
    let executor = CombinedWriteToolExecutor {
        write_executor: WriteToolExecutor {
            github,
            team_id: msg.team_id.clone(),
            owner: msg.repo_owner.clone(),
            repo: msg.repo_name.clone(),
            branch: branch.to_string(),
            base_branch: msg.base_branch.clone(),
            files_modified: std::sync::Mutex::new(HashSet::new()),
            writes: Default::default(),
            task_tracker: &task_tracker,
            file_cache,
            state,
            graphs,
            sandbox,
            checks_on,
            setup_install,
            ci_steps,
            ci_commands: ci.clone(),
            own_told: std::sync::Mutex::new(Vec::new()),
            checks_anew: std::sync::atomic::AtomicBool::new(false),
            trees_run: std::sync::Mutex::new(Vec::new()),
            check_results: std::sync::Mutex::new(Vec::new()),
            sandbox_record: std::sync::Mutex::new(Default::default()),
            owed: std::sync::Mutex::new(Vec::new()),
            last_checks_passed: std::sync::atomic::AtomicBool::new(true),
            codegen_cmd,
            codegen_env,
            scope_guard,
            explore,
            live: live_guard,
            run_id: run_id.map(|s| s.to_string()),
            move_gate: super::move_gate::MoveGate::new(&msg.team_id, run_id),
            node_version,
            terraform_version,
            check_budget: std::sync::atomic::AtomicUsize::new(0),
            command_budget: std::sync::atomic::AtomicUsize::new(0),
            unchecked: std::sync::atomic::AtomicBool::new(false),
            inherited: std::sync::atomic::AtomicBool::new(false),
            nothing_to_run: std::sync::atomic::AtomicBool::new(false),
            narrowed: std::sync::atomic::AtomicBool::new(false),
            time_told: std::sync::atomic::AtomicBool::new(false),
            locks_written_at: std::sync::Mutex::new(None),
            gen_edit_rejects: std::sync::Mutex::new(std::collections::HashMap::new()),
            missing: std::sync::Mutex::new(std::collections::HashMap::new()),
            deadline,
            policy: Some(crate::agent::policy::gate(
                state,
                provider.scope.ctx(common::agent_policy::Agent::Coder),
                deadline,
            )),
            commits: super::words::CommitWords {
                conventions,
                tokens,
                told: common::steer::Told::known(common::steer::told_in(&msg.answers), &msg.title),
            },
        },
        mcp_plugins: &loaded_mcp_plugins,
        lambda: &state.lambda,
        mcp_proxy_function_name: &state.config.mcp_proxy_function_name,
        history: Some(&history),
        ops: ops.as_ref(),
        live: live.as_ref(),
        skills: skills.as_ref(),
        knowledge: knowledge.as_ref(),
        web: Some(&web),
        state,
        team_id: &msg.team_id,
        script_repos,
        script_runs: std::sync::atomic::AtomicUsize::new(0),
        description,
    };

    // A CI fix round's facts (`held_fix`): what CI reported, and a fix the
    // last step left waiting for a comparison it had no time to run. That
    // runs first, and a fix it clears goes to the push gate as it is, with
    // no model call.
    let mut ci_fix = match run_id {
        Some(rid) if round_for.is_ci_fix() && common::run_round::pr_branch_of(branch).is_some() => {
            let here = format!("{}/{}", msg.repo_owner, msg.repo_name);
            Some(super::held_fix::load(state, &msg.team_id, rid).await).filter(|h| h.repo == here)
        }
        _ => None,
    };
    // A held fix has to be there: a branch that was deleted is made again at
    // the pull request's head, with nothing on it to check, and the round has
    // to make its fix again. A read that failed says nothing: the step goes
    // on, and what the round changes is read again after it.
    let mut lost = "";
    let from = common::run_round::pr_branch_of(branch).filter(|_| round_for.is_ci_fix());
    let nothing_on_it = match from {
        Some(from) => github
            .get_diff(&msg.repo_owner, &msg.repo_name, from, branch)
            .await
            .is_ok_and(|c| c["files"].as_array().is_some_and(Vec::is_empty)),
        None => true,
    };
    if let Some(held) = ci_fix.as_mut().filter(|h| h.has_fix()) {
        if nothing_on_it {
            warn!(
                run_id,
                "The held fix's branch has nothing on it; it is made again"
            );
            *held = std::mem::take(held).gone();
            super::held_fix::save(state, &msg.team_id, run_id.unwrap_or(""), held).await;
            lost = FIX_GONE;
        } else if held.waiting.as_ref().is_some_and(|w| w.head.is_empty()) {
            let head = github
                .get_ref(&msg.repo_owner, &msg.repo_name, branch)
                .await
                .unwrap_or_default();
            let rid = run_id.unwrap_or("");
            if held.is_on(&head, &crate::clients::sandbox::source_key(rid, &head)) {
                super::held_fix::save(state, &msg.team_id, rid, held).await;
            }
        }
    }
    // Work an earlier step left without a result for this code: that step
    // broke, or its result went with it. Nothing may be pushed on that.
    if !nothing_on_it {
        let head = github
            .get_ref(&msg.repo_owner, &msg.repo_name, branch)
            .await
            .unwrap_or_default();
        if !ci_fix.as_ref().is_some_and(|h| h.is_red_at(&head)) {
            executor.write_executor.begins_on_work();
            if let Some(held) = ci_fix.as_mut().filter(|h| h.owed_at != head) {
                held.owed_at = head;
                super::held_fix::save(state, &msg.team_id, run_id.unwrap_or(""), held).await;
            }
        }
    }
    if let Some(held) = &ci_fix {
        // Held on a result read an earlier way, or on a red nobody changed
        // anything for: its checks run again first.
        // Whatever they say now goes to the push gate, green or red. No
        // result is none, and the step goes on as any other.
        if let Some(notes) = &held.recheck {
            tracing::info!(
                run_id,
                "The held fix's checks run again before anything else"
            );
            executor
                .write_executor
                .checks_anew
                .store(true, std::sync::atomic::Ordering::SeqCst);
            let _ = executor
                .write_executor
                .run_checks_impl(CheckScope::Branch)
                .await;
            let mut sandbox = executor
                .write_executor
                .sandbox_record
                .lock()
                .unwrap()
                .clone();
            sandbox.again = true;
            if sandbox.failure.is_none() && !sandbox.ran.is_empty() {
                executor
                    .write_executor
                    .compare_with_before(&mut sandbox, held)
                    .await;
                let checks = executor
                    .write_executor
                    .check_results
                    .lock()
                    .unwrap()
                    .clone();
                return Ok(checked_alone(notes.clone(), checks, sandbox));
            }
        }
        if let Some(waiting) = held.waiting.clone() {
            let head = github
                .get_ref(&msg.repo_owner, &msg.repo_name, branch)
                .await
                .unwrap_or_default();
            // A fix written and never checked on its last edit: this step
            // runs its checks and hands it to the push gate, no model call
            // (`round::TimeUp::Check`). The one-attempt limit of a round on
            // a check the sandbox can't run counts model attempts.
            if !head.is_empty() && head == waiting.head && held.checks_owed {
                tracing::info!(
                    run_id,
                    "The fix's checks run on its last edit before the push gate"
                );
                executor
                    .write_executor
                    .checks_anew
                    .store(held.checks_anew, std::sync::atomic::Ordering::SeqCst);
                let _ = executor
                    .write_executor
                    .run_checks_impl(CheckScope::Branch)
                    .await;
                let mut sandbox = executor
                    .write_executor
                    .sandbox_record
                    .lock()
                    .unwrap()
                    .clone();
                sandbox = super::push_checks::after_own_step(sandbox);
                // The second run its red was still owed.
                sandbox.again = held.checks_anew;
                let mut stands = false;
                if let Some(rid) = run_id {
                    let source = crate::clients::sandbox::source_key(rid, &head);
                    (sandbox, stands) =
                        super::push_checks::red_stands(sandbox, &waiting.sandbox, &source);
                }
                executor
                    .write_executor
                    .compare_with_before(&mut sandbox, held)
                    .await;
                let checks = if stands {
                    waiting.checks
                } else {
                    executor
                        .write_executor
                        .check_results
                        .lock()
                        .unwrap()
                        .clone()
                };
                return Ok(checked_alone(waiting.notes, checks, sandbox));
            }
            if !head.is_empty() && head == waiting.head {
                let mut sandbox = waiting.sandbox;
                executor
                    .write_executor
                    .compare_with_before(&mut sandbox, held)
                    .await;
                if sandbox.holding().is_empty() {
                    tracing::info!(
                        run_id,
                        "The held fix's red checks were red before it: it goes to the push gate"
                    );
                    return Ok(checked_alone(waiting.notes, waiting.checks, sandbox));
                }
            }
        }
    }

    // From here on a model codes: a step for the checks alone has no coder to
    // read what was written.
    if let Some(run_id) = run_id.filter(|_| !msg.answers.is_empty()) {
        super::words::given(state, &msg.team_id, run_id, "cloud").await;
    }

    // A fix round's step: its check build starts now, on the branch as the
    // step finds it, and runs while the model reads and writes. Its
    // `run_checks` on the same tree waits for that build instead of
    // starting one, and a tree an earlier step checked answers at once.
    if common::run_round::pr_branch_of(branch).is_some() {
        executor.write_executor.warm_checks().await;
    }

    // Attach the ticket's design mockups as images — the implementer must SEE
    // the design, not just the plan's text rendering of it (mirrors plan.rs).
    let prompt = format!("{prompt}{related}") + lost;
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

    // Simple on primary, medium on the measured route, complex on heavy.
    // The model the run's strategy chose, when it chose one and the team
    // allows it; else the route for this complexity.
    let chosen_model = match run_id {
        Some(rid) => super::rewards::chosen_model(state, &msg.team_id, rid).await,
        None => None,
    };
    let model_id = provider.implement_model_for(chosen_model.as_deref(), complexity);
    // The run page says which model coded.
    if let Some(rid) = run_id {
        // A round for a pull request has work of its own, not the plan's.
        use super::write_guard::RoundFor;
        let plans = matches!(round_for, RoundFor::PlanTasks | RoundFor::PlannedWork)
            && common::run_round::pr_branch_of(branch).is_none();
        let marks = match plans {
            true => task_tracker.follow(state, &msg.team_id, rid).await,
            false => task_tracker.left_open(state, &msg.team_id, rid).await,
        };
        record_coded_with(state, &msg.team_id, rid, model_id, "", marks).await;
    }
    let opts = llm::ConverseOptions {
        max_turns: match complexity {
            "simple" => 40,
            "medium" => 60,
            _ => 80,
        },
        max_tokens: 16384,
        deadline,
        effort: None,
    };

    let on_tool: Option<llm::ToolCallFn> = if let Some(rid) = run_id {
        let dynamo = state.dynamo.clone();
        let s3 = state.s3.clone();
        let bucket = state.config.bucket_name.clone();
        let table = state.config.runs_table_name.clone();
        let events_table = state.config.events_table_name.clone();
        let team = msg.team_id.clone();
        let rid = rid.to_string();
        Some(llm::ToolCallFn(Box::new(move |ev: &llm::ToolEvent<'_>| {
            let duration_ms = ev.duration_ms;
            let is_error = ev.is_error;
            // Which pass the call is in, its id and its start: the run
            // page joins it to the agent log by `tool_use_id`.
            let pass = crate::agent::run_log::current_pass(&rid)
                .unwrap_or_else(|| "implement".to_string());
            let tool_use_id = ev.tool_use_id.to_string();
            let started_at = ev.started_at.to_string();
            let outcome = ev.outcome.to_value();
            // A refused or failed call's reason, shown while the step runs.
            let message = ev.message.map(str::to_string);
            let tool_name = ev.tool;
            // The same redaction as the agent log.
            let input_summary = common::agent_log::redact_text(ev.input_summary);
            let dynamo = dynamo.clone();
            let s3 = s3.clone();
            let bucket = bucket.clone();
            let table = table.clone();
            let events_table = events_table.clone();
            let team = team.clone();
            let rid = rid.clone();
            let tool_name = tool_name.to_string();
            tokio::spawn(async move {
                let now = chrono::Utc::now().to_rfc3339();

                // Write progress note (existing behavior for timeline)
                let msg = if input_summary.is_empty() {
                    format!("Tool: {tool_name}")
                } else {
                    format!(
                        "Tool: {tool_name} — {}",
                        common::truncate_str(&input_summary, 100)
                    )
                };
                super::run_lists::append_note(
                    &super::run_lists::Target {
                        dynamo: &dynamo,
                        table: &table,
                        team_id: &team,
                        run_id: &rid,
                        archive: Some((&s3, &bucket)),
                    },
                    &msg,
                )
                .await;

                // Write detailed tool event to events table for agent log live view
                if !events_table.is_empty() {
                    let ts = chrono::Utc::now().timestamp_millis();
                    let sk = format!("TOOL#{ts:013}#{tool_name}");
                    let payload = serde_json::json!({
                        "tool": tool_name,
                        "input_summary": input_summary,
                        "duration_ms": duration_ms,
                        "is_error": is_error,
                        "pass": pass,
                        "tool_use_id": tool_use_id,
                        "started_at": started_at,
                        "outcome": outcome,
                        "message": message,
                    });
                    let _ = common::run_events::put(&dynamo, &events_table, &team, &rid, &sk)
                        .item(
                            "event_type",
                            aws_sdk_dynamodb::types::AttributeValue::S("tool_call".to_string()),
                        )
                        .item(
                            "payload",
                            aws_sdk_dynamodb::types::AttributeValue::S(payload.to_string()),
                        )
                        .item(
                            "processed",
                            aws_sdk_dynamodb::types::AttributeValue::Bool(true),
                        )
                        .item("timestamp", aws_sdk_dynamodb::types::AttributeValue::S(now))
                        // The events table's TTL attribute is `expires_at`
                        // (infra database-stack); `ttl` never expired.
                        .item(
                            "expires_at",
                            aws_sdk_dynamodb::types::AttributeValue::N(
                                (chrono::Utc::now().timestamp() as u64 + 30 * 86400).to_string(),
                            ),
                        )
                        .send()
                        .await;
                }
            });
        })))
    } else {
        None
    };

    let mut conv_log: Vec<serde_json::Value> = Vec::new();

    // The coder's closing reply: its summary and `Evidence:` section.
    let mut closing = provider::converse(
        state,
        provider,
        common::agent_policy::Agent::Coder,
        model_id,
        &full_system,
        &mut messages,
        &tools,
        &executor,
        usage,
        opts,
        on_tool.as_ref().map(|o| o as &dyn llm::LoopObserver),
        Some(&mut conv_log),
    )
    .await?;
    if let Some(s) = &skills {
        s.drain_usage_into(usage);
    }

    // Gate: never finish an implement pass that left the affected tests RED.
    // run_checks now runs them, but the agent can still stop on red — force one
    // bounded remediation pass with the real failure before returning. (The
    // whole reason a red PR shipped: the broken test was never surfaced
    // in-sandbox, so the agent believed it was done.)
    if !executor
        .write_executor
        .last_checks_passed
        .load(std::sync::atomic::Ordering::SeqCst)
    {
        let touched_tests = executor
            .write_executor
            .files_modified
            .lock()
            .unwrap()
            .iter()
            .any(|f| super::is_test_file(f));
        if touched_tests {
            warn!(
                run_id = run_id.unwrap_or("?"),
                "Implement finished with RED sandbox checks — forcing one remediation pass"
            );
            messages.push((
                "user".to_string(),
                vec![serde_json::json!({
                    "type": "text",
                    "text": "Your last run_checks FAILED — the build, types, or an affected test is \
                             still red. Do NOT finish on a red result. Call run_checks, read the real \
                             error, fix the ROOT CAUSE (if a test you changed is failing, fix the test \
                             or the code it exercises — do not delete or skip the test), and repeat \
                             until run_checks PASSES."
                })],
            ));
            let remediation_opts = llm::ConverseOptions {
                max_turns: 20,
                max_tokens: 16384,
                deadline,
                effort: None,
            };
            if let Err(e) = provider::converse(
                state,
                provider,
                common::agent_policy::Agent::Coder,
                model_id,
                &full_system,
                &mut messages,
                &tools,
                &executor,
                usage,
                remediation_opts,
                on_tool.as_ref().map(|o| o as &dyn llm::LoopObserver),
                Some(&mut conv_log),
            )
            .await
            {
                // GitHub refusing for a while ends the pass: the run waits.
                if crate::clients::github::outside_wait(&*e).is_some() {
                    return Err(e);
                }
                warn!(error = %e, "Test-remediation pass errored — proceeding with current state");
            }
            if let Some(s) = &skills {
                s.drain_usage_into(usage);
            }
        }
    }

    // Gate: a migration file the change added must be listed in the index
    // that registers its siblings, or it never runs (a migration shipped that
    // way, unregistered, so its schema change silently never happened).
    let changed: Vec<String> = executor
        .write_executor
        .files_modified
        .lock()
        .unwrap()
        .iter()
        .cloned()
        .collect();
    let mut registries: Vec<(String, String)> = Vec::new();
    for idx in migration_registries_for(&changed) {
        if let Ok(text) = github
            .read_file(&msg.repo_owner, &msg.repo_name, &idx, branch)
            .await
        {
            registries.push((idx, text));
        }
    }
    let missing = unregistered_migrations(&changed, &registries);
    if !missing.is_empty() {
        warn!(
            run_id = run_id.unwrap_or("?"),
            ?missing,
            "Implement added migrations its index doesn't register — one remediation pass"
        );
        let list = missing
            .iter()
            .map(|(m, idx)| format!("- `{m}` is not listed in `{idx}`"))
            .collect::<Vec<_>>()
            .join("\n");
        messages.push((
            "user".to_string(),
            vec![serde_json::json!({
                "type": "text",
                "text": format!(
                    "These migrations you added would never run:\n{list}\n\
                     Register each one in that index the same way its siblings are (import and \
                     list entry, in order), then call run_checks."
                )
            })],
        ));
        let opts = llm::ConverseOptions {
            max_turns: 12,
            max_tokens: 16384,
            deadline,
            effort: None,
        };
        if let Err(e) = provider::converse(
            state,
            provider,
            common::agent_policy::Agent::Coder,
            model_id,
            &full_system,
            &mut messages,
            &tools,
            &executor,
            usage,
            opts,
            on_tool.as_ref().map(|o| o as &dyn llm::LoopObserver),
            Some(&mut conv_log),
        )
        .await
        {
            if crate::clients::github::outside_wait(&*e).is_some() {
                return Err(e);
            }
            warn!(error = %e, "Migration-registration pass errored — proceeding with current state");
        }
        if let Some(s) = &skills {
            s.drain_usage_into(usage);
        }
    }

    // Gate: a closing reply that hands the work back to a person ("I couldn't
    // finish, please complete manually") for a reason not on the human-only
    // list is not an ending. The coder is told to change its approach and
    // keep going, once in this pass; a reply that still changes nothing is a
    // step without progress, which climbs the supervisor's ladder.
    if let Some(note) = super::ownership::escalation_note(&closing) {
        warn!(
            run_id = run_id.unwrap_or("?"),
            "The coder's reply handed the work back with no human-only reason: it keeps going"
        );
        messages.push((
            "user".to_string(),
            vec![serde_json::json!({"type": "text", "text": note})],
        ));
        let opts = llm::ConverseOptions {
            max_turns: 20,
            max_tokens: 16384,
            deadline,
            effort: None,
        };
        match provider::converse(
            state,
            provider,
            common::agent_policy::Agent::Coder,
            model_id,
            &full_system,
            &mut messages,
            &tools,
            &executor,
            usage,
            opts,
            on_tool.as_ref().map(|o| o as &dyn llm::LoopObserver),
            Some(&mut conv_log),
        )
        .await
        {
            Ok(reply) if !reply.trim().is_empty() => closing = reply,
            Ok(_) => {}
            Err(e) => {
                if crate::clients::github::outside_wait(&*e).is_some() {
                    return Err(e);
                }
                warn!(error = %e, "The keep-going pass errored — proceeding with current state");
            }
        }
        if let Some(s) = &skills {
            s.drain_usage_into(usage);
        }
    }

    let files: Vec<String> = executor
        .write_executor
        .files_modified
        .lock()
        .unwrap()
        .iter()
        .cloned()
        .collect();
    // The run's own code moved: what the run guard weighs a recovered plan
    // check count against.
    if let (Some(run_id), false) = (run_id, files.is_empty()) {
        super::run_guard::wrote_code(state, &msg.team_id, run_id).await;
    }

    // Cut short by the deadline: the loop's own marker, or the pass ended
    // inside the wrap-up window (the agent summarized what was left).
    // A command or check this step was too short to start is owed: the pass
    // is cut short and continues in a fresh step that runs it first, never
    // a round that ends with the check unrun.
    // Quick checks during the step; the full set once now, on the branch
    // as it is (or owed to the next step when this one has no time left).
    executor.write_executor.full_checks_at_end().await;
    let owed = std::mem::take(&mut *executor.write_executor.owed.lock().unwrap());
    let timed_out =
        reached_deadline(&closing, deadline, std::time::Instant::now()) || !owed.is_empty();
    // A step cut short goes on at the task it was at.
    if !timed_out {
        task_tracker.coding_ended().await;
    }
    let ended_by_itself = ended_by_itself(&closing);
    if closing == crate::agent::anthropic::TIMED_OUT_REPLY {
        closing.clear();
    }

    // What this pass could read and what it looked up, for the check before
    // the PR opens and for the PR description.
    let mut sources = Vec::new();
    let mut lookups = Vec::new();
    if let Some(l) = &live {
        sources.extend(l.connected());
        lookups.extend(l.lookups());
    }
    if let Some(o) = &ops {
        sources.extend(o.connected());
        lookups.extend(o.lookups());
    }
    // Page checks the coder couldn't make: what it could not confirm.
    lookups.extend(web.lookups());
    // Which checks ran and what they came to, as recorded by run_checks, and
    // which ones the repo's CI runs on the PR: facts the proof check reads
    // instead of the coder's account.
    let checks = executor
        .write_executor
        .check_results
        .lock()
        .unwrap()
        .clone();
    let mut sandbox = executor
        .write_executor
        .sandbox_record
        .lock()
        .unwrap()
        .clone();
    // Changes no check ran on are owed their checks: the settle stage runs
    // them in a step with a full window before the run finishes. A round
    // is never done on edits nothing checked.
    sandbox.refused_for_time |= checks_owed(
        executor.write_executor.checks_on,
        executor
            .write_executor
            .unchecked
            .load(std::sync::atomic::Ordering::SeqCst),
    );
    // Whose a CI fix's red checks are, decided before the push gate reads
    // them (`common::whose_failure`).
    if let Some(held) = &ci_fix {
        if !timed_out && !sandbox.refused_for_time {
            executor
                .write_executor
                .compare_with_before(&mut sandbox, held)
                .await;
        }
    }
    let ci_gates = super::checks::kinds_from(&ci);
    let writes = std::mem::take(&mut *executor.write_executor.writes.lock().unwrap());
    // The edits outside the plan's files the round made, with why: the
    // habits check reads them from the notes, and the pull request lists
    // them. The edits it was refused and never made are the round's to
    // report (`supervisor::progressed`).
    let outside_plan = executor.write_executor.scope_guard.outside();
    let refused = executor.write_executor.scope_guard.refused();
    let notes = match super::write_guard::ScopeGuard::evidence_lines(&outside_plan) {
        lines if lines.is_empty() => closing.trim().to_string(),
        lines => format!("{}\n{lines}", closing.trim()),
    };
    // What the build reused, and each structure it kept beside an existing
    // one with why (the habits check reads these lines).
    let notes = match executor.write_executor.explore.evidence_lines() {
        lines if lines.is_empty() => notes,
        lines => format!("{notes}\n{}", lines.trim_end()),
    };
    // Selectors kept without a probe (none could run) and formatting put
    // back: the habits check and the pull request read these lines.
    let notes = match executor.write_executor.live.evidence_lines() {
        lines if lines.is_empty() => notes,
        lines => format!("{notes}\n{}", lines.trim_end()),
    };
    // A file this round (or the rounds before it) changed and then put
    // back leaves no commit of its own on the pull request.
    super::round::fold_churn(github, &msg.repo_owner, &msg.repo_name, branch).await;
    let description_rebuild = executor
        .description
        .as_ref()
        .is_some_and(|d| d.wants_rebuild());
    // How much the build explored before its first write, and whether it
    // started from the code map: kept on the run to compare runs with and
    // without one.
    if let Some(rid) = run_id.filter(|_| round_for == super::write_guard::RoundFor::Build) {
        let e = executor
            .write_executor
            .explore
            .counter
            .exploration(code_map_commit.clone());
        super::code_map::record_exploration(state, &msg.team_id, rid, &e).await;
    }
    Ok(ImplementResult {
        files_modified: files,
        timed_out,
        ended_by_itself,
        conversation_log: conv_log,
        writes,
        outside_plan,
        refused,
        guarded: executor.write_executor.live.refused(),
        owed,
        evidence: super::proof::RunEvidence {
            sources,
            lookups,
            notes,
            checks,
            sandbox,
            ci_gates,
            ci_commands: ci,
            // Read from the diff when the change is judged.
            environments: Vec::new(),
            data_change: false,
            // Run by the settle stage, after the coder.
            audits: Vec::new(),
            // Read from the pull request each time the change is judged.
            check_fixes: Vec::new(),
        },
        description_rebuild,
    })
}

/// A step on a held fix that made no model call: the fix's own account,
/// the check lines and the sandbox's result, for the push gate.
pub(crate) fn checked_alone(
    notes: String,
    checks: Vec<String>,
    sandbox: super::proof::SandboxRecord,
) -> ImplementResult {
    ImplementResult {
        files_modified: Vec::new(),
        timed_out: false,
        ended_by_itself: true,
        conversation_log: Vec::new(),
        evidence: super::proof::RunEvidence {
            notes,
            checks,
            sandbox,
            ..Default::default()
        },
        writes: Default::default(),
        outside_plan: Vec::new(),
        refused: Vec::new(),
        guarded: Vec::new(),
        owed: Vec::new(),
        description_rebuild: false,
    }
}

/// Whether a pass that ended with `closing` closed with its own account,
/// rather than being cut off by the loop's deadline marker or saying
/// nothing.
pub(crate) fn ended_by_itself(closing: &str) -> bool {
    let c = closing.trim();
    !c.is_empty() && c != crate::agent::anthropic::TIMED_OUT_REPLY
}

/// How close to its deadline a pass that ended counts as cut short by it:
/// the tool loop asks the agent to wrap up at two minutes left.
const WRAP_UP_WINDOW: std::time::Duration = std::time::Duration::from_secs(120);

/// Whether a pass that ended with `closing` at `now` was cut short by its
/// deadline rather than finishing its work.
pub(crate) fn reached_deadline(
    closing: &str,
    deadline: Option<std::time::Instant>,
    now: std::time::Instant,
) -> bool {
    closing.trim() == crate::agent::anthropic::TIMED_OUT_REPLY
        || deadline.is_some_and(|d| now + WRAP_UP_WINDOW >= d)
}

/// The parts of the coder's task prompt.
pub(super) struct TaskPrompt<'a> {
    pub(super) simple: bool,
    pub(super) number: u64,
    pub(super) title: &'a str,
    pub(super) design: &'a str,
    pub(super) continuation: &'a str,
    pub(super) openspec: &'a str,
    pub(super) files_hint: &'a str,
    pub(super) feedback: &'a str,
    pub(super) issue: &'a str,
    /// How this run's commit subjects read, with its real ticket key.
    pub(super) commit: &'a str,
}

/// The coder's note when the sandbox can run the repository's checks.
pub(super) const VERIFY_NOTE: &str =
    "\n\n## Verify before finishing (required)\nA `run_checks` tool is available that \
     runs this repository's REAL build, type-check, and the unit tests affected by your \
     changes against your committed code. Before you finish — even for a small, \
     seemingly-obvious change — call `run_checks` and confirm it passes. Do NOT finish on \
     a failure: read the real errors it returns and fix the root cause (a failing test you \
     wrote or changed counts — fix the test or the code it exercises, never delete or skip \
     it), then run it again.";

/// The coder's system prompt, the same for every task prompt (simple or
/// not) and every round of the run, so it stays cached: the rules and repo
/// instruction files, the team's instructions, then the test rule.
pub(crate) fn coder_system(
    owner: &str,
    repo: &str,
    repo_context: &str,
    team_instructions: &str,
    tests_block: &str,
) -> String {
    format!(
        "You are the implementation engineer for the {owner}/{repo} repository. \
         {stance}Implement every task from the checklist and see it through: the change \
         written, checked and working. Follow existing code patterns exactly. \
         {own_words}{repo_context}{team}{tests_block}",
        stance = super::ownership::coder_stance(),
        own_words = common::steer::STAYS_HERE,
        team = super::team_instructions_block(team_instructions),
    )
}

/// The coder's task prompt. Every change, simple or not, carries the rules
/// for proving what it rests on and ends with an `Evidence:` section, which
/// the check before the PR judges and the PR description reports.
pub(super) fn task_prompt(p: &TaskPrompt) -> String {
    if p.simple {
        format!(
            r#"Implement for issue #{number}: {title}
{design}{continuation}{openspec}{files_hint}{feedback}{issue}

## Instructions — SIMPLE CHANGE
Go to the target files listed in the OpenSpec.
- `search_code` once for the structure the change extends (the map, helper or query the plan names under Reuse), read that section, make the change with `edit_file`, done.
- Use `edit_file` for modifying existing files (search/replace). Only use `write_file` for new files.
- You should need 3-6 tool calls total, plus any lookups the rules below call for.
{smallest}
- Only implement the listed tasks. Do not add extras.
- Write each file as soon as its change is done; never hold finished changes back for one write at the end.
- NEVER leave placeholder text like TODO, FIXME, REPLACE_ME, or stub implementations. Every line you write must be complete, working code.
- {commit}
- {evidence_output}
{proof_rules}{data_rules}"#,
            number = p.number,
            title = p.title,
            design = p.design,
            continuation = p.continuation,
            openspec = p.openspec,
            files_hint = p.files_hint,
            feedback = p.feedback,
            issue = p.issue,
            commit = p.commit,
            evidence_output = super::proof::EVIDENCE_OUTPUT,
            proof_rules = super::proof::CODER_RULES,
            data_rules = super::feature::data_rules::CODER_RULES,
            smallest = SMALLEST_CHANGE_RULES,
        )
    } else {
        format!(
            r#"Implement the following tasks for issue #{number}: {title}
{design}{continuation}{openspec}{feedback}{issue}

## Instructions
- Use `search_code` to find exact files and lines before reading. Prefer `read_file_lines` over `read_file`.
- Use `edit_file` for modifying existing files (search/replace edits). Only use `write_file` for creating new files.
- Implement each unchecked task (`- [ ]`) in the Tasks section, one at a time, in order.
- Refer to the Design section for which files to modify and patterns to follow.
- Validate your changes against the Acceptance Criteria.
- Use `batch_write` for atomic multi-file changes (new files or when edit_file won't work).
- Write each task's files as soon as that task is done, so every finished task is its own commit on the branch. Never hold the files of several tasks back to write them all at the end: a step that runs out of time loses whatever wasn't written.
- Follow existing code patterns exactly (imports, naming, structure, test style).
- NEVER leave placeholder text like TODO, FIXME, REPLACE_ME, or stub implementations. Every line you write must be complete, working code.
- NEVER delete existing functions, methods, or logic unless the task explicitly requires removing them. Modify code, don't gut it.
- {commit}
- {evidence_output}
- Only implement the listed tasks. Do not add extras.
{smallest}
{proof_rules}{data_rules}{schema_rules}"#,
            number = p.number,
            title = p.title,
            design = p.design,
            continuation = p.continuation,
            openspec = p.openspec,
            feedback = p.feedback,
            issue = p.issue,
            commit = p.commit,
            evidence_output = super::proof::EVIDENCE_OUTPUT,
            proof_rules = super::proof::CODER_RULES,
            data_rules = super::feature::data_rules::CODER_RULES,
            schema_rules = SCHEMA_CHANGE_RULES,
            smallest = SMALLEST_CHANGE_RULES,
        )
    }
}

/// The smallest change, as the coder's loop and the habits check hold it
/// (`explore_guard`, `minimal_change`).
pub(crate) const SMALLEST_CHANGE_RULES: &str = "- The smallest change that does the ticket: before the first write, `search_code` for the structure you would add and pass `reuses` naming what you extend. Add entries to the existing map, a parameter to the existing helper, a key to the existing config; never a second one beside it.
- Never widen behaviour past the ticket: an insert-only path stays insert-only (no `DELETE`, no `ON CONFLICT DO UPDATE`, no replacing sync), log levels and shared logging stay as they are, and no counters or reports the ticket doesn't ask for.
- Tests sized to the change: the new behaviour and that nothing else changed, through the real entry point. Never invent another system's payload, page or test ids: probe it (`probe_page`, with `clicks` that reach each state a branch of the test reads) or reuse an existing fixture. A test branch on a page's state that no run has taken is unverified: the pull request says so until a run takes it. Run the tests and quote their output in your Evidence. Change only the lines the fix needs: a write that only reformats is not made.
- When an acceptance criterion and an outside system disagree, change the product so the criterion holds; never change the test to expect the outside behaviour without the measured reason.";

/// What a change to a table's schema, constraints, ids or stored data must
/// do before it is written. Each rule is a way such a change shipped broken.
const SCHEMA_CHANGE_RULES: &str = "
## When the change touches a table's schema, constraints, ids or stored rows
- Read the current keys from the database first, from both `pg_constraint` and `pg_indexes` (a unique key may exist only as a unique index, possibly partial); don't recreate one that already exists.
- Before changing a unique key or constraint, find EVERY writer of that table across all the repos you can search (`ON CONFLICT`, inserts, upserts, ORM `save`/`upsert`, raw SQL in pipelines and scripts) and update each one that names the old key in the same change. A writer you didn't update fails at runtime.
- Register a new migration wherever the repo registers its siblings (an index or list of migrations) and keep the order; an unregistered migration never runs.
- Tables written on a schedule (every minute, every sync) are being written while the migration runs: set a short lock timeout inside the migration (`SET LOCAL lock_timeout`), take locks in one fixed table order, and keep each statement small.
- Scope a new unique key to the rows it is about: a partial unique index (`WHERE` the source or type it applies to), and state how NULLs compare (`NULLS NOT DISTINCT` or a `COALESCE` key) instead of relying on the default.
- A data migration that moves or merges rows: never point rows at a target row whose insert could have been skipped (`ON CONFLICT DO NOTHING`, a filtered insert); point only at rows you know exist, and make it safe to run twice.
- When two repos change together, each side must work whatever order they deploy in: the reader detects the new column or key at runtime, or the change ships in two steps (add, then use). Say the order in the summary.
- Before changing or merging ids that leave the database (links, shared URLs, emails, caches, search indexes, other services), find where those ids are used and keep the old ones working (a redirect or alias), or say why none are used.
- Say what you measured: how many rows the migration changes, and where you counted them.
";

/// Index files that register migrations next to a changed file under a
/// `migrations` directory (`index.ts`, `index.js`, `__init__.py`).
fn migration_registries_for(changed: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for f in changed {
        let Some((dir, _)) = f.rsplit_once('/') else {
            continue;
        };
        if !dir.split('/').any(|seg| seg == "migrations") {
            continue;
        }
        for name in ["index.ts", "index.js", "__init__.py"] {
            let idx = format!("{dir}/{name}");
            if idx != *f && !out.contains(&idx) {
                out.push(idx);
            }
        }
    }
    out
}

/// Changed migration files that an existing registry in their directory
/// doesn't mention: `(file, registry)`. A registry counts only when it
/// imports or lists things (an empty index registers nothing by name).
fn unregistered_migrations(
    changed: &[String],
    registries: &[(String, String)],
) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for f in changed {
        let Some((dir, file)) = f.rsplit_once('/') else {
            continue;
        };
        let stem = file.split('.').next().unwrap_or(file);
        if matches!(stem, "index" | "__init__") || stem.is_empty() {
            continue;
        }
        let listing = |t: &str| t.contains("import") || t.contains("require(");
        if let Some((idx, text)) = registries
            .iter()
            .find(|(idx, text)| idx.rsplit_once('/').map(|(d, _)| d) == Some(dir) && listing(text))
        {
            if !text.contains(stem) {
                out.push((f.clone(), idx.clone()));
            }
        }
    }
    out
}

// ─── Full tool set for implement pass ───────────────────────

/// The execution-sandbox verifier. Offered only when a sandbox is configured
/// AND a check command was derived for the repo. Arg-less on purpose: the agent
/// cannot inject commands (the derived CI command is all that ever runs).
fn run_checks_tool() -> ToolDefinition {
    ToolDefinition {
        name: "run_checks".to_string(),
        description: "Run the repository's REAL build, type-check, and lint (and tests) in an \
             isolated sandbox against your current committed changes, and get back the actual \
             compiler/test output. This is ground truth — use it to VERIFY your work instead of \
             guessing. Call it after making a coherent set of edits. If it reports FAILED, read \
             the real error output, fix the root cause, and run it again. Aim to finish with a \
             PASSED result. Takes no arguments (the commands come from the repo's own build config)."
            .to_string(),
        input_schema: json!({"type": "object", "properties": {}}),
    }
}

/// The script the sandbox runs for one `bash` command: in its folder,
/// stopped after [`COMMAND_SECS`].
#[cfg(test)]
pub(crate) fn command_script(command: &str, dir: Option<&str>) -> String {
    command_script_with(None, command, dir)
}

/// [`command_script`] after `setup`, the repository's install (what makes
/// its package manager and tools available), run quietly first: its output
/// is shown only when it fails.
pub(crate) fn command_script_with(setup: Option<&str>, command: &str, dir: Option<&str>) -> String {
    let mut inner = String::new();
    if let Some(s) = setup {
        // The environment it runs in may just have installed the same.
        let install = common::test_env::unless_installed(s);
        inner.push_str(&format!(
            "{{ {install} ; }} > /tmp/coderhelm-setup.log 2>&1 || {{ echo \"CoderHelm could not \
             install the repository before this command ({s}):\"; tail -n 40 \
             /tmp/coderhelm-setup.log; exit 1; }}; "
        ));
    }
    if let Some(d) = dir {
        inner.push_str(&format!("cd {} && ", common::coder_shell::quote(d)));
    }
    inner.push_str(command);
    format!(
        "timeout {COMMAND_SECS} bash -c {}",
        common::coder_shell::quote(&inner)
    )
}

/// The install a command runs after: the repository's whole install, or
/// only the part that makes its package manager available (`corepack
/// enable`) when the command installs on its own (`cd e2e && pnpm install
/// --ignore-workspace && ...`). `None` when the repository's checks have
/// no install.
pub(crate) fn setup_for(checks_cmd: Option<&str>, parts: &[String]) -> Option<String> {
    let full = checks_cmd.and_then(common::coder_shell::install_prefix)?;
    if !parts.iter().any(|p| common::coder_shell::installs(p)) {
        return Some(full);
    }
    let enable: Vec<&str> = full
        .split("&&")
        .map(str::trim)
        .filter(|p| p.starts_with("corepack "))
        .collect();
    (!enable.is_empty()).then(|| enable.join(" && "))
}

/// The program a command part runs (`pnpm` of `CI=1 pnpm test`).
pub(crate) fn part_program(part: &str) -> String {
    part.split_whitespace()
        .find(|w| {
            !(w.contains('=')
                && w.split('=').next().is_some_and(|k| {
                    !k.is_empty() && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                }))
        })
        .map(|w| w.rsplit('/').next().unwrap_or(w).to_string())
        .unwrap_or_default()
}

/// What the coder is told once a program wasn't found in the sandbox:
/// what is missing, why, and the routes that work, so it switches route
/// instead of sending the same command again.
pub(crate) fn missing_note(prog: &str, setup: Option<&str>) -> String {
    let why = match setup {
        Some(s) => format!(
            "The repository's install ran first (`{s}`), so `{prog}` is not one of the tools it \
             makes available. Run it through the repository's own scripts (`npm run <script>`, \
             `pnpm <script>`), a package's binary through its manager (`pnpm exec {prog}`, \
             `npx {prog}`), or call run_checks for the build, type check, lint and tests."
        ),
        None => format!(
            "This repository's checks have no install step CoderHelm knows, so the sandbox has \
             only its base tools. Call run_checks for the repository's checks, or use `npx \
             {prog}` for a Node tool."
        ),
    };
    format!(
        "`{prog}` isn't installed in the sandbox (exit 127: command not found). {why} CoderHelm \
         won't start another build for `{prog}` in this step: a command that needs it gets this \
         note back at once."
    )
}

/// The run log's line for a refusal: its first sentence.
pub(crate) fn refusal_summary(why: &str) -> String {
    let first = why.split(". ").next().unwrap_or(why).trim_end_matches('.');
    format!("not run: {}", common::truncate_str(first, 160))
}

/// The command line of a `bash` call.
pub(crate) fn bash_line(input: &serde_json::Value) -> &str {
    ["command", "cmd"]
        .iter()
        .find_map(|k| input.get(*k).and_then(|v| v.as_str()))
        .unwrap_or("")
        .trim()
}

/// Whether a pass's checks are owed when it ends: the repository has
/// checks the sandbox runs, and the branch changed after the last ones ran.
pub(crate) fn checks_owed(has_checks: bool, unchecked: bool) -> bool {
    has_checks && unchecked
}

/// The note that asks for the checks while a build still fits.
pub(crate) fn check_now_text(left: std::time::Duration, build: std::time::Duration) -> String {
    format!(
        "TIME: about {} min are left in this step and one sandbox check takes about {} min. \
         Call run_checks now, before more edits, so this round's changes are checked; fix what \
         it reports in small edits. Edits after the last check are checked in the next step \
         before the run finishes.",
        left.as_secs().div_ceil(60),
        build.as_secs().div_ceil(60)
    )
}

/// What the coder reads back from one command.
pub(crate) fn command_report(
    command: &str,
    code: i32,
    secs: u64,
    dropped: Option<&str>,
    output: &str,
) -> String {
    let mut out = format!("`{command}` exited {code} after {secs}s");
    if code == 124 {
        out.push_str(&format!(
            " (stopped: it ran past {} minutes)",
            COMMAND_SECS / 60
        ));
    }
    out.push('.');
    if let Some(d) = dropped {
        out.push_str(&format!(
            " `{d}` was left off: the output below is already the end of what it printed."
        ));
    }
    out.push_str("\n--- output (the last part) ---\n");
    out.push_str(output.trim_end());
    out.push_str(
        "\n---\nAnything the command wrote is not kept: change files with edit_file or write_file.",
    );
    out
}

/// Whether the lockfiles already match the branch at `head`: they were
/// regenerated for exactly this head in this pass. A regeneration is a
/// sandbox build of minutes, and two of them in one step once left no time
/// for the checks.
pub(crate) fn lockfiles_current(written_at: Option<&str>, head: &str) -> bool {
    !head.is_empty() && written_at == Some(head)
}

/// Regenerates the repo's generated files (Sanity types, GraphQL types, etc.) by
/// running its codegen in the sandbox and committing the changed files back —
/// the capability that lets the agent finish tickets whose fix depends on
/// regenerated types. Arg-less: the codegen command comes from the repo.
fn run_codegen_tool() -> ToolDefinition {
    ToolDefinition {
        name: "run_codegen".to_string(),
        description:
            "Regenerate this repository's GENERATED files (e.g. Sanity `sanity.types.ts`, \
             GraphQL types) by running the repo's own codegen in the sandbox, then commit the \
             regenerated files. Use this AFTER you add or change a schema/source that feeds \
             generated types — for example after adding a Sanity block, so its key lands in the \
             generated types union and type-checks pass. Do NOT hand-edit large generated files; \
             run this instead. It also regenerates LOCKFILES: after you change a manifest \
             (package.json, pyproject.toml, Cargo.toml, Gemfile, go.mod), every lockfile that \
             reads it (package-lock.json, pnpm-lock.yaml, yarn.lock, ...) is written again by \
             its own package manager and committed. Never write a lockfile yourself: such a \
             write is refused. Each call is a sandbox build of several minutes: make EVERY manifest \
             change the task needs first, then call this ONCE. Takes no arguments. After it runs, \
             call run_checks to confirm."
                .to_string(),
        input_schema: json!({"type": "object", "properties": {}}),
    }
}

/// The coder's shell. Models are trained with one and call `bash` whatever
/// they are given; refused as an unknown tool, that call cost a step and
/// the model worked around a tool it had under other names. Reads (`cat`,
/// `grep`, `ls`, `git diff`) run as the file tools at once; build, test,
/// lint and package commands run in the sandbox on the branch as it is
/// committed; what never runs here (writes, git, network, secrets) is
/// refused with the tool to use instead (`common::coder_shell`).
pub(crate) fn bash_tool(sandbox: bool) -> ToolDefinition {
    let commands = if sandbox {
        format!(
            "Other commands (the repository's tests, type check, linters, build, package \
             scripts: `npm test -- src/a.test.ts`, `npx tsc --noEmit`, `cargo test -p core`, \
             `pytest tests/test_a.py`) run in the sandbox on the branch as committed, after its \
             install, and return the exit code, how long it took and the end of the output. \
             Each is a build of a few minutes, stopped after {} minutes, at most {} per step: \
             prefer run_checks for the full checks. The repository's install runs first, so \
             its package manager (pnpm or yarn through corepack) and installed tools are there. \
             Several commands may be chained with `&&` in one call (one build); a pipe into \
             head or tail at the end is dropped.",
            COMMAND_SECS / 60,
            MAX_COMMANDS_PER_PASS
        )
    } else {
        "Other commands don't run in this run (it has no sandbox).".to_string()
    };
    ToolDefinition {
        name: "bash".to_string(),
        description: format!(
            "Run a shell command line against the repository. Reads run at once as the file \
             tools: `cat`/`head`/`sed -n` read files, `grep`/`rg` search the code, `ls` lists a \
             folder, `find` lists every file, `git diff`/`git status` show the change, `git \
             log`/`git show`/`git blame` read the history, and several reads chained with `;` \
             or `&&` run one after another. A read-only `curl` or `wget` (GET or HEAD: `curl \
             -sI URL` for the status and headers, `curl -sS URL` for the body too) runs as the \
             page check, on public https pages, and returns the status, every response header \
             and the start of the body. {commands} Commands never change files (nothing they \
             write is kept: use edit_file and write_file), never run git commands that change \
             the branch (CoderHelm commits and pushes), and never send data, credentials or \
             cookies over the network."
        ),
        input_schema: json!({
            "type": "object",
            "properties": {
                "command": {"type": "string", "description": "The command line to run, e.g. `grep -rn useFlag src` or `npm test -- src/flags.test.ts`"}
            },
            "required": ["command"]
        }),
    }
}

/// The names of the coding agent's own tools.
#[cfg(test)]
pub(crate) fn tool_names() -> Vec<String> {
    all_tools().into_iter().map(|t| t.name).collect()
}

/// Every tool the coding agent can be given: its file tools and, when a
/// sandbox is set up, the checks and code generation.
pub(crate) fn coder_tools() -> Vec<ToolDefinition> {
    let mut v = all_tools();
    v.push(run_checks_tool());
    v.push(run_codegen_tool());
    v.push(bash_tool(true));
    v
}

fn all_tools() -> Vec<ToolDefinition> {
    vec![
        ToolDefinition {
            name: "read_tree".to_string(),
            description: "Get the full recursive file tree. Returns all file paths. Call once, then use list_directory for subdirs.".to_string(),
            input_schema: json!({"type": "object", "properties": {}}),
        },
        ToolDefinition {
            name: "read_file".to_string(),
            description: "Read a file from the repository. Large files are truncated to ~32KB. Prefer read_file_lines for targeted reads.".to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "File path relative to repo root"}
                },
                "required": ["path"]
            }),
        },
        ToolDefinition {
            name: "read_file_lines".to_string(),
            description: "Read specific lines from a file (1-indexed, inclusive). Use this instead of read_file when you know which lines you need — much cheaper.".to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "File path relative to repo root"},
                    "start_line": {"type": "integer", "description": "First line to read (1-indexed)"},
                    "end_line": {"type": "integer", "description": "Last line to read (inclusive)"}
                },
                "required": ["path", "start_line", "end_line"]
            }),
        },
        ToolDefinition {
            name: "search_code".to_string(),
            description: "Search for code in the repository by keyword or symbol name. Returns matching file paths and text fragments. Use this to find where functions, types, or patterns are defined instead of reading many files. Very large files (e.g. generated types like sanity.types.ts) are NOT content-indexed — search results end with a note listing them; read those directly with read_file rather than assuming the symbol is absent.".to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Search query (e.g. function name, error message, import path)"}
                },
                "required": ["query"]
            }),
        },
        ToolDefinition {
            name: "list_directory".to_string(),
            description: "List contents of a directory.".to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "Directory path relative to repo root"}
                },
                "required": ["path"]
            }),
        },
        ToolDefinition {
            name: "write_file".to_string(),
            description: "Create a NEW file or fully rewrite a small file. For modifying existing files, prefer edit_file (much cheaper).".to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                    "content": {"type": "string", "description": "Full file content"},
                    "message": {"type": "string", "description": "Commit message"}
                },
                "required": ["path", "content", "message"]
            }),
        },
        ToolDefinition {
            name: "edit_file".to_string(),
            description: "Make targeted edits to an existing file using search/replace. Sends only the changed parts — use this instead of write_file for modifications. `edits` is an array of {old_text, new_text} objects; each replaces one occurrence of old_text with new_text. old_text must match the file EXACTLY (whitespace, quotes, commas) — a sloppy match can drop a line. For files with JSON, template literals, or heavy special characters, or when an edit call keeps failing, prefer write_file to rewrite the whole file instead.".to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "File path relative to repo root"},
                    "edits": {
                        "type": "array",
                        "description": "A JSON array (not a string holding one) of search/replace edits, applied in order: [{\"old_text\": \"...\", \"new_text\": \"...\"}]",
                        "minItems": 1,
                        "items": {
                            "type": "object",
                            "properties": {
                                "old_text": {"type": "string", "description": "Exact text to find (must match uniquely)"},
                                "new_text": {"type": "string", "description": "Replacement text"}
                            },
                            "required": ["old_text", "new_text"],
                            "additionalProperties": false
                        }
                    },
                    "message": {"type": "string", "description": "Commit message"}
                },
                "required": ["path", "edits", "message"]
            }),
        },
        ToolDefinition {
            name: "batch_write".to_string(),
            description: "Atomically write multiple files in a single commit.".to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "message": {"type": "string", "description": "Commit message"},
                    "files": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "path": {"type": "string"},
                                "content": {"type": "string"},
                                "action": {"type": "string", "enum": ["write", "delete"]}
                            },
                            "required": ["path"]
                        }
                    }
                },
                "required": ["message", "files"]
            }),
        },
        ToolDefinition {
            name: "get_diff".to_string(),
            description: "Compare the current branch to the PR's BASE branch (the branch this PR merges into — NOT necessarily `main`).".to_string(),
            input_schema: json!({"type": "object", "properties": {}}),
        },
        ToolDefinition {
            name: "restore_file".to_string(),
            description: "Restore a file to its EXACT content at a git ref without loading the content into your context (byte-exact, any size). Use it to recover a file a bad merge corrupted, or to REMOVE an out-of-scope change by restoring the file to the PR's base. IMPORTANT: to remove out-of-scope changes, OMIT from_ref — it defaults to this PR's base branch. Do NOT pass \"main\": this PR's base may be a different branch (e.g. `develop`), and restoring to `main` leaves the out-of-scope change in the diff. Only pass from_ref for an unusual source (a specific commit SHA). Another branch is refused: never copy another pull request's files into this one.".to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "File path relative to repo root"},
                    "from_ref": {"type": "string", "description": "Optional commit SHA to restore from (other branches are refused). Omit to restore from this PR's base branch — that is what removes an out-of-scope change."},
                    "message": {"type": "string", "description": "Commit message (optional)"}
                },
                "required": ["path"]
            }),
        },
        super::mode_repair::set_mode_tool(),
    ]
}

/// The checklist with every unchecked task that names one of `paths`
/// checked, or `None` when nothing changes. Add only: a checked task is
/// never unchecked here (only the plan check, `save_checked_tasks`, may).
pub(crate) fn tick_files(tasks_md: &str, paths: &[&str]) -> Option<String> {
    let mut changed = false;
    let lines: Vec<String> = tasks_md
        .lines()
        .map(|line| {
            if !line.contains("- [ ]") {
                return line.to_string();
            }
            let matches = paths.iter().any(|p| {
                let filename = p.rsplit('/').next().unwrap_or(p);
                line.contains(p) || line.contains(filename)
            });
            if matches {
                changed = true;
                line.replacen("- [ ]", "- [x]", 1)
            } else {
                line.to_string()
            }
        })
        .collect();
    changed.then(|| lines.join("\n"))
}

/// Tracks task completion in S3 by matching written file paths against checklist items.
struct TaskTracker {
    s3: aws_sdk_s3::Client,
    bucket: String,
    key: String,
    /// The whole saved checklist.
    tasks_md: std::sync::Mutex<String>,
    /// The round's repository and the tasks it was given.
    repo: String,
    round: String,
    /// The run whose record says which task the coder is at
    /// ([`TaskTracker::follow`]).
    following: tokio::sync::Mutex<Option<Following>>,
}

/// The run a [`TaskTracker`] tells which task the coder is at.
struct Following {
    dynamo: aws_sdk_dynamodb::Client,
    table: String,
    team: String,
    run_id: String,
    /// The plan's one list, every repository's part in it: its tasks are
    /// numbered through all of them.
    list: String,
    marks: TaskMarks,
}

impl Following {
    /// The coder wrote `paths` of `round`'s tasks in `repo`: those it ticks
    /// were begun now.
    async fn wrote(&mut self, repo: &str, round: &str, paths: &[&str]) {
        let ticked = super::plan_whole::tick_round(&self.list, repo, round, paths);
        if let Some(after) = ticked {
            let now = chrono::Utc::now().timestamp();
            self.marks.began(&self.list, &after, now);
            self.list = after;
            self.keep().await;
        }
    }

    async fn keep(&self) {
        let wrote = self
            .dynamo
            .update_item()
            .table_name(&self.table)
            .key("team_id", super::attr_s(&self.team))
            .key("run_id", super::attr_s(&self.run_id))
            .condition_expression("attribute_exists(run_id)")
            .update_expression("SET #m = :m")
            .expression_attribute_names("#m", common::run_state::TASKS_FIELD)
            .expression_attribute_values(":m", super::attr_s(&self.marks.to_json()))
            .send()
            .await;
        if let Err(e) = wrote {
            warn!(run_id = %self.run_id, error = %e, "Which task the coder is at wasn't kept");
        }
    }
}

impl TaskTracker {
    fn new(
        s3: &aws_sdk_s3::Client,
        bucket: &str,
        key: &str,
        tasks_md: &str,
        repo: &str,
        round: &str,
    ) -> Self {
        Self {
            s3: s3.clone(),
            bucket: bucket.to_string(),
            key: key.to_string(),
            tasks_md: std::sync::Mutex::new(tasks_md.to_string()),
            repo: repo.to_string(),
            round: round.to_string(),
            following: Default::default(),
        }
    }

    /// From here on the run's record says which task the coder is at. The
    /// marks it begins with, for the write that is made now anyway; `None`
    /// when there is no list or what is there can't be read.
    async fn follow(&self, state: &WorkerState, team: &str, run_id: &str) -> Option<String> {
        let list = self.whole(state, team, run_id).await?;
        let table = &state.config.runs_table_name;
        let before = common::run_state::read_marks(&state.dynamo, table, team, run_id)
            .await
            .map_err(|e| warn!(run_id, error = %e, "The run's tasks weren't read"))
            .ok()?;
        let before = before.as_deref().and_then(TaskMarks::from_json);
        let marks = TaskMarks::coding(before, &list, &self.repo);
        if marks.total == 0 {
            return None;
        }
        let json = marks.to_json();
        *self.following.lock().await = Some(Following {
            dynamo: state.dynamo.clone(),
            table: table.clone(),
            team: team.to_string(),
            run_id: run_id.to_string(),
            list,
            marks,
        });
        Some(json)
    }

    /// The marks of a coding that was cut short and that no later step went
    /// on with, closed: other work begins on the run. When it ended isn't
    /// known. `None` when nothing is open.
    async fn left_open(&self, state: &WorkerState, team: &str, run_id: &str) -> Option<String> {
        let table = &state.config.runs_table_name;
        let text = common::run_state::read_marks(&state.dynamo, table, team, run_id)
            .await
            .ok()??;
        let mut marks = TaskMarks::from_json(&text).filter(|m| m.coding)?;
        let list = self.whole(state, team, run_id).await?;
        if marks.plan != common::run_state::list_key(&list) {
            return None;
        }
        marks.ended(&list, 0);
        Some(marks.to_json())
    }

    /// The plan's one list. A plan across repositories keeps it under the
    /// repository it was made in, whichever one is coded here. `None` when it
    /// can't be read or doesn't have this repository's part.
    async fn whole(&self, state: &WorkerState, team: &str, run_id: &str) -> Option<String> {
        let own = || self.tasks_md.lock().unwrap().clone();
        let Some(plan) = super::plan_continue::repos_of(state, team, run_id)
            .await
            .filter(|p| p.parts.len() > 1)
        else {
            return Some(own());
        };
        if plan.plan_repo.eq_ignore_ascii_case(&self.repo) {
            return Some(own());
        }
        // `<ticket's folder>/<owner>__<name>/tasks.md`
        let folder = self.key.rsplitn(3, '/').last()?;
        let home = plan.plan_repo.replacen('/', "__", 1);
        let list = super::read_saved(state, &format!("{folder}/{home}/tasks.md")).await;
        let has = |l: &String| {
            l.lines().any(|l| {
                l.strip_prefix("## ")
                    .is_some_and(|h| h.trim().eq_ignore_ascii_case(&self.repo))
            })
        };
        list.ok().flatten().filter(has)
    }

    /// The coding ended: the task it was at is done.
    async fn coding_ended(&self) {
        if let Some(mut f) = self.following.lock().await.take() {
            f.marks.ended(&f.list, chrono::Utc::now().timestamp());
            f.keep().await;
        }
    }

    /// Check off tasks whose descriptions mention any of the given file paths, then write to S3.
    async fn mark_files_done(&self, paths: &[&str]) {
        let mut following = self.following.lock().await;
        if let Some(f) = following.as_mut() {
            f.wrote(&self.repo, &self.round, paths).await;
        }
        let updated = {
            let mut md = self.tasks_md.lock().unwrap();
            let ticked = super::plan_whole::tick_round(&md, &self.repo, &self.round, paths);
            let Some(new_md) = ticked else {
                return;
            };
            *md = new_md.clone();
            new_md
        };
        if let Err(e) = self
            .s3
            .put_object()
            .bucket(&self.bucket)
            .key(&self.key)
            .body(updated.as_bytes().to_vec().into())
            .content_type("text/markdown")
            .send()
            .await
        {
            warn!(key = %self.key, error = %e, "Failed to update tasks.md incrementally");
        }
    }
}

/// Paths the bot must never write to (require elevated GitHub App permissions).
pub(crate) fn is_protected_path(path: &str) -> bool {
    let normalized = path.trim_start_matches('/');
    normalized.starts_with(".github/workflows/") || normalized.starts_with(".github/actions/")
}

struct WriteToolExecutor<'a> {
    github: &'a GitHubClient,
    team_id: String,
    owner: String,
    repo: String,
    branch: String,
    base_branch: String,
    files_modified: std::sync::Mutex<HashSet<String>>,
    /// Write calls GitHub refused for a while or rejected (see `run_end`).
    writes: std::sync::Mutex<super::run_end::Writes>,
    task_tracker: &'a TaskTracker,
    file_cache: &'a FileCache,
    /// Worker state + the code graph (shared with every agent that reads
    /// code). Powers graph_definition/graph_callers/graph_impact — exact
    /// structural lookups (who calls X, what a change reaches) while editing.
    /// The graph reflects the DEFAULT branch, not this run's in-flight edits.
    state: &'a WorkerState,
    graphs: super::code_graph::RepoGraphs,
    /// Execution sandbox (None when unconfigured). Runs the repo's real checks.
    sandbox: Option<crate::clients::sandbox::SandboxClient<'a>>,
    /// run_checks can run: there is a sandbox and the repository has a
    /// package or Terraform to check. Each run plans its checks from the
    /// packages the branch changes (`check_plan`).
    checks_on: bool,
    /// The root package's install, run before a command the coder runs
    /// from the root (`setup_for`).
    setup_install: Option<String>,
    /// CoderHelm's own problems the coder was already told of: each is told
    /// once (`check_plan::own_note`).
    own_told: std::sync::Mutex<Vec<String>>,
    /// The repo's CI format and lint commands and Terraform's checks;
    /// run_checks runs each as its own step. Empty when there are none / no
    /// sandbox.
    ci_steps: Vec<super::checks::Step>,
    /// Every check command CI runs: a failed format step is written by the
    /// formatter CI checks with (`format_fix`).
    ci_commands: Vec<super::checks::CiCommand>,
    /// What the most recent run_checks came to, one line per step (which
    /// command, which kind of check, PASS or FAIL). The run's evidence, so
    /// the proof check reads facts instead of the coder's account.
    check_results: std::sync::Mutex<Vec<String>>,
    /// Which kinds of check the most recent run_checks reported and passed,
    /// or why it gave no result: the proof check names the real reason a
    /// check didn't run.
    sandbox_record: std::sync::Mutex<super::proof::SandboxRecord>,
    /// Commands the step had too little time to start ([`ImplementResult::owed`]).
    owed: std::sync::Mutex<Vec<String>>,
    /// Verdict of the most recent run_checks (incl. tests). Starts true (nothing
    /// run yet ⇒ no red seen); set on every run_checks so the finish path can
    /// warn when the agent stops on a red result.
    last_checks_passed: std::sync::atomic::AtomicBool,
    /// The checks run whatever result is kept for this code, until they gave
    /// one (`held_fix::HeldFix::recheck`).
    checks_anew: std::sync::atomic::AtomicBool,
    /// The trees the checks ran on in this pass.
    trees_run: std::sync::Mutex<Vec<String>>,
    /// Derived codegen command (None when the repo has no codegen).
    codegen_cmd: Option<String>,
    /// Public per-repo codegen env (e.g. Sanity projectId/dataset) passed to the
    /// sandbox codegen build. Never a secret — see `load_codegen_env`.
    codegen_env: Vec<(String, String)>,
    /// Which existing files the round may edit, by what it is for
    /// (`write_guard`). No boundary on the build and a person's ask.
    scope_guard: super::write_guard::ScopeGuard,
    /// Search before the first write; no twin beside an existing structure.
    explore: super::explore_guard::ExploreGuard,
    /// Selectors on another company's page from a probe of it; no write
    /// that only reformats (`live_guard`).
    live: super::live_guard::LiveGuard,
    /// Node major version to switch the sandbox to (None -> buildspec default).
    node_version: Option<String>,
    /// Exact Terraform version the sandbox installs (None when the repo has
    /// no Terraform).
    terraform_version: Option<String>,
    run_id: Option<String>,
    /// The first write is when the run's coding starts in the cloud; a run
    /// moved to a machine before it stops the coder (`move_gate`).
    move_gate: super::move_gate::MoveGate,
    /// Bounds sandbox runs per pass; also the S3 key nonce per attempt.
    check_budget: std::sync::atomic::AtomicUsize,
    /// `bash` commands run in the sandbox in this pass.
    command_budget: std::sync::atomic::AtomicUsize,
    /// The branch changed since the last checks that ran: the checks are
    /// owed (run by the settle stage when this pass ends without them).
    unchecked: std::sync::atomic::AtomicBool,
    /// The step began on work that no check result is known for
    /// ([`WriteToolExecutor::begins_on_work`]).
    inherited: std::sync::atomic::AtomicBool,
    /// The last plan of the checks was read whole and has nothing that may
    /// run: no check is owed for the branch as it is.
    nothing_to_run: std::sync::atomic::AtomicBool,
    /// The last checks that ran covered fewer files than the branch changes
    /// (quick checks): the full set runs before the step ends.
    narrowed: std::sync::atomic::AtomicBool,
    /// The coder was told once to run the checks while a build still fits.
    time_told: std::sync::atomic::AtomicBool,
    /// The branch head the lockfiles were last regenerated for in this pass
    /// (see [`lockfiles_current`]).
    locks_written_at: std::sync::Mutex<Option<String>>,
    /// Per-path count of generated-file edit rejections. After MAX_GEN_REJECTS
    /// on the same path the guard opens (escape hatch) so a banner-carrying file
    /// that run_codegen cannot regenerate — or a false-positive banner match —
    /// can never deadlock the agent.
    gen_edit_rejects: std::sync::Mutex<std::collections::HashMap<String, u32>>,
    /// Programs a command found missing in the sandbox (exit 127), with
    /// what CoderHelm told the coder: a later command that needs one is
    /// answered with it instead of another build.
    missing: std::sync::Mutex<std::collections::HashMap<String, String>>,
    deadline: Option<std::time::Instant>,
    /// Agent permissions for the sandbox: each command run_checks and
    /// run_codegen would run is asked of the gate first.
    policy: Option<common::agent_policy::Gate>,
    /// How its commit messages read.
    commits: super::words::CommitWords,
}

/// How many times the generated-file guard rejects edits to the SAME path
/// before it gives up steering and lets the hand-edit through. Two firm nudges
/// toward run_codegen, then never block again — bounds any thrash to 2 turns
/// per file instead of the whole budget.
const MAX_GEN_REJECTS: u32 = 2;

#[async_trait::async_trait]
impl<'a> ToolExecutor for WriteToolExecutor<'a> {
    async fn execute(
        &self,
        name: &str,
        input: &serde_json::Value,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        if is_write_tool(name) || name == "run_codegen" {
            self.move_gate.before_write(self.state).await?;
        } else {
            self.move_gate.look(self.state).await?;
        }
        self.explore.saw(name, input);
        if name == "bash" {
            return Box::pin(self.bash(input)).await;
        }
        if matches!(name, "write_file" | "edit_file" | "batch_write") {
            if let Err(refusal) = self.explore.check_first_write(input) {
                note(LogOutcome::soft_fail(
                    "not written: search and name what it reuses first",
                ));
                return Ok(json!(refusal));
            }
        }
        let out = self.execute_tool(name, input).await;
        if out.is_ok() && is_write_tool(name) {
            self.explore.counter.wrote();
        }
        let out = match out {
            Ok(serde_json::Value::String(text)) if is_write_tool(name) => {
                Ok(json!(match self.check_now_note() {
                    Some(n) => format!("{text}\n\n{n}"),
                    None => text,
                }))
            }
            other => other,
        };
        if let Err(e) = &out {
            if is_write_tool(name) {
                let mut w = self.writes.lock().unwrap();
                match crate::clients::github::outside_wait(&**e) {
                    Some((cause, wait)) => {
                        let p = crate::clients::github::GitHubPaused::after(cause, wait);
                        w.refuse(p.cause, p.until);
                    }
                    None => w.reject(&tool_write_paths(input).join(", "), &e.to_string()),
                }
            }
            // A write refused as stale must leave NO stale copy behind: the
            // client already dropped its snapshot, and the pass cache goes too,
            // so the re-read the error asks for sees live content (it used to
            // re-serve the cached body, and the write looped forever).
            if is_stale_write_error(&e.to_string()) {
                for p in tool_write_paths(input) {
                    self.file_cache
                        .remove(&format!("{}:{}", self.branch, p))
                        .await;
                }
            }
        }
        out
    }
}

/// A code search's outcome for the agent log: how many matches in how many
/// files.
fn search_outcome(files: usize, matches: usize) -> LogOutcome {
    if files == 0 {
        LogOutcome::ok("no matches")
    } else {
        LogOutcome::ok(format!("{matches} matches in {files} files"))
    }
}

/// A whole-file write's outcome for the agent log: created, or rewritten
/// with how many lines it added and removed.
fn write_outcome(existing: Option<&str>, content: &str) -> LogOutcome {
    match existing {
        None => LogOutcome::ok(format!("created, +{} lines", content.lines().count())),
        Some(old) => {
            let (add, del) = common::agent_log::line_delta(old, content);
            LogOutcome::ok(format!("rewritten, +{add}/-{del} lines"))
        }
    }
}

/// A sandbox checks run's outcome for the agent log, from each step's exit
/// code: `ok` when the checks passed, `soft_fail` when they did not.
fn checks_outcome(passed: bool, codes: &[Option<i32>]) -> LogOutcome {
    let total = codes.len();
    let ok = codes.iter().filter(|c| **c == Some(0)).count();
    let failed = codes
        .iter()
        .filter(|c| matches!(c, Some(n) if *n != 0))
        .count();
    let none = total - ok - failed;
    let mut summary = format!("{ok} of {total} checks passed");
    if failed > 0 {
        summary.push_str(&format!(", {failed} failed"));
    }
    if none > 0 {
        summary.push_str(&format!(", {none} gave no result"));
    }
    if passed {
        LogOutcome::ok(summary)
    } else {
        LogOutcome::soft_fail(summary)
    }
}

/// The tools that write to the branch.
fn is_write_tool(name: &str) -> bool {
    matches!(
        name,
        "write_file" | "edit_file" | "batch_write" | "restore_file" | "set_mode"
    )
}

/// True for the write refusals that mean "your copy of the file is stale".
fn is_stale_write_error(msg: &str) -> bool {
    msg.contains("branch advanced upstream") || msg.contains("changed concurrently")
}

/// Paths a write-tool call targets (`path`, or each `files[].path`).
fn tool_write_paths(input: &serde_json::Value) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    if let Some(p) = input.get("path").and_then(|v| v.as_str()) {
        out.push(p.to_string());
    }
    if let Some(files) = input.get("files").and_then(|v| v.as_array()) {
        out.extend(
            files
                .iter()
                .filter_map(|f| f.get("path").and_then(|v| v.as_str()))
                .map(String::from),
        );
    }
    out
}

impl<'a> WriteToolExecutor<'a> {
    fn commit_message(&self, message: &str) -> String {
        self.commits.message(message)
    }

    async fn execute_tool(
        &self,
        name: &str,
        input: &serde_json::Value,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        // Graph lookups share one implementation with every other agent.
        if let Some(out) = self.graphs.handle(self.state, name, input).await {
            return Ok(json!(out));
        }
        match name {
            "read_tree" => {
                let tree = self
                    .github
                    .get_tree(&self.owner, &self.repo, &self.branch)
                    .await?;
                let paths: Vec<&str> = tree
                    .iter()
                    .filter(|e| e.entry_type == "blob")
                    .map(|e| e.path.as_str())
                    .collect();
                note(LogOutcome::ok(format!("{} files", paths.len())));
                Ok(json!(super::truncate_tree(&paths)))
            }
            "read_file" => {
                let path = input
                    .get("path")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing path")?;
                let cache_key = format!("{}:{}", self.branch, path);
                let content = if let Some(cached) = self.file_cache.get(&cache_key).await {
                    cached
                } else {
                    let fetched = self
                        .github
                        .read_file(&self.owner, &self.repo, path, &self.branch)
                        .await?;
                    self.file_cache.insert(cache_key, fetched.clone()).await;
                    fetched
                };
                note(LogOutcome::ok(format!("{} lines", content.lines().count())));
                Ok(json!(super::truncate_content(&content, path)))
            }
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
                let content = self
                    .github
                    .read_file_lines(&self.owner, &self.repo, path, &self.branch, start, end)
                    .await?;
                note(LogOutcome::ok(format!("lines {start}-{end}")));
                Ok(json!(content))
            }
            "search_code" => {
                let query = input
                    .get("query")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing query")?;
                let results = self
                    .github
                    .search_code(&self.owner, &self.repo, &self.branch, query)
                    .await?;
                note(search_outcome(
                    results.len(),
                    results.iter().map(|r| r.matches.len().max(1)).sum(),
                ));
                let lines: Vec<String> = results
                    .iter()
                    .map(|r| {
                        if r.matches.is_empty() {
                            r.path.clone()
                        } else {
                            format!("{}\n{}", r.path, r.matches.join("\n"))
                        }
                    })
                    .collect();
                Ok(json!(lines.join("\n---\n")))
            }
            "list_directory" => {
                let path = input
                    .get("path")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing path")?;
                let entries = self
                    .github
                    .list_directory(&self.owner, &self.repo, path, &self.branch)
                    .await?;
                let lines: Vec<String> = entries
                    .iter()
                    .map(|e| format!("{}: {}", e.entry_type, e.name))
                    .collect();
                note(LogOutcome::ok(format!("{} entries", lines.len())));
                Ok(json!(lines.join("\n")))
            }
            "write_file" => {
                let path = input
                    .get("path")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing path")?;
                if is_protected_path(path) {
                    self.scope_guard
                        .refuse(path, super::write_guard::PROTECTED_WHY);
                    note(LogOutcome::soft_fail("not written: a protected CI/CD file"));
                    return Ok(json!(format!(
                        "Cannot modify {path}: CI/CD workflow files are protected. \
                         Skip this file and continue with other changes."
                    )));
                }
                if let Some(refusal) = lockfile_write_refusal(path) {
                    note(LogOutcome::soft_fail(LOCKFILE_REFUSED));
                    return Ok(json!(refusal));
                }
                let content = input
                    .get("content")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing content")?;
                let message = input
                    .get("message")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing message")?;
                let message: &str = &self.commit_message(message);
                // Full-content writes must be syntactically clean — there is
                // no prior brokenness to inherit for a rewrite the agent
                // authored end-to-end.
                if let Err(problem) = syntax_check::validate_change(path, None, content) {
                    note(LogOutcome::soft_fail("rejected: syntax problems"));
                    return Ok(json!(format!(
                        "Write REJECTED for {path} — content has syntax problems: {problem}. \
                         Fix the content and retry."
                    )));
                }
                // Anti-stub guard: overwriting an existing substantial file with
                // a drastically smaller version is the classic "rewrote it as a
                // placeholder/stub" failure that then needs a restore to undo
                // (the churn seen on real PRs). Reject it the same way edit_file
                // does. New files have no prior content, so this only fires on
                // real overwrites.
                let write_cache_key = format!("{}:{}", self.branch, path);
                let existing = match self.file_cache.get(&write_cache_key).await {
                    Some(c) => Some(c),
                    None => self
                        .github
                        .read_file(&self.owner, &self.repo, path, &self.branch)
                        .await
                        .ok(),
                };
                if let Some(old) = &existing {
                    // Don't let the agent hand-edit generated files — steer it to
                    // run_codegen. Bounded (see should_block_generated) so it can
                    // never deadlock on a file codegen can't regenerate.
                    if self.should_block_generated(path, old) {
                        note(LogOutcome::soft_fail("rejected: a generated file"));
                        return Ok(json!(generated_file_reject(path)));
                    }
                    // The round's files: EDITS of existing files only —
                    // creating a needed new file is never refused.
                    if let Err(refusal) = self
                        .scope_guard
                        .check(path, super::write_guard::reason_input(input))
                    {
                        note(LogOutcome::soft_fail(super::write_guard::refused_summary(
                            path,
                        )));
                        return Ok(json!(refusal));
                    }
                    if let Err(refusal) = self.explore.check_edit(path, old, content, input) {
                        note(LogOutcome::soft_fail(
                            "not written: a twin of an existing structure",
                        ));
                        return Ok(json!(refusal));
                    }
                    if let Some(problem) = validate_edit_safety(old, content, path) {
                        note(LogOutcome::soft_fail("rejected: it would gut the file"));
                        return Ok(json!(format!(
                            "Write REJECTED for {path}: {problem}. If you are rewriting the whole \
                             file, write the COMPLETE implementation — never a stub or placeholder. \
                             To change part of it, use edit_file instead."
                        )));
                    }
                }
                // Selectors on another company's page come from a probe of
                // it, and only the lines the change needs are written
                // (`live_guard`).
                let shaped = match self.live_write(path, existing.as_deref(), content).await {
                    Ok(t) => t,
                    Err(refusal) => {
                        note(LogOutcome::soft_fail(
                            "not written: unprobed selectors or only formatting",
                        ));
                        return Ok(json!(refusal));
                    }
                };
                let content: &str = &shaped;
                // The blob sha is looked up here, never taken from the model:
                // it cannot know it, and a guessed/stale one made GitHub reject
                // the write as a false "changed concurrently" conflict.
                // A missing file (404) means a new file: no sha.
                let sha = self
                    .github
                    .get_file_sha(&self.owner, &self.repo, path, &self.branch)
                    .await
                    .ok();
                self.github
                    .write_file(
                        &self.owner,
                        &self.repo,
                        path,
                        content,
                        &self.branch,
                        message,
                        sha.as_deref(),
                    )
                    .await?;
                self.mark_written(path.to_string());
                // A file the round created is the round's from here on.
                if existing.is_none() {
                    self.scope_guard.allow(path);
                }
                self.file_cache
                    .remove(&format!("{}:{}", self.branch, path))
                    .await;
                self.task_tracker.mark_files_done(&[path]).await;
                note(write_outcome(existing.as_deref(), content));
                Ok(json!(format!("Wrote {path}")))
            }
            "edit_file" => {
                let path = input
                    .get("path")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing path")?;
                if is_protected_path(path) {
                    self.scope_guard
                        .refuse(path, super::write_guard::PROTECTED_WHY);
                    note(LogOutcome::soft_fail("not edited: a protected CI/CD file"));
                    return Ok(json!(format!(
                        "Cannot modify {path}: CI/CD workflow files are protected."
                    )));
                }
                if let Some(refusal) = lockfile_write_refusal(path) {
                    note(LogOutcome::soft_fail(LOCKFILE_REFUSED));
                    return Ok(json!(refusal));
                }
                let edits = &tool_edits(input)?;
                let message = input
                    .get("message")
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
                    // A missing message never costs the edit a step.
                    .unwrap_or_else(|| format!("Edit {path}"));
                let message: &str = &self.commit_message(&message);

                // Fetch current file content
                let cache_key = format!("{}:{}", self.branch, path);
                let original_content = if let Some(cached) = self.file_cache.get(&cache_key).await {
                    cached
                } else {
                    self.github
                        .read_file(&self.owner, &self.repo, path, &self.branch)
                        .await?
                };
                // The round's files. Asked once the file was read: a path
                // that isn't there fails as "not found", never as a refusal
                // a reason would then turn into that same failure.
                if let Err(refusal) = self
                    .scope_guard
                    .check(path, super::write_guard::reason_input(input))
                {
                    note(LogOutcome::soft_fail(super::write_guard::refused_summary(
                        path,
                    )));
                    return Ok(json!(refusal));
                }
                // Apply edits atomically via the shared search/replace applier —
                // ALL must match uniquely or NOTHING is written (committing the
                // subset that happened to match left half-done changes on the
                // branch). Same helper the feedback pass now uses.
                let content = match apply_text_edits(&original_content, edits) {
                    Ok(c) => c,
                    Err(errors) => {
                        note(LogOutcome::soft_fail(format!(
                            "no edits applied: {} of {} did not match",
                            errors.len(),
                            edits.len()
                        )));
                        return Ok(json!(format!(
                            "NO edits applied to {path} — all edits in one call must succeed \
                             atomically, and {} failed: {}. Re-read the current file content \
                             and retry with corrected old_text (remember earlier edits in the \
                             same call change the text later edits must match). If edits keep \
                             failing here — common with JSON, template literals, or other \
                             special-character content, or when batching several edits — STOP \
                             retrying edit_file and use write_file to rewrite the whole file with \
                             the complete corrected content instead.",
                            errors.len(),
                            errors.join("; ")
                        )));
                    }
                };

                // Generated files must be regenerated, not hand-edited — steer
                // to run_codegen. Bounded escape hatch prevents any deadlock.
                if self.should_block_generated(path, &original_content) {
                    note(LogOutcome::soft_fail("rejected: a generated file"));
                    return Ok(json!(generated_file_reject(path)));
                }
                // Syntax gate: the edited file must parse-scan clean (or be no
                // worse than it already was). Catches single dropped braces,
                // corrupted JSON/YAML, broken template literals.
                if let Err(problem) =
                    syntax_check::validate_change(path, Some(&original_content), &content)
                {
                    note(LogOutcome::soft_fail("rejected: it would break the syntax"));
                    return Ok(json!(format!(
                        "Edit REJECTED for {path} — it would break the file's syntax: {problem}. \
                         Read the file again and retry with a corrected edit."
                    )));
                }
                // A new map or helper beside an existing equivalent.
                if let Err(refusal) =
                    self.explore
                        .check_edit(path, &original_content, &content, input)
                {
                    note(LogOutcome::soft_fail(
                        "not edited: a twin of an existing structure",
                    ));
                    return Ok(json!(refusal));
                }
                // Deletion guardrail: reject edits that gut the file
                if let Some(problem) = validate_edit_safety(&original_content, &content, path) {
                    note(LogOutcome::soft_fail("rejected: it would gut the file"));
                    return Ok(json!(format!(
                        "Edit REJECTED for {path}: {problem}. \
                         Read the file again and retry with a smaller, more precise edit."
                    )));
                }
                // Selectors from a probe; only the lines the change needs.
                let content = match self
                    .live_write(path, Some(&original_content), &content)
                    .await
                {
                    Ok(t) => t,
                    Err(refusal) => {
                        note(LogOutcome::soft_fail(
                            "not edited: unprobed selectors or only formatting",
                        ));
                        return Ok(json!(refusal));
                    }
                };

                // Write the modified file back
                // Get sha for update
                let sha = self
                    .github
                    .get_file_sha(&self.owner, &self.repo, path, &self.branch)
                    .await
                    .ok();
                self.github
                    .write_file(
                        &self.owner,
                        &self.repo,
                        path,
                        &content,
                        &self.branch,
                        message,
                        sha.as_deref(),
                    )
                    .await?;
                self.mark_written(path.to_string());
                let (add, del) = common::agent_log::line_delta(&original_content, &content);
                self.file_cache.insert(cache_key, content).await;
                self.task_tracker.mark_files_done(&[path]).await;
                note(LogOutcome::ok(format!(
                    "{} edit(s), +{add}/-{del} lines",
                    edits.len()
                )));

                Ok(json!(format!("Applied {} edit(s) to {path}", edits.len())))
            }
            "batch_write" => {
                let message = input
                    .get("message")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing message")?;
                let message: &str = &self.commit_message(message);
                let files_arr = input
                    .get("files")
                    .and_then(|v| v.as_array())
                    .ok_or("Missing files")?;
                let mut ops = Vec::new();
                let mut skipped = Vec::new();
                // The files this batch creates: the round's own once committed.
                let mut created: Vec<String> = Vec::new();
                for f in files_arr {
                    let path = f
                        .get("path")
                        .and_then(|v| v.as_str())
                        .ok_or("Missing file path")?;
                    if is_protected_path(path) {
                        self.scope_guard
                            .refuse(path, super::write_guard::PROTECTED_WHY);
                        skipped.push(path.to_string());
                        continue;
                    }
                    let action = f.get("action").and_then(|v| v.as_str()).unwrap_or("write");
                    if action == "delete" {
                        ops.push(FileOp::Delete {
                            path: path.to_string(),
                        });
                    } else {
                        // A lockfile in the batch refuses the whole commit:
                        // its package manager writes it (run_codegen).
                        if let Some(refusal) = lockfile_write_refusal(path) {
                            note(LogOutcome::soft_fail(LOCKFILE_REFUSED));
                            return Ok(json!(format!(
                                "Batch write REJECTED. {refusal} Send the batch again without \
                                 {path}."
                            )));
                        }
                        let content = f.get("content").and_then(|v| v.as_str()).unwrap_or("");
                        // Atomic batch: one syntactically broken file rejects
                        // the whole commit — same contract as edit_file.
                        if let Err(problem) = syntax_check::validate_change(path, None, content) {
                            note(LogOutcome::soft_fail("nothing committed: syntax problems"));
                            return Ok(json!(format!(
                                "Batch write REJECTED — {path} has syntax problems: {problem}. \
                                 Nothing was committed; fix the content and retry."
                            )));
                        }
                        // Anti-stub guard: overwriting an existing substantial file
                        // with a drastic shrink is the placeholder-then-restore
                        // churn. batch_write was the one write path missing this
                        // check (write_file/edit_file already have it).
                        let bw_key = format!("{}:{}", self.branch, path);
                        let bw_existing = match self.file_cache.get(&bw_key).await {
                            Some(c) => Some(c),
                            None => self
                                .github
                                .read_file(&self.owner, &self.repo, path, &self.branch)
                                .await
                                .ok(),
                        };
                        if bw_existing.is_none() {
                            created.push(path.to_string());
                        }
                        if let Some(old) = &bw_existing {
                            if self.should_block_generated(path, old) {
                                note(LogOutcome::soft_fail("nothing committed: a generated file"));
                                return Ok(json!(format!(
                                    "Batch write REJECTED — {path} is a GENERATED file (do-not-edit \
                                     banner). Change the source and call `run_codegen` to regenerate \
                                     it; never hand-edit it. Nothing was committed."
                                )));
                            }
                            // The round's files: EDITS of existing files
                            // only — new-file creation is never refused.
                            if let Err(refusal) = self
                                .scope_guard
                                .check(path, super::write_guard::reason_input(f))
                            {
                                note(LogOutcome::soft_fail(format!(
                                    "nothing committed: {}",
                                    super::write_guard::refused_summary(path)
                                )));
                                return Ok(json!(format!(
                                    "Batch write REJECTED: nothing was committed. {refusal} In \
                                     a batch, `{}` goes on that file's entry.",
                                    super::write_guard::REASON_INPUT
                                )));
                            }
                            if let Some(problem) = validate_edit_safety(old, content, path) {
                                note(LogOutcome::soft_fail(
                                    "nothing committed: it would gut a file",
                                ));
                                return Ok(json!(format!(
                                    "Batch write REJECTED — {path}: {problem}. Never replace a \
                                     real file with a stub or placeholder; write the COMPLETE \
                                     file. Nothing was committed."
                                )));
                            }
                        }
                        // Selectors from a probe; only the lines the change
                        // needs (`live_guard`).
                        let content =
                            match self.live_write(path, bw_existing.as_deref(), content).await {
                                Ok(t) => t,
                                Err(refusal) => {
                                    note(LogOutcome::soft_fail(
                                        "nothing committed: unprobed selectors or only formatting",
                                    ));
                                    return Ok(json!(format!(
                                        "Batch write REJECTED: nothing was committed. {refusal}"
                                    )));
                                }
                            };
                        ops.push(FileOp::Write {
                            path: path.to_string(),
                            content,
                        });
                    }
                }
                if ops.is_empty() {
                    note(LogOutcome::soft_fail(
                        "nothing committed: protected CI/CD files",
                    ));
                    return Ok(json!(format!(
                        "All files skipped (protected CI/CD paths): {}",
                        skipped.join(", ")
                    )));
                }
                let sha = self
                    .github
                    .batch_write(&self.owner, &self.repo, &self.branch, message, &ops)
                    .await?;
                // Bookkeeping only after the commit actually landed — doing it
                // inside the build loop recorded files as modified even when a
                // later file rejected the whole batch.
                for p in &created {
                    self.scope_guard.allow(p);
                }
                for op in &ops {
                    let path = match op {
                        FileOp::Write { path, .. } | FileOp::Delete { path } => path,
                    };
                    self.mark_written(path.clone());
                    self.file_cache
                        .remove(&format!("{}:{}", self.branch, path))
                        .await;
                }
                let written_paths: Vec<&str> = ops
                    .iter()
                    .filter_map(|op| match op {
                        FileOp::Write { path, .. } => Some(path.as_str()),
                        FileOp::Delete { .. } => None,
                    })
                    .collect();
                self.task_tracker.mark_files_done(&written_paths).await;
                let short_sha = &sha[..8.min(sha.len())];
                note(LogOutcome::ok(if skipped.is_empty() {
                    format!("{} files committed", ops.len())
                } else {
                    format!(
                        "{} files committed, {} protected skipped",
                        ops.len(),
                        skipped.len()
                    )
                }));
                let mut result = format!("Batch commit {short_sha} — {} files", ops.len());
                if !skipped.is_empty() {
                    result.push_str(&format!(
                        ". Skipped protected files: {}",
                        skipped.join(", ")
                    ));
                }
                Ok(json!(result))
            }
            "get_diff" => {
                let diff = self
                    .github
                    .get_diff(&self.owner, &self.repo, &self.base_branch, &self.branch)
                    .await?;
                let files = diff.get("files").and_then(|v| v.as_array());
                if let Some(files) = files {
                    let sum = |k: &str| -> u64 {
                        files
                            .iter()
                            .filter_map(|f| f.get(k).and_then(|v| v.as_u64()))
                            .sum()
                    };
                    note(LogOutcome::ok(format!(
                        "{} files changed, +{}/-{}",
                        files.len(),
                        sum("additions"),
                        sum("deletions")
                    )));
                    let mut lines = Vec::new();
                    for f in files {
                        let filename = f.get("filename").and_then(|v| v.as_str()).unwrap_or("");
                        let status = f.get("status").and_then(|v| v.as_str()).unwrap_or("");
                        let adds = f.get("additions").and_then(|v| v.as_u64()).unwrap_or(0);
                        let dels = f.get("deletions").and_then(|v| v.as_u64()).unwrap_or(0);
                        lines.push(format!("{filename} ({status}, +{adds}/-{dels})"));
                        if let Some(patch) = f.get("patch").and_then(|v| v.as_str()) {
                            let truncated = if patch.len() > 2000 {
                                format!("{}... (truncated)", common::truncate_str(patch, 2000))
                            } else {
                                patch.to_string()
                            };
                            lines.push(truncated);
                        }
                    }
                    Ok(json!(lines.join("\n")))
                } else {
                    note(LogOutcome::ok("no changes"));
                    Ok(json!("No changes compared to the PR's base branch."))
                }
            }
            "restore_file" => {
                let path = input
                    .get("path")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing path")?;
                if is_protected_path(path) {
                    self.scope_guard
                        .refuse(path, super::write_guard::PROTECTED_WHY);
                    note(LogOutcome::soft_fail(
                        "not restored: a protected CI/CD file",
                    ));
                    return Ok(json!(format!(
                        "Cannot modify {path}: CI/CD workflow files are protected."
                    )));
                }
                // A round on the pull request never restores a planned file,
                // and restores others only to the base (`ScopeGuard::restore`).
                let asked_ref = input
                    .get("from_ref")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or(&self.base_branch);
                if let Err(refusal) = self.scope_guard.restore(path, asked_ref, &self.base_branch) {
                    note(LogOutcome::soft_fail(format!("not restored: {path}")));
                    return Ok(json!(refusal));
                }
                // A file outside the round's files is identical to base in
                // this PR — a "restore" of it is a no-op commit or churn.
                if let Err(refusal) = self
                    .scope_guard
                    .check(path, super::write_guard::reason_input(input))
                {
                    note(LogOutcome::soft_fail(super::write_guard::refused_summary(
                        path,
                    )));
                    return Ok(json!(refusal));
                }
                // Default to the PR's base branch — restoring an out-of-scope file
                // to base is exactly how you remove the out-of-scope change.
                // Hardcoding/guessing "main" was the bug: on a repo whose base is
                // e.g. `develop`, restoring to main leaves the change in the diff.
                let from_ref = input
                    .get("from_ref")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or(&self.base_branch);
                if let Some(no) = super::stack::restore_refusal(from_ref, &self.base_branch) {
                    note(LogOutcome::soft_fail(format!(
                        "not restored from {from_ref}"
                    )));
                    return Ok(json!(no));
                }
                let message = input
                    .get("message")
                    .and_then(|v| v.as_str())
                    .map(|m| m.to_string())
                    .unwrap_or_else(|| format!("Restore {path} from {from_ref}"));
                let message = self.commit_message(&message);

                // Read the source content directly (worker-side, never enters
                // the LLM context) and write it to the working branch.
                let content = match self
                    .github
                    .read_file(&self.owner, &self.repo, path, from_ref)
                    .await
                {
                    Ok(c) => c,
                    Err(e) => {
                        note(LogOutcome::soft_fail(format!(
                            "not restored: could not read it at {from_ref}"
                        )));
                        let hint = format!(
                            "Could not read {path} at ref '{from_ref}': {e}. Check the path and ref."
                        );
                        return Ok(json!(hint));
                    }
                };
                let sha = self
                    .github
                    .get_file_sha(&self.owner, &self.repo, path, &self.branch)
                    .await
                    .ok();
                self.github
                    .write_file(
                        &self.owner,
                        &self.repo,
                        path,
                        &content,
                        &self.branch,
                        &message,
                        sha.as_deref(),
                    )
                    .await?;
                self.mark_written(path.to_string());
                self.file_cache
                    .insert(format!("{}:{}", self.branch, path), content.clone())
                    .await;
                self.task_tracker.mark_files_done(&[path]).await;
                // The mode comes from the same ref as the bytes.
                let mode = super::mode_repair::restore_mode(
                    self.github,
                    (&self.owner, &self.repo, &self.branch),
                    path,
                    from_ref,
                    &self.commit_message(&format!("Restore the mode of {path} from {from_ref}")),
                )
                .await
                .unwrap_or_default();
                note(LogOutcome::ok(format!("restored from {from_ref}")));
                Ok(json!(format!(
                    "Restored {path} from '{from_ref}' ({} bytes) — exact copy, content not loaded into context.{mode}",
                    content.len()
                )))
            }
            super::mode_repair::SET_MODE => {
                let path = input.get("path").and_then(|v| v.as_str()).unwrap_or("");
                if is_protected_path(path) {
                    note(LogOutcome::soft_fail(
                        "mode not set: a protected CI/CD file",
                    ));
                    return Ok(json!(format!(
                        "Cannot modify {path}: CI/CD workflow files are protected."
                    )));
                }
                let message = self.commit_message(&format!("Set the mode of {path}"));
                match super::mode_repair::set_mode_call(
                    self.github,
                    (&self.owner, &self.repo, &self.branch, &self.base_branch),
                    input,
                    &message,
                )
                .await
                {
                    Ok(said) => {
                        if said.starts_with("Committed") {
                            self.mark_written(path.to_string());
                        }
                        note(LogOutcome::ok("mode set"));
                        Ok(json!(said))
                    }
                    Err(why) => {
                        note(LogOutcome::soft_fail(format!("mode not set: {path}")));
                        Ok(json!(why))
                    }
                }
            }
            "run_checks" => self.run_checks_impl(CheckScope::Step).await,
            "run_codegen" => self.run_codegen_impl().await,
            _ => Err(format!("Unknown tool: {name}").into()),
        }
    }
}

impl<'a> WriteToolExecutor<'a> {
    /// A file this pass committed: part of the change, and not checked yet.
    /// The live guard's say on a write of `path` from `old` (`None`: a new
    /// file) to `new`: the text to write, or the refusal the coder reads.
    async fn live_write(&self, path: &str, old: Option<&str>, new: &str) -> Result<String, String> {
        let said = self.live_shape(path, old, new).await;
        self.live.settle(path, &said);
        said
    }

    async fn live_shape(&self, path: &str, old: Option<&str>, new: &str) -> Result<String, String> {
        let text = match old {
            Some(old) => {
                // Whether the change already changes the file: a reformat
                // of a file it doesn't is never written.
                let base = self
                    .github
                    .read_file(&self.owner, &self.repo, path, &self.base_branch)
                    .await
                    .ok();
                match self.live.shape(path, base.as_deref(), old, new) {
                    super::live_guard::Shaped::Write(t, _) => t,
                    super::live_guard::Shaped::Refused(why) => return Err(why),
                }
            }
            None => new.to_string(),
        };
        self.live.check_e2e(path, &text)?;
        Ok(text)
    }

    /// Commits a probe's record at its path on the branch. A failure is
    /// logged: the record is still in the round's guard.
    async fn commit_probe(&self, record: &common::e2e::probe::ProbeRecord) {
        if self.move_gate.before_write(self.state).await.is_err() {
            return;
        }
        let message = self.commit_message(&format!("record the probe of {}", record.origin));
        match super::live_guard::commit_record(
            self.github,
            (&self.owner, &self.repo, &self.branch),
            record,
            &message,
        )
        .await
        {
            Ok(path) => {
                self.mark_written(path.clone());
                self.scope_guard.allow(&path);
            }
            Err(e) => {
                warn!(error = %e, origin = %record.origin, "Could not commit the probe record")
            }
        }
    }

    fn mark_written(&self, path: String) -> bool {
        self.unchecked
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.files_modified.lock().unwrap().insert(path)
    }

    /// Once, when the branch has unchecked changes and the time left in
    /// this step fits one more sandbox build but not two: tell the coder to
    /// run the checks now. A round that kept editing to the end used to
    /// find no time left for its checks (15 files changed, checks "not run:
    /// not enough time left").
    fn check_now_note(&self) -> Option<String> {
        use std::sync::atomic::Ordering;
        let sandbox = self.sandbox.as_ref()?;
        if !self.checks_on {
            return None;
        }
        if !self.unchecked.load(Ordering::SeqCst) || self.time_told.load(Ordering::SeqCst) {
            return None;
        }
        let (left, build) = sandbox.check_window(self.deadline)?;
        self.time_told.store(true, Ordering::SeqCst);
        Some(check_now_text(left, build))
    }

    /// A command this step was too short to start: owed to the next one.
    /// How many files the branch changes against its base.
    async fn branch_files(&self) -> usize {
        self.github
            .compare_changed_files(&self.owner, &self.repo, &self.base_branch, &self.branch)
            .await
            .map(|f| f.len())
            .unwrap_or(0)
    }

    /// The full checks, once, at the end of a step whose last checks were
    /// quick ones (only the files it wrote). They decide what the step
    /// hands on: the push gate and the finish read their record. A step
    /// without the time for them owes them (`run_checks_impl`), and the
    /// next step runs them first; edits after the last checks are owed the
    /// same way (`checks_owed`). No check the pull request needs is skipped.
    pub(crate) async fn full_checks_at_end(&self) {
        use std::sync::atomic::Ordering;
        if self.unchecked.load(Ordering::SeqCst) {
            let wrote = !self.files_modified.lock().unwrap().is_empty();
            if self.inherited.load(Ordering::SeqCst) && !wrote {
                self.check_what_was_left().await;
            }
            return;
        }
        if !self.narrowed.load(Ordering::SeqCst) {
            return;
        }
        let _ = self.run_checks_impl(CheckScope::Branch).await;
    }

    /// The step begins on a branch with work that no check result is known
    /// for: its checks are owed, as after an edit of its own.
    fn begins_on_work(&self) {
        use std::sync::atomic::Ordering;
        self.unchecked.store(true, Ordering::SeqCst);
        self.inherited.store(true, Ordering::SeqCst);
    }

    /// The step changed nothing on the work it began on, and ran no check on
    /// it: they run now. Without a result they stay owed, except when the
    /// sandbox gives none or nothing may run, which the push gate says.
    async fn check_what_was_left(&self) {
        use std::sync::atomic::Ordering;
        let asked = {
            let r = self.sandbox_record.lock().unwrap();
            !r.ran.is_empty() || r.failure.is_some() || r.refused_for_time
        };
        if !asked {
            let _ = self.run_checks_impl(CheckScope::Branch).await;
        }
        let no_result = self.sandbox_record.lock().unwrap().failure.is_some();
        if no_result || self.nothing_to_run.load(Ordering::SeqCst) {
            self.unchecked.store(false, Ordering::SeqCst);
        }
    }

    fn owe(&self, command: &str) {
        let mut owed = self.owed.lock().unwrap();
        if !owed.iter().any(|c| c == command) {
            owed.push(command.to_string());
        }
    }

    /// Should a hand-edit to `path` (whose current content is `existing`) be
    /// rejected and steered to run_codegen? True only when the repo HAS a codegen
    /// command, the file looks generated, AND this path hasn't already been
    /// rejected MAX_GEN_REJECTS times. The counter is the escape hatch: after two
    /// nudges the guard opens permanently for that path, so a file run_codegen
    /// can't regenerate (multi-generator repo) or a false-positive banner match
    /// can never deadlock the agent. Only increments when it actually blocks.
    fn should_block_generated(&self, path: &str, existing: &str) -> bool {
        let mut counts = self.gen_edit_rejects.lock().unwrap();
        let n = counts.entry(path.to_string()).or_insert(0);
        if gen_block_decision(self.codegen_cmd.is_some(), existing, *n) {
            *n += 1;
            true
        } else {
            false
        }
    }

    /// The sandbox's source for the branch's current head: resolved to its
    /// commit first, downloaded by that commit (immutable), and uploaded once
    /// per commit per run, so repeat checks of an unchanged head reuse it.
    async fn sandbox_source(
        &self,
        sandbox: &crate::clients::sandbox::SandboxClient<'_>,
        run_id: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let head = self
            .github
            .get_ref(&self.owner, &self.repo, &self.branch)
            .await?;
        sandbox
            .ensure_source(run_id, &head, || {
                self.github.download_tarball(&self.owner, &self.repo, &head)
            })
            .await
    }

    /// The check steps the team's agent permissions let run, and why each
    /// other one didn't. Commands it meets that aren't on the repository's
    /// allowlist are kept as suggestions for an admin. A stop (agents
    /// paused, an approval nobody answered) ends the loop.
    async fn permitted_steps(
        &self,
        steps: Vec<super::checks::Step>,
    ) -> Result<(Vec<super::checks::Step>, Vec<String>), Box<dyn std::error::Error + Send + Sync>>
    {
        let Some(gate) = &self.policy else {
            return Ok((steps, Vec::new()));
        };
        let repo = format!("{}/{}", self.owner, self.repo);
        let policy = gate.policy().await;
        let found: Vec<common::agent_policy::model::CommandSuggestion> = steps
            .iter()
            .filter(|st| {
                common::agent_policy::sandbox::allowed_entry(&policy.sandbox, &repo, &st.cmd)
                    .is_none()
            })
            .filter(|st| common::agent_policy::sandbox::valid_command(&st.cmd).is_ok())
            .map(|st| common::agent_policy::model::CommandSuggestion {
                command: st.cmd.clone(),
                origin: "CI workflow".into(),
            })
            .collect();
        common::agent_policy::sandbox::remember(&**gate.store(), &gate.ctx.team, &repo, found)
            .await;
        let mut kept = Vec::new();
        let mut skipped = Vec::new();
        for st in steps {
            match gate
                .check_command(&st.cmd, "Run the repository's checks")
                .await
            {
                common::agent_policy::Outcome::Run { .. } => kept.push(st),
                common::agent_policy::Outcome::Stop(stop) => {
                    crate::agent::policy::record_stop(&stop);
                    return Err(Box::new(common::agent_policy::AgentStopped(stop)));
                }
                common::agent_policy::Outcome::Refused { message, .. }
                | common::agent_policy::Outcome::Pending { message, .. } => {
                    skipped.push(format!("`{}` ({})", st.cmd, message));
                }
            }
        }
        Ok((kept, skipped))
    }

    /// The coder's `bash` call: a read runs as its file tool (asked of the
    /// gate as that tool), a chain of reads runs as each tool in order, a
    /// command (or a chain of them) runs in the sandbox, anything else is
    /// refused with what to use instead. Page fetches and history reads run
    /// one level up, where those tools are ([`CombinedWriteToolExecutor`]).
    async fn bash(
        &self,
        input: &serde_json::Value,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        use common::coder_shell::Shell;
        let line = bash_line(input);
        match common::coder_shell::classify(line) {
            Shell::Refuse(why) => {
                note(LogOutcome::refused(refusal_summary(&why)));
                Ok(json!(why))
            }
            Shell::Empty => {
                note(LogOutcome::soft_fail("not run: no command"));
                Ok(json!(
                    "No command was sent: put the command line in `command`."
                ))
            }
            Shell::Run {
                command,
                dir,
                dropped,
                parts,
            } => {
                self.run_command(&command, dir.as_deref(), dropped.as_deref(), &parts)
                    .await
            }
            Shell::Steps(steps) => {
                let n = steps.len();
                let mut tools = Vec::new();
                let mut out = Vec::new();
                for st in steps {
                    let (tool, text) = self.shell_step(st).await?;
                    out.push(format!("## {tool}\n{text}"));
                    tools.push(tool);
                }
                note(LogOutcome::ok(format!(
                    "{n} commands ran as {}",
                    tools.join(", ")
                )));
                Ok(json!(format!(
                    "(`{line}` ran as {n} tool calls, in order)\n{}",
                    out.join("\n\n")
                )))
            }
            other => {
                let (tool, text) = self.shell_step(other).await?;
                Ok(json!(format!("(`{line}` ran as {tool})\n{text}")))
            }
        }
    }

    /// One read of a `bash` line as its tool, asked of the gate as that
    /// tool: `(tool, what it returned)`.
    async fn shell_step(
        &self,
        st: common::coder_shell::Shell,
    ) -> Result<(String, String), Box<dyn std::error::Error + Send + Sync>> {
        use common::coder_shell::Shell;
        let mut at: Option<String> = None;
        let (tool, args) =
            match st {
                Shell::Read {
                    path,
                    lines: Some((a, b)),
                } => (
                    "read_file_lines",
                    json!({"path": path, "start_line": a, "end_line": b}),
                ),
                Shell::Read { path, lines: None } => ("read_file", json!({ "path": path })),
                Shell::List { path } => ("list_directory", json!({ "path": path })),
                Shell::Search { query } => ("search_code", json!({ "query": query })),
                Shell::Tree => ("read_tree", json!({})),
                Shell::Diff => ("get_diff", json!({})),
                Shell::ReadAt { path, git_ref } => {
                    at = Some(git_ref.clone());
                    ("read_file", json!({ "path": path, "ref": git_ref }))
                }
                Shell::Fetch(_) => return Ok((
                    "check_url".into(),
                    "Pages can't be fetched in this step. Rely on the repository's code and the \
                     ticket, and say in your summary which page wasn't read."
                        .into(),
                )),
                Shell::History(_) => {
                    return Ok((
                        "github_history".into(),
                        "The repository's history can't be read in this step. get_diff shows this \
                     branch's change; read_file reads a file as it is on the branch."
                            .into(),
                    ))
                }
                Shell::Refuse(why) => return Ok(("bash".into(), why)),
                Shell::Empty | Shell::Run { .. } | Shell::Steps(_) => {
                    return Ok(("bash".into(), "Send that command on its own call.".into()))
                }
            };
        if let Some(gate) = &self.policy {
            match gate
                .check(common::agent_policy::Request {
                    tool,
                    args: &args,
                    why: "",
                })
                .await
            {
                common::agent_policy::Outcome::Run { .. } => {}
                common::agent_policy::Outcome::Stop(stop) => {
                    crate::agent::policy::record_stop(&stop);
                    return Err(Box::new(common::agent_policy::AgentStopped(stop)));
                }
                common::agent_policy::Outcome::Refused { message, .. }
                | common::agent_policy::Outcome::Pending { message, .. } => {
                    note(LogOutcome::refused("the agent policy did not allow it"));
                    return Ok((tool.to_string(), message));
                }
            }
        }
        if let Some(git_ref) = at {
            let path = args["path"].as_str().unwrap_or_default();
            let text = match self
                .github
                .read_file(&self.owner, &self.repo, path, &git_ref)
                .await
            {
                Ok(t) => {
                    note(LogOutcome::ok(format!("{path} at {git_ref}")));
                    let cut = common::truncate_str(&t, 100_000);
                    if cut.len() < t.len() {
                        format!("{cut}\n[cut at 100 KB of {} KB]", t.len() / 1024)
                    } else {
                        t
                    }
                }
                Err(e) => {
                    note(LogOutcome::soft_fail(format!(
                        "{path} not read at {git_ref}"
                    )));
                    format!(
                        "Couldn't read {path} at {git_ref}: {e}. read_file reads it as it is on \
                         the branch; github_history (kind commits, path {path}) lists the \
                         commits that changed it."
                    )
                }
            };
            return Ok((format!("read_file at {git_ref}"), text));
        }
        let out = self.execute_tool(tool, &args).await?;
        let text = match out {
            serde_json::Value::String(t) => t,
            other => other.to_string(),
        };
        Ok((tool.to_string(), text))
    }

    /// The note for a command whose program was already found missing in
    /// this step, if one is.
    fn known_missing(&self, parts: &[String]) -> Option<(String, String)> {
        let missing = self.missing.lock().unwrap();
        parts.iter().find_map(|p| {
            let prog = part_program(p);
            missing.get(&prog).map(|n| (prog, n.clone()))
        })
    }

    /// One command in the sandbox, on the branch as committed: its exit
    /// code, how long it took and the end of its output. Never an Err for
    /// a command that failed: its exit code is its result.
    async fn run_command(
        &self,
        command: &str,
        dir: Option<&str>,
        dropped: Option<&str>,
        parts: &[String],
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        use std::sync::atomic::Ordering;
        let (Some(sandbox), Some(run_id)) = (&self.sandbox, &self.run_id) else {
            note(LogOutcome::soft_fail("not run: no sandbox for this run"));
            return Ok(json!(
                "Commands can't run in this run: it has no sandbox. Read files with read_file, \
                 find code with search_code, and rely on the repository's CI on the pull request."
            ));
        };
        if let Some(d) = dir {
            if d.split('/').any(|seg| seg == "..")
                || !d
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "-_./@".contains(c))
            {
                note(LogOutcome::refused(
                    "not run: a folder outside the repository",
                ));
                return Ok(json!(format!(
                    "`cd {d}` isn't a folder of the repository. Name a folder under its root."
                )));
            }
        }
        if let Some((prog, told)) = self.known_missing(parts) {
            note(LogOutcome::soft_fail(format!(
                "not run: `{prog}` isn't in the sandbox (found earlier in this step)"
            )));
            return Ok(json!(told));
        }
        let n = self.command_budget.fetch_add(1, Ordering::SeqCst);
        if n >= MAX_COMMANDS_PER_PASS {
            note(LogOutcome::soft_fail(
                "not run: the step's commands are used",
            ));
            return Ok(json!(format!(
                "This step has run its {MAX_COMMANDS_PER_PASS} commands. Use run_checks for the \
                 repository's checks, and finish with the output you have."
            )));
        }
        if let Some((times, reason)) = crate::clients::sandbox::NoResults::given_up(run_id) {
            note(LogOutcome::soft_fail("not run: the sandbox gave no result"));
            return Ok(json!(format!(
                "The sandbox gave no result {times} times in this run ({reason}), so no more \
                 builds are started. Finish without it; CI still runs on the pull request."
            )));
        }
        if !sandbox.has_time(self.deadline) {
            note(LogOutcome::soft_fail(
                "not run yet: owed to the next step, which has its full time",
            ));
            self.owe(command);
            return Ok(json!(
                "This step has too little time left to start that command. It is owed, not \
                 dropped: this round continues in a fresh step with its full time and runs it \
                 first. Save what you changed and stop now; don't write a result for it."
            ));
        }
        // Each plain command of a chain is asked of the gate on its own: a
        // chain never matches an allowlist entry as a whole.
        let asked: Vec<&str> = if parts.is_empty() {
            vec![command]
        } else {
            parts.iter().map(String::as_str).collect()
        };
        let mut setup = setup_for(self.setup_install.as_deref(), parts);
        if let Some(gate) = &self.policy {
            for part in &asked {
                match gate
                    .check_command(part, "Run a command the coder asked for")
                    .await
                {
                    common::agent_policy::Outcome::Run { .. } => {}
                    common::agent_policy::Outcome::Stop(stop) => {
                        crate::agent::policy::record_stop(&stop);
                        return Err(Box::new(common::agent_policy::AgentStopped(stop)));
                    }
                    common::agent_policy::Outcome::Refused { message, .. }
                    | common::agent_policy::Outcome::Pending { message, .. } => {
                        note(LogOutcome::refused(format!(
                            "the agent policy did not allow `{}`",
                            common::truncate_str(part, 120)
                        )));
                        return Ok(json!(if asked.len() > 1 {
                            format!("`{part}` (part of this command line): {message}")
                        } else {
                            message
                        }));
                    }
                }
            }
            // The install runs only where the team's permissions let it.
            if let Some(s) = setup.clone() {
                for step in s.split("&&").map(str::trim) {
                    match gate
                        .check_command(step, "Install the repository before a command")
                        .await
                    {
                        common::agent_policy::Outcome::Run { .. } => {}
                        common::agent_policy::Outcome::Stop(stop) => {
                            crate::agent::policy::record_stop(&stop);
                            return Err(Box::new(common::agent_policy::AgentStopped(stop)));
                        }
                        _ => {
                            setup = None;
                            break;
                        }
                    }
                }
            }
        }
        let source = match self.sandbox_source(sandbox, run_id).await {
            Ok(k) => k,
            Err(e) => {
                note(LogOutcome::soft_fail(
                    "not run: could not snapshot the branch",
                ));
                return Ok(json!(format!(
                    "Could not snapshot the branch for the command: {e}."
                )));
            }
        };
        let script = command_script_with(setup.as_deref(), command, dir);
        let started = std::time::Instant::now();
        let shown = match dir {
            Some(d) => format!("cd {d} && {command}"),
            None => command.to_string(),
        };
        let ran = common::terminal::shown_as(
            &shown,
            sandbox.run_checks(
                &source,
                &script,
                self.node_version.as_deref(),
                self.terraform_version.as_deref(),
                crate::clients::sandbox::step_deadline(self.deadline),
            ),
        )
        .await;
        let secs = started.elapsed().as_secs();
        match ran {
            Ok(o) if o.ran => {
                crate::clients::sandbox::NoResults::clear(run_id);
                let code = o.exit_code.unwrap_or(-1);
                let mut report = command_report(command, code, secs, dropped, &o.output);
                // A program the sandbox doesn't have: said once, with the
                // routes that work, and never built for again this step.
                match (code, common::coder_shell::missing_program(&o.output)) {
                    (127, Some(prog)) => {
                        let told = missing_note(&prog, setup.as_deref());
                        self.missing
                            .lock()
                            .unwrap()
                            .insert(prog.clone(), told.clone());
                        note(LogOutcome::soft_fail(format!(
                            "exit 127: `{prog}` isn't in the sandbox, {secs}s"
                        )));
                        report = format!("{report}\n\n{told}");
                    }
                    _ => note(LogOutcome::ok(format!("exit {code}, {secs}s"))),
                }
                Ok(json!(report))
            }
            Ok(o) if o.short_of_time() => {
                note(LogOutcome::soft_fail(
                    "not finished: owed to the next step, which has its full time",
                ));
                self.owe(command);
                Ok(json!(
                    "That command needs more time than this step has left, so it has no result \
                     yet. It is owed, not dropped: this round continues in a fresh step with its \
                     full time and runs it first. Save what you changed and stop now; don't write \
                     a result for it."
                ))
            }
            Ok(o) => {
                if o.broken {
                    crate::clients::sandbox::NoResults::record(run_id, &o.reason);
                }
                // A command stopped while it waited says on what.
                note(LogOutcome::soft_fail(match &o.stall {
                    Some(st) => st.headline(),
                    None => "the sandbox gave no result".to_string(),
                }));
                Ok(json!(format!("The command gave no result: {}", o.output)))
            }
            Err(e) => {
                note(LogOutcome::soft_fail("sandbox error"));
                Ok(json!(format!(
                    "Sandbox error: {e}. The command didn't run."
                )))
            }
        }
    }

    /// Run the repo's real checks in the sandbox and return the actual output
    /// for the agent to iterate on. Returns Ok(...) even on a failing build — a
    /// red result is normal feedback, not a tool error.
    /// The checks the branch's changes need, as `run_checks` runs them: each
    /// changed package's own scripts, those the team's agent permissions let
    /// run. `Err` with what the coder is told when there is nothing to run.
    async fn plan_checks(
        &self,
        scope: CheckScope,
    ) -> Result<Result<PlannedChecks, serde_json::Value>, Box<dyn std::error::Error + Send + Sync>>
    {
        // Every file the branch changes, this step's writes and the earlier
        // rounds': each one's package is checked in its own folder with the
        // scripts its manifest has (`check_plan`), never a root command.
        // While the step works, only what it wrote (`checks_scope`).
        let this_step: Vec<String> = self
            .files_modified
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect();
        let listed = self
            .github
            .compare_changed_files(&self.owner, &self.repo, &self.base_branch, &self.branch)
            .await;
        // Whether what GitHub said is enough to say there is nothing to run.
        let mut read = listed.is_ok();
        let branch = listed.unwrap_or_default();
        let (changed, narrowed) = checks_scope(scope, &this_step, &branch);
        let plan = super::check_plan::read(
            self.github,
            &self.owner,
            &self.repo,
            &self.branch,
            &changed,
            false,
        )
        .await;
        read &= plan.is_some();
        let mut plan = plan.unwrap_or_default();
        // The owning packages' own scripts run the touched tests and, when
        // code changed, their unit suite (`push_checks::merge_steps`).
        let package = super::push_checks::package_steps(
            self.github,
            &self.owner,
            &self.repo,
            &self.branch,
            &changed,
        )
        .await;
        read &= !package.unread;
        // CI's own command on the files CI gives it: the branch's.
        let ci_steps = super::checks::with_changed_files(&self.ci_steps, &changed);
        super::check_plan::install_for(
            self.github,
            (&self.owner, &self.repo, &self.branch),
            &mut plan,
            &ci_steps,
        )
        .await;
        // What a browser suite covers is CI's, whatever else runs here.
        let browser = package.browser.clone();
        let steps = super::push_checks::merge_steps(check_steps(&plan, &ci_steps), package.steps);
        let set = |none: bool| {
            self.nothing_to_run
                .store(none, std::sync::atomic::Ordering::SeqCst);
        };
        set(steps.is_empty() && read);
        if steps.is_empty() {
            note(LogOutcome::soft_fail(
                "not run: nothing the branch changes is in a package to check",
            ));
            return Ok(Err(json!(
                "Nothing to check yet: no file this branch changes is in a package CoderHelm \
                 can check (a folder with its own manifest). Write your changes, then call \
                 run_checks."
            )));
        }
        let (steps, skipped) = match self.permitted_steps(steps).await {
            Ok(v) => v,
            Err(stop) => return Err(stop),
        };
        if steps.is_empty() {
            set(true);
            note(LogOutcome::refused(
                "not run: the agent permissions allow no check command",
            ));
            return Ok(Err(json!(format!(
                "No sandbox command may run under the team's agent permissions: {}. \
                 Finalize your changes without the sandbox; CI still runs on the PR.",
                skipped.join("; ")
            ))));
        }
        let effective_cmd = super::checks::script(&steps);
        Ok(Ok(PlannedChecks {
            plan,
            changed,
            narrowed,
            browser,
            steps,
            effective_cmd,
        }))
    }

    /// Starts the round's check build on the branch as it is, before the
    /// step's model call: it runs while the step reads and writes, and the
    /// step's `run_checks` on the same tree waits for it instead of starting
    /// another (`SandboxClient::start_warm`). A tree an earlier step checked
    /// starts nothing.
    pub(crate) async fn warm_checks(&self) {
        let (Some(sandbox), true, Some(run_id)) = (&self.sandbox, self.checks_on, &self.run_id)
        else {
            return;
        };
        let Ok(Ok(planned)) = self.plan_checks(CheckScope::Branch).await else {
            return;
        };
        let Ok(source) = self.sandbox_source(sandbox, run_id).await else {
            return;
        };
        let tree = self
            .github
            .get_tree_sha(&self.owner, &self.repo, &self.branch)
            .await
            .unwrap_or_default();
        if sandbox
            .start_warm(
                run_id,
                &tree,
                &source,
                &planned.effective_cmd,
                self.node_version.as_deref(),
                self.terraform_version.as_deref(),
            )
            .await
        {
            tracing::info!(run_id, %tree, "The round's check build started before its step");
        }
    }

    async fn run_checks_impl(
        &self,
        scope: CheckScope,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        use std::sync::atomic::Ordering;
        let (Some(sandbox), true, Some(run_id)) = (&self.sandbox, self.checks_on, &self.run_id)
        else {
            note(LogOutcome::soft_fail("not run: no sandbox for this run"));
            return Ok(json!(
                "Sandbox verification isn't available for this run; rely on careful reasoning \
                 and the existing tests."
            ));
        };

        // Budget doubles as the per-attempt S3 key nonce (unique, deterministic).
        let attempt = self.check_budget.fetch_add(1, Ordering::SeqCst);
        if attempt >= MAX_CHECKS_PER_RUN {
            note(LogOutcome::soft_fail(
                "not run: the run's check budget is used",
            ));
            return Ok(json!(format!(
                "run_checks budget ({MAX_CHECKS_PER_RUN}) reached for this run. Finalize using \
                 the output you already have."
            )));
        }
        // The same setup that gave no result twice gives none a third time:
        // say why and stop spending the pass on it.
        if let Some((n, reason)) = crate::clients::sandbox::NoResults::given_up(run_id) {
            self.record_no_result(&reason, n, &[]);
            note(LogOutcome::soft_fail(format!(
                "not run: the sandbox gave no result {n} times"
            )));
            return Ok(json!(format!(
                "The sandbox gave no result {n} times in this run ({reason}), so no more builds \
                 are started. Finalize your changes without it; CI still runs on the PR."
            )));
        }
        if !sandbox.has_time(self.deadline) {
            note(LogOutcome::soft_fail(
                "not run yet: owed to the next step, which has its full time",
            ));
            // The check is owed, not dropped: the settle stage runs it in a
            // step with a full window before the run finishes (`settle`),
            // and a fix round continues in a fresh step that runs it first.
            {
                let mut record = self.sandbox_record.lock().unwrap();
                record.refused_for_time = true;
                record.not_started = true;
            }
            self.owe(OWED_CHECKS);
            return Ok(json!(
                "This step has too little time left for a sandbox build. Finish your changes \
                 now; CoderHelm runs the repository's checks on the branch in a fresh step \
                 before the run finishes, and fixes what they find. Do not write that a check \
                 passed: none has run on these changes."
            ));
        }

        let planned = match self.plan_checks(scope).await? {
            Ok(p) => p,
            Err(said) => return Ok(said),
        };
        let PlannedChecks {
            plan,
            changed,
            narrowed,
            browser,
            steps,
            effective_cmd,
        } = planned;
        self.sandbox_record.lock().unwrap().browser = browser.clone();

        let source = match self.sandbox_source(sandbox, run_id).await {
            Ok(k) => k,
            Err(e) => {
                note(LogOutcome::soft_fail(
                    "not run: could not snapshot the branch",
                ));
                return Ok(json!(format!(
                "Could not snapshot the branch for checks: {e}. Proceed carefully; CI still runs."
            )));
            }
        };

        // A tree an earlier step checked answers at once; a build the round
        // started before this step is waited for, never started again.
        let tree = self
            .github
            .get_tree_sha(&self.owner, &self.repo, &self.branch)
            .await
            .unwrap_or_default();
        match sandbox
            .run_checks_at(
                run_id,
                &tree,
                &source,
                &effective_cmd,
                self.node_version.as_deref(),
                self.terraform_version.as_deref(),
                crate::clients::sandbox::step_deadline(self.deadline),
                self.checks_anew.load(std::sync::atomic::Ordering::SeqCst),
            )
            .await
        {
            Ok((o, kept)) if o.ran => {
                self.checks_anew
                    .store(false, std::sync::atomic::Ordering::SeqCst);
                let kept = {
                    let mut here = self.trees_run.lock().unwrap();
                    if !kept {
                        here.push(tree.clone());
                    }
                    kept && !here.contains(&tree)
                };
                crate::clients::sandbox::NoResults::clear(run_id);
                if self.inherited.swap(false, Ordering::SeqCst) {
                    let mut held = super::held_fix::load(self.state, &self.team_id, run_id).await;
                    if !std::mem::take(&mut held.owed_at).is_empty() {
                        super::held_fix::save(self.state, &self.team_id, run_id, &held).await;
                    }
                }
                self.unchecked
                    .store(false, std::sync::atomic::Ordering::SeqCst);
                // Quick checks leave the full set owed at the step's end.
                self.narrowed
                    .store(narrowed, std::sync::atomic::Ordering::SeqCst);
                // Each step read the way the review reads it: a step that
                // couldn't start is CoderHelm's own problem, never a red
                // check a fix round is spent on.
                let judged = super::check_plan::judge(&plan, &steps, &changed, &o.output);
                let codes = judged.codes.clone();
                let mut lines = judged.lines(&steps);
                lines.extend(super::checks::left_to_ci(&self.ci_commands));
                let mut record = super::proof::SandboxRecord::from_steps(&steps, &codes);
                record.failure = judged.unchecked_reason();
                record.steps = super::check_plan::step_runs(&steps, &judged, &o.output);
                record.browser = browser;
                record.on = source.clone();
                record.kept = kept;
                let known = self.remember(run_id, &record).await;
                *self.sandbox_record.lock().unwrap() = record;
                // Record the verdict so the finish path can catch a stop-on-red.
                // Lint is reported, not part of it: a lint-config quirk in the
                // sandbox must not force a remediation pass. Neither is a
                // step known to be red the same way before the change.
                let passed = !judged.failed || known.settled;
                self.last_checks_passed
                    .store(passed, std::sync::atomic::Ordering::SeqCst);
                *self.check_results.lock().unwrap() = lines.clone();
                let mut report = checks_report(
                    &lines,
                    passed,
                    o.exit_code,
                    !steps.iter().any(|s| s.kinds.contains(&CheckKind::Tests)),
                    &o.output,
                );
                if !known.note.is_empty() {
                    report = format!("{}\n\n{report}", known.note);
                }
                if narrowed {
                    let branch = self.branch_files().await;
                    report = format!(
                        "{}\n\n{report}",
                        quick_checks_note(changed.len(), branch.max(changed.len()))
                    );
                }
                if let Some(own) =
                    super::check_plan::own_note(&judged.own, &mut self.own_told.lock().unwrap())
                {
                    report = format!("{own}\n\n{report}");
                }
                if let Some(blocked) = blocked_check_note(o.passed, &o.output) {
                    report = format!("{blocked}\n\n{report}");
                }
                // A frozen install that failed on a stale lockfile is not a
                // finding about the code: the lockfiles are written again by
                // their package managers right here, and the coder is told
                // to run the checks again.
                if !o.passed && !common::lockfile_sync::mismatches(&o.output).is_empty() {
                    if let Some(locks) = self.regenerate_lockfiles().await? {
                        report = format!(
                            "The install failed because a lockfile doesn't match its manifest; \
                             that is not a problem in the code. {locks} Call run_checks again \
                             before reading the results below.\n\n{report}"
                        );
                    }
                }
                // Formatting is the formatter's to write, never the coder's:
                // a red format step gets it here, in one commit.
                let unformatted = steps.iter().zip(&codes).any(|(s, c)| {
                    s.kinds.contains(&CheckKind::Format) && c.is_some_and(|c| c != 0)
                });
                if unformatted {
                    if let Some(said) = self.format_changes().await? {
                        report = format!("{said}\n\n{report}");
                    }
                }
                note(checks_outcome(passed, &codes));
                Ok(json!(report))
            }
            Ok((o, _)) if o.short_of_time() => {
                note(LogOutcome::soft_fail(
                    "not finished: owed to the next step, which has its full time",
                ));
                {
                    // What had failed before the stop stands.
                    let red = super::push_checks::red_before_stop(&plan, &steps, &changed, &o);
                    let mut record = self.sandbox_record.lock().unwrap();
                    if let Some((mut seen, _)) = red {
                        seen.browser = browser;
                        seen.on = source.clone();
                        *record = seen;
                    }
                    record.refused_for_time = true;
                    record.not_started = o.stall.is_none();
                }
                self.owe(OWED_CHECKS);
                Ok(json!(
                    "The checks need more time than this step has left, so they have no result \
                     yet. Finish your changes now; CoderHelm runs them on the branch in a fresh \
                     step before the run finishes, and fixes what they find. Do not write that a \
                     check passed: none has finished on these changes."
                ))
            }
            Ok((o, _)) => {
                if let Some((mut seen, lines)) =
                    super::push_checks::red_before_stop(&plan, &steps, &changed, &o)
                {
                    seen.browser = browser;
                    seen.on = source.clone();
                    *self.sandbox_record.lock().unwrap() = seen;
                    *self.check_results.lock().unwrap() = lines.clone();
                    self.last_checks_passed
                        .store(false, std::sync::atomic::Ordering::SeqCst);
                    note(LogOutcome::soft_fail("stopped before they ended, red"));
                    return Ok(json!(format!(
                        "The checks were stopped before they ended ({}), and these had already \
                         finished:\n{}\nFix what failed.\n\n{}",
                        o.reason,
                        lines.join("\n"),
                        common::tail_str(&o.finished, 8_000)
                    )));
                }
                let n = if o.broken {
                    crate::clients::sandbox::NoResults::record(run_id, &o.reason)
                } else {
                    0
                };
                self.record_no_result(&o.reason, n, &steps);
                note(LogOutcome::soft_fail("the sandbox gave no result"));
                let stop = if n >= crate::clients::sandbox::MAX_NO_RESULT {
                    format!(
                        " That is {n} builds without a result in this run, so no more are \
                         started."
                    )
                } else {
                    String::new()
                };
                Ok(json!(format!(
                    "The sandbox couldn't verify this time: {}{stop} Proceed carefully; CI \
                     still runs.",
                    o.output
                )))
            }
            Err(e) => {
                let reason = format!("the sandbox could not be driven ({e})");
                self.record_no_result(&reason, 0, &steps);
                note(LogOutcome::soft_fail("sandbox error"));
                Ok(json!(format!(
                    "Sandbox error: {e}. Proceed carefully; CI still runs."
                )))
            }
        }
    }

    /// Keeps a check run's steps on the run with the tree they ran on, and
    /// says which red ones were red the same way on the code before a fix
    /// (`common::whose_failure`).
    async fn remember(&self, run_id: &str, record: &super::proof::SandboxRecord) -> Known {
        let tree = self
            .github
            .get_tree_sha(&self.owner, &self.repo, &self.branch)
            .await
            .unwrap_or_default();
        let runs: Vec<_> = record.steps.iter().map(|s| s.run.clone()).collect();
        let seen =
            super::held_fix::record_steps(self.state, &self.team_id, run_id, &tree, false, &runs)
                .await;
        if record.holding().is_empty() {
            return Known::default();
        }
        let held = super::held_fix::load(self.state, &self.team_id, run_id).await;
        known_before(record, &seen, &held)
    }

    /// The red steps of a CI fix compared with the code before it: what the
    /// run already has from that tree, else those steps run there once. A
    /// step too short for that build leaves it owed (`compare_owed`).
    async fn compare_with_before(
        &self,
        record: &mut super::proof::SandboxRecord,
        held: &super::held_fix::HeldFix,
    ) {
        record.compare_owed = false;
        let (Some(sandbox), Some(run_id), Some(pr_branch)) = (
            &self.sandbox,
            &self.run_id,
            common::run_round::pr_branch_of(&self.branch),
        ) else {
            return;
        };
        if record.holding().is_empty() {
            return;
        }
        let Ok(tree) = self
            .github
            .get_tree_sha(&self.owner, &self.repo, pr_branch)
            .await
        else {
            return;
        };
        let seen = super::held_fix::seen(self.state, &self.team_id, run_id).await;
        let red = super::push_checks::compare(record, &seen, &tree, held);
        if red.is_empty() {
            return;
        }
        // Only when the comparison could change the answer: every step that
        // holds the fix is one still to compare.
        if red.len() < record.holding().len() {
            return;
        }
        if !sandbox.has_time(self.deadline) {
            record.compare_owed = true;
            return;
        }
        let steps = super::push_checks::compare_steps(record, &red);
        match self.run_on(sandbox, run_id, pr_branch, &steps).await {
            // The step was too short for it: the next one compares.
            Ok(None) => record.compare_owed = true,
            Ok(Some(runs)) => {
                let seen = super::held_fix::record_steps(
                    self.state,
                    &self.team_id,
                    run_id,
                    &tree,
                    true,
                    &runs,
                )
                .await;
                super::push_checks::compare(record, &seen, &tree, held);
            }
            Err(e) => {
                warn!(run_id, error = %e, "Could not run the red checks on the code before the fix");
            }
        }
    }

    /// `steps` run on `git_ref`, each that reported a result. `None` when
    /// the step was too short for them.
    async fn run_on(
        &self,
        sandbox: &crate::clients::sandbox::SandboxClient<'_>,
        run_id: &str,
        git_ref: &str,
        steps: &[super::checks::Step],
    ) -> Result<Option<Vec<common::whose_failure::StepRun>>, Box<dyn std::error::Error + Send + Sync>>
    {
        let head = self
            .github
            .get_ref(&self.owner, &self.repo, git_ref)
            .await?;
        let source = sandbox
            .ensure_source(run_id, &head, || {
                self.github.download_tarball(&self.owner, &self.repo, &head)
            })
            .await?;
        let o = sandbox
            .run_checks(
                &source,
                &super::checks::script(steps),
                self.node_version.as_deref(),
                self.terraform_version.as_deref(),
                crate::clients::sandbox::step_deadline(self.deadline),
            )
            .await?;
        if o.short_of_time() {
            return Ok(None);
        }
        if !o.ran {
            return Err(o.reason.into());
        }
        let judged = super::check_plan::judge(&Default::default(), steps, &[], &o.output);
        Ok(Some(
            super::check_plan::step_runs(steps, &judged, &o.output)
                .into_iter()
                .map(|s| s.run)
                .collect(),
        ))
    }

    /// Records that the sandbox gave no result and why (`n` builds in a row
    /// when counted), as the run's check results: each step with no result,
    /// then the reason, which the proof check and the PR name.
    fn record_no_result(&self, reason: &str, n: u32, steps: &[super::checks::Step]) {
        let reason = if n > 1 {
            format!("{reason}, {n} builds in a row")
        } else {
            reason.to_string()
        };
        let mut lines: Vec<String> = steps
            .iter()
            .map(|s| super::checks::result_line(s, None))
            .collect();
        lines.push(format!("- sandbox: no result, {reason}"));
        *self.check_results.lock().unwrap() = lines;
        let mut record = self.sandbox_record.lock().unwrap();
        *record = super::proof::SandboxRecord {
            failure: Some(reason),
            browser: std::mem::take(&mut record.browser),
            ..Default::default()
        };
    }

    /// Regenerate the repo's generated files in the sandbox and COMMIT the
    /// changed files back to the branch. Content is committed worker-side (never
    /// loaded into the agent's context — like restore_file). Ok(...) even on
    /// failure; the agent reads the summary and iterates.
    async fn run_codegen_impl(
        &self,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        // Lockfiles first: a generator's install after them reads a
        // lockfile that matches the manifests (a frozen install on a stale
        // one fails before any generator runs).
        let locks = self.regenerate_lockfiles().await?;
        if self.codegen_cmd.is_none() {
            return Ok(json!(locks.unwrap_or_else(|| {
                "Nothing to regenerate: this branch changes no manifest a lockfile reads, and \
                 the repository has no other generator."
                    .to_string()
            })));
        }
        let generated = self.run_generators().await?;
        Ok(match locks {
            Some(l) => json!(format!("{l}\n\n{}", generated.as_str().unwrap_or_default())),
            None => generated,
        })
    }

    /// Writes every lockfile this branch's changes call for with its own
    /// package manager, in the sandbox, and commits them
    /// (`generators::run_lock_repair`). `None` when there is nothing to
    /// write or no sandbox; otherwise what it came to, for the coder.
    async fn regenerate_lockfiles(
        &self,
    ) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
        use std::sync::atomic::Ordering;
        let (Some(sandbox), Some(run_id)) = (&self.sandbox, &self.run_id) else {
            return Ok(None);
        };
        let Some((tools, cmd)) = super::generators::plan_lock_repair(
            self.github,
            &self.owner,
            &self.repo,
            &self.base_branch,
            &self.branch,
        )
        .await
        else {
            return Ok(None);
        };
        if let Some(gate) = &self.policy {
            match gate
                .check_command(&cmd, "Regenerate the lockfiles with their package managers")
                .await
            {
                common::agent_policy::Outcome::Run { .. } => {}
                common::agent_policy::Outcome::Stop(stop) => {
                    crate::agent::policy::record_stop(&stop);
                    return Err(Box::new(common::agent_policy::AgentStopped(stop)));
                }
                common::agent_policy::Outcome::Refused { message, .. }
                | common::agent_policy::Outcome::Pending { message, .. } => {
                    return Ok(Some(format!(
                        "Lockfiles were not regenerated: {message}. Leave them as they are; \
                         never write one by hand."
                    )));
                }
            }
        }
        // One regeneration per state of the branch: a lockfile written for
        // this head is not written again until a manifest changes.
        let head = self
            .github
            .get_ref(&self.owner, &self.repo, &self.branch)
            .await
            .unwrap_or_default();
        if lockfiles_current(self.locks_written_at.lock().unwrap().as_deref(), &head) {
            return Ok(Some(
                "Lockfiles: already regenerated for the manifests as they are now; nothing \
                 changed since. Call run_checks."
                    .to_string(),
            ));
        }
        let attempt = self.check_budget.fetch_add(1, Ordering::SeqCst);
        if attempt >= MAX_CHECKS_PER_RUN {
            return Ok(Some(format!(
                "Lockfiles were not regenerated: the sandbox budget ({MAX_CHECKS_PER_RUN}) is \
                 used for this pass. CoderHelm regenerates them after this pass; never write \
                 one by hand."
            )));
        }
        let message =
            self.commit_message("chore: regenerate lockfiles with their package managers");
        let repair = super::generators::run_lock_repair(
            &super::generators::LockJob {
                github: self.github,
                owner: &self.owner,
                repo: &self.repo,
                branch: &self.branch,
                run_id,
                sandbox,
                node: self.node_version.as_deref(),
                deadline: self.deadline,
                build_no: 800 + attempt,
                message: &message,
            },
            &tools,
            &cmd,
        )
        .await;
        if repair.not_run.is_none() && repair.failed.is_empty() {
            // The head the lockfiles now match: the commit that wrote them,
            // or the one they already matched.
            let now = if repair.written.is_empty() {
                head.clone()
            } else {
                self.github
                    .get_ref(&self.owner, &self.repo, &self.branch)
                    .await
                    .unwrap_or_default()
            };
            *self.locks_written_at.lock().unwrap() = Some(now).filter(|h| !h.is_empty());
        }
        for p in &repair.written {
            self.mark_written(p.clone());
            self.file_cache
                .remove(&format!("{}:{}", self.branch, p))
                .await;
            self.scope_guard.allow(p);
        }
        note(if repair.failed.is_empty() && repair.not_run.is_none() {
            LogOutcome::ok(format!("{} lockfile(s) regenerated", repair.written.len()))
        } else {
            LogOutcome::soft_fail("a lockfile could not be regenerated")
        });
        let advice = if repair.failed.is_empty() {
            ""
        } else {
            " For a lockfile its manager couldn't write, read the error: it names the version \
             or range the manifest asks for that can't be resolved. Fix the manifest and call \
             run_codegen again."
        };
        Ok(Some(format!(
            "Lockfiles: {}.{advice} Never write a lockfile by hand.",
            repair.note()
        )))
    }

    /// Runs the formatter CI checks with on the files the branch changes and
    /// commits what it wrote (`format_fix`). `None` when CI checks none of
    /// them, or there is no sandbox.
    async fn format_changes(
        &self,
    ) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
        use std::sync::atomic::Ordering;
        let (Some(sandbox), Some(run_id)) = (&self.sandbox, &self.run_id) else {
            return Ok(None);
        };
        let Some(plan) = super::format_fix::plan_on(
            self.github,
            (&self.owner, &self.repo),
            &self.base_branch,
            &self.branch,
            &self.ci_commands,
        )
        .await
        else {
            return Ok(None);
        };
        if let Some(gate) = &self.policy {
            match gate
                .check_command(
                    &plan.cmd,
                    "Format the changed files with the repository's formatter",
                )
                .await
            {
                common::agent_policy::Outcome::Run { .. } => {}
                common::agent_policy::Outcome::Stop(stop) => {
                    crate::agent::policy::record_stop(&stop);
                    return Err(Box::new(common::agent_policy::AgentStopped(stop)));
                }
                _ => return Ok(None),
            }
        }
        let attempt = self.check_budget.fetch_add(1, Ordering::SeqCst);
        if attempt >= MAX_CHECKS_PER_RUN {
            return Ok(None);
        }
        let message =
            self.commit_message("style: format the changed files with the repository's formatter");
        let done = super::format_fix::run(
            &super::generators::LockJob {
                github: self.github,
                owner: &self.owner,
                repo: &self.repo,
                branch: &self.branch,
                run_id,
                sandbox,
                node: self.node_version.as_deref(),
                deadline: self.deadline,
                build_no: 850 + attempt,
                message: &message,
            },
            &plan,
        )
        .await;
        for p in &done.written {
            self.mark_written(p.clone());
            self.file_cache
                .remove(&format!("{}:{}", self.branch, p))
                .await;
            self.scope_guard.allow(p);
        }
        Ok(Some(format!(
            "Formatting: CoderHelm {}. {}",
            done.note(),
            if done.written.is_empty() {
                "Fix what its step below names."
            } else {
                "Read those files again before you edit them, and never format by hand. The \
                 format step below ran before this."
            }
        )))
    }

    /// The repository's own generators (see [`Self::run_codegen_impl`]).
    async fn run_generators(
        &self,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        use std::sync::atomic::Ordering;
        let (Some(sandbox), Some(cmd), Some(run_id)) =
            (&self.sandbox, &self.codegen_cmd, &self.run_id)
        else {
            note(LogOutcome::soft_fail(
                "not run: no codegen for this repository",
            ));
            return Ok(json!("Codegen isn't available for this repo."));
        };
        if let Some(gate) = &self.policy {
            match gate.check_command(cmd, "Regenerate generated files").await {
                common::agent_policy::Outcome::Run { .. } => {}
                common::agent_policy::Outcome::Stop(stop) => {
                    crate::agent::policy::record_stop(&stop);
                    return Err(Box::new(common::agent_policy::AgentStopped(stop)));
                }
                common::agent_policy::Outcome::Refused { message, .. }
                | common::agent_policy::Outcome::Pending { message, .. } => {
                    note(LogOutcome::refused(
                        "not run: the agent policy did not allow it",
                    ));
                    return Ok(json!(format!("Codegen didn't run: {message}")));
                }
            }
        }
        let attempt = self.check_budget.fetch_add(1, Ordering::SeqCst);
        if attempt >= MAX_CHECKS_PER_RUN {
            note(LogOutcome::soft_fail(
                "not run: the run's sandbox budget is used",
            ));
            return Ok(json!(format!(
                "Sandbox budget ({MAX_CHECKS_PER_RUN}) reached for this run."
            )));
        }
        if !sandbox.has_time(self.deadline) {
            note(LogOutcome::soft_fail(
                "not run yet: owed to the next step, which has its full time",
            ));
            self.owe("run_codegen");
            return Ok(json!(
                "This step has too little time left to run codegen. It is owed, not dropped: \
                 this round continues in a fresh step with its full time and runs it first. Save \
                 what you changed and stop now."
            ));
        }
        let source = match self.sandbox_source(sandbox, run_id).await {
            Ok(k) => k,
            Err(e) => {
                note(LogOutcome::soft_fail(
                    "not run: could not snapshot the branch",
                ));
                return Ok(json!(format!(
                    "Could not snapshot the branch for codegen: {e}."
                )));
            }
        };
        match sandbox
            .run_codegen(
                run_id,
                attempt,
                &source,
                cmd,
                self.node_version.as_deref(),
                &self.codegen_env,
                self.deadline,
            )
            .await
        {
            Ok(o) if !o.passed && blocked_codegen(cmd, &o.output).is_some() => {
                let f = blocked_codegen(cmd, &o.output).unwrap_or_default();
                crate::clients::sandbox::EgressBlocks::record(run_id, &f);
                note(LogOutcome::soft_fail(
                    "failed: the sandbox network blocked it",
                ));
                Ok(json!(format!(
                    "Codegen FAILED because {} This is the sandbox's network, not your change: \
                     don't edit code to work around it and don't hand-write the generated \
                     files. Finish the change; the run reports the blocked host.",
                    f.error
                )))
            }
            Ok(o) if o.ran && o.passed => {
                crate::clients::sandbox::EgressBlocks::clear(run_id);
                // Files it changed that couldn't come back are named, never
                // left out of the result.
                let dropped = if o.dropped.is_empty() {
                    String::new()
                } else {
                    format!(
                        " NOT committed ({}): {}. Don't write these files by hand; the run \
                         reports it.",
                        "the sandbox couldn't hand them back",
                        o.dropped.join("; ")
                    )
                };
                if o.changed.is_empty() && !dropped.is_empty() {
                    note(LogOutcome::soft_fail(format!(
                        "{} file(s) not committed",
                        o.dropped.len()
                    )));
                    return Ok(json!(format!("Codegen ran.{dropped}")));
                }
                if o.changed.is_empty() {
                    note(LogOutcome::ok("no files changed"));
                    return Ok(json!(format!(
                        "Codegen ran cleanly but changed no files (nothing to regenerate). \
                         Commands: {cmd}"
                    )));
                }
                // Commit the regenerated files directly (worker-side, bypassing
                // the anti-stub write guard — these are legitimate codegen output
                // whose content never enters the agent's context).
                let ops: Vec<FileOp> = o
                    .changed
                    .iter()
                    .map(|(p, c)| FileOp::Write {
                        path: p.clone(),
                        content: c.clone(),
                    })
                    .collect();
                let paths: Vec<String> = o.changed.iter().map(|(p, _)| p.clone()).collect();
                // A new file the build left executable is committed executable.
                let sources = crate::clients::git_mode::archive_sources(&o.executable);
                match self
                    .github
                    .batch_write_from(
                        &self.owner,
                        &self.repo,
                        &self.branch,
                        &self.commit_message("chore: regenerate generated files (codegen)"),
                        &ops,
                        &sources,
                    )
                    .await
                {
                    Ok(_) => {
                        for p in &paths {
                            self.mark_written(p.clone());
                            self.file_cache
                                .remove(&format!("{}:{}", self.branch, p))
                                .await;
                            // Regenerated files are now part of the PR — let the
                            // agent touch them without scope rejections.
                            self.scope_guard.allow(p);
                        }
                        note(if o.dropped.is_empty() {
                            LogOutcome::ok(format!("{} file(s) regenerated", paths.len()))
                        } else {
                            LogOutcome::soft_fail(format!(
                                "{} file(s) regenerated, {} not committed",
                                paths.len(),
                                o.dropped.len()
                            ))
                        });
                        Ok(json!(format!(
                            "Regenerated and committed {} file(s): {}.{dropped} Now call \
                             run_checks to confirm the type errors are resolved.",
                            paths.len(),
                            paths.join(", ")
                        )))
                    }
                    Err(e) => {
                        note(LogOutcome::soft_fail("regenerated, but the commit failed"));
                        Ok(json!(format!(
                            "Codegen produced {} file(s) but committing them failed: {e}",
                            paths.len()
                        )))
                    }
                }
            }
            Ok(o) if o.ran => {
                note(LogOutcome::soft_fail("codegen failed"));
                Ok(json!(format!(
                    "Codegen FAILED (non-zero exit). Commands: {cmd}\n\n--- output (tail) ---\n{}",
                    o.output
                )))
            }
            Ok(o) => {
                note(LogOutcome::soft_fail("codegen could not run"));
                Ok(json!(format!(
                    "Codegen couldn't run ({}). Proceed carefully.",
                    o.output
                )))
            }
            Err(e) => {
                note(LogOutcome::soft_fail("codegen error"));
                Ok(json!(format!("Codegen error: {e}.")))
            }
        }
    }
}

/// What the agent reads first when a failing check couldn't connect to a
/// host the sandbox's network allowlist refused: the network, not the code.
fn blocked_check_note(passed: bool, output: &str) -> Option<String> {
    use common::stop_rules::tooling;
    let hosts = tooling::blocked_hosts(output);
    let err = tooling::network_error(output);
    if passed || hosts.is_empty() || err.is_none() {
        return None;
    }
    Some(format!(
        "NETWORK BLOCKED: {} A failure from that connection is not a failure of your change: \
         don't change code to work around it.",
        tooling::blocked_message("A check", &hosts, err.as_deref())
    ))
}

/// A failed codegen build that couldn't reach a host the sandbox's network
/// allowlist refused.
fn blocked_codegen(cmd: &str, output: &str) -> Option<common::stop_rules::tooling::ToolingFailure> {
    common::stop_rules::tooling::egress_failure("the generator", cmd, output)
}

// ─── Combined tool executor (write + MCP) ───────────────────

struct CombinedWriteToolExecutor<'a> {
    write_executor: WriteToolExecutor<'a>,
    mcp_plugins: &'a [mcp::McpPlugin],
    lambda: &'a aws_sdk_lambda::Client,
    mcp_proxy_function_name: &'a str,
    /// Repository history (commits, blame, pull requests, releases, deploys).
    history: Option<&'a super::github_history::GithubHistory>,
    /// Monitoring, docs and pipeline connections (New Relic, Confluence,
    /// CloudWatch metrics, Airflow) and the AWS identity check.
    ops: Option<&'a super::ops_tools::OpsTools>,
    /// The team's connected live systems, read-only.
    live: Option<&'a super::live_sources::LiveSources>,
    /// `check_url` on the team's own public pages.
    web: Option<&'a super::web_check::WebCheck>,
    /// The team's written skills, read-only.
    skills: Option<&'a super::skills::TeamSkills>,
    /// Knowledge bases attached to the coder.
    knowledge: Option<&'a super::knowledge::KnowledgeTools>,
    state: &'a WorkerState,
    team_id: &'a str,
    /// The team's repositories, which a skill's script may be given a
    /// read-only token for.
    script_repos: Vec<String>,
    /// Skill scripts this pass ran.
    script_runs: std::sync::atomic::AtomicUsize,
    /// What a fix round asked of the pull request's description (`None`
    /// outside a fix round: there is no description to change yet).
    description: Option<super::feedback::DescriptionRequests>,
}

#[async_trait::async_trait]
impl<'a> ToolExecutor for CombinedWriteToolExecutor<'a> {
    async fn execute(
        &self,
        name: &str,
        input: &serde_json::Value,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        // Every call counts toward the exploration before the first write.
        self.write_executor.explore.counter.call();
        if name == "update_pr_description" {
            if let Some(d) = &self.description {
                return Ok(serde_json::json!(
                    d.ask(input["change"].as_str().unwrap_or(""))
                ));
            }
        }
        if name == "bash" {
            if let Some(out) = self.bash_with_tools(input).await? {
                return Ok(out);
            }
        }
        if let Some(k) = self.knowledge {
            if let Some(out) = k.handle(self.state, name, input).await {
                return Ok(serde_json::json!(out));
            }
        }
        if let Some(history) = self.history {
            if let Some(out) = history
                .handle(self.state, self.write_executor.github, name, input)
                .await
            {
                return Ok(serde_json::json!(out));
            }
        }
        // A round's step read the preview before it started: a page check
        // of the preview is answered with that read, never probed again.
        if let Some(said) = super::round_step::preview_refusal(name, input) {
            return Ok(serde_json::json!(said));
        }
        if let Some(web) = self.web {
            if let Some(out) = web
                .handle(self.state, self.write_executor.github, name, input)
                .await
            {
                // A probe's record is committed on the branch by the round
                // itself: the gate and the review read it from there.
                if name == super::web_check::PROBE_TOOL {
                    if let Some(record) = self.write_executor.live.saw_probe(input, &out) {
                        self.write_executor.commit_probe(&record).await;
                    }
                }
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
                            github: self.write_executor.github,
                            owner: &self.write_executor.owner,
                            repo: &self.write_executor.repo,
                            git_ref: &self.write_executor.branch,
                            http: &self.state.http,
                        }),
                    ),
                )
                .await
            {
                return Ok(serde_json::json!(out));
            }
        }
        if let Some(run_id) = self
            .write_executor
            .run_id
            .as_deref()
            .filter(|_| super::skill_run::is_tool(name))
        {
            let run = super::skill_run::SkillRun {
                outputs: super::skill_run::Outputs {
                    state: self.state,
                    team_id: self.team_id,
                    run_id,
                },
                github: self.write_executor.github,
                sandbox: self.write_executor.sandbox.as_ref(),
                skills: self.skills,
                team_repos: self.script_repos.clone(),
                deadline: self.write_executor.deadline,
                runs: &self.script_runs,
            };
            if let Some(out) = run.handle(name, input).await {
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

        // Fall through to write tools
        self.write_executor.execute(name, input).await
    }
}

impl CombinedWriteToolExecutor<'_> {
    /// A `bash` line that a page fetch (`curl`, `wget`) or a history read
    /// (`git log`, `git show <sha>`) is part of: each runs as its tool, the
    /// reads beside them as theirs. `None` for every other line, which the
    /// write executor's `bash` takes.
    async fn bash_with_tools(
        &self,
        input: &serde_json::Value,
    ) -> Result<Option<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        use common::coder_shell::Shell;
        let line = bash_line(input);
        let needs = |s: &Shell| matches!(s, Shell::Fetch(_) | Shell::History(_));
        let steps = match common::coder_shell::classify(line) {
            s if needs(&s) => vec![s],
            Shell::Steps(v) if v.iter().any(needs) => v,
            _ => return Ok(None),
        };
        let n = steps.len();
        let mut tools = Vec::new();
        let mut out = Vec::new();
        let mut last: Option<LogOutcome> = None;
        for st in steps {
            let (tool, text, outcome) = match st {
                Shell::Fetch(f) => self.fetch_step(&f).await?,
                Shell::History(h) => self.history_step(h).await?,
                other => {
                    let (tool, text) = self.write_executor.shell_step(other).await?;
                    (tool, text, None)
                }
            };
            if outcome.is_some() {
                last = outcome;
            }
            out.push((tool.clone(), text));
            tools.push(tool);
        }
        if n == 1 {
            let (tool, text) = out.pop().expect("one step");
            if let Some(o) = last {
                note(o);
            }
            return Ok(Some(json!(format!("(`{line}` ran as {tool})\n{text}"))));
        }
        note(LogOutcome::ok(format!(
            "{n} commands ran as {}",
            tools.join(", ")
        )));
        let body: Vec<String> = out
            .into_iter()
            .map(|(tool, text)| format!("## {tool}\n{text}"))
            .collect();
        Ok(Some(json!(format!(
            "(`{line}` ran as {n} tool calls, in order)\n{}",
            body.join("\n\n")
        ))))
    }

    /// A read-only `curl` or `wget` as a page fetch: asked of the gate as
    /// `check_url`, then sent with its safety checks.
    async fn fetch_step(
        &self,
        f: &common::coder_shell::Fetch,
    ) -> Result<(String, String, Option<LogOutcome>), Box<dyn std::error::Error + Send + Sync>>
    {
        let tool = super::web_check::TOOL.to_string();
        let Some(web) = self.web else {
            return Ok((
                tool,
                "Pages can't be fetched in this step. Rely on the repository's code and the \
                 ticket, and say in your summary which page wasn't read."
                    .into(),
                Some(LogOutcome::refused("not run: no page fetches in this step")),
            ));
        };
        if let Some(gate) = &self.write_executor.policy {
            let args = json!({ "urls": f.urls });
            match gate
                .check(common::agent_policy::Request {
                    tool: super::web_check::TOOL,
                    args: &args,
                    why: "",
                })
                .await
            {
                common::agent_policy::Outcome::Run { .. } => {}
                common::agent_policy::Outcome::Stop(stop) => {
                    crate::agent::policy::record_stop(&stop);
                    return Err(Box::new(common::agent_policy::AgentStopped(stop)));
                }
                common::agent_policy::Outcome::Refused { message, .. }
                | common::agent_policy::Outcome::Pending { message, .. } => {
                    return Ok((
                        tool,
                        message,
                        Some(LogOutcome::refused("the agent policy did not allow it")),
                    ));
                }
            }
        }
        let r = web.fetch(self.state, self.write_executor.github, f).await;
        let outcome = match r.outcome {
            "ok" => LogOutcome::ok(r.summary),
            "refused" => LogOutcome::refused(r.summary),
            _ => LogOutcome::soft_fail(r.summary),
        };
        Ok((tool, r.text, Some(outcome)))
    }

    /// `git log`, `git show <sha>`, `git blame` as `github_history`.
    async fn history_step(
        &self,
        input: serde_json::Value,
    ) -> Result<(String, String, Option<LogOutcome>), Box<dyn std::error::Error + Send + Sync>>
    {
        let tool = "github_history".to_string();
        let Some(history) = self.history else {
            return Ok((
                tool,
                "The repository's history can't be read in this step. get_diff shows this \
                 branch's change; read_file reads a file as it is on the branch."
                    .into(),
                Some(LogOutcome::refused(
                    "not run: no history reads in this step",
                )),
            ));
        };
        if let Some(gate) = &self.write_executor.policy {
            match gate
                .check(common::agent_policy::Request {
                    tool: "github_history",
                    args: &input,
                    why: "",
                })
                .await
            {
                common::agent_policy::Outcome::Run { .. } => {}
                common::agent_policy::Outcome::Stop(stop) => {
                    crate::agent::policy::record_stop(&stop);
                    return Err(Box::new(common::agent_policy::AgentStopped(stop)));
                }
                common::agent_policy::Outcome::Refused { message, .. }
                | common::agent_policy::Outcome::Pending { message, .. } => {
                    return Ok((
                        tool,
                        message,
                        Some(LogOutcome::refused("the agent policy did not allow it")),
                    ));
                }
            }
        }
        let text = history
            .handle(
                self.state,
                self.write_executor.github,
                "github_history",
                &input,
            )
            .await
            .unwrap_or_else(|| "github_history gave no answer.".into());
        Ok((tool, text, None))
    }
}

/// Extract file paths from backtick-quoted strings in plan tasks.
/// Matches patterns like `path/to/file.ext` that look like file paths.
fn extract_file_paths(tasks: &str) -> Vec<String> {
    let mut paths = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for cap in tasks.split('`').enumerate() {
        // Odd indices are inside backticks
        if cap.0 % 2 == 1 {
            let candidate = cap.1.trim();
            // Must contain a slash or dot-extension, and no spaces
            if !candidate.is_empty()
                && !candidate.contains(' ')
                && (candidate.contains('/') || candidate.contains('.'))
                && candidate.contains('.')
                && !candidate.starts_with('-')
                && !candidate.starts_with("http")
                && seen.insert(candidate.to_string())
            {
                paths.push(candidate.to_string());
            }
        }
    }
    paths
}

/// The run log's words for a refused lockfile write.
const LOCKFILE_REFUSED: &str = "refused: a lockfile is written by its package manager";

/// A coder's write to a lockfile is refused, always: the refusal names the
/// tool that regenerates it (`common::lockfile_sync::refusal`). `None` for
/// any other path. Deleting a lockfile and restoring one from a branch stay
/// allowed: neither writes content of the coder's own.
pub(crate) fn lockfile_write_refusal(path: &str) -> Option<String> {
    common::lockfile_sync::lock_manager(path).map(|_| common::lockfile_sync::refusal(path))
}

/// True if `content` is machine-generated output carrying a do-not-edit banner.
/// Hand-editing these is wasted work — the next codegen run overwrites it — and
/// was the #1 cause of an agent thrashing its ENTIRE turn budget restoring and
/// re-editing generated types (e.g. Sanity `sanity.types.ts`) instead of calling
/// run_codegen. High-precision: keyed on banners real codegen tools emit that
/// ordinary source never carries. Only the head is scanned (banner is always at
/// the top) and via `chars().take` so it's UTF-8-boundary-safe.
fn is_generated_file(content: &str) -> bool {
    let head: String = content
        .chars()
        .take(400)
        .collect::<String>()
        .to_ascii_lowercase();
    head.contains("do not edit")
        || head.contains("do-not-edit")
        || head.contains("@generated")
        || head.contains("code generated by") // Go convention
        || head.contains("automatically generated")
        || head.contains("auto-generated")
        || head.contains("generated by sanity") // Sanity TypeGen banner
}

/// Pure block decision for the generated-file guard (see `should_block_generated`).
/// Block only when the repo has codegen, the file looks generated, AND this path
/// hasn't already been rejected the max number of times. The last clause is the
/// deadlock-proofing: past the cap it returns false forever for that path.
fn gen_block_decision(has_codegen: bool, existing: &str, prior_rejects: u32) -> bool {
    has_codegen && prior_rejects < MAX_GEN_REJECTS && is_generated_file(existing)
}

/// The reject message steering the agent from a hand-edit of a generated file
/// to the run_codegen tool. Only surfaced when a codegen command exists for the
/// repo (else the agent has no other way to fix it and the edit is allowed).
fn generated_file_reject(path: &str) -> String {
    format!(
        "REJECTED editing {path}: this is a GENERATED file (it carries a \
         do-not-edit / @generated banner). Never hand-edit generated files — the \
         change gets overwritten and it burns your turn budget. Instead: edit the \
         SOURCE it is generated from (the schema/query/config), then call \
         `run_codegen` to regenerate it. If you already changed the source, just \
         call `run_codegen` now."
    )
}

/// The `edits` of an `edit_file` call, each as `{old_text, new_text}`.
///
/// Models send the same edits in several shapes, and refusing any of them
/// cost a step and often a second one (an incident run failed twice in a
/// row with "`edits` was a string that isn't a JSON array" before a third
/// call went through). Read as the edits they hold:
/// - an array of edits;
/// - a string holding that array, including one with raw line breaks or
///   tabs inside its strings (strict JSON rejects those, and code a model
///   pastes into a string is full of them), text after the array, or the
///   array encoded twice;
/// - one edit object instead of an array, or `old_text`/`new_text` on the
///   call itself with no `edits`;
/// - the keys `old_string`/`new_string` (Claude Code) and
///   `old_str`/`new_str` (Anthropic's editor) for `old_text`/`new_text`.
///
/// Anything else gets an answer that says exactly what was wrong ("Missing
/// edits array" read as if nothing was sent, and the model wrote the same
/// call again).
pub(crate) fn tool_edits(input: &serde_json::Value) -> Result<Vec<serde_json::Value>, String> {
    use serde_json::Value;
    let shape = "Send `edits` as a JSON array of {\"old_text\": ..., \"new_text\": ...} \
                 objects (an array, not a string holding one). For a large change, use \
                 write_file instead.";
    let fail = |what: String| Err(format!("edit_file not applied: {what}. {shape}"));
    let raw = match input.get("edits") {
        Some(v) => v.clone(),
        None if edit_pair(input).is_some() => Value::Array(vec![input.clone()]),
        None => return fail("the call has no `edits`".into()),
    };
    let list = match unwrap_edits(raw) {
        Ok(l) => l,
        Err(why) => return fail(why),
    };
    if list.is_empty() {
        return fail("`edits` was an empty array".into());
    }
    let mut out = Vec::with_capacity(list.len());
    for (i, e) in list.iter().enumerate() {
        match edit_pair(e) {
            Some((old, new)) => out.push(serde_json::json!({"old_text": old, "new_text": new})),
            None => {
                let sent = match e {
                    Value::Object(m) if m.is_empty() => "an empty object".to_string(),
                    Value::Object(m) => format!(
                        "an object with {}",
                        m.keys()
                            .map(|k| format!("`{k}`"))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                    Value::String(_) => "a string".to_string(),
                    other => format!("a {}", json_kind(other)),
                };
                return fail(format!(
                    "edit {} of {} is {sent}, not old_text and new_text",
                    i + 1,
                    list.len()
                ));
            }
        }
    }
    Ok(out)
}

fn json_kind(v: &serde_json::Value) -> &'static str {
    match v {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "true or false",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

/// `edits` as a list: an array as it is, one edit object as a list of one,
/// a string read as the JSON it holds (see [`lenient_json`]).
fn unwrap_edits(v: serde_json::Value) -> Result<Vec<serde_json::Value>, String> {
    use serde_json::Value;
    let mut v = v;
    // A string may hold the array, or (encoded twice) a string holding it.
    for _ in 0..2 {
        let Value::String(text) = &v else { break };
        let t = text.trim();
        if t.is_empty() {
            return Err("`edits` was an empty string".into());
        }
        v = lenient_json(t).map_err(|e| format!("`edits` was a string that isn't JSON ({e})"))?;
    }
    match v {
        Value::Array(a) => Ok(a),
        Value::Object(ref m) if m.contains_key("edits") => unwrap_edits(m["edits"].clone()),
        Value::Object(_) if edit_pair(&v).is_some() => Ok(vec![v]),
        Value::String(_) => Err("`edits` was a string that holds only another string".into()),
        other => Err(format!("`edits` was a {}, not an array", json_kind(&other))),
    }
}

/// The JSON value at the start of `text`, read leniently: raw line breaks,
/// carriage returns and tabs inside strings are taken as their escapes, a
/// code fence around it is dropped, and anything after the value is
/// ignored. The error says where the text stopped being JSON.
fn lenient_json(text: &str) -> Result<serde_json::Value, String> {
    let t = text.trim();
    let t = t
        .strip_prefix("```json")
        .or_else(|| t.strip_prefix("```"))
        .map(|r| r.trim_end().trim_end_matches("```").trim())
        .unwrap_or(t);
    let first = |s: &str| -> Result<serde_json::Value, serde_json::Error> {
        let mut it = serde_json::Deserializer::from_str(s).into_iter::<serde_json::Value>();
        match it.next() {
            Some(r) => r,
            None => serde_json::from_str(s),
        }
    };
    match first(t) {
        Ok(v) => Ok(v),
        Err(e) => {
            // Escape control characters inside strings, then try again.
            let mut fixed = String::with_capacity(t.len() + 16);
            let (mut in_str, mut esc) = (false, false);
            for c in t.chars() {
                if in_str {
                    if esc {
                        esc = false;
                    } else if c == '\\' {
                        esc = true;
                    } else if c == '"' {
                        in_str = false;
                    } else if c == '\n' {
                        fixed.push_str("\\n");
                        continue;
                    } else if c == '\r' {
                        fixed.push_str("\\r");
                        continue;
                    } else if c == '\t' {
                        fixed.push_str("\\t");
                        continue;
                    }
                } else if c == '"' {
                    in_str = true;
                }
                fixed.push(c);
            }
            first(&fixed).map_err(|_| format!("line {}, column {}: {}", e.line(), e.column(), e))
        }
    }
}

/// One edit's search and replace text, under any of the names models use.
fn edit_pair(e: &serde_json::Value) -> Option<(String, String)> {
    let get = |keys: &[&str]| keys.iter().find_map(|k| e.get(*k).and_then(|v| v.as_str()));
    let old = get(&["old_text", "old_string", "old_str", "oldText", "search"])?;
    let new = get(&["new_text", "new_string", "new_str", "newText", "replace"])?;
    Some((old.to_string(), new.to_string()))
}

#[cfg(test)]
mod tool_edits_tests {
    use super::{apply_text_edits, tool_edits};
    use serde_json::json;

    /// A model sent `edits` as a JSON string. The call failed "Missing edits
    /// array" (16 times in nine days on one install) and the turn was lost.
    #[test]
    fn edits_sent_as_a_json_string_are_applied() {
        let input = json!({
            "path": "src/a.ts",
            "message": "m",
            "edits": "[{\"old_text\": \"one\", \"new_text\": \"two\"}]",
        });
        let edits = tool_edits(&input).unwrap();
        assert_eq!(apply_text_edits("one\n", &edits).unwrap(), "two\n");
        let as_array = json!({"edits": [{"old_text": "one", "new_text": "two"}]});
        assert_eq!(tool_edits(&as_array).unwrap().len(), 1);
    }

    #[test]
    fn a_broken_edits_string_says_what_to_send() {
        let garbled = json!({"edits": "[{\"old_text\">/** a */\", \"new_text\": \"b\"}]"});
        let e = tool_edits(&garbled).unwrap_err();
        assert!(
            e.contains("a string that isn't JSON (line 1, column"),
            "{e}"
        );
        assert!(e.contains("array of"), "{e}");
        let none = tool_edits(&json!({"path": "a"})).unwrap_err();
        assert!(none.contains("no `edits`"), "{none}");
        assert!(tool_edits(&json!({"edits": 3}))
            .unwrap_err()
            .contains("a number, not an array"));
        assert!(tool_edits(&json!({"edits": []}))
            .unwrap_err()
            .contains("empty array"));
        let wrong_keys = tool_edits(&json!({"edits": [{"from": "a", "to": "b"}]})).unwrap_err();
        assert!(
            wrong_keys.contains("edit 1 of 1 is an object with `from`, `to`"),
            "{wrong_keys}"
        );
    }

    /// The shapes models send the same edits in all apply.
    #[test]
    fn every_shape_of_the_same_edit_applies() {
        let file = "const a = 1;\nconst b = 2;\n";
        let want = "const a = 1;\nconst b = 3;\n";
        let shapes = [
            // A string holding the array with a raw line break inside a
            // string: strict JSON refuses it (the incident's two failures).
            json!({"edits": "[{\"old_text\": \"const a = 1;\nconst b = 2;\", \"new_text\": \"const a = 1;\nconst b = 3;\"}]"}),
            // Text after the array, and a code fence around it.
            json!({"edits": "[{\"old_text\": \"b = 2\", \"new_text\": \"b = 3\"}]\nThat is the edit."}),
            json!({"edits": "```json\n[{\"old_text\": \"b = 2\", \"new_text\": \"b = 3\"}]\n```"}),
            // Encoded twice.
            json!({"edits": serde_json::to_string(&serde_json::to_string(&json!([{"old_text": "b = 2", "new_text": "b = 3"}])).unwrap()).unwrap()}),
            // One object instead of an array, as a value and as a string.
            json!({"edits": {"old_text": "b = 2", "new_text": "b = 3"}}),
            json!({"edits": "{\"old_str\": \"b = 2\", \"new_str\": \"b = 3\"}"}),
            // Other tools' key names.
            json!({"edits": [{"old_string": "b = 2", "new_string": "b = 3"}]}),
            json!({"edits": [{"old_str": "b = 2", "new_str": "b = 3"}]}),
            // The pair on the call itself.
            json!({"path": "a.ts", "old_string": "b = 2", "new_string": "b = 3"}),
        ];
        for input in shapes {
            let edits = tool_edits(&input).unwrap_or_else(|e| panic!("{input}: {e}"));
            assert_eq!(apply_text_edits(file, &edits).unwrap(), want, "{input}");
        }
    }
}

/// Apply a sequence of `old_text` → `new_text` search/replace edits to
/// `content`, atomically. Each `old_text` must match EXACTLY once (unique
/// anchor); if ANY edit fails to match uniquely, nothing is applied and the
/// collected errors are returned so the caller can surface them. Shared by the
/// implement and feedback passes so review-response edits get the same proven
/// surgical-edit path (its absence in the feedback pass is what left large-file
/// review fixes unfixable). Pure + unit-tested.
pub(crate) fn apply_text_edits(
    content: &str,
    edits: &[serde_json::Value],
) -> Result<String, Vec<String>> {
    let mut out = content.to_string();
    let mut applied = 0usize;
    let mut errors = Vec::new();
    for edit in edits {
        let old_text = edit.get("old_text").and_then(|v| v.as_str()).unwrap_or("");
        let new_text = edit.get("new_text").and_then(|v| v.as_str()).unwrap_or("");
        if old_text.is_empty() {
            errors.push("Empty old_text in edit".to_string());
            continue;
        }
        // Earlier edits in the same call change the text later edits must match,
        // so match against the running `out`, not the original.
        let count = out.matches(old_text).count();
        if count == 0 {
            errors.push(format!(
                "old_text not found: {}…",
                common::truncate_str(old_text, 60)
            ));
        } else if count > 1 {
            errors.push(format!(
                "old_text matched {count} times (must be unique): {}…",
                common::truncate_str(old_text, 60)
            ));
        } else {
            out = out.replacen(old_text, new_text, 1);
            applied += 1;
        }
    }
    if !errors.is_empty() {
        return Err(errors);
    }
    if applied == 0 {
        return Err(vec!["No edits provided".to_string()]);
    }
    Ok(out)
}

#[cfg(test)]
mod apply_text_edits_tests {
    use super::apply_text_edits;
    use serde_json::json;

    fn e(o: &str, n: &str) -> serde_json::Value {
        json!({"old_text": o, "new_text": n})
    }

    #[test]
    fn applies_unique_edit() {
        let out = apply_text_edits("a\nB\nc", &[e("B", "X")]).unwrap();
        assert_eq!(out, "a\nX\nc");
    }

    #[test]
    fn sequential_edits_are_atomic_and_ordered() {
        // second edit matches text produced by the first
        let out = apply_text_edits("one two", &[e("one", "1"), e("1 two", "done")]).unwrap();
        assert_eq!(out, "done");
    }

    #[test]
    fn rejects_all_when_one_anchor_is_ambiguous() {
        // "x" appears twice -> whole call fails, nothing applied
        let err = apply_text_edits("x y x", &[e("y", "Y"), e("x", "Z")]).unwrap_err();
        assert!(err.iter().any(|m| m.contains("matched 2 times")));
    }

    #[test]
    fn rejects_when_anchor_missing() {
        let err = apply_text_edits("abc", &[e("zzz", "q")]).unwrap_err();
        assert!(err.iter().any(|m| m.contains("not found")));
    }

    #[test]
    fn empty_edits_is_an_error_not_a_silent_noop() {
        assert!(apply_text_edits("abc", &[]).is_err());
    }

    #[test]
    fn surgical_edit_on_a_large_file_body() {
        // one unique line changed inside a big file
        let big = (0..2000)
            .map(|i| format!("line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let target = big.replace("line 924", "line 924 // marker");
        let out = apply_text_edits(&target, &[e("line 924 // marker", "FIXED")]).unwrap();
        assert!(out.contains("\nFIXED\n") && !out.contains("marker"));
    }
}

/// Deletion guardrail: rejects edits that gut the file. Bracket/syntax
/// validation moved to `syntax_check::validate_change`, which is
/// string/comment-aware and catches single-delimiter breaks the old raw
/// character count (threshold ±2) waved through.
pub(crate) fn validate_edit_safety(original: &str, edited: &str, path: &str) -> Option<String> {
    let code_ext = [
        ".ts", ".tsx", ".js", ".jsx", ".java", ".kt", ".rs", ".go", ".c", ".cpp", ".cs", ".swift",
        ".dart", ".rb", ".py",
    ];
    if !code_ext.iter().any(|ext| path.ends_with(ext)) {
        return None;
    }

    // Net deletion guard: if edit removes more than 40% of lines, reject
    let orig_lines = original.lines().count();
    let edit_lines = edited.lines().count();
    if orig_lines > 20 && edit_lines < orig_lines * 60 / 100 {
        return Some(format!(
            "edit would delete {:.0}% of the file ({orig_lines} to {edit_lines} lines) — \
             use smaller, targeted edits instead",
            (1.0 - edit_lines as f64 / orig_lines as f64) * 100.0
        ));
    }

    None
}

#[cfg(test)]
mod generated_guard_tests {
    use super::{gen_block_decision, is_generated_file, MAX_GEN_REJECTS};

    #[test]
    fn escape_hatch_opens_after_cap() {
        let gen = "// @generated do not edit\nexport type X = 1;\n";
        // Blocks up to the cap...
        for prior in 0..MAX_GEN_REJECTS {
            assert!(
                gen_block_decision(true, gen, prior),
                "should block at prior={prior}"
            );
        }
        // ...then opens PERMANENTLY (deadlock-proof), no matter how high.
        assert!(!gen_block_decision(true, gen, MAX_GEN_REJECTS));
        assert!(!gen_block_decision(true, gen, MAX_GEN_REJECTS + 50));
    }

    #[test]
    fn never_blocks_without_codegen_or_on_plain_source() {
        // No codegen command in the repo → never block (agent has no alternative).
        assert!(!gen_block_decision(false, "// @generated\n", 0));
        // Plain source → never block regardless of codegen availability.
        assert!(!gen_block_decision(true, "export const x = 1;\n", 0));
    }

    #[test]
    fn detects_sanity_typegen_banner() {
        let sanity = "/**\n * This file has been generated by Sanity TypeGen.\n \
                      * Command: `sanity typegen generate`\n * ⚠️ DO NOT EDIT THIS FILE\n */\n\
                      export type Foo = { _type: 'foo' };\n";
        assert!(is_generated_file(sanity));
    }

    #[test]
    fn detects_common_banners() {
        assert!(is_generated_file("// @generated by protoc\npackage x;"));
        assert!(is_generated_file(
            "// Code generated by mockgen. DO NOT EDIT.\n"
        ));
        assert!(is_generated_file(
            "/* eslint-disable */\n/* This file is automatically generated. */\n"
        ));
        assert!(is_generated_file("# Auto-generated. Do not edit.\n"));
    }

    #[test]
    fn allows_normal_source() {
        // Ordinary source that merely talks about generation must NOT trip it.
        let src = "import { generate } from './gen';\n\
                   // helper that will generate the report\n\
                   export function generateReport() { return 42; }\n";
        assert!(!is_generated_file(src));
        assert!(!is_generated_file(
            "export const config = { editable: true };\n"
        ));
        assert!(!is_generated_file(""));
    }

    #[test]
    fn utf8_boundary_safe() {
        // Multibyte chars around the scan window must not panic.
        let s = format!("// {}\nexport const x = 1;\n", "🎨".repeat(300));
        let _ = is_generated_file(&s); // just must not panic
    }
}

#[cfg(test)]
mod tool_equivalents_tests {
    use super::all_tools;

    /// The Skills page says a repository item asking for `Read` or `Edit`
    /// gets CoderHelm's own tool for it. Each one named must be real.
    #[test]
    fn every_equivalent_is_a_tool_the_coder_is_given() {
        let names: Vec<String> = all_tools().into_iter().map(|t| t.name).collect();
        for (claude, ours) in common::skills::TOOL_EQUIVALENTS {
            for t in *ours {
                assert!(
                    names.iter().any(|n| n == t),
                    "{claude} maps to {t}, which the coder doesn't have"
                );
            }
        }
    }
}

#[cfg(test)]
mod write_tool_tests {
    use super::*;

    #[test]
    fn write_file_schema_does_not_ask_the_model_for_a_sha() {
        let tools = all_tools();
        let w = tools.iter().find(|t| t.name == "write_file").unwrap();
        assert!(w.input_schema["properties"].get("sha").is_none());
    }

    #[test]
    fn stale_write_refusals_are_recognised() {
        assert!(is_stale_write_error(
            "branch advanced upstream: 'a.ts' was changed by a commit this pass has not read."
        ));
        assert!(is_stale_write_error(
            "write_file conflict: 'a.ts' changed concurrently on 'b'."
        ));
        assert!(!is_stale_write_error("write_file failed: 500"));
    }

    #[test]
    fn write_paths_cover_single_and_batch_calls() {
        let single = serde_json::json!({"path": "a.ts", "content": "x"});
        assert_eq!(tool_write_paths(&single), vec!["a.ts".to_string()]);
        let batch = serde_json::json!({"files": [{"path": "a.ts"}, {"path": "b.ts"}]});
        assert_eq!(
            tool_write_paths(&batch),
            vec!["a.ts".to_string(), "b.ts".to_string()]
        );
    }
}

#[cfg(test)]
mod migration_registry_tests {
    use super::{migration_registries_for, unregistered_migrations};

    #[test]
    fn a_new_migration_its_index_doesnt_list_is_named() {
        let dir = "src/database/migrations";
        let changed = vec![
            format!("{dir}/1700000000000-AddFacilityKey.ts"),
            "src/app.ts".to_string(),
        ];
        assert_eq!(
            migration_registries_for(&changed),
            vec![
                format!("{dir}/index.ts"),
                format!("{dir}/index.js"),
                format!("{dir}/__init__.py")
            ]
        );
        let index = (
            format!("{dir}/index.ts"),
            "import { Init1600 } from './1600-Init';\nexport default [Init1600];".to_string(),
        );
        let missing = unregistered_migrations(&changed, std::slice::from_ref(&index));
        assert_eq!(missing.len(), 1);
        assert_eq!(missing[0].0, changed[0]);

        let registered = (
            index.0.clone(),
            format!(
                "{}\nimport {{ X }} from './1700000000000-AddFacilityKey';",
                index.1
            ),
        );
        assert!(unregistered_migrations(&changed, &[registered]).is_empty());
        // No registry in the directory (e.g. migrations found by glob): nothing to check.
        assert!(unregistered_migrations(&changed, &[]).is_empty());
    }
}

#[cfg(test)]
mod task_prompt_tests {
    use super::{coder_system, task_prompt, TaskPrompt, SCHEMA_CHANGE_RULES};
    use crate::passes::proof::{CODER_RULES, EVIDENCE_OUTPUT};

    fn prompt(simple: bool) -> String {
        task_prompt(&TaskPrompt {
            simple,
            number: 7,
            title: "Show the product's display name",
            design: "",
            continuation: "",
            openspec: "\n\n## Tasks\n- [ ] Read the display name in the sync mapper",
            files_hint: "",
            feedback: "",
            issue: "",
            commit: "Commit subject: `ABC-7: …`.",
        })
    }

    #[test]
    fn every_change_carries_the_proof_rules_and_ends_with_evidence() {
        // A change that touches no schema still gets the rules for proving
        // what it rests on, at both sizes.
        for simple in [true, false] {
            let p = prompt(simple);
            assert!(p.contains(CODER_RULES), "simple={simple}");
            assert!(p.contains(EVIDENCE_OUTPUT), "simple={simple}");
            assert!(p.contains("confirm it from the real thing first"));
            assert!(p.contains("diagnostics go to DEBUG"));
            assert!(p.contains("Read the display name in the sync mapper"));
        }
        assert!(!prompt(true).contains(SCHEMA_CHANGE_RULES));
        assert!(prompt(false).contains(SCHEMA_CHANGE_RULES));
        // The data rules reach every change, at both sizes.
        for simple in [true, false] {
            let p = prompt(simple);
            assert!(p.contains(crate::passes::feature::data_rules::CODER_RULES));
            assert!(p.contains("GREATEST(existing, new)"));
            assert!(p.contains("ONE warning per run"));
        }
    }

    #[test]
    fn every_change_is_told_the_commit_subject_with_the_real_key() {
        // A placeholder key (`ABC-0`) came from instructions that only
        // showed the pattern; the prompt names the run's real key.
        let hint = common::git_conventions::GitConventions::default()
            .commit_hint(&common::git_conventions::Tokens::new("ABC-7", "ABC-7", "x"));
        for simple in [true, false] {
            let p = task_prompt(&TaskPrompt {
                simple,
                number: 7,
                title: "t",
                design: "",
                continuation: "",
                openspec: "",
                files_hint: "",
                feedback: "",
                issue: "",
                commit: &hint,
            });
            assert!(
                p.contains("- Commit subject: `ABC-7: …`"),
                "simple={simple}"
            );
        }
    }

    #[test]
    fn every_change_copies_the_existing_block_names_it_and_checks_each_environment() {
        for simple in [true, false] {
            let p = prompt(simple);
            assert!(
                p.contains("## Copy the existing pattern, and say which"),
                "simple={simple}"
            );
            assert!(p.contains("```mirrors.json"), "simple={simple}");
            assert!(
                p.contains("## Every environment the change touches"),
                "simple={simple}"
            );
            assert!(
                p.contains("one `- Confirmed:` line per environment"),
                "simple={simple}"
            );
            assert!(
                p.contains("never a template left as `${env}`"),
                "simple={simple}"
            );
        }
    }

    #[test]
    fn the_coder_gets_the_teams_instructions_when_set_and_nothing_when_empty() {
        // One system prompt serves both task prompt sizes.
        let team = "Run the unit tests with `make test`. Branches start with `fix/`.";
        let with = coder_system("acme", "web", "\n\n## Repository Instructions\nx", team, "");
        assert!(with.contains("## Your team's instructions"));
        assert!(with.contains(team));
        assert!(with.contains("the team's win, except safety rules and read-only data rules"));
        // After the repo's own files, so the team's rules are read last.
        assert!(with.find("## Repository Instructions") < with.find("## Your team's instructions"));
        let without = coder_system("acme", "web", "", "  \n", "");
        assert!(!without.contains("team's instructions"));
        // What people write to a run stays inside CoderHelm, for every coder.
        assert!(without.contains(common::steer::STAYS_HERE));
        // Every coder owns the outcome, with the human-only list as its only stop.
        assert!(without.contains(&super::super::ownership::coder_stance()));
    }
}

#[cfg(test)]
mod deadline_tests {
    use super::reached_deadline;
    use std::time::{Duration, Instant};

    #[test]
    fn a_pass_cut_by_its_deadline_says_so() {
        let now = Instant::now();
        // The loop's own marker.
        assert!(reached_deadline(
            crate::agent::anthropic::TIMED_OUT_REPLY,
            Some(now + Duration::from_secs(600)),
            now
        ));
        // Ended inside the wrap-up window: the agent summarized what's left.
        assert!(reached_deadline(
            "Done: tasks 1-2. Still to do: task 3.",
            Some(now + Duration::from_secs(60)),
            now
        ));
        // Finished with time to spare, or no deadline at all.
        assert!(!reached_deadline(
            "All tasks done.",
            Some(now + Duration::from_secs(600)),
            now
        ));
        assert!(!reached_deadline("All tasks done.", None, now));
    }

    #[test]
    fn the_coder_is_told_to_commit_each_task_as_it_finishes_it() {
        for simple in [true, false] {
            let p = super::task_prompt(&super::TaskPrompt {
                simple,
                number: 1,
                title: "t",
                design: "",
                continuation: "",
                openspec: "",
                files_hint: "",
                feedback: "",
                issue: "",
                commit: "",
            });
            assert!(p.contains("as soon as"), "simple={simple}");
            assert!(p.contains("at the end"), "simple={simple}");
        }
    }
}

#[cfg(test)]
mod run_checks_tests {
    use super::{check_steps, checks_report, extra_steps, CheckKind};
    use crate::passes::check_plan::{judge, Repo};
    use crate::passes::checks::{pr_commands, Step, Workflow};
    use crate::passes::review_verify::Plan;
    use crate::passes::terraform::TfRepo;

    fn lint_step() -> Vec<Step> {
        vec![Step {
            kinds: vec![CheckKind::Lint],
            cmd: "pnpm lint".into(),
            scope: Some("the repo's CI lint command".into()),
        }]
    }

    fn web() -> (Repo, Vec<String>) {
        let files = [
            (
                "web/package.json",
                r#"{"scripts":{"typecheck":"tsc","test":"vitest run"}}"#,
            ),
            ("web/package-lock.json", ""),
            ("web/src/a.ts", ""),
            ("web/src/a.test.ts", ""),
        ];
        let repo = Repo {
            tree: files.iter().map(|(p, _)| p.to_string()).collect(),
            texts: files
                .iter()
                .filter(|(_, t)| !t.is_empty())
                .map(|(p, t)| (p.to_string(), t.to_string()))
                .collect(),
            ..Default::default()
        };
        (
            repo,
            vec!["web/src/a.test.ts".into(), "web/src/a.ts".into()],
        )
    }

    #[test]
    fn runs_what_ci_gates_on_each_as_its_own_step() {
        let (repo, changed) = web();
        let plan = repo.plan(&changed);
        let steps = check_steps(&plan, &lint_step());
        let kinds: Vec<_> = steps.iter().map(|s| s.kinds.clone()).collect();
        assert_eq!(
            kinds,
            vec![
                vec![],
                vec![CheckKind::Typecheck],
                vec![CheckKind::Tests],
                vec![CheckKind::Lint]
            ]
        );
        assert_eq!(steps[1].cmd, "cd 'web' && npm run typecheck");
        assert!(steps[2].cmd.contains("web") && steps[2].cmd.contains("a.test.ts"));
        assert!(steps[2]
            .scope
            .as_deref()
            .unwrap()
            .contains("only the test files"));
        // No package changed: only CI's own lint line.
        assert_eq!(check_steps(&Plan::default(), &lint_step()).len(), 1);
    }

    #[test]
    fn a_lint_failure_is_reported_but_never_masks_the_gate() {
        let (repo, changed) = web();
        let plan = repo.plan(&changed);
        let steps = check_steps(&plan, &lint_step());
        let out = |codes: &[i32]| {
            let mut o = String::new();
            for (n, c) in codes.iter().enumerate() {
                if *c != 0 {
                    o.push_str(&format!(
                        "--- {} failed (exit {c}), last output ---\nerror\n",
                        steps[n].label()
                    ));
                }
            }
            o.push_str("=== CoderHelm check summary ===\n");
            for (n, c) in codes.iter().enumerate() {
                o.push_str(&format!("CODERHELM_STEP {} {c}\n", n + 1));
            }
            o
        };
        assert!(!judge(&plan, &steps, &changed, &out(&[0, 0, 0, 1])).failed);
        assert!(judge(&plan, &steps, &changed, &out(&[0, 2, 0, 0])).failed);
        // No per-step result (the run stopped early): CoderHelm's, not red;
        // the steps after the install are said with it.
        let j = judge(&plan, &steps, &changed, "");
        assert!(!j.failed);
        assert_eq!(j.own.len(), 2);
        assert!(j.codes.iter().all(Option::is_none));
    }

    #[test]
    fn a_terraform_repo_checks_format_and_validates_without_planning() {
        // An invented Terraform repository: CI formats on every PR and plans
        // each environment; the sandbox validates its root modules.
        let tf = TfRepo {
            roots: vec!["envs/prod".into(), "envs/staging".into()],
            version: "1.9.8".into(),
        };
        let lint = Workflow {
            path: ".github/workflows/lint.yml".into(),
            text: "on:\n  pull_request:\n    types: [opened, synchronize, reopened, labeled]\njobs:\n  fmt:\n    steps:\n      - run: terraform fmt -recursive -check\n".into(),
        };
        let plan = Workflow {
            path: ".github/workflows/plan.yml".into(),
            text: "on: pull_request\njobs:\n  plan:\n    steps:\n      - run: |\n          terraform init\n          terraform plan -input=false\n".into(),
        };
        let ci = pr_commands(&[lint, plan], "main");
        let validate = tf.validate_cmd();
        let steps = check_steps(&Plan::default(), &extra_steps(&ci, Some(&tf)));
        let got: Vec<(Vec<CheckKind>, &str)> = steps
            .iter()
            .map(|s| (s.kinds.clone(), s.cmd.as_str()))
            .collect();
        // CI's own format command, mirrored; the validate once; no plan.
        assert_eq!(
            got,
            vec![
                (vec![CheckKind::Format], "terraform fmt -recursive -check"),
                (vec![CheckKind::Typecheck], validate.as_str()),
            ]
        );
        assert!(steps.iter().all(|s| !s.cmd.contains("terraform plan")));
        // A format failure is reported; the validate holds the gate.
        assert!(steps[0].advisory() && !steps[1].advisory());

        // No CI format check: the sandbox adds both Terraform steps.
        let steps = extra_steps(&[], Some(&tf));
        assert_eq!(steps.len(), 2);
        assert_eq!(steps[0].cmd, "terraform fmt -recursive -check");
        assert_eq!(steps[1].cmd, validate);
        assert!(extra_steps(&[], None).is_empty());
    }

    #[test]
    fn the_report_lists_each_command_and_its_result() {
        let lines = vec![
            "- typecheck: PASS, `pnpm check-types`".to_string(),
            "- lint: FAIL (exit 1), `pnpm lint`".to_string(),
        ];
        let r = checks_report(&lines, false, Some(1), true, "tail");
        assert!(r.starts_with("Sandbox checks FAILED"));
        assert!(r.contains("Each check ran on its own, as follows:\n- typecheck: PASS"));
        assert!(r.contains("- lint: FAIL (exit 1), `pnpm lint`"));
        assert!(r.contains("No tests ran: this change touched no test files"));
        assert!(r.ends_with("--- real output (tail) ---\ntail"));
        assert!(!checks_report(&lines, true, Some(0), false, "").contains("No tests ran"));
    }
}

#[cfg(test)]
mod graph_tests {
    use super::*;

    #[test]
    fn the_coder_and_ci_fixes_get_the_graph_tools() {
        // CI fixes run through implement::run, so they get the coder's set.
        use super::super::code_graph::{offer, Avail, RepoGraphs, Role, TOOLS};
        let graphs = RepoGraphs::with(
            "t",
            1,
            "acme/app",
            Avail::Building(common::code_graph::Shown::Queued),
            Vec::new(),
            "coder",
            0,
        );
        let mut tools = all_tools();
        let mut system = String::new();
        assert!(offer(&graphs, Role::Coder, &mut tools, &mut system));
        for name in TOOLS {
            assert!(tools.iter().any(|t| t.name == name), "{name}");
        }
        assert!(system.contains("not your edits"));
    }
}

#[cfg(test)]
mod log_outcome_tests {
    use super::*;
    use common::agent_log::OutcomeStatus;

    #[test]
    fn searches_count_matches_and_files() {
        assert_eq!(search_outcome(0, 0), LogOutcome::ok("no matches"));
        assert_eq!(
            search_outcome(3, 12),
            LogOutcome::ok("12 matches in 3 files")
        );
    }

    #[test]
    fn writes_say_created_or_rewritten_with_line_counts() {
        assert_eq!(
            write_outcome(None, "a\nb\nc"),
            LogOutcome::ok("created, +3 lines")
        );
        assert_eq!(
            write_outcome(Some("a\nb\nc"), "a\nB\nc\nd"),
            LogOutcome::ok("rewritten, +2/-1 lines")
        );
    }

    #[test]
    fn checks_are_ok_only_when_they_passed() {
        let passed = checks_outcome(true, &[Some(0), Some(0)]);
        assert_eq!(passed, LogOutcome::ok("2 of 2 checks passed"));
        let failed = checks_outcome(false, &[Some(0), Some(2), None]);
        assert_eq!(failed.status, OutcomeStatus::SoftFail);
        assert_eq!(
            failed.summary.as_deref(),
            Some("1 of 3 checks passed, 1 failed, 1 gave no result")
        );
        // A lint failure the gate does not count still reads as passed.
        assert_eq!(
            checks_outcome(true, &[Some(0), Some(1)]).status,
            OutcomeStatus::Ok
        );
    }
}

/// Records which model wrote a run's code in the cloud, for the run page.
/// `marks`: where the plan's tasks stand, when the step codes the plan.
async fn record_coded_with(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    model: &str,
    note: &str,
    marks: Option<String>,
) {
    let write = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", super::attr_s(team))
        .key("run_id", super::attr_s(run_id))
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_values(":m", super::attr_s(model))
        .expression_attribute_values(":n", super::attr_s(note));
    let set = "SET coded_with = :m, code_model_note = :n";
    let write = match marks {
        Some(marks) => write
            .update_expression(format!("{set}, #t = :t"))
            .expression_attribute_names("#t", common::run_state::TASKS_FIELD)
            .expression_attribute_values(":t", super::attr_s(&marks)),
        None => write.update_expression(set),
    };
    let _ = write.send().await;
}

#[cfg(test)]
mod check_scope_tests {
    use super::{checks_scope, quick_checks_note, CheckScope};

    fn v(files: &[&str]) -> Vec<String> {
        files.iter().map(|f| f.to_string()).collect()
    }

    /// While a step works, its checks cover what it wrote; the whole branch
    /// is checked when it asks for the branch, when it wrote nothing yet, and
    /// when what it wrote is all the branch changes.
    #[test]
    fn a_step_checks_what_it_wrote_and_the_branch_when_that_is_all() {
        let branch = v(&[
            "src/cart/total.ts",
            "src/cart/total.test.ts",
            "src/menu/list.ts",
        ]);
        let mine = v(&["src/menu/list.ts"]);
        assert_eq!(
            checks_scope(CheckScope::Step, &mine, &branch),
            (v(&["src/menu/list.ts"]), true)
        );
        let all = (
            v(&[
                "src/cart/total.test.ts",
                "src/cart/total.ts",
                "src/menu/list.ts",
            ]),
            false,
        );
        assert_eq!(checks_scope(CheckScope::Branch, &mine, &branch), all);
        assert_eq!(checks_scope(CheckScope::Step, &[], &branch), all);
        assert_eq!(checks_scope(CheckScope::Step, &branch, &branch), all);
        // A file the step wrote that the branch comparison hasn't caught up
        // with is checked either way.
        let new = v(&["src/menu/item.ts"]);
        let (files, narrowed) = checks_scope(CheckScope::Branch, &new, &branch);
        assert!(files.contains(&"src/menu/item.ts".to_string()) && !narrowed);
        // The branch comparison unreadable: what the step wrote is all
        // there is, and it is the whole set.
        assert_eq!(
            checks_scope(CheckScope::Step, &mine, &[]),
            (mine.clone(), false)
        );
    }

    /// Quick checks never stand for the full set: the step ends with the
    /// full checks on the branch (or owes them to the next step), and the
    /// push gate and the finish read that record.
    #[test]
    fn quick_checks_leave_the_full_set_for_the_end_of_the_step() {
        let src = include_str!("implement.rs");
        let tool = src.find("\"run_checks\" => self.run_checks_impl(").unwrap();
        assert!(src[tool..tool + 80].contains("CheckScope::Step"));
        let end = src
            .find("executor.write_executor.full_checks_at_end().await;")
            .unwrap();
        let owed = src
            .find("let owed = std::mem::take(&mut *executor.write_executor.owed")
            .unwrap();
        let record = src
            .find("let mut sandbox = executor\n        .write_executor\n        .sandbox_record")
            .unwrap();
        assert!(
            end < owed && owed < record,
            "the full set runs before the step's record is read"
        );
        let full = &src[src.find("pub(crate) async fn full_checks_at_end(").unwrap()..];
        let full = &full[..full.find("\n    }\n").unwrap()];
        assert!(full.contains("run_checks_impl(CheckScope::Branch)"));
        assert!(full.contains("self.narrowed.load"));
        let note = quick_checks_note(1, 3);
        assert!(
            note.contains("1 file(s) this step changed, of the 3"),
            "{note}"
        );
        assert!(note.contains("full checks on the whole branch"), "{note}");
    }
}
