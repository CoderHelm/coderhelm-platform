use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use tracing::{info, warn};

use crate::agent::provider::ModelProvider;
use crate::agent::{llm, provider};
use crate::clients::git_mode;
use crate::clients::github::{GitEntry, GitHubClient};
use crate::models::{TicketMessage, TicketSource, TokenUsage};
use crate::passes::checks::CiCommand;
use crate::passes::merge3;
use crate::passes::plan::PlanResult;
use crate::WorkerState;

#[allow(dead_code)]
pub struct PrResult {
    pub pr_number: u64,
    pub pr_url: String,
    pub branch: String,
    pub draft: bool,
    pub node_id: String,
}

/// What the run proved about the change, for its description: what it
/// looked up (`evidence`, the writer's source for an Evidence list), what is
/// still open (`gaps`, the Open items section at the bottom), what only a
/// person can check (`manual`, steps for the Verification section), the
/// check commands the repository's CI runs on the PR (`ci`), which the
/// Verification section never asks a person to run, and the existing blocks
/// the change copied (`mirrors`, from the coder's notes, rendered under
/// Changes).
pub struct Proof<'a> {
    pub evidence: &'a str,
    pub gaps: &'a str,
    /// Planned work not done after the check's fix round, for the top of
    /// the description (`proof::unfinished_section`); empty when none.
    pub unfinished: &'a str,
    pub manual: &'a str,
    /// What the settle stage ran in the sandbox, with each result
    /// (`settle::settled_section`); empty when it ran nothing.
    pub settled: &'a str,
    pub ci: &'a [CiCommand],
    pub mirrors: &'a [super::completeness::Mirror],
    /// For a run started from a log finding: what its evidence step found.
    /// The description is checked against it (see `log_fix_checks`).
    pub log: Option<&'a super::log_evidence::LogEvidence>,
    /// The live link and redirect checks' section (see `link_checks`),
    /// empty when the change has no redirects or links.
    pub links: &'a str,
    /// For a failing- or flaky-test fix: the failure, the counts and the
    /// checks (see `test_fix`).
    pub test_fix: Option<&'a super::test_fix::PrFacts>,
    /// For a new feature: earlier attempts, reuse and registration, staging
    /// content, the verification checklist and open product questions (see
    /// `feature`).
    pub feature: Option<&'a super::feature::PrFacts>,
    /// The tests run with and without the change, the touched files'
    /// history, who the change affects and what changed outside the plan
    /// (see `habits_check`); `None` when that check didn't run.
    pub habits: Option<&'a super::habits_check::PrFacts>,
    /// The branch's commits stay as they are (no squash): a stacked change
    /// was rebuilt with a labelled follow-up commit people should see (see
    /// `stack`).
    pub keep_commits: bool,
}

/// What the writer is told about the checks CI runs on the PR: never a
/// Verification step asking a person to run one; say CI runs it. Empty when
/// CI runs none.
fn ci_instructions(ci: &[CiCommand]) -> String {
    if ci.is_empty() {
        return String::new();
    }
    format!(
        "\n\n## Checks the repository's CI runs on this pull request\nCI runs each of these on \
         this PR and its result shows there. In the Verification section, never tell a person to \
         run any of them (or the same tool another way). Where verifying the change needs one, \
         write that CI runs it, e.g. \"CI runs `<command>` on this PR.\"; for a plan or preview, \
         \"CI runs `<command>` on this PR; read its output in the PR's checks.\"\n{}",
        super::proof::ci_runs(ci).trim_end()
    )
}

/// Whether a description line is a section heading: a `#` heading, or a
/// line that is only bold text (`**Verification**`, `4. **Verification**:`).
fn is_heading(line: &str) -> bool {
    let t = line.trim();
    if t.starts_with('#') {
        return true;
    }
    let t = t.trim_start_matches(|c: char| c.is_ascii_digit());
    let t = t.strip_prefix(". ").unwrap_or(t).trim_start();
    let Some(rest) = t.strip_prefix("**") else {
        return false;
    };
    match rest.find("**") {
        Some(end) => {
            let after = rest[end + 2..].trim();
            after.is_empty() || after == ":" || after.starts_with('—') || after.starts_with("- ")
        }
        None => false,
    }
}

/// Whether a heading names the Verification section.
fn is_verification_heading(line: &str) -> bool {
    let l = line.to_lowercase();
    l.contains("verif") || l.contains("how to test") || l.contains("test plan")
}

/// The list marker a line starts with (`1. `, `* `, `- `), with its indent.
fn list_marker(line: &str) -> &str {
    let indent = line.len() - line.trim_start().len();
    let t = &line[indent..];
    let digits = t.len() - t.trim_start_matches(|c: char| c.is_ascii_digit()).len();
    let marker = if digits > 0 && t[digits..].starts_with(". ") {
        digits + 2
    } else if t.starts_with("* ") || t.starts_with("- ") {
        2
    } else {
        0
    };
    &line[..indent + marker]
}

/// The CI command a line asks a person to run: a command in backticks that
/// runs the same tool (by the tool table) as a command CI runs on the PR.
fn ci_command_in<'a>(line: &str, ci: &'a [CiCommand]) -> Option<&'a CiCommand> {
    line.split('`').skip(1).step_by(2).find_map(|code| {
        let m = super::checks::classify_command(code)?;
        ci.iter().find(|c| c.tool == m.tool)
    })
}

/// What a Verification step says about a check CI runs on the PR.
fn ci_step(c: &CiCommand) -> String {
    if c.kind == super::checks::CheckKind::Plan {
        format!(
            "CI runs {} on this PR; read its output in the PR's checks.",
            c.display()
        )
    } else {
        format!("CI runs {} on this PR.", c.display())
    }
}

/// The description with each Verification step that tells a person to run a
/// check CI already runs on the PR said as what it is: "CI runs `X` on this
/// PR". A second step for the same CI command is dropped. Only commands in
/// backticks are read, through the tool table; the rest of the description
/// is left as it is.
pub fn ci_verification(body: &str, ci: &[CiCommand]) -> String {
    if ci.is_empty() {
        return body.to_string();
    }
    let mut out: Vec<String> = Vec::new();
    let mut in_verification = false;
    let mut said: Vec<&str> = Vec::new();
    for line in body.lines() {
        if is_heading(line) {
            in_verification = is_verification_heading(line);
            out.push(line.to_string());
            continue;
        }
        if in_verification {
            if let Some(c) = ci_command_in(line, ci) {
                if !said.contains(&c.id.as_str()) {
                    said.push(&c.id);
                    out.push(format!("{}{}", list_marker(line), ci_step(c)));
                }
                continue;
            }
        }
        out.push(line.to_string());
    }
    let mut joined = out.join("\n");
    if body.ends_with('\n') {
        joined.push('\n');
    }
    joined
}

/// The shape every description follows, and what the writer must not write
/// because CoderHelm adds it from the plan and the coder's notes.
const SHAPE_RULES: &str = "\
- CoderHelm adds these sections itself, from the plan and the coder's notes: the existing block \
the change copies, the merge order of a multi-repo change, **Not in this PR** and **Open items**. \
Don't write them, and don't add a warning or note banner anywhere.
- Verification says the change works only where its real output (the real API response or page) \
was checked and shows it. A matching filter or a passing test is not that; otherwise write \
**Unproven**, the exact check that proves it, and why CoderHelm could not run it.
- Write real values: every path, name and id in full, with its environment filled in \
(`/app/prod/db-password`, never `/app//db-password`), never a template left as `${env}`, `<env>`, \
`{}` or empty backticks.
- When the change touches more than one environment, the Evidence list has one bullet per \
environment: what confirmed it, or exactly which environment couldn't be checked and what access \
is missing.
- Deploy claims come only from what was read in the repo's CI workflows and module wiring, since \
docs go stale. Name a manual deploy step only if a workflow or the wiring shows one is needed.";

/// What the writer is told about the checks only a person can do: each one
/// a numbered Verification step, and nowhere else. Empty when there are none.
fn manual_instructions(manual: &str) -> String {
    if manual.trim().is_empty() {
        return String::new();
    }
    format!(
        "\n\n## Checks only a person can do\nAdd each of these as a numbered step in the \
         Verification section (and nowhere else in the description), saying what to do and what \
         to look for:\n{}",
        manual.trim_end()
    )
}

#[allow(clippy::too_many_arguments)]
pub async fn run(
    state: &WorkerState,
    msg: &TicketMessage,
    github: &GitHubClient,
    branch: &str,
    plan: &PlanResult,
    voice: &str,
    proof: &Proof<'_>,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
    run_id: &str,
) -> Result<PrResult, Box<dyn std::error::Error + Send + Sync>> {
    // Get diff for body summary
    let diff = github
        .get_diff(&msg.repo_owner, &msg.repo_name, &msg.base_branch, branch)
        .await?;
    let diff_summary = format_diff_summary(&diff);
    // The lowest Risk the diff allows (shared files, a network call per page
    // render), told to the writer and enforced on what it writes.
    let risk_files = super::pr_risk::diff_files(&diff);
    let mut risk_floor = super::pr_risk::floor(
        &risk_files,
        &super::pr_risk::importers(
            state,
            &msg.team_id,
            msg.installation_id,
            &format!("{}/{}", msg.repo_owner, msg.repo_name),
            &risk_files,
        )
        .await,
    );
    // A data migration's release steps (expand, deploy, contract), from the
    // plan and how the repository deploys. Migrations in several
    // environments make the Risk at least Medium.
    let release = super::release_plan::for_run(state, msg, github, plan, branch).await;
    if let Some(r) = &release {
        super::release_plan::raise_floor(&mut risk_floor, &r.steps);
    }

    // Check for PR template in the repo
    let pr_template =
        fetch_pr_template(github, &msg.repo_owner, &msg.repo_name, &msg.base_branch).await;

    // Generate PR body via LLM
    let voice_block = if voice.is_empty() {
        String::new()
    } else {
        format!("\n\nIMPORTANT — Match the team's voice and tone as described below:\n{voice}")
    };
    // The team's standards set to always apply to PR descriptions (a
    // writing guide, say), in full; path-scoped ones match this diff.
    let changed: Vec<String> = diff["files"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|f| f["filename"].as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    let standards = super::skills::TeamSkills::load(
        state,
        &msg.team_id,
        super::skills::Reader::Writer,
        super::skills::ticket_origin(
            &msg.repo_owner,
            &msg.repo_name,
            &msg.ticket_id,
            msg.issue_number,
        ),
        super::skills::Work::new(
            format!("{}/{}", msg.repo_owner, msg.repo_name),
            &["pr"],
            changed,
        ),
    )
    .await
    .map(|s| s.with_run(Some(run_id)));
    let standards_block = match &standards {
        Some(s) => {
            s.record_applied(state).await;
            s.standards_section()
        }
        None => String::new(),
    };
    let system = writer_system(&voice_block, &standards_block, &msg.team_instructions);

    let ticket_ref = match msg.source {
        TicketSource::Github => format!("#{}", msg.issue_number),
        TicketSource::Jira | TicketSource::Alert | TicketSource::Task => msg.ticket_id.clone(),
    };

    let template_block = if let Some(ref tmpl) = pr_template {
        format!(
            "\n\n## PR Template\nThe repository has a pull request template. Follow its structure and fill in the sections:\n\n```\n{tmpl}\n```\n\nFill in ALL sections from the template. Replace placeholder text with actual content."
        )
    } else {
        String::new()
    };

    // A small failing-test fix is described in four sections (see
    // `test_fix::writer_block`), unless the repository has a template.
    let small_test_fix = pr_template.is_none() && proof.test_fix.is_some_and(|t| t.small);
    let instructions = if small_test_fix {
        "Follow the four sections given under Failing-test evidence above."
    } else if pr_template.is_some() {
        "Follow the PR template above. Fill in every section with relevant content from this change. Remove any placeholder/instruction text."
    } else {
        "Write a PR description following this structure, and nothing else:\n\n\
         1. **Summary** — One sentence: the problem and what this change does about it.\n\
         2. **Changes** — Bolded per-area headers with bullet details. Keep it tight.\n\
         3. **Risk** — State the risk level in bold (**Low**, **Medium** or **High**) and why, from the diff: a change to a file every page or request goes through, or a new network call per page render, is never Low.\n\
         4. **Verification** — Numbered steps to verify the change."
    };
    let evidence_block = format!(
        "{}{}{}{}{}",
        super::pr_risk::writer_note(&risk_floor),
        evidence_instructions(proof.evidence),
        manual_instructions(proof.manual),
        ci_instructions(proof.ci),
        proof
            .test_fix
            .map(super::test_fix::writer_block)
            .unwrap_or_default()
    );

    let diff_patches = format_diff_patches(&diff);
    // A change that follows somebody's later words isn't the plan's: its
    // reviewer is told, or the difference reads as a mistake.
    let asked_after = match common::steer::beside_plan(&msg.answers) {
        note if note.is_empty() => note,
        note => format!(
            "{note}\nUnder Changes, say in one bullet and in your own words what the diff does differently from the plan because of this, or that nothing differs.\n\n"
        ),
    };
    let prompt = format!(
        r#"Write a concise pull request description for ticket {ticket_ref}: {title}

## Plan (context — what was INTENDED)
{summary}

{asked_after}## Files Changed
{diff_summary}

## The full diff (the source of truth — read all of it, describe THIS)
{diff_patches}{template_block}{evidence_block}

## Instructions
Describe what the DIFF actually does, after reading every file in it. Where the diff differs from the plan, the diff wins. Name every behavior change, including ones the plan didn't mention (a changed default, a renamed id, a new constraint, a migration).
{instructions}

Rules:
- Keep it short. Don't pad short changes with long descriptions.
- No filler phrases, no hedging, no emojis.
- Backticks for file paths, function names, env vars, CLI commands.
- Bold for emphasis on key concepts.
- Use asterisks (*) for bullet lists, never dashes (-).
{shape_rules}

Return ONLY the markdown body text."#,
        ticket_ref = ticket_ref,
        title = msg.title,
        summary = plan.proposal,
        asked_after = asked_after,
        diff_summary = diff_summary,
        template_block = template_block,
        instructions = instructions,
        shape_rules = SHAPE_RULES,
    );

    let mut messages = vec![(
        "user".to_string(),
        vec![serde_json::json!({"type": "text", "text": prompt})],
    )];

    let model_id = provider.primary_model_id();
    let write_opts = llm::ConverseOptions {
        max_turns: 1,
        max_tokens: 4096,
        deadline: None,
        effort: Some("low"),
    };
    // Work its machine checked: the round wrote the description there too
    // (`local_run::machine_checks`), so no model writes it again here.
    let checked_there = super::local_run::machine_checks::load_in(
        state,
        &msg.team_id,
        run_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
    )
    .await;
    let mut body_text = match &checked_there {
        Some(k) => super::local_run::machine_checks::description(k, &plan.proposal),
        None => {
            provider::converse(
                state,
                provider,
                common::agent_policy::Agent::Coder,
                model_id,
                &system,
                &mut messages,
                &[],
                &super::triage::NoOpExecutor,
                usage,
                write_opts,
                None,
                None,
            )
            .await?
        }
    };

    // The team's prose-review agents read the draft (at most two, each
    // with a time limit); with gaps, the writer gets one revision on the
    // same conversation. Fails open: the draft stands.
    if let Some(s) = standards
        .as_ref()
        .filter(|s| checked_there.is_none() && !s.reviewers_for("prose").is_empty())
    {
        let started = std::time::Instant::now();
        let before = usage.clone();
        let host = super::agent_tools::Host {
            reads: Some(super::agent_tools::RepoReads {
                github,
                owner: &msg.repo_owner,
                repo: &msg.repo_name,
                git_ref: branch,
                http: &state.http,
            }),
            parent: None,
            offered: &[],
        };
        let draft = format!(
            "## Pull request description draft\n{body_text}\n\n## What the change does (files)\n{diff_summary}"
        );
        let reviews = s
            .review(state, "prose", "pull request description", &draft, &host)
            .await;
        s.drain_usage_into(usage);
        let advice = super::skills::advice_block(&reviews);
        let mut revised = false;
        if !advice.is_empty() {
            messages.push((
                "user".to_string(),
                vec![serde_json::json!({"type": "text", "text": format!(
                    "{advice}\n\nRevise the description once with these notes, only where a note \
                     points to a real problem. Keep every rule above. Return ONLY the full \
                     markdown body again."
                )})],
            ));
            match provider::converse(
                state,
                provider,
                common::agent_policy::Agent::Coder,
                model_id,
                &system,
                &mut messages,
                &[],
                &super::triage::NoOpExecutor,
                usage,
                write_opts,
                None,
                None,
            )
            .await
            {
                Ok(text) if !text.trim().is_empty() => {
                    body_text = text;
                    revised = true;
                }
                Ok(_) => warn!(
                    run_id,
                    "PR description revision came back empty; the draft stands"
                ),
                Err(e) => {
                    warn!(run_id, error = %e, "PR description revision failed; the draft stands")
                }
            }
        }
        super::write_pass_trace_with(
            state,
            &msg.team_id,
            run_id,
            "pr_review",
            started,
            &before,
            usage,
            None,
            Some(&super::skills::review_detail("prose", &reviews, revised)),
        )
        .await;
        super::add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &super::skills::review_note(
                "pull request description",
                &reviews,
                revised,
                super::skills::reviews_tokens(&reviews),
            ),
        )
        .await;
    }

    // A fix from a log finding: the description is checked against the
    // run's evidence, sent back once, and rewritten where it still fails.
    let body_text = match proof.log.filter(|_| checked_there.is_none()) {
        Some(ev) => {
            super::log_fix_checks::enforce(
                state,
                msg,
                run_id,
                &diff,
                body_text,
                ev,
                provider,
                &system,
                &mut messages,
                write_opts,
                usage,
            )
            .await
        }
        None => body_text,
    };

    // The description names only entries and files the diff contains.
    let body_text = if checked_there.is_some() {
        body_text
    } else {
        super::link_checks::enforce_claims(
            state,
            provider,
            &system,
            &mut messages,
            write_opts,
            usage,
            &diff,
            body_text,
        )
        .await
    };

    // A Verification step never asks a person to run what CI runs on the PR.
    let body_text = ci_verification(&body_text, proof.ci);
    // A failing-test fix quotes the real error; a small one stays four
    // sections.
    let body_text = match proof.test_fix {
        Some(t) => super::test_fix::shape_body(body_text, t),
        None => body_text,
    };
    // A feature's checklist, staging content and open questions are
    // written from what the run checked, never by the writer.
    let body_text = match proof.feature {
        Some(f) => super::feature::shape_body(body_text, f),
        None => body_text,
    };
    // The Risk it states is at least what the diff makes it, with why.
    let body_text = super::pr_risk::enforce(&body_text, &risk_floor);

    // Add issue link for GitHub tickets.
    // Strip any "Closes #N" the model may have included to avoid duplication.
    let clean_body: String = body_text
        .lines()
        .filter(|line| {
            let trimmed = line.trim().to_lowercase();
            !(trimmed.starts_with("closes #")
                || trimmed.starts_with("fixes #")
                || trimmed.starts_with("resolves #"))
        })
        .collect::<Vec<_>>()
        .join("\n");
    let clean_body = clean_body.trim();

    // A fix from a log finding says where it came from, first, in its own
    // words (not the writer's): "Started automatically from log finding X".
    let log_ticket =
        if matches!(msg.source, TicketSource::Alert) && !common::voyage_run::is_voyage_run(msg) {
            common::log_findings::load_ticket(
                &state.dynamo,
                &state.config.settings_table_name,
                &msg.team_id,
                &msg.ticket_id,
            )
            .await
        } else {
            None
        };
    let clean_body = match &log_ticket {
        Some(t) => {
            let origin = common::log_findings::origin_line(t.auto, &t.title);
            let rest: String = clean_body
                .lines()
                .filter(|l| l.trim() != origin)
                .collect::<Vec<_>>()
                .join("\n");
            format!("{origin}\n\n{}", rest.trim())
        }
        None => clean_body.to_string(),
    };
    let clean_body = clean_body.as_str();
    // One ticket line for every body (`outcome::ticket_line`): `Closes #N`
    // only for a real GitHub issue.
    let ticket = super::outcome::ticket_line_for(msg);
    let full_body = if clean_body.contains(&ticket) {
        clean_body.to_string()
    } else {
        format!("{ticket}\n\n{clean_body}")
    };
    // CoderHelm's own sections go in their places around the writer's: the
    // blocks the change copied (under Changes), every step outside this PR
    // with its owner (the plan's checklist, and a change outside the code),
    // then Open items at the bottom. Which team agents the planner and coder
    // asked closes it, where reviewers look.
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let full_body = format!(
        "{}{}",
        super::completeness::assemble(&full_body, &owned_sections(plan, proof, &repo)),
        super::skills::run_consulted(state, &msg.team_id, run_id).await
    );
    // The release steps CoderHelm does, rendered from the same steps as the
    // ticket note.
    let full_body = match &release {
        Some(r) => {
            super::release_plan::put_section(&full_body, &super::release_plan::section(&r.lines()))
        }
        None => full_body,
    };

    // A security fix's description is its own: the advisory facts, with
    // the run's words under Change.
    let full_body = if common::security_fixes::is_ticket(&msg.ticket_id) {
        super::security_fixes::pr_body(state, msg, clean_body)
            .await
            .unwrap_or(full_body)
    } else {
        full_body
    };

    // A change the diff does not contain never opens a pull request.
    let full_body = crate::passes::description::checked_for_diff(&full_body, &diff);
    // Nobody asked for words in it yet.
    let full_body = common::asked_words::take(&full_body).1;
    // What people wrote to the run stays inside CoderHelm: the description
    // says what the change does.
    let told = super::words::told(state, &msg.team_id, run_id).await;
    let full_body = told.clean(&full_body, &format!("{ticket}\n\n{PLAIN_DESCRIPTION}"));
    // A change touching contracts other repositories of the installation
    // use, which neither changes them nor says how it stays compatible,
    // says so in its description (`xrepo`).
    let full_body = super::xrepo::with_compat(state, msg, plan, &diff, &full_body, run_id).await;
    // Work written on a person's machine says so first, and keeps their
    // commits (they are its author; CoderHelm checked them before push).
    let local_by = super::local_run::land::written_by(state, &msg.team_id, run_id).await;
    let full_body = match &local_by {
        Some((person, trust)) => super::local_run::land::with_lead(&full_body, person, trust),
        None => full_body,
    };

    // The PR title and squash commit follow the team's templates.
    let conventions = super::load_git_conventions(state, &msg.team_id, &msg.ticket_id).await;
    let tokens = super::ticket_tokens(msg);
    let title = pr_title(&conventions, &tokens, msg);
    // The repository's own form for titles and commits, read from its
    // configuration and what people merged. A run with a ticket keeps
    // `{ticket}: {title}` unless the repository states or enforces another
    // form; a run without one (a security update) follows the repository,
    // with a real key or none.
    let is_security = common::security_fixes::is_ticket(&msg.ticket_id);
    let form = super::conventions::for_run(
        state,
        github,
        &msg.team_id,
        &msg.repo_owner,
        &msg.repo_name,
        &msg.base_branch,
        &msg.ticket_id,
        if is_security { None } else { tokens.key() },
        &msg.title,
        &conventions,
    )
    .await;
    let follows = |c: &common::pr_conventions::Convention, team_set: bool| {
        !team_set && (is_security || !super::conventions::keeps_ticket_form(c))
    };
    let (title, form_note) = if follows(&form.title, conventions.pr_title.is_some()) {
        let paths: Vec<String> = super::pr_risk::diff_files(&diff)
            .into_iter()
            .map(|(p, _, _)| p)
            .collect();
        let w = form.title_for(&title, &paths);
        (common::pr_body_fit::fit_title(&w.text), w.note)
    } else {
        (title, None)
    };
    super::conventions::record(state, &msg.team_id, run_id, &form, form_note.as_deref()).await;

    // Check if a PR already exists for this branch (e.g. from a re-run or retry)
    let existing_pr = github
        .find_open_pr_for_branch(&msg.repo_owner, &msg.repo_name, branch)
        .await?;

    let (pr_number, pr_url, node_id) = if let Some(pr_data) = existing_pr {
        let number = pr_data
            .get("number")
            .and_then(|v| v.as_u64())
            .ok_or("Missing PR number")?;
        let url = pr_data
            .get("html_url")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let nid = pr_data
            .get("node_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        info!(pr_number = number, pr_url = %url, "Using existing PR");
        retarget(github, msg, &pr_data).await;
        // A re-run changed the code: the description is rewritten from this
        // diff, never left describing the earlier version. What a person
        // asked to have in it stays.
        let full_body =
            super::completeness::with_asked_of(&full_body, pr_data["body"].as_str().unwrap_or(""));
        if let Err(e) = crate::passes::description::save(
            github,
            &msg.repo_owner,
            &msg.repo_name,
            number,
            &full_body,
        )
        .await
        {
            warn!(pr_number = number, error = %e, "Could not update the existing PR's description");
        }
        // A security fix whose pull request an earlier attempt opened (a
        // stopped run's draft, then Retry): its findings learn the pull
        // request now, as they would have when it opened.
        if common::security_fixes::is_ticket(&msg.ticket_id) {
            super::security_fixes::on_pr_opened(state, github, msg, number, &url).await;
        }
        (number, url, nid)
    } else if let Some(pr_data) = reopen_prior_pr(github, msg, branch).await {
        let number = pr_data
            .get("number")
            .and_then(|v| v.as_u64())
            .ok_or("Missing PR number")?;
        let url = pr_data
            .get("html_url")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let nid = pr_data
            .get("node_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        info!(pr_number = number, pr_url = %url, "Reopened prior PR for branch");
        retarget(github, msg, &pr_data).await;
        (number, url, nid)
    } else {
        // Squash the run's many per-tool-call commits into one clean commit
        // before opening the PR. Safe here: the main flow is sequential and
        // single-writer at this point (webhook-driven CI-fix/feedback writes
        // only start after the PR exists). Best-effort — a failure just leaves
        // the noisier history. Skipped for existing/reopened PRs above to avoid
        // rewriting a PR a human may already be reviewing.
        let squash_msg = squash_message(&conventions, &tokens, msg);
        // The same form as the title: GitHub squashes to one or the other.
        let squash_msg = if follows(&form.commit, conventions.commit.is_some()) {
            form.commit(&squash_msg)
        } else {
            squash_msg
        };
        if proof.keep_commits || local_by.is_some() {
            info!(
                branch,
                "Keeping the branch's commits: it carries a labelled follow-up commit"
            );
        } else if let Err(e) = github
            .squash_branch(
                &msg.repo_owner,
                &msg.repo_name,
                branch,
                &msg.base_branch,
                &squash_msg,
            )
            .await
        {
            warn!(branch, error = %e, "Squash before PR failed — proceeding with full history");
        }

        // Create draft PR — CI triggers on PR creation, and we'll mark it ready after tests/review pass.
        // The client fits the body to GitHub's limit; a refusal of the
        // body or title anyway is tried once more with the body shortened
        // harder, then said in GitHub's own plain words.
        let pr_data = match github
            .create_pull_request(
                &msg.repo_owner,
                &msg.repo_name,
                &title,
                &full_body,
                branch,
                &msg.base_branch,
                true,
            )
            .await
        {
            Ok(p) => p,
            Err(e) if is_validation_refusal(&e.to_string()) => {
                warn!(branch, error = %e, "GitHub refused the pull request; trying once more with a shorter description");
                let shorter = common::pr_body_fit::fit_to(
                    &full_body,
                    common::pr_body_fit::BODY_TARGET / 2,
                    None,
                );
                github
                    .create_pull_request(
                        &msg.repo_owner,
                        &msg.repo_name,
                        &title,
                        &shorter,
                        branch,
                        &msg.base_branch,
                        true,
                    )
                    .await
                    .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                        let text = e.to_string();
                        if is_validation_refusal(&text) {
                            refusal_words("open the pull request", &text).into()
                        } else {
                            e
                        }
                    })?
            }
            Err(e) => return Err(e),
        };

        let number = pr_data
            .get("number")
            .and_then(|v| v.as_u64())
            .ok_or("Missing PR number")?;
        let url = pr_data
            .get("html_url")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let nid = pr_data
            .get("node_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        info!(pr_number = number, pr_url = %url, "PR created");
        if let Some(t) = &log_ticket {
            let pr = common::log_findings::FixPr {
                repo: format!("{}/{}", msg.repo_owner, msg.repo_name),
                number,
                title: title.clone(),
                url: url.clone(),
                change: common::log_findings::change_line(clean_body),
            };
            super::log_autofix::notify_pr(state, &msg.team_id, t, &pr).await;
        } else if common::security_fixes::is_ticket(&msg.ticket_id) {
            super::security_fixes::on_pr_opened(state, github, msg, number, &url).await;
        } else if matches!(msg.source, TicketSource::Alert)
            && !common::voyage_run::is_voyage_run(msg)
        {
            notify_alert_pr(state, msg, number, &title, &url).await;
        }
        (number, url, nid)
    };

    // A failing-test fix leaves draft only when its checks and repeat run
    // pass on its head (see `test_fix::ready_gate`).
    if let Some(t) = proof.test_fix {
        super::test_fix::register_pr(state, msg, run_id, pr_number, t).await;
    }
    // A feature stays a draft until its verification checklist passes (see
    // `feature::ready_hold`).
    if let Some(f) = proof.feature {
        super::feature::register_pr(state, msg, run_id, pr_number, f).await;
    }

    // Label CoderHelm's own PR at creation — this is the PR MAKER, so it owns the
    // PR's labels. Two things get added here, only when the reviewer is enabled for
    // the repo; best-effort (a failure just means no auto-review, never blocks PR
    // creation). Idempotent — re-adding any label is a no-op.
    //   1. The review TRIGGER label (e.g. `ch-review`). Post-#60 every PR is gated
    //      on it, so a bot PR must carry it to be reviewed + run the self-fix loop.
    //   2. The configured DEPLOY label(s) (e.g. `CI:DEPLOY_PREVIEW`), so the repo's
    //      own deploy / preview / E2E CI runs from the START — not gated behind
    //      approval by the merge gate. `deploy_label` is a comma-separated list.
    //      The auto-merge gate later only adds a label that's still MISSING, so for
    //      these bot PRs it's a no-op there and simply waits for that CI to go green.
    if let Some(label) = super::review_pr::enabled_trigger_label(
        state,
        &msg.team_id,
        &msg.repo_owner,
        &msg.repo_name,
    )
    .await
    {
        let mut to_add: Vec<String> = vec![label];
        let cfg = super::review_actions::OnApproveConfig::load(
            state,
            &msg.team_id,
            &msg.repo_owner,
            &msg.repo_name,
        )
        .await;
        to_add.extend(
            cfg.deploy_label
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
        );
        match github
            .add_labels(&msg.repo_owner, &msg.repo_name, pr_number, &to_add)
            .await
        {
            Ok(_) => {
                info!(pr_number, labels = ?to_add, "Labeled own PR (review + deploy) at creation")
            }
            Err(e) => warn!(pr_number, error = %e, "Could not label own PR (non-fatal)"),
        }
    }

    // What was written to the run is in this pull request now.
    if !msg.answers.is_empty() {
        super::words::done(state, &msg.team_id, run_id, pr_number).await;
    }

    // What GitHub has is what people read: holes a template or Markdown
    // left in it are filled once. No model does for a change its machine
    // checked: that machine wrote the description.
    if checked_there.is_none() {
        fill_placeholders_once(
            state,
            github,
            &msg.repo_owner,
            &msg.repo_name,
            pr_number,
            &diff_patches,
            provider,
            usage,
        )
        .await;
    }
    // The description names the head it was built for from the start, in
    // its final shape: the lead from the facts, read once as its reviewer
    // will, and everything else collapsed.
    crate::passes::description::reconcile_read(
        state,
        github,
        &msg.team_id,
        &msg.repo_owner,
        &msg.repo_name,
        pr_number,
        &msg.ticket_id,
        checked_there
            .is_none()
            .then_some(crate::passes::description::Reader { provider, usage }),
    )
    .await;

    Ok(PrResult {
        pr_number,
        pr_url,
        branch: branch.to_string(),
        draft: true,
        node_id,
    })
}

/// For a run started by an alert, post a follow-up card with the new PR's link
/// to the alert's channels (Teams, Slack). Best effort: never affects the run.
async fn notify_alert_pr(
    state: &WorkerState,
    msg: &TicketMessage,
    number: u64,
    title: &str,
    url: &str,
) {
    let Some(target) = alert_target(state, msg).await else {
        return;
    };
    let card = common::alert_notify::fix_message(
        &target.title,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        number,
        title,
        url,
        &target.alert_url,
    );
    target.deliver(state, msg, &card, "alert_pr").await;
}

/// For a run started by an alert that found no code change is needed: a
/// follow-up card on the alert's channels with the reason in one paragraph
/// and what the run decided about an open pull request it was continuing.
/// Best effort, like [`notify_alert_pr`].
pub(crate) async fn notify_alert_no_change(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    reason: &str,
    pr_line: &str,
) {
    let Some(target) = alert_target(state, msg).await else {
        return;
    };
    let base = super::skills::app_url(&state.config.stage);
    let card = common::alert_notify::no_change_message(
        &target.title,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        reason,
        pr_line,
        &format!("{base}/runs/detail?id={run_id}"),
        &target.alert_url,
    );
    target.deliver(state, msg, &card, "alert_no_change").await;
}

/// Where an alert's follow-ups go: its channels, its title and its page.
struct AlertTarget {
    channels: common::notify::Channels,
    title: String,
    alert_url: String,
}

impl AlertTarget {
    async fn deliver(
        &self,
        state: &WorkerState,
        msg: &TicketMessage,
        card: &common::notify::Message,
        kind: &str,
    ) {
        common::notify::deliver_recorded(
            &common::notify::Http(&state.http),
            &self.channels,
            card,
            kind,
            &state.dynamo,
            &state.config.settings_table_name,
            &msg.team_id,
        )
        .await;
    }
}

/// The alert behind this run's ticket (`ALERT_TICKET#`) and the channels it
/// notifies; `None` when it has none.
async fn alert_target(state: &WorkerState, msg: &TicketMessage) -> Option<AlertTarget> {
    let table = &state.config.settings_table_name;
    let ticket = state
        .dynamo
        .get_item()
        .table_name(table)
        .key("pk", AttributeValue::S(msg.team_id.clone()))
        .key(
            "sk",
            AttributeValue::S(format!("ALERT_TICKET#{}", msg.ticket_id)),
        )
        .send()
        .await
        .ok()
        .and_then(|o| o.item().cloned())?;
    let s = |k: &str| {
        ticket
            .get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let cipher = common::mcp_credentials::Kms {
        client: &state.kms,
        key_id: "",
    };
    let channels = common::alert_notify::notify_target(
        &state.dynamo,
        &cipher,
        table,
        &msg.team_id,
        &s("topic_arn"),
    )
    .await;
    if channels.is_empty() {
        return None;
    }
    let base = super::skills::app_url(&state.config.stage);
    let alert_id = s("alert_id");
    let alert_url = if alert_id.is_empty() {
        String::new()
    } else {
        format!("{base}/alerts/detail?id={alert_id}")
    };
    let title = Some(s("title"))
        .filter(|t| !t.is_empty())
        .unwrap_or_else(|| msg.title.clone());
    Some(AlertTarget {
        channels,
        title,
        alert_url,
    })
}

/// The base a reused pull request (an open one of this branch, or a
/// reopened one) moves to: the branch this run is built on, when that is
/// another open pull request's branch of this repository (the run stacked
/// on it) and the pull request targets something else. A pull request
/// opened before the run stacked kept its old base: its diff showed the
/// other pull request's whole change beside this one, while its description
/// said it was stacked and showed only this change. Any other base (one a
/// person chose, a long-lived branch) is left alone.
pub fn stack_base(
    pr: &serde_json::Value,
    run_base: &str,
    open: &[serde_json::Value],
    owner: &str,
    repo: &str,
) -> Option<String> {
    let current = pr["base"]["ref"].as_str().unwrap_or("");
    if current == run_base || run_base.is_empty() {
        return None;
    }
    let full = format!("{owner}/{repo}");
    let own_head = pr["head"]["ref"].as_str().unwrap_or("");
    open.iter()
        .any(|p| {
            p["head"]["ref"].as_str() == Some(run_base)
                && run_base != own_head
                && p["head"]["repo"]["full_name"]
                    .as_str()
                    .is_some_and(|f| f.eq_ignore_ascii_case(&full))
        })
        .then(|| run_base.to_string())
}

/// Moves a reused pull request onto the run's stacked base ([`stack_base`]).
async fn retarget(github: &GitHubClient, msg: &TicketMessage, pr: &serde_json::Value) {
    if pr["base"]["ref"].as_str() == Some(msg.base_branch.as_str()) {
        return;
    }
    let Ok(open) = github
        .list_open_pulls(&msg.repo_owner, &msg.repo_name)
        .await
    else {
        return;
    };
    let Some(open) = open.as_array() else {
        return;
    };
    let Some(base) = stack_base(pr, &msg.base_branch, open, &msg.repo_owner, &msg.repo_name) else {
        return;
    };
    let number = pr["number"].as_u64().unwrap_or(0);
    match github
        .set_pull_base(&msg.repo_owner, &msg.repo_name, number, &base)
        .await
    {
        Ok(()) => {
            info!(pr_number = number, base = %base, "Moved the pull request onto the branch it is stacked on")
        }
        Err(e) => {
            warn!(pr_number = number, base = %base, error = %e, "Could not move the pull request onto the branch it is stacked on")
        }
    }
}

/// Reopen the branch's prior closed-unmerged PR, if any. A ticket-update
/// re-run force-resets the branch to base, which makes GitHub auto-close the
/// PR ("all commits removed"); once the fresh implementation has pushed new
/// commits, reopening keeps the PR number and its review history instead of
/// creating a new PR every re-run. Failures fall back to PR creation.
async fn reopen_prior_pr(
    github: &GitHubClient,
    msg: &TicketMessage,
    branch: &str,
) -> Option<serde_json::Value> {
    let prior = github
        .find_reopenable_pr_for_branch(&msg.repo_owner, &msg.repo_name, branch)
        .await
        .ok()
        .flatten()?;
    let number = prior.get("number").and_then(|v| v.as_u64())?;
    match github
        .reopen_pull_request(&msg.repo_owner, &msg.repo_name, number)
        .await
    {
        Ok(()) => Some(prior),
        Err(e) => {
            warn!(pr_number = number, error = %e, "Could not reopen prior PR; creating a new one");
            None
        }
    }
}

/// The base merge's commit message, in the team's commit convention with
/// the run's real ticket key.
async fn merge_commit_message(state: &WorkerState, msg: &TicketMessage, branch: &str) -> String {
    super::load_git_conventions(state, &msg.team_id, &msg.ticket_id)
        .await
        .commit_message(
            &super::ticket_tokens(msg),
            &format!("Merge {} into {}", msg.base_branch, branch),
        )
}

/// Merges the base into `branch` with GitHub's merges API only: the base's
/// own commits and nothing of CoderHelm's. True when merged or already up
/// to date, false on a conflict (nothing pushed). The merge commit follows
/// the team's commit convention like every other commit the run makes,
/// with the run's real ticket key.
pub async fn merge_base_clean(
    state: &WorkerState,
    msg: &TicketMessage,
    github: &GitHubClient,
    branch: &str,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    super::shared_branch::check_for(state, github, msg, branch).await?;
    let merge_message = merge_commit_message(state, msg, branch).await;
    github
        .merge_branch(
            &msg.repo_owner,
            &msg.repo_name,
            branch,
            &msg.base_branch,
            &merge_message,
        )
        .await
}

/// Attempt to merge main into the feature branch before creating the PR.
/// If there are conflicts, each file both sides changed is merged three
/// ways (`merge_file_or_why`): mechanically where the changes don't
/// overlap, the model only for an overlapping hunk, and the merged file
/// checked before anything is committed. Returns Ok(true) if conflicts were
/// found and resolved, Ok(false) if no conflicts. A merge that fails its
/// checks pushes nothing: the branch stays as it was, the failure is
/// CoderHelm's own problem (an internal alert), and the error is a
/// [`merge3::Refused`] with the reason.
///
/// Two kinds of file both sides changed never reach a model
/// ([`merge_plan`]). A file a tool writes (a lockfile, a file a generator's
/// config names) takes the base's version and is written again by its tool
/// once the rest is merged (`generators::rewrite_after_merge`); a merge
/// outside any run has no sandbox to do that in, and takes only the merge
/// git makes on its own (`merge3::merge_clean`). A file whose same three
/// versions were refused before is refused again as it was
/// (`merge3::Refusals`, kept on the run), however often the base moves.
///
/// `how` says who settles what code can't: the model here, or the machine
/// the run is on ([`Overlap`]).
pub async fn resolve_conflicts(
    state: &WorkerState,
    msg: &TicketMessage,
    github: &GitHubClient,
    branch: &str,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
    how: Overlap<'_>,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    let merge_message = merge_commit_message(state, msg, branch).await;
    // The machine merged one commit of the base: that one, wherever the
    // base is now.
    let base = match how {
        Overlap::Settled(s) => s.base_sha,
        _ => &msg.base_branch,
    };
    if matches!(how, Overlap::Settled(_)) {
        super::shared_branch::check_for(state, github, msg, branch).await?;
    }
    // Try to merge main into the feature branch
    if !matches!(how, Overlap::Settled(_)) && merge_base_clean(state, msg, github, branch).await? {
        info!(branch, "Branch is up-to-date with base (no conflicts)");
        return Ok(false);
    }

    info!(
        branch,
        "Merge conflicts detected, merging the files both sides changed"
    );

    // Get SHAs for the merge commit parents
    let branch_sha = github
        .get_ref(&msg.repo_owner, &msg.repo_name, branch)
        .await?;
    let base_sha = match how {
        Overlap::Settled(s) => s.base_sha.to_string(),
        _ => {
            github
                .get_ref(&msg.repo_owner, &msg.repo_name, &msg.base_branch)
                .await?
        }
    };

    // Use the compare API to find the merge base and files changed on each side
    let compare = github
        .get_diff(&msg.repo_owner, &msg.repo_name, base, branch)
        .await?;

    let merge_base_sha = compare
        .pointer("/merge_base_commit/sha")
        .and_then(|v| v.as_str())
        .unwrap_or(&base_sha);

    // Get files changed on the BASE side (merge_base → base_branch)
    let base_diff = github
        .get_diff(&msg.repo_owner, &msg.repo_name, merge_base_sha, base)
        .await?;
    let base_changed: std::collections::HashSet<String> = base_diff
        .get("files")
        .and_then(|v| v.as_array())
        .map(|files| {
            files
                .iter()
                .filter_map(|f| f.get("filename").and_then(|v| v.as_str()).map(String::from))
                .collect()
        })
        .unwrap_or_default();

    // Get files changed on the BRANCH side (merge_base → branch)
    let branch_diff = github
        .get_diff(&msg.repo_owner, &msg.repo_name, merge_base_sha, branch)
        .await?;
    let branch_files = branch_diff
        .get("files")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();

    // Only files changed on BOTH sides are actual conflicts
    let conflicting: Vec<&serde_json::Value> = branch_files
        .iter()
        .filter(|f| {
            f.get("filename")
                .and_then(|v| v.as_str())
                .map(|name| base_changed.contains(name))
                .unwrap_or(false)
        })
        .collect();

    info!(
        branch,
        total_branch_files = branch_files.len(),
        base_changed = base_changed.len(),
        conflicting = conflicting.len(),
        "Identified conflicting files (changed on both sides)"
    );

    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    // Every path is laid over the branch's tree as a whole entry, mode and
    // all: a file taken from the base keeps the base's mode (an executable
    // script stays executable, a symbolic link stays a link), and a merged
    // file takes its mode as git merges it (`git_mode::merged`).

    // For files only changed on base (not touched by branch), take the base
    // version: its entry as it is on the base, or its removal. A failed read
    // aborts the resolution instead of passing for a deletion.
    let base_only: Vec<&str> = base_changed
        .iter()
        .filter(|base_file| {
            !branch_files
                .iter()
                .any(|f| f.get("filename").and_then(|v| v.as_str()) == Some(base_file.as_str()))
        })
        .map(String::as_str)
        .collect();
    let on_base = github
        .entries_at(owner, repo, &base_sha, &base_only)
        .await?;

    // For files changed on BOTH sides, do 3-way merge with LLM
    let both: Vec<&str> = conflicting
        .iter()
        .filter_map(|f| f.get("filename").and_then(|v| v.as_str()))
        .collect();
    let ancestors = github
        .entries_at(owner, repo, merge_base_sha, &both)
        .await?;
    let theirs = github.entries_at(owner, repo, &base_sha, &both).await?;
    let ours = github.entries_at(owner, repo, &branch_sha, &both).await?;
    // What the repository's own tools write, and what this pull request's
    // earlier merges were refused on: neither reaches a model.
    let run = merge_run(msg, provider);
    let mut at = MergeAt {
        state,
        msg,
        branch,
        run,
        head: &branch_sha,
        merge_base: merge_base_sha,
        remembered: match run {
            Some(run_id) => load_refusals(state, &msg.team_id, run_id).await,
            None => merge3::Refusals::default(),
        },
    };
    let tools = if both.is_empty() {
        Vec::new()
    } else {
        super::generators::tools(github, owner, repo, branch).await
    };
    // The fixes this pull request's checks needed, and what became of them.
    let mut fixes = if both.is_empty() {
        super::green_fix::InMerge::default()
    } else {
        super::green_fix::InMerge::read(github, owner, repo, branch).await?
    };
    let planned = merge_plan(
        &base_only,
        &on_base,
        &both,
        &ancestors,
        &ours,
        &theirs,
        &Known {
            tools: &tools,
            refused: Some(&at.remembered),
        },
    );
    for path in &planned.kept_branch {
        warn!(
            branch,
            path,
            "Conflict on a path that isn't a text file on both sides; the branch's entry is kept"
        );
    }
    // The same three versions CoderHelm refused before: refused again as it
    // was. No blob is read and no model is asked.
    if let Some(known) = planned.refused.first() {
        info!(
            branch,
            path = %known.path,
            "This merge was refused before with the same three versions; no model is asked again"
        );
        return Err(known.again().into());
    }
    // A file a tool writes is written again by its tool, in the run's
    // sandbox, once the rest is merged. A merge outside any run has no
    // sandbox: such a file takes only the merge git makes on its own.
    // Neither is ever put to a model.
    let (mut regenerate, unrun) = match run {
        Some(_) => (planned.regenerate, Vec::new()),
        None => (Vec::new(), planned.regenerate),
    };
    let mut resolved = planned.take;
    // What only a person's machine settles, when the run is on one.
    let mut left: Vec<String> = match how {
        Overlap::Leave => regenerate.iter().map(|r| r.file.path.clone()).collect(),
        _ => Vec::new(),
    };
    if let Overlap::Settled(s) = how {
        // A lockfile the machine wrote again is taken once every line that
        // neither side had is what the public registry publishes.
        let mut still = Vec::new();
        for r in regenerate {
            let path = r.file.path.clone();
            match settled_tool_file(state, github, owner, repo, &r, s).await {
                Some(text) => {
                    let sha = github.put_blob(owner, repo, text.as_bytes()).await?;
                    resolved.push((path, Some(GitEntry { sha, ..r.entry() })));
                }
                None => still.push(r),
            }
        }
        regenerate = still;
    }
    for r in &regenerate {
        info!(
            branch,
            path = %r.file.path,
            by = %r.by,
            "A file a tool writes takes the base's version; its tool writes it again after the merge"
        );
        resolved.push((r.file.path.clone(), Some(r.entry())));
    }
    let mut by_model = 0;
    let mut unfinished: Vec<Unfinished> = Vec::new();
    let files = planned
        .to_merge
        .into_iter()
        .map(|m| (m, None))
        .chain(unrun.into_iter().map(|r| (r.file, Some(r.by))));
    for (m, tool) in files {
        let versions = m.versions();
        let (path, o, t, mode) = (m.path.as_str(), &m.ours, &m.theirs, m.mode.clone());
        // Read all three versions: merge base, base branch (main), feature
        // branch, by their blobs.
        let text = |b: Vec<u8>| String::from_utf8(b).ok();
        let (Some(main_content), Some(branch_content)) = (
            text(github.blob_bytes(owner, repo, &t.sha).await?),
            text(github.blob_bytes(owner, repo, &o.sha).await?),
        ) else {
            warn!(
                branch,
                path, "Conflict on a file that isn't text; the branch's version is kept"
            );
            continue;
        };
        let ancestor = match &m.ancestor {
            Some(e) => text(github.blob_bytes(owner, repo, &e.sha).await?),
            None => None,
        };

        let shared = match &ancestor {
            Some(a) => a.clone(),
            None => merge3::shared_lines(&branch_content, &main_content),
        };
        let versions_of = super::green_fix::Sides {
            ancestor: &shared,
            base: &main_content,
            branch: &branch_content,
        };
        let merged = match (&tool, how) {
            (None, Overlap::Leave) => {
                match merged_alone(path, ancestor.as_deref(), versions_of, &mut fixes) {
                    Ok(m) => Ok(m),
                    Err(why) => {
                        info!(branch, path, %why, "Left for the run's machine to settle");
                        left.push(path.to_string());
                        continue;
                    }
                }
            }
            (None, Overlap::Settled(s)) => {
                match settled_text(path, ancestor.as_deref(), versions_of, s, &mut fixes) {
                    Ok(FromTheMachine::Whole(m)) => Ok(m),
                    // As below: a coding step puts the fix in.
                    Ok(FromTheMachine::Lacks { ours, text, why }) if run.is_some() => {
                        let sides = super::green_fix::Sides {
                            branch: &ours,
                            ..versions_of
                        };
                        unfinished.push(Unfinished {
                            path: path.to_string(),
                            versions: versions.clone(),
                            lost: fixes.lost_lines(path, sides, &text),
                            sides: [shared.clone(), main_content.clone(), ours.clone()],
                            why: merge3::Refused::own(why),
                        });
                        Ok(merge3::Merged { text, by_model: 0 })
                    }
                    Ok(FromTheMachine::Lacks { why, .. }) | Err(why) => {
                        Err(merge3::Refused::own(why))
                    }
                }
            }
            (None, Overlap::Model) => {
                let sides = |branch| super::green_fix::Sides {
                    ancestor: &shared,
                    base: &main_content,
                    branch,
                };
                let ours = fixes.ours(path, sides(&branch_content));
                let file = super::green_fix::FileInMerge {
                    fixes: &fixes,
                    path,
                    sides: sides(&ours),
                    lacking: Default::default(),
                };
                let merged = merge_file_keeping(
                    state,
                    provider,
                    usage,
                    path,
                    (ancestor.as_deref(), &main_content, &ours),
                    &format!("{} branch", msg.base_branch),
                    &file,
                )
                .await;
                let lacking = file.lacking.lock().unwrap().take();
                match (merged, lacking) {
                    // Only the fix is missing: a coding step puts it in once
                    // the other files are merged.
                    (Err(why), Some(text)) if run.is_some() => {
                        unfinished.push(Unfinished {
                            path: path.to_string(),
                            versions: versions.clone(),
                            lost: fixes.lost_lines(path, sides(&ours), &text),
                            sides: [shared.clone(), main_content.clone(), ours.clone()],
                            why,
                        });
                        Ok(merge3::Merged { text, by_model: 0 })
                    }
                    (merged, _) => merged,
                }
            }
            (Some(by), _) => {
                merge3::merge_clean(path, ancestor.as_deref(), &main_content, &branch_content)
                    .map_err(|why| {
                        merge3::Refused::own(format!(
                            "`{path}` is written by {by}, and this merge is not part of a run \
                             that could run it again: it is merged only where the two sides \
                             don't overlap, never by a model, and {why}"
                        ))
                    })
            }
        };
        let merged = match merged {
            Ok(m) => m,
            Err(why) => return Err(refuse_merge(&mut at, path, versions, &why).await.into()),
        };
        by_model += merged.by_model;

        let sha = github.put_blob(owner, repo, merged.text.as_bytes()).await?;
        resolved.push((
            path.to_string(),
            Some(GitEntry {
                mode,
                kind: "blob".to_string(),
                sha,
            }),
        ));
    }

    if !left.is_empty() {
        left.sort();
        return Err(Box::new(ForTheMachine(
            common::local_runs::api::run::MergeAsk {
                base_sha,
                files: left,
            },
        )));
    }
    if let Overlap::Settled(s) = how {
        // What else the merge needed there (a caller of what the base
        // renamed), laid over the merged tree.
        for (path, change) in s.files {
            if both.contains(&path.as_str()) {
                continue;
            }
            let entry = match change {
                Some((mode, bytes)) => Some(GitEntry {
                    mode: mode.clone(),
                    kind: "blob".into(),
                    sha: github.put_blob(owner, repo, bytes).await?,
                }),
                None => None,
            };
            resolved.retain(|(p, _)| p != path);
            resolved.push((path.clone(), entry));
        }
    }

    if let Some(first) = unfinished.first() {
        let coded = Box::pin(finish_by_coding(
            &at,
            (github, provider),
            usage,
            (&base_sha, &merge_message),
            &resolved,
            &unfinished,
            &fixes,
        ))
        .await;
        match coded {
            Ok(finished) => {
                resolved.retain(|(p, _)| !finished.iter().any(|(f, _)| f == p));
                resolved.extend(finished);
            }
            Err(why) => {
                let versions = first.versions.clone();
                return Err(refuse_merge(&mut at, &first.path, versions, &why)
                    .await
                    .into());
            }
        }
    }

    // Minutes may have passed since it was asked.
    super::shared_branch::check_for(state, github, msg, branch).await?;
    if resolved.is_empty() && !conflicting.is_empty() {
        warn!(
            branch,
            "Conflict detected but no files to resolve — all files matched"
        );
        // Try the merge one more time in case it was transient
        let retry = github
            .merge_branch(
                &msg.repo_owner,
                &msg.repo_name,
                branch,
                &msg.base_branch,
                &merge_message,
            )
            .await?;
        return Ok(retry);
    }

    info!(
        branch,
        resolved = resolved.len(),
        hunks_by_model = by_model,
        "Creating merge commit"
    );

    // Create a proper merge commit with TWO parents — this tells Git the merge is done
    let (_, modes) = github
        .create_merge_commit(
            &msg.repo_owner,
            &msg.repo_name,
            branch,
            &branch_sha,
            &base_sha,
            &format!("{merge_message}{}", fixes.message()),
            &resolved,
        )
        .await?;
    super::green_fix::look_again(github, owner, repo, branch).await;
    let gave_way = fixes.note(&msg.base_branch);
    if let (Some(run_id), false) = (run, gave_way.is_empty()) {
        super::add_progress_note(state, &msg.team_id, run_id, &gave_way).await;
    }
    if let Some(line) = git_mode::note(&modes) {
        info!(branch, changes = %line, "The merge of the base changed file modes, as the base did");
    }

    // The files a tool writes were merged as the base has them: each is
    // written again by its tool, at the merged head, and committed.
    if let (Some(run_id), false) = (run, regenerate.is_empty()) {
        let paths: Vec<String> = regenerate.iter().map(|r| r.file.path.clone()).collect();
        let work = super::generators::LockWork {
            state,
            msg,
            github,
            branch,
            run_id,
            deadline: common::model_stream::time_left()
                .map(|left| std::time::Instant::now() + left),
            provider,
        };
        let note = super::generators::rewrite_after_merge(&work, &paths)
            .await
            .note(&msg.base_branch);
        info!(branch, note = %note, "After the merge: the files their tools write");
        super::add_progress_note(state, &msg.team_id, run_id, &note).await;
    }
    // The conflict is gone: what was refused before is of no use now.
    if let (Some(run_id), false) = (run, at.remembered.is_empty()) {
        keep_refusals(state, &msg.team_id, run_id, &merge3::Refusals::default()).await;
    }

    Ok(true)
}

/// Who settles the lines both sides changed.
#[derive(Clone, Copy)]
pub enum Overlap<'a> {
    /// The team's model, here.
    Model,
    /// Nobody here: the merge stops with what to settle
    /// ([`ForTheMachine`]), and nothing is pushed.
    Leave,
    /// The person's machine did (`local_run::land`).
    Settled(&'a Settled<'a>),
}

/// What a person's machine settled: the base's commit it merged, the files
/// it changed after, and the lockfiles it wrote.
pub struct Settled<'a> {
    pub base_sha: &'a str,
    pub files: &'a [super::local_run::land::Change],
    pub lockfiles: &'a std::collections::BTreeMap<String, String>,
}

/// A merge that needs lines settled where the run is: on its machine.
#[derive(Debug, Clone)]
pub struct ForTheMachine(pub common::local_runs::api::run::MergeAsk);

impl std::fmt::Display for ForTheMachine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "both sides changed {}", self.0.files.join(", "))
    }
}

impl std::error::Error for ForTheMachine {}

/// The merge code makes alone of a file both sides changed, with every fix
/// the pull request's checks needed still in it (`green_fix::InMerge`).
/// `fixes` learns of a fix that gave way only when the merge stands.
fn merged_alone(
    path: &str,
    ancestor: Option<&str>,
    v: super::green_fix::Sides<'_>,
    fixes: &mut super::green_fix::InMerge,
) -> Result<merge3::Merged, String> {
    let mut then = fixes.clone();
    let ours = then.ours(path, v);
    let merged = merge3::merge_clean(path, ancestor, v.base, &ours)?;
    let sides = super::green_fix::Sides { branch: &ours, ..v };
    then.keeps(path, sides, &merged.text)?;
    *fixes = then;
    Ok(merged)
}

/// A file both sides changed, as the machine settled it.
#[derive(Debug)]
enum FromTheMachine {
    Whole(merge3::Merged),
    /// Good but for a fix whose lines have no clear place in it any more.
    /// `ours` is the branch's side it was held to (`InMerge::ours`).
    Lacks {
        ours: String,
        text: String,
        why: String,
    },
}

/// The machine's text of a file both sides changed, held to the checks any
/// merge passes (`merge3::check_merged`); `Err` with why it isn't taken. A
/// fix the pull request's checks needed that it left out is put back, as in
/// a merge a model settles (`InMerge::put_back`).
fn settled_text(
    path: &str,
    ancestor: Option<&str>,
    v: super::green_fix::Sides<'_>,
    s: &Settled<'_>,
    fixes: &mut super::green_fix::InMerge,
) -> Result<FromTheMachine, String> {
    // What code can merge alone is merged by code, whoever else did it.
    if let Ok(m) = merged_alone(path, ancestor, v, fixes) {
        return Ok(FromTheMachine::Whole(m));
    }
    let text = s
        .files
        .iter()
        .rev()
        .find(|(p, _)| p == path)
        .and_then(|(_, c)| c.as_ref())
        .and_then(|(_, b)| String::from_utf8(b.clone()).ok())
        .ok_or_else(|| format!("the machine didn't settle `{path}`"))?;
    let whole = |text| Ok(FromTheMachine::Whole(merge3::Merged { text, by_model: 0 }));
    let checked =
        |ours: &str, text: &str| merge3::check_merged(path, v.ancestor, ours, v.base, text);
    if checked(v.branch, &text).is_ok() && fixes.keeps(path, v, &text).is_ok() {
        return whole(text);
    }
    // A value the base changed itself may stand over the fix: then the
    // merge says which gave way.
    let mut then = fixes.clone();
    let ours = then.ours(path, v);
    checked(&ours, &text)?;
    *fixes = then;
    let sides = super::green_fix::Sides { branch: &ours, ..v };
    let back = fixes
        .put_back(path, sides, &text)
        .and_then(|t| checked(&ours, &t).map(|()| t));
    match back {
        Ok(text) => whole(text),
        Err(why) => Ok(FromTheMachine::Lacks { ours, text, why }),
    }
}

/// The machine's version of a file a tool writes: a lockfile whose new
/// lines are all in the public registry (`lock_check`), any other
/// generated file as the machine's tool wrote it. `None`: its tool writes
/// it again here.
async fn settled_tool_file(
    state: &WorkerState,
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    r: &Regenerate,
    s: &Settled<'_>,
) -> Option<String> {
    use common::local_runs::lock_check;
    let path = r.file.path.as_str();
    if common::lockfile_sync::lock_manager(path).is_none() {
        let (_, bytes) = s.files.iter().rev().find(|(p, _)| p == path)?.1.as_ref()?;
        return String::from_utf8(bytes.clone()).ok();
    }
    let new = s.lockfiles.get(path)?;
    let mut needs = Vec::new();
    for (i, side) in [&r.file.theirs, &r.file.ours].into_iter().enumerate() {
        let text = github.blob_bytes(owner, repo, &side.sha).await.ok()?;
        let of = lock_check::needs(path, &String::from_utf8(text).ok()?, new).ok()?;
        match i {
            0 => needs = of,
            // What either side had already is no news.
            _ => needs.retain(|n| of.contains(n)),
        }
    }
    match lock_check::verify(&state.http, &lock_check::Registries::default(), &needs).await {
        Ok(()) => Some(new.clone()),
        Err(why) => {
            info!(path, %why, "The machine's lockfile wasn't taken; its manager writes it again");
            None
        }
    }
}

/// A file whose merge lacks a fix a failing check needed, and where putting
/// its lines back didn't fit.
struct Unfinished {
    path: String,
    versions: merge3::Versions,
    /// The lines that are missing.
    lost: Vec<String>,
    /// The ancestor's, the base's and the branch's version.
    sides: [String; 3],
    why: merge3::Refused,
}

/// The least time a coding step on a merge is started with.
const CODING_SECS: u64 = 5 * 60;

/// One coding step for the fixes a merge of the base lacks: the merge as far
/// as it got goes on a branch of its own (`run_round::merge_branch`), where
/// the coder is told which lines are missing. What it changed, for the one
/// merge commit; else why nothing is pushed, with what is missing. The step
/// runs once: that refusal is remembered with the file's versions.
async fn finish_by_coding(
    at: &MergeAt<'_>,
    (github, provider): (&GitHubClient, &ModelProvider),
    usage: &mut TokenUsage,
    (base_sha, message): (&str, &str),
    resolved: &[(String, Option<GitEntry>)],
    unfinished: &[Unfinished],
    fixes: &super::green_fix::InMerge,
) -> Result<Vec<(String, Option<GitEntry>)>, merge3::Refused> {
    let (msg, base) = (at.msg, &at.msg.base_branch);
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let budget = std::time::Duration::from_secs(common::run_round::BUDGET_SECS);
    let left = common::model_stream::time_left().map_or(budget, |l| l.min(budget));
    if left.as_secs() < CODING_SECS {
        return Err(merge3::Refused::own(format!(
            "this step has too little time left to put the fix back ({})",
            unfinished[0].why
        )));
    }
    let failed = |e: Box<dyn std::error::Error + Send + Sync>| {
        merge3::Refused::own(format!("the fix couldn't be put back ({e})"))
    };
    if let Some(run_id) = at.run {
        let names: Vec<String> = unfinished.iter().map(|u| format!("`{}`", u.path)).collect();
        let note = format!(
            "`{base}` changed the lines of a fix a failing check needed in {}. CoderHelm works \
             the fix into `{base}`'s version before it pushes the merge.",
            names.join(", ")
        );
        super::add_progress_note(at.state, &msg.team_id, run_id, &note).await;
    }
    let wip = common::run_round::merge_branch(at.branch);
    github
        .create_branch(owner, repo, &wip, at.branch)
        .await
        .map_err(failed)?;
    let done = async {
        github
            .create_merge_commit(owner, repo, &wip, at.head, base_sha, message, resolved)
            .await
            .map_err(failed)?;
        let (tasks, feedback) = coding_ask(base, unfinished);
        let plan = super::plan::PlanResult {
            proposal: String::new(),
            design: String::new(),
            tasks,
            spec: String::new(),
            repo_tasks: Vec::new(),
            fix: None,
        };
        let deadline = std::time::Instant::now() + left - std::time::Duration::from_secs(60);
        let cache = super::FileCache::new();
        let step = super::implement::run(
            at.state,
            msg,
            github,
            &plan,
            &wip,
            &[],
            "",
            Some(&feedback),
            "medium",
            provider,
            usage,
            &cache,
            at.run,
            Some(deadline),
            super::write_guard::RoundFor::CiFix,
        );
        let changed = Box::pin(step).await.map_err(failed)?.files_modified;
        for u in unfinished {
            let now = github
                .read_file_live(owner, repo, &u.path, &wip)
                .await
                .map_err(failed)?;
            let [ancestor, theirs, branch] = &u.sides;
            let sides = super::green_fix::Sides {
                ancestor,
                base: theirs,
                branch,
            };
            let gone = merge3::lost_symbols(ancestor, theirs, &now);
            if gone.is_empty() && fixes.keeps(&u.path, sides, &now).is_ok() {
                continue;
            }
            let missing = if gone.is_empty() {
                format!("the fix's lines: {}", quoted(&u.lost))
            } else {
                format!("what `{base}` added: {}", gone.join(", "))
            };
            return Err(merge3::Refused {
                why: format!(
                    "missing in `{}`: {missing}. `{base}`'s version and a fix a failing check \
                     needed couldn't be brought together, not by a coding step either",
                    u.path
                ),
                contested: None,
                again: merge3::Again::Settled,
            });
        }
        let paths: Vec<&str> = changed.iter().map(String::as_str).collect();
        let mut there = github
            .entries_at(owner, repo, &wip, &paths)
            .await
            .map_err(failed)?;
        let entry = |p: &String| (p.clone(), there.remove(p));
        Ok(changed.iter().map(entry).collect())
    }
    .await;
    if let Err(e) = github.delete_branch(owner, repo, &wip).await {
        warn!(branch = %wip, error = %e, "Could not delete the merge's own branch");
    }
    done
}

/// Lines of code as a sentence names them.
fn quoted(lines: &[String]) -> String {
    let each: Vec<String> = lines
        .iter()
        .map(|l| format!("`{}`", common::truncate_str(l.trim(), 160)))
        .collect();
    each.join(", ")
}

/// The coding step's tasks and what it is told must stay.
fn coding_ask(base: &str, unfinished: &[Unfinished]) -> (String, String) {
    let mut tasks = String::new();
    let mut feedback = format!(
        "This branch holds the merge of `{base}` into the pull request's branch. One thing is \
         missing: a fix that a failing check needed. `{base}` changed the code around it, so its \
         lines no longer fit where they were. Work each fix into the code as it is now. Keep \
         everything `{base}` brought, leave every test asking as much as it does, and change \
         nothing else.\n"
    );
    for u in unfinished {
        tasks.push_str(&format!(
            "- [ ] `{}`: [modify] Work the fix into the merged code\n",
            u.path
        ));
        feedback.push_str(&format!(
            "\n- `{}` must have what these lines did: {}",
            u.path,
            quoted(&u.lost)
        ));
    }
    (tasks, feedback)
}

/// The run a merge belongs to: the one riding on the message, else the one
/// the provider works for. `None` for a merge outside any run.
fn merge_run<'a>(msg: &'a TicketMessage, provider: &'a ModelProvider) -> Option<&'a str> {
    msg.continuation_run_id
        .as_deref()
        .filter(|r| !r.is_empty())
        .or(Some(provider.scope.run_id.as_str()).filter(|r| !r.is_empty()))
}

/// Where a conflicted merge runs, for what a refusal says and keeps.
struct MergeAt<'a> {
    state: &'a WorkerState,
    msg: &'a TicketMessage,
    branch: &'a str,
    /// The run the merge belongs to, when there is one.
    run: Option<&'a str>,
    /// The branch's head.
    head: &'a str,
    /// The commit the branch and its base parted at.
    merge_base: &'a str,
    /// The run's refused merges, as its record keeps them.
    remembered: merge3::Refusals,
}

/// The merges of the run's pull request refused before (`merge3::Refusals`
/// on the run record). None when the record can't be read: the merge then
/// goes on as a first try.
async fn load_refusals(state: &WorkerState, team_id: &str, run_id: &str) -> merge3::Refusals {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", super::attr_s(team_id))
        .key("run_id", super::attr_s(run_id))
        .projection_expression("#mr")
        .expression_attribute_names("#mr", merge3::REFUSED_FIELD)
        .send()
        .await;
    match item {
        Ok(out) => out
            .item()
            .and_then(|i| i.get(merge3::REFUSED_FIELD))
            .and_then(|v| v.as_s().ok())
            .map(|json| merge3::Refusals::parse(json))
            .unwrap_or_default(),
        Err(e) => {
            warn!(run_id, error = %e, "Could not read the run's refused merges");
            merge3::Refusals::default()
        }
    }
}

/// Writes the run's refused merges (none: the field goes).
async fn keep_refusals(state: &WorkerState, team_id: &str, run_id: &str, kept: &merge3::Refusals) {
    let req = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", super::attr_s(team_id))
        .key("run_id", super::attr_s(run_id))
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_names("#mr", merge3::REFUSED_FIELD);
    let req = if kept.is_empty() {
        req.update_expression("REMOVE #mr")
    } else {
        req.update_expression("SET #mr = :mr")
            .expression_attribute_values(":mr", super::attr_s(&kept.to_json()))
    };
    if let Err(e) = req.send().await {
        warn!(run_id, error = %e, "Could not write the run's refused merges");
    }
}

/// A merge of the base that failed its checks: nothing is pushed, the
/// branch stays as it was, and the failure is CoderHelm's own problem (an
/// internal alert, and a line on the run page when the run is known). The
/// error says why, for the caller's stop reason. A refusal no other try can
/// change (`merge3::Again::Settled`) is kept on the run with the file's
/// three versions, so the same three are never put to a model again.
async fn refuse_merge(
    at: &mut MergeAt<'_>,
    path: &str,
    versions: merge3::Versions,
    why: &merge3::Refused,
) -> merge3::Refused {
    let (state, msg, branch) = (at.state, at.msg, at.branch);
    let text = format!(
        "CoderHelm did not push its merge of `{}` into `{branch}`: `{path}` was not merged \
         ({why}). The branch is unchanged.",
        msg.base_branch
    );
    let own = common::person_only::OwnProblem {
        subject: common::person_only::OwnSubject::Tooling,
        text: text.clone(),
    };
    match at.run {
        Some(run_id) => super::own_problems::record(state, &msg.team_id, run_id, &own).await,
        None => {
            super::own_problems::alert(state, &msg.team_id, "", own.subject.code(), &own.text).await
        }
    }
    let refused = merge3::Refused {
        why: text,
        contested: why.contested.clone(),
        again: why.again,
    };
    if let (Some(run_id), true) = (at.run, refused.settled()) {
        at.remembered
            .remember(path, versions, (at.head, at.merge_base), &refused);
        keep_refusals(state, &msg.team_id, run_id, &at.remembered).await;
    }
    refused
}

/// A path both sides changed whose two versions are text files: merged
/// three ways (`merge_file_or_why`), and the result is committed with
/// `mode`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToMerge {
    pub path: String,
    /// The common ancestor's version, when it is a file.
    pub ancestor: Option<GitEntry>,
    pub ours: GitEntry,
    pub theirs: GitEntry,
    /// The merged file's mode (`git_mode::merged`).
    pub mode: String,
}

impl ToMerge {
    /// The three versions by their blobs: what the merge is a function of.
    pub fn versions(&self) -> merge3::Versions {
        merge3::Versions {
            ancestor: self
                .ancestor
                .as_ref()
                .map(|e| e.sha.clone())
                .unwrap_or_default(),
            ours: self.ours.sha.clone(),
            theirs: self.theirs.sha.clone(),
        }
    }
}

/// A path both sides changed that a tool writes (a lockfile, a file a
/// generator's config names): never sent to a model. In a run, the base's
/// version is laid over the branch's tree and the tool writes the file
/// again at the merged head (`generators::rewrite_after_merge`). A merge
/// outside any run has no sandbox for the tool: it takes only the merge git
/// makes on its own (`merge3::merge_clean`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Regenerate {
    /// The path and its three versions.
    pub file: ToMerge,
    /// The tool that writes it, as a person reads it.
    pub by: String,
}

impl Regenerate {
    /// What the merge lays over the branch's tree for it in a run: the
    /// base's entry, with the mode git merges the path to.
    pub fn entry(&self) -> GitEntry {
        GitEntry {
            mode: self.file.mode.clone(),
            ..self.file.theirs.clone()
        }
    }
}

/// What a conflicted merge knows beyond the two trees.
#[derive(Debug, Clone, Copy, Default)]
pub struct Known<'a> {
    /// The repository's own generators and its lockfiles' package managers
    /// (`generators::tools`).
    pub tools: &'a [super::generators::Generator],
    /// The merges of this pull request refused before, by their three
    /// versions.
    pub refused: Option<&'a merge3::Refusals>,
}

/// What resolving a conflicted merge of the base lays over the branch's
/// tree, before any file both sides changed is merged.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MergePlan {
    /// Whole entries, mode and all (`None` removes the path).
    pub take: Vec<(String, Option<GitEntry>)>,
    /// Paths for the three way merge.
    pub to_merge: Vec<ToMerge>,
    /// Paths where the branch's entry stands though both changed it: a
    /// symbolic link or a submodule on one side is never merged as text.
    pub kept_branch: Vec<String>,
    /// Paths both changed that a tool writes ([`Regenerate`]): never a
    /// model's.
    pub regenerate: Vec<Regenerate>,
    /// Paths both changed whose merge of these same three versions was
    /// refused before: refused again as it was, with no model asked.
    pub refused: Vec<merge3::RefusedMerge>,
}

/// The plan of a conflicted merge of the base into the branch, from the
/// paths' entries: `base_only` are the paths only the base changed (their
/// entries on the base in `on_base`), `both` the paths both changed (their
/// entries at the common ancestor, on the branch and on the base). A path
/// taken from the base keeps the base's mode; a path either side deleted
/// keeps the branch's decision (its tree already holds it); a path whose
/// content is the same on both sides takes only the merged mode. Of the
/// text files both changed differently, one a tool of `known` writes goes
/// to that tool ([`Regenerate`]), one whose three versions were refused
/// before is refused again, and only the rest are merged.
pub fn merge_plan(
    base_only: &[&str],
    on_base: &HashMap<String, GitEntry>,
    both: &[&str],
    ancestors: &HashMap<String, GitEntry>,
    ours: &HashMap<String, GitEntry>,
    theirs: &HashMap<String, GitEntry>,
    known: &Known<'_>,
) -> MergePlan {
    let mut out = MergePlan::default();
    for path in base_only {
        out.take
            .push((path.to_string(), on_base.get(*path).cloned()));
    }
    let text_file = |e: &GitEntry| e.kind == "blob" && git_mode::is_file(&e.mode);
    for path in both {
        let a = ancestors.get(*path);
        let (Some(o), Some(t)) = (ours.get(*path), theirs.get(*path)) else {
            continue;
        };
        if o == t {
            continue;
        }
        let mode = git_mode::merged(
            a.map(|e| e.mode.as_str()),
            Some(o.mode.as_str()),
            Some(t.mode.as_str()),
        )
        .unwrap_or_else(|| o.mode.clone());
        if o.sha == t.sha {
            if mode != o.mode && git_mode::is_file(&mode) && text_file(o) {
                out.take
                    .push((path.to_string(), Some(GitEntry { mode, ..o.clone() })));
            }
            continue;
        }
        if !text_file(o) || !text_file(t) {
            out.kept_branch.push(path.to_string());
            continue;
        }
        let planned = ToMerge {
            path: path.to_string(),
            ancestor: a.filter(|e| text_file(e)).cloned(),
            ours: o.clone(),
            theirs: t.clone(),
            mode,
        };
        // Two versions of a file a tool writes are never put to a model:
        // the tool writes the one that fits the merged tree.
        if let Some(tool) = super::generators::writer_of(known.tools, path) {
            out.regenerate.push(Regenerate {
                file: planned,
                by: tool.name.clone(),
            });
            continue;
        }
        match known
            .refused
            .and_then(|r| r.same(path, &planned.versions()))
        {
            Some(before) => out.refused.push(before.clone()),
            None => out.to_merge.push(planned),
        }
    }
    out
}

/// Merges two versions of `path`, keeping both sides' work: `main_content`
/// (the `their_label` version) and `branch_content` (the change's), from
/// `ancestor` when known. `None` when the merge can't be made safely
/// ([`merge_file_or_why`] says why).
#[allow(clippy::too_many_arguments)]
pub async fn merge_file(
    state: &WorkerState,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
    path: &str,
    ancestor: Option<&str>,
    their_label: &str,
    main_content: &str,
    branch_content: &str,
) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
    Ok(merge_file_or_why(
        state,
        provider,
        usage,
        path,
        ancestor,
        their_label,
        main_content,
        branch_content,
    )
    .await
    .ok()
    .map(|m| m.text))
}

/// The three way merge of `path` (`merge3::merge_text`): every change only
/// one side made applied mechanically, the model asked only about a hunk
/// both changed differently (that hunk alone), and the merged file checked
/// (no prose or markers, both sides' changes kept, it parses) before it is
/// returned. A merge that fails its checks is refused with the reason;
/// nothing of it is committed. A lockfile is its package manager's to
/// write: it takes only the merge git makes on its own
/// (`merge3::merge_clean`), and never reaches a model.
#[allow(clippy::too_many_arguments)]
pub async fn merge_file_or_why(
    state: &WorkerState,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
    path: &str,
    ancestor: Option<&str>,
    their_label: &str,
    main_content: &str,
    branch_content: &str,
) -> Result<merge3::Merged, merge3::Refused> {
    let sides = (ancestor, main_content, branch_content);
    merge_file_keeping(
        state,
        provider,
        usage,
        path,
        sides,
        their_label,
        &merge3::Nothing,
    )
    .await
}

/// [`merge_file_or_why`], where the merged file must also pass `keeps`.
async fn merge_file_keeping(
    state: &WorkerState,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
    path: &str,
    (ancestor, main_content, branch_content): (Option<&str>, &str, &str),
    their_label: &str,
    keeps: &dyn merge3::Keeps,
) -> Result<merge3::Merged, merge3::Refused> {
    if let Some(manager) = common::lockfile_sync::lock_manager(path) {
        let merged =
            merge3::merge_clean(path, ancestor, main_content, branch_content).map_err(|why| {
                merge3::Refused::own(format!(
                    "`{path}` is a lockfile, written by {manager}: it is merged only where the \
                     two sides don't overlap, never by a model, and {why}"
                ))
            });
        match &merged {
            Ok(_) => info!(path, "Merged a lockfile where the two sides don't overlap"),
            Err(why) => warn!(path, %why, "The merge failed its checks; nothing is committed"),
        }
        return merged;
    }
    let mut model = HunkByModel {
        state,
        provider,
        usage,
    };
    let merged = merge3::merge_text_keeping(
        path,
        ancestor,
        main_content,
        branch_content,
        their_label,
        keeps,
        &mut model,
    )
    .await;
    match &merged {
        Ok(m) => info!(path, by_model = m.by_model, "Merged both sides' changes"),
        Err(why) => warn!(path, %why, "The merge failed its checks; nothing is committed"),
    }
    merged
}

/// The model, asked about one conflicting hunk (`merge3::hunk_prompt`).
struct HunkByModel<'a> {
    state: &'a WorkerState,
    provider: &'a ModelProvider,
    usage: &'a mut TokenUsage,
}

#[async_trait::async_trait]
impl merge3::HunkModel for HunkByModel<'_> {
    /// One request for one hunk (`provider::converse_whole`). The merge
    /// measured the hunk before it came here (`merge3::Room`); a reply
    /// that stopped at the output limit all the same goes back as cut, and
    /// the merge refuses it at once.
    async fn resolve(&mut self, ask: &merge3::HunkAsk) -> Result<merge3::HunkReply, String> {
        let system = merge3::hunk_system(&ask.path, &ask.their_label);
        let answer = provider::converse_whole(
            self.state,
            self.provider,
            common::agent_policy::Agent::Coder,
            self.provider.primary_model_id(),
            &system,
            &merge3::hunk_prompt(ask),
            self.usage,
            llm::ConverseOptions {
                max_turns: 1,
                max_tokens: merge3::REPLY_MAX_TOKENS as i32,
                deadline: None,
                effort: None,
            },
        )
        .await
        .map_err(|e| e.to_string())?;
        Ok(merge3::HunkReply {
            cut: answer.stop.cut(),
            text: answer.text,
        })
    }
}

/// Strip a wrapping markdown code fence the model may have added despite
/// instructions ("```lang\n…\n```"). Inner fences are left untouched.
fn strip_code_fences(s: &str) -> String {
    let trimmed = s.trim();
    // Only strip a WRAPPING fence: starts with ``` AND ends with ```.
    // A file that legitimately begins with a fence (markdown docs) but has
    // content after its last fence must pass through untouched.
    if let Some(rest) = trimmed.strip_prefix("```") {
        if let Some(inner) = rest.strip_suffix("```") {
            let after_lang = inner.find('\n').map(|i| i + 1).unwrap_or(0);
            return inner[after_lang..].trim_end().to_string() + "\n";
        }
    }
    s.to_string()
}

/// The PR description writer's system prompt: the team's voice and
/// standards, then its instructions (the sections a PR must have, say),
/// which win over the default structure.
fn writer_system(voice_block: &str, standards_block: &str, team_instructions: &str) -> String {
    format!(
        "You are writing a pull request description. Be concise and technical. Return only markdown. {own_words}{shape}{voice_block}{standards_block}{team}",
        own_words = common::steer::STAYS_HERE,
        shape = common::pr_body::SHAPE_RULE,
        team = super::team_instructions_block(team_instructions),
    )
}

/// True when GitHub refused a write as invalid (422 Validation Failed: a
/// body or title too long, a field it doesn't take), not for its rate
/// limit or an outage: those keep their own error so the run waits.
pub fn is_validation_refusal(err: &str) -> bool {
    err.contains("422") && err.contains("Validation Failed")
}

/// GitHub's refusal, in plain words: "GitHub refused to {what}: body is too
/// long (maximum is 65536 characters)". Read from the JSON GitHub answers
/// with (its most specific message per field); the status line when there
/// is none.
pub fn refusal_words(what: &str, err: &str) -> String {
    let json = err
        .find('{')
        .and_then(|i| serde_json::from_str::<serde_json::Value>(&err[i..]).ok());
    let mut said: Vec<String> = vec![];
    if let Some(v) = &json {
        for e in v["errors"].as_array().into_iter().flatten() {
            let m = e["message"]
                .as_str()
                .map(String::from)
                .or_else(|| {
                    let field = e["field"].as_str()?;
                    let code = e["code"].as_str().unwrap_or("invalid");
                    Some(format!("{field} is {}", code.replace('_', " ")))
                })
                .unwrap_or_default();
            let m = m.trim().to_string();
            if m.is_empty() {
                continue;
            }
            // "body is too long" and "body is too long (maximum is ...)":
            // the longer one says it all.
            if let Some(i) = said.iter().position(|s| m.starts_with(s.as_str())) {
                said[i] = m;
            } else if !said.iter().any(|s| s.starts_with(&m)) {
                said.push(m);
            }
        }
        if said.is_empty() {
            if let Some(m) = v["message"].as_str() {
                said.push(m.to_string());
            }
        }
    }
    if said.is_empty() {
        let line = err.split(" for url").next().unwrap_or(err);
        said.push(common::truncate_str(line.trim(), 300).to_string());
    }
    format!("GitHub refused to {what}: {}", said.join("; "))
}

/// The description when nobody can say whether the written one quotes what
/// somebody wrote to the run. The next push writes it again.
const PLAIN_DESCRIPTION: &str = "This pull request makes the changes its ticket asks for. The \
                                 commits and the diff show each of them.";

/// The PR's title: the team's template, or `{ticket}: {title}` (cut to 72
/// characters) as always.
pub(crate) fn pr_title(
    conventions: &common::git_conventions::GitConventions,
    tokens: &common::git_conventions::Tokens,
    msg: &TicketMessage,
) -> String {
    // A security fix's title is already in its conventional form
    // (`fix(deps): bump <pkg> <a> to <b> [SECURITY] (<id>)`).
    if common::security_fixes::is_ticket(&msg.ticket_id) && !msg.title.is_empty() {
        return msg.title.clone();
    }
    if let Some(t) = &conventions.pr_title {
        return common::git_conventions::pr_title(t, tokens);
    }
    let title = match msg.source {
        TicketSource::Github => format!("#{}: {}", msg.issue_number, msg.title),
        TicketSource::Jira | TicketSource::Alert | TicketSource::Task => {
            format!("{}: {}", msg.ticket_id, msg.title)
        }
    };
    if title.len() > 72 {
        // char-boundary-safe: String::truncate panics mid-codepoint, and
        // ticket titles routinely contain em-dashes/emoji.
        format!("{}...", common::truncate_str(&title, 69))
    } else {
        title
    }
}

/// The message of the one commit a run's work is squashed into: the team's
/// commit template (its `{summary}` from the ticket's title), or
/// `{ticket}: {title}` as always.
fn squash_message(
    conventions: &common::git_conventions::GitConventions,
    tokens: &common::git_conventions::Tokens,
    msg: &TicketMessage,
) -> String {
    if common::security_fixes::is_ticket(&msg.ticket_id) && !msg.title.is_empty() {
        return msg.title.clone();
    }
    if let Some(t) = &conventions.commit {
        return common::git_conventions::commit(t, tokens);
    }
    format!(
        "{}: {}",
        match msg.source {
            TicketSource::Github => format!("#{}", msg.issue_number),
            TicketSource::Jira | TicketSource::Alert | TicketSource::Task => msg.ticket_id.clone(),
        },
        msg.title
    )
}

/// What the writer is told about the run's evidence: report it, never call
/// something unverified that a lookup answered. Empty when the run gathered
/// none.
fn evidence_instructions(evidence: &str) -> String {
    if evidence.trim().is_empty() {
        return String::new();
    }
    format!(
        "\n{evidence}\n\
         Add an **Evidence** list at the end of the Verification section: each fact about another system the change \
         relies on, on its own line that starts `- Confirmed:` (the lookup that confirmed it and \
         what came back: the field and its value, as the lookup returned it) or `- Unconfirmed:` \
         (what nothing confirmed, and why: a missing source, or a lookup marked FAILED or EMPTY, \
         which confirms nothing); how many records the change affects, where they were counted, \
         and the few examples named above. Take these only from the lookups and notes above, \
         never from guesses. Never write that something was not verified, not measured or \
         unconfirmed when the lookups above answer it; when the notes say no connected source \
         could answer something, say which source is missing.\n{REAL_DATA}"
    )
}

/// What the writer is told about the change shown on real data (see
/// `feature::data_rules`).
const REAL_DATA: &str = "When the notes have a `Before and after:` list, add **Before and after \
     on real data** to the Verification section, before the Evidence list: one line per record \
     from that list (the records the ticket names, then the edge cases such as ties and nulls), \
     each with its id, what it was before, what it is after and which result it ends with, \
     exactly as the notes and lookups give them. When the notes say no data source could reach \
     the data, write exactly that there, naming the missing source. Never invent a record or a \
     value.\n";

fn format_diff_summary(diff: &serde_json::Value) -> String {
    let files = match diff.get("files").and_then(|v| v.as_array()) {
        Some(f) => f,
        None => return "(no changes)".to_string(),
    };

    files
        .iter()
        .map(|f| {
            let path = f.get("filename").and_then(|v| v.as_str()).unwrap_or("");
            let status = f
                .get("status")
                .and_then(|v| v.as_str())
                .unwrap_or("modified");
            let adds = f.get("additions").and_then(|v| v.as_u64()).unwrap_or(0);
            let dels = f.get("deletions").and_then(|v| v.as_u64()).unwrap_or(0);
            format!("- {path} ({status}: +{adds}/-{dels})")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The diff the PR body writer reads. It previously saw a 1.2k excerpt per
/// file, so descriptions were written from part of the change; now it reads
/// every patch whole (lockfiles and generated files are named, not shown),
/// and anything still left out is named so the writer knows it didn't see it.
pub(super) fn format_diff_patches(diff: &serde_json::Value) -> String {
    const PER_FILE: usize = 40_000;
    const TOTAL: usize = 150_000;
    let files = match diff.get("files").and_then(|v| v.as_array()) {
        Some(f) => f,
        None => return String::new(),
    };
    let mut out = String::new();
    let mut named_only: Vec<String> = Vec::new();
    for f in files {
        let path = f.get("filename").and_then(|v| v.as_str()).unwrap_or("");
        let Some(patch) = f.get("patch").and_then(|v| v.as_str()) else {
            // Binary, or too large for the API to return a patch.
            named_only.push(format!("{path} (no patch from GitHub)"));
            continue;
        };
        if is_lockfile(path) {
            named_only.push(format!("{path} (lockfile)"));
            continue;
        }
        if out.len() + patch.len().min(PER_FILE) > TOTAL {
            named_only.push(format!("{path} (over the size budget)"));
            continue;
        }
        let excerpt = common::truncate_str(patch, PER_FILE);
        let marker = if excerpt.len() < patch.len() {
            format!("\n[… cut at {PER_FILE} characters of {} …]", patch.len())
        } else {
            String::new()
        };
        out.push_str(&format!("\n### {path}\n```diff\n{excerpt}{marker}\n```\n"));
    }
    if !named_only.is_empty() {
        out.push_str(
            "\nChanged but not shown above (don't describe what's in them beyond the name):\n",
        );
        for n in named_only {
            out.push_str(&format!("- {n}\n"));
        }
    }
    out
}

fn is_lockfile(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    matches!(
        name,
        "package-lock.json"
            | "yarn.lock"
            | "pnpm-lock.yaml"
            | "Cargo.lock"
            | "poetry.lock"
            | "Pipfile.lock"
            | "uv.lock"
            | "Gemfile.lock"
            | "composer.lock"
            | "go.sum"
            | "bun.lockb"
    )
}

/// CoderHelm's own sections for a new description: the blocks the change
/// copied, every step outside this PR with its owner, and Open items. The
/// merge order is added once every PR of a multi-repo run exists
/// ([`link_siblings`]).
/// Puts `items` under the Open items of a pull request that is already open.
/// The rest of the description stays as it is.
pub async fn put_open_items(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    number: u64,
    body: &str,
    items: &[super::proof::Finding],
) {
    let (mut owned, rest) = super::completeness::take_owned(body);
    owned.open_items = super::proof::gaps_section(items);
    let unfinished = super::proof::unfinished_section(items);
    if !unfinished.is_empty() {
        owned.unfinished = unfinished;
    }
    let out = super::completeness::assemble(&rest, &owned);
    if out != body {
        if let Err(e) = crate::passes::description::save(github, owner, repo, number, &out).await {
            warn!(pr_number = number, error = %e, "Could not list the open items on the PR");
        }
    }
}

/// The description once the checks have run on the open pull request: what
/// they found goes in CoderHelm's own sections, from what they checked and not
/// through the writer, so this costs no model call. The holds that keep it a
/// draft are registered here.
pub async fn apply_checks(
    state: &WorkerState,
    msg: &TicketMessage,
    github: &GitHubClient,
    run_id: &str,
    plan: &PlanResult,
    number: u64,
    proof: &Proof<'_>,
) {
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    if let Some(t) = proof.test_fix {
        super::test_fix::register_pr(state, msg, run_id, number, t).await;
    }
    if let Some(f) = proof.feature {
        super::feature::register_pr(state, msg, run_id, number, f).await;
    }
    let body = match github
        .get_pull_request(&msg.repo_owner, &msg.repo_name, number)
        .await
    {
        Ok(p) => p["body"].as_str().unwrap_or("").to_string(),
        Err(e) => {
            warn!(pr_number = number, error = %e, "Could not read the PR to add the checks' results");
            return;
        }
    };
    let out = with_checks(&body, plan, proof, &repo);
    if out != body {
        if let Err(e) =
            crate::passes::description::save(github, &msg.repo_owner, &msg.repo_name, number, &out)
                .await
        {
            warn!(pr_number = number, error = %e, "Could not add the checks' results to the PR");
        }
    }
    // What the reviewer reads first, from the diff and the head's recorded
    // check results as they stand now.
    super::reviewer_guide::refresh(github, &msg.repo_owner, &msg.repo_name, number).await;
    // This step may have pushed (a settle check's take-out, a regenerated
    // lockfile) since the description was built: everything computed from
    // the branch is of this head before the step ends.
    crate::passes::description::reconcile(
        state,
        github,
        &msg.team_id,
        &msg.repo_owner,
        &msg.repo_name,
        number,
        &msg.ticket_id,
    )
    .await;
}

/// Heading over what only a person can check, when the checks found some.
const MANUAL_HEADING: &str = "**Check by hand**";

/// [`apply_checks`]'s description. Running it twice gives the same text.
fn with_checks(body: &str, plan: &PlanResult, proof: &Proof<'_>, repo: &str) -> String {
    let (owned, rest) = super::completeness::take_owned(body);
    let rest = match proof.test_fix {
        Some(t) => super::test_fix::shape_body(rest, t),
        None => rest,
    };
    let rest = match proof.feature {
        Some(f) => super::feature::shape_body(rest, f),
        None => rest,
    };
    let rest = match proof.habits {
        Some(h) => super::habits_check::shape_body(rest, &super::habits_check::section(plan, h)),
        None => rest,
    };
    let rest = if !proof.manual.trim().is_empty() && !rest.contains(MANUAL_HEADING) {
        format!(
            "{}\n\n{MANUAL_HEADING}\n{}",
            rest.trim_end(),
            proof.manual.trim()
        )
    } else {
        rest
    };
    let mut new = owned_sections(plan, proof, repo);
    // What the run put there since the pull request opened stays.
    new.review_fixes = owned.review_fixes;
    new.open_findings = owned.open_findings;
    new.objections = owned.objections;
    new.merge_order = owned.merge_order;
    new.reviewer_guide = owned.reviewer_guide;
    new.ci_notes = owned.ci_notes;
    new.elsewhere = owned.elsewhere;
    if new.mirrors.is_empty() {
        new.mirrors = owned.mirrors;
    }
    super::completeness::assemble(&rest, &new)
}

fn owned_sections(plan: &PlanResult, proof: &Proof<'_>, repo: &str) -> super::completeness::Owned {
    let small_test_fix = proof.test_fix.is_some_and(|t| t.small);
    super::completeness::Owned {
        links: proof.links.to_string(),
        mirrors: super::completeness::mirrors_section(proof.mirrors),
        merge_order: String::new(),
        not_in_pr: super::completeness::for_people_section(
            &super::fix_location::not_in_pr_steps(plan.fix.as_ref(), repo),
            if small_test_fix {
                &[][..]
            } else {
                plan.fix.as_ref().map_or(&[][..], |d| &d.questions)
            },
        ),
        review_fixes: String::new(),
        settled: proof.settled.to_string(),
        // A person's, never the plan's.
        asked: String::new(),
        open_findings: String::new(),
        objections: String::new(),
        draft_status: String::new(),
        elsewhere: String::new(),
        // Built from the diff and the head's checks (`reviewer_guide`), and
        // from a red check's judgement (`flaky`): never from the plan.
        reviewer_guide: String::new(),
        ci_notes: String::new(),
        // A small failing-test fix carries no open items or questions.
        open_items: if small_test_fix {
            String::new()
        } else {
            proof.gaps.to_string()
        },
        unfinished: proof.unfinished.to_string(),
    }
}

/// Where a rewrite's account of what it changed starts.
const CHANGES_MARK: &str = "---CHANGES---";

/// Splits a rewrite into the description and its list of what changed (one
/// item per bullet after [`CHANGES_MARK`]).
fn split_changes(text: &str) -> (String, Vec<String>) {
    let Some(at) = text.find(CHANGES_MARK) else {
        return (text.trim().to_string(), Vec::new());
    };
    let changes = text[at + CHANGES_MARK.len()..]
        .lines()
        .map(|l| l.trim().trim_start_matches(['-', '*']).trim())
        .filter(|l| !l.is_empty())
        .map(String::from)
        .collect();
    (text[..at].trim().to_string(), changes)
}

/// Whether `new` keeps every CoderHelm marker `old` has: a rewrite that lost
/// one would lose the section it wraps, or CI's mark on an item.
fn keeps_markers(old: &str, new: &str) -> bool {
    old.lines()
        .flat_map(|l| l.match_indices("<!-- ").map(move |(i, _)| &l[i..]))
        .filter_map(|m| m.find("-->").map(|e| &m[..e + 3]))
        .filter(|m| m.contains("coderhelm:"))
        .all(|m| new.matches(m).count() >= old.matches(m).count())
}

/// The instructions for a rewrite a person asked for.
fn request_block(requests: &[String]) -> String {
    if requests.is_empty() {
        return String::new();
    }
    let asks: String = requests
        .iter()
        .map(|r| {
            let words = r.split_whitespace().collect::<Vec<_>>().join(" ");
            format!("- {}\n", common::asked_words::without_marks(&words))
        })
        .collect();
    format!(
        "\n## What a person with write access asked to change in the description\n{asks}\
         Apply exactly these changes, whether or not the code changed. Where they ask for a \
         section with an owner per item, every item names its owner.\n\
         - What they want said goes between a `{asked}` line and a `{asked_end}` line, and nowhere \
         else: one `- ` line for each thing, in your own short words, and nothing they didn't ask \
         for. Never the result of a check there. Write the two lines above Risk when they aren't \
         there yet, and write what they ask for also when a line says there is no room. Each other line between them stays word for word, and nothing is said twice. A \
         line they want said differently or taken out is changed or taken out there; when none is \
         left, keep the two lines with nothing between them.\n\
         - Keep this shape: Problem, Changes, Risk, Verification, two or three lines each, \
         and Open items at the bottom (each item, then what settles it). Run notes, surveys and \
         evidence lists are on the run page, never in the description. No warning or note \
         banner anywhere.\n\
         - Keep each `<!-- coderhelm:... -->` line with the section it wraps, and the \
         `<!-- coderhelm:ci -->` mark on any item CI settles. What they want listed as not in this \
         pull request is one `- Not in this PR: ` line for each item between the two lines above, \
         and a new open item inside the `<!-- coderhelm:unverified -->` section under `## Open items`.\n",
        asked = common::asked_words::START,
        asked_end = common::asked_words::END,
    )
}

/// What the writer wrote for a person's request, in its sections, and the
/// rest of its text. What was asked for stays when the writer left its block
/// out, what it listed as not in this pull request is a line of it, and the
/// rest doesn't say a line of it again. Last, what there was no room for.
fn for_the_person(
    written: &str,
    before: &super::completeness::Owned,
) -> (super::completeness::Owned, String, Vec<String>) {
    use common::asked_words::{key, take};
    let (asked, rest) = take(written);
    let (mut kept, rest) = super::completeness::take_owned(&rest);
    let mut asked = asked.unwrap_or_else(|| take(&before.asked).0.unwrap_or_default());
    let known: Vec<String> = before.not_in_pr.lines().map(key).collect();
    let listed: Vec<String> = kept
        .not_in_pr
        .lines()
        .filter_map(|l| l.trim().strip_prefix(['-', '*']))
        .filter(|l| !known.contains(&key(l)))
        .map(|l| format!("Not in this PR: {}", l.trim()))
        .collect();
    if !listed.is_empty() {
        listed.iter().for_each(|l| asked.add(l));
        kept.not_in_pr = before.not_in_pr.clone();
    }
    kept.asked = asked.block();
    let again = |l: &str| asked.lines.iter().any(|a| key(a) == key(l));
    let rest: Vec<&str> = rest.lines().filter(|l| !again(l)).collect();
    (kept, rest.join("\n"), asked.no_room)
}

/// What a rewrite did: the description as GitHub had it, the text the writer
/// was given of it, and the text it became.
pub struct Rewritten {
    pub page: String,
    pub old: String,
    pub new: String,
    /// What a person asked for that there was no room for.
    pub no_room: Vec<String>,
}

/// Rewrites an open pull request's description from its current full diff
/// after later commits (review feedback, CI fixes), so it never describes an
/// earlier version of the change, and applies what a person with write
/// access asked to change in it (`requests`, empty when nobody asked).
/// Keeps the description's structure and its ticket line, and CoderHelm's
/// own sections in their places (Open items at the bottom); anything it says
/// that the diff no longer bears out goes. Returns the rewrite when it was
/// saved, or when a person's request left nothing to change; `None` when the
/// description was left alone or anything failed.
#[allow(clippy::too_many_arguments)]
pub async fn refresh_description(
    state: &WorkerState,
    github: &GitHubClient,
    team: (&str, u64),
    owner: &str,
    repo: &str,
    pr_number: u64,
    team_instructions: &str,
    requests: &[String],
    facts: Option<&common::pr_facts::Facts>,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
) -> Option<Rewritten> {
    let pr = github.get_pull_request(owner, repo, pr_number).await.ok()?;
    let base = pr["base"]["ref"].as_str()?.to_string();
    let head = pr["head"]["ref"].as_str()?.to_string();
    // The writer rewrites what was written, never what CoderHelm renders
    // around it (the lead, the folds, the steps and evidence).
    let current = crate::passes::description::flat(pr["body"].as_str().unwrap_or(""))
        .trim()
        .to_string();
    // CoderHelm's own sections (Open items above all) are its record, kept
    // word for word (only CI's result changes Open items, see
    // `settle_unverified_by_ci`): the writer rewrites the rest. A person's
    // request may change them too, so then the writer sees the whole body.
    let (owned, rest) = super::completeness::take_owned(&current);
    // The release steps are CoderHelm's record too: kept out of the
    // writer's text and put back as they are.
    let release_section = super::release_plan::current_section(&rest);
    let rest = super::release_plan::put_section(&rest, "");
    // What the run did before and after the code is a record of checks
    // that ran: the writer may move it, never reword or drop it.
    let habits_section = super::habits_check::current_section(&rest);
    let shaped = super::completeness::assemble(&rest, &owned);
    let old = if requests.is_empty() {
        rest.trim().to_string()
    } else {
        shaped.clone()
    };
    if old.is_empty() && requests.is_empty() {
        return None;
    }
    let diff = github.get_diff(owner, repo, &base, &head).await.ok()?;
    let patches = format_diff_patches(&diff);
    let risk_files = super::pr_risk::diff_files(&diff);
    let risk_floor = super::pr_risk::floor(
        &risk_files,
        &super::pr_risk::importers(
            state,
            team.0,
            team.1,
            &format!("{owner}/{repo}"),
            &risk_files,
        )
        .await,
    );
    let lead = if requests.is_empty() {
        "This pull request got more commits after its description was written. Rewrite the description so every statement in it is true of the diff below, which is the whole change as it stands now."
    } else {
        "A person asked for changes to this pull request's description. Make them, and keep every statement true of the diff below, which is the whole change as it stands now."
    };
    let prompt = format!(
        r#"{lead}

## Current description
{old}
{requests}
## Files changed
{files}

## The full diff (the source of truth — read all of it)
{patches}

## Instructions
- Keep the description's structure, headings and tone.
- Keep any line that starts with "Source ticket:", "Closes #", "Fixes #" or "Resolves #" exactly as it is, and keep any HTML comments and `<sub>` lines at the end exactly as they are.
- Remove or correct anything the diff no longer bears out (a field name, a guess, a step, a file), and describe what the later commits changed.
- Keep the Evidence list (what was looked up and what came back), unless the diff no longer relies on what it describes.
- Rewrite Changes from this diff, one entry per changed file or area: a statement about an earlier version ("schema only", "not registered or rendered yet", "follow-up PR") that the diff no longer bears out goes, it is never kept beside the new one.
- Risk follows from this diff: a change to a file every page or request goes through (a shared query or fragment, a layout, middleware, global config) or a new network call per page render is never Low; say the level in bold and why.
- Verification names only commands whose results this description's own sections show for the current commit, with their counts; a result of an earlier commit (a suite that failed then, an old count) goes.{risk_note}
{shape_rules}
- Don't add filler. If the description is already true and nothing was asked, return it unchanged.

Return ONLY the markdown body text, then a line `{CHANGES_MARK}` and one bullet per change you made to the description, in a few words each."#,
        requests = request_block(requests),
        files = format_diff_summary(&diff),
        risk_note = super::pr_risk::writer_note(&risk_floor),
        shape_rules = SHAPE_RULES,
    );
    let mut messages = vec![(
        "user".to_string(),
        vec![serde_json::json!({"type": "text", "text": prompt})],
    )];
    let system = format!(
        "You keep pull request descriptions accurate to their code. {}{}",
        common::steer::STAYS_HERE,
        super::team_instructions_block(team_instructions)
    );
    let opts = llm::ConverseOptions {
        max_turns: 1,
        max_tokens: 4096,
        deadline: None,
        effort: Some("low"),
    };
    let text = match provider::converse(
        state,
        provider,
        common::agent_policy::Agent::Coder,
        provider.primary_model_id(),
        &system,
        &mut messages,
        &[],
        &super::triage::NoOpExecutor,
        usage,
        opts,
        None,
        None,
    )
    .await
    {
        Ok(b) => b,
        Err(e) => {
            warn!(pr_number, error = %e, "Could not rewrite the PR description");
            return None;
        }
    };
    let (written, changes) = split_changes(&text);
    // Rewritten from the diff on every push: it names only entries and
    // files the diff contains.
    let written = super::link_checks::enforce_claims(
        state,
        provider,
        &system,
        &mut messages,
        opts,
        usage,
        &diff,
        written,
    )
    .await;
    let written = split_changes(&written).0;
    // The Risk it states is at least what the diff now makes it.
    let written = super::pr_risk::enforce(&written, &risk_floor);
    let written = if habits_section.is_empty() {
        written
    } else {
        super::habits_check::shape_body(written, &habits_section)
    };
    if !keeps_ticket_line(&old, &written) {
        warn!(
            pr_number,
            "Rewritten PR description dropped its ticket line; keeping the old one"
        );
        return None;
    }
    let mut no_room = Vec::new();
    let body = if requests.is_empty() {
        // Nobody asked for anything: only the block that was there stands.
        let written = common::asked_words::take(&written).1;
        super::completeness::assemble(&written, &owned)
    } else {
        // The sections the person kept go back in their places.
        let (kept, rest, over) = for_the_person(&written, &owned);
        no_room = over;
        super::completeness::assemble(&rest, &kept)
    };
    let body = super::release_plan::put_section(&body, &release_section);
    // A text somebody asked for in the description is theirs, word for word:
    // it stands, now and at every later rewrite, and the rest of the
    // description is as any other.
    let run = super::review_pr::lookup_run_by_pr(state, team.0, owner, repo, pr_number).await;
    let before = common::asked_words::take(&current).0.unwrap_or_default();
    let body = match run {
        // The description there is stays when the run's messages can't be read.
        Some(run) => super::words::told(state, team.0, &run)
            .await
            .and_stands(requests)
            .and_stands(&before.lines)
            .clean(&body, &old),
        None => body,
    };
    // The reviewer's section follows this diff and this head's recorded
    // check results, like everything else in the description.
    let body = super::reviewer_guide::put(
        &body,
        super::reviewer_guide::build(
            github,
            owner,
            repo,
            &risk_files,
            &risk_floor,
            pr["head"]["sha"].as_str().unwrap_or(""),
        )
        .await,
    );
    // A reviewer's standing request for changes is stated at the top. An
    // unreadable review list keeps whatever the description said before.
    let body = match super::review_actions::fetch_approvals(
        github,
        owner,
        repo,
        pr_number,
        pr["head"]["sha"].as_str().unwrap_or(""),
    )
    .await
    {
        Ok(a) => super::completeness::with_section(
            &body,
            super::completeness::Section::Objections,
            super::completeness::objections_section(&a.blocking_by),
        ),
        Err(e) => {
            warn!(pr_number, error = %e, "Could not read the PR's reviews; objections left as they were");
            body
        }
    };
    let rewritten = Rewritten {
        page: pr["body"].as_str().unwrap_or("").to_string(),
        old: current,
        new: body,
        no_room,
    };
    if rewritten.new == rewritten.old {
        return (!requests.is_empty()).then_some(rewritten);
    }
    let body = &rewritten.new;
    // What the writer wrote is held against the facts of the head before it
    // is saved: a statement they do not bear out never reaches the page.
    if let Err(e) =
        crate::passes::description::save_checked(github, owner, repo, pr_number, body, facts).await
    {
        warn!(pr_number, error = %e, "Could not save the rewritten PR description");
        return None;
    }
    info!(
        pr_number,
        asked = requests.len(),
        changes = changes.len(),
        "PR description rewritten to match the latest diff"
    );
    fill_placeholders_once(
        state, github, owner, repo, pr_number, &patches, provider, usage,
    )
    .await;
    Some(rewritten)
}

/// Reads the description back from GitHub, which is what people see, and
/// fills the holes a template or Markdown left in it (see
/// `completeness::placeholder_holes`) once: the writer is given each hole
/// and the change, and writes the real value. Nothing is saved when the fix
/// drops the ticket line or a CoderHelm marker; holes still there after the
/// one fix are logged, never retried.
#[allow(clippy::too_many_arguments)]
async fn fill_placeholders_once(
    state: &WorkerState,
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    pr_number: u64,
    change: &str,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
) {
    let Ok(pr) = github.get_pull_request(owner, repo, pr_number).await else {
        return;
    };
    let body = crate::passes::description::flat(pr["body"].as_str().unwrap_or(""));
    let holes = super::completeness::placeholder_holes(&body);
    if holes.is_empty() {
        return;
    }
    warn!(pr_number, holes = ?holes, "PR description has empty placeholders; filling them once");
    let prompt = format!(
        "The pull request description below, as GitHub has it, has holes where a value should \
         be:\n{}\n\nReplace each with the real value, from the change below and the rest of the \
         description (a path with its environment filled in, a real name). Where the value \
         can't be known, say it in words instead of a placeholder. Change nothing else, and keep \
         every line that starts with `<!--` or `<sub>` exactly as it is. Return ONLY the full \
         description.\n\n## The change\n{change}\n\n## The description\n{body}",
        holes
            .iter()
            .map(|h| format!("- {h}"))
            .collect::<Vec<_>>()
            .join("\n"),
    );
    let fixed = match provider::converse_simple(
        state,
        provider,
        provider.primary_model_id(),
        "You fix pull request descriptions. Return only markdown.",
        &prompt,
        usage,
    )
    .await
    {
        Ok(t) => strip_code_fences(&t).trim().to_string(),
        Err(e) => {
            warn!(pr_number, error = %e, "Could not fill the PR description's placeholders");
            return;
        }
    };
    if !keeps_ticket_line(&body, &fixed) || !keeps_markers(&body, &fixed) {
        warn!(
            pr_number,
            "Placeholder fix dropped the ticket line or a section marker; keeping the description"
        );
        return;
    }
    if fixed == body.trim() {
        return;
    }
    match crate::passes::description::save(github, owner, repo, pr_number, &fixed).await {
        Ok(()) => {
            let left = super::completeness::placeholder_holes(&fixed);
            if left.is_empty() {
                info!(
                    pr_number,
                    filled = holes.len(),
                    "Filled the PR description's placeholders"
                );
            } else {
                warn!(pr_number, holes = ?left, "PR description still has placeholders after one fix");
            }
        }
        Err(e) => warn!(pr_number, error = %e, "Could not save the filled PR description"),
    }
}

/// Every PR of a multi-repo run names its siblings and the order they merge
/// in (the plan's repository order), and the plan's repositories nothing
/// changes in, each with why (`unchanged`). Best effort per PR.
pub async fn link_siblings(
    github: &GitHubClient,
    prs: &[(String, String, u64)],
    unchanged: &[(String, String)],
) {
    if prs.len() < 2 && unchanged.is_empty() {
        return;
    }
    let siblings: Vec<super::completeness::Sibling> = prs
        .iter()
        .map(|(o, n, num)| super::completeness::Sibling {
            repo: format!("{o}/{n}"),
            number: *num,
        })
        .collect();
    for (i, (owner, name, number)) in prs.iter().enumerate() {
        let Ok(pr) = github.get_pull_request(owner, name, *number).await else {
            continue;
        };
        let body = pr["body"].as_str().unwrap_or("");
        let new = super::completeness::with_section(
            body,
            super::completeness::Section::MergeOrder,
            super::completeness::siblings_section(&siblings, i, unchanged),
        );
        if new == body {
            continue;
        }
        match crate::passes::description::save(github, owner, name, *number, &new).await {
            Ok(()) => info!(
                pr_number = number,
                "Named the run's sibling PRs and merge order"
            ),
            Err(e) => warn!(pr_number = number, error = %e, "Could not add the merge order"),
        }
    }
}

/// The PR's CI passed on its head: the Open items CI settles
/// (lint, type-check, build or tests that hadn't run before the PR opened)
/// come out of the description, and the whole section when none is left. A
/// warning that stayed after CI passed those checks told reviewers the PR was
/// unverified when it wasn't. Leaves the description alone when there is
/// nothing to settle or anything fails.
pub async fn settle_unverified_by_ci(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    pr_number: u64,
) {
    if pr_number == 0 {
        return;
    }
    let Ok(pr) = github.get_pull_request(owner, repo, pr_number).await else {
        return;
    };
    let Some(body) = super::proof::settle_by_ci(pr["body"].as_str().unwrap_or("")) else {
        return;
    };
    match crate::passes::description::save(github, owner, repo, pr_number, &body).await {
        Ok(()) => info!(
            pr_number,
            "CI passed: removed the checks it settled from the PR's Open items"
        ),
        Err(e) => {
            warn!(pr_number, error = %e, "Could not update the PR description after CI passed")
        }
    }
}

/// Whether `new` is a usable rewrite of `old`: not empty, and keeping the
/// ticket link line (`Source ticket:` / `Closes #N`) when `old` had one.
fn keeps_ticket_line(old: &str, new: &str) -> bool {
    if new.trim().is_empty() {
        return false;
    }
    let link = |s: &str| {
        s.lines()
            .map(str::trim)
            .find(|l| {
                let lower = l.to_lowercase();
                lower.starts_with("source ticket:")
                    || lower.starts_with("closes #")
                    || lower.starts_with("fixes #")
                    || lower.starts_with("resolves #")
            })
            .map(str::to_string)
    };
    match link(old) {
        Some(l) => link(new).as_deref() == Some(l.as_str()),
        None => true,
    }
}

/// How long a repository's template is kept between reads: every rebuild of
/// a description lays it into the template, and rebuilds come often while
/// checks run.
const TEMPLATE_TTL: std::time::Duration = std::time::Duration::from_secs(600);

type TemplateCache = std::collections::HashMap<String, (std::time::Instant, Option<String>)>;

fn template_cache() -> &'static std::sync::Mutex<TemplateCache> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<TemplateCache>> = std::sync::OnceLock::new();
    CACHE.get_or_init(Default::default)
}

/// The repository's pull request template, from its common locations: the
/// first draft is written to it, and every rebuild lays the description into
/// it (`common::pr_template`). Kept for a few minutes per installation,
/// repository and branch.
pub(crate) async fn fetch_pr_template(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    base_branch: &str,
) -> Option<String> {
    // Keyed by the installation that read it, so one team never reuses
    // another team's read (bm_teams_never_cross).
    let key = format!("{}:{owner}/{repo}@{base_branch}", github.installation_id()).to_lowercase();
    if let Ok(c) = template_cache().lock() {
        if let Some((at, t)) = c.get(&key) {
            if at.elapsed() < TEMPLATE_TTL {
                return t.clone();
            }
        }
    }
    let found = read_pr_template(github, owner, repo, base_branch).await;
    if let Ok(mut c) = template_cache().lock() {
        c.insert(key, (std::time::Instant::now(), found.clone()));
    }
    found
}

async fn read_pr_template(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    base_branch: &str,
) -> Option<String> {
    let paths = [
        ".github/pull_request_template.md",
        ".github/PULL_REQUEST_TEMPLATE.md",
        "pull_request_template.md",
        "PULL_REQUEST_TEMPLATE.md",
        "docs/pull_request_template.md",
    ];
    for path in &paths {
        if let Ok(content) = github.read_file(owner, repo, path, base_branch).await {
            let trimmed = content.trim();
            if !trimmed.is_empty() {
                info!(owner, repo, path, "Found PR template");
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

#[cfg(test)]
mod check_results_tests {
    use super::{with_checks, PlanResult, Proof};
    use crate::passes::proof;

    fn empty_plan() -> PlanResult {
        PlanResult {
            proposal: String::new(),
            tasks: String::new(),
            spec: String::new(),
            design: String::new(),
            repo_tasks: vec![],
            fix: None,
        }
    }

    fn proof_of<'a>(gaps: &'a str, manual: &'a str) -> Proof<'a> {
        Proof {
            evidence: "",
            gaps,
            settled: "",
            unfinished: "",
            manual,
            ci: &[],
            mirrors: &[],
            log: None,
            links: "",
            test_fix: None,
            feature: None,
            habits: None,
            keep_commits: false,
        }
    }

    /// The checks run on the open pull request: their results reach its
    /// description without the writer, and a fresh step doing it again changes
    /// nothing.
    #[test]
    fn the_checks_results_reach_the_open_descriptions_sections() {
        let item = proof::blocked_item("The new-feature rules", "new items aren't registered");
        let gaps = proof::gaps_section(&[item]);
        let body = "Closes #4\n\n**Summary** The change.\n\n**Verification**\n1. Open it.";
        let plan = empty_plan();
        let manual = "1. Try it on a phone.";
        let once = with_checks(body, &plan, &proof_of(&gaps, manual), "a/b");
        assert!(once.contains("**Summary** The change."), "{once}");
        assert!(once.contains("## Open items"), "{once}");
        assert!(once.contains("new items aren't registered"), "{once}");
        assert!(once.contains("Try it on a phone."), "{once}");
        assert!(proof::holds_blocked(&once));
        let twice = with_checks(&once, &plan, &proof_of(&gaps, manual), "a/b");
        assert_eq!(once, twice);
    }
}

#[cfg(test)]
mod settled_on_a_machine_tests {
    use super::super::green_fix::{GreenFix, InMerge, Sides};
    use super::{settled_text, FromTheMachine, Settled};

    const PATH: &str = "src/hero.ts";

    fn hero(name: &str, stop: u32) -> String {
        format!(
            "export function hero() {{\n  {name} = \"transparent {stop}%\";\n  return shade;\n}}\n"
        )
    }

    /// The machine's text for a branch whose fix took the shade from 50% to
    /// 80%, against `base`.
    fn settle(base: &str, machine: &str) -> (FromTheMachine, InMerge) {
        let (was, branch) = (hero("const shade", 50), hero("const shade", 80));
        let patch = crate::clients::kept::patch(PATH, &was, &branch);
        let mut fixes = InMerge::of(vec![GreenFix {
            sha: "4f1c2d3e4f5a".into(),
            files: vec![(PATH.into(), patch)],
            ..Default::default()
        }]);
        let v = Sides {
            ancestor: &was,
            base,
            branch: &branch,
        };
        let text = Some((
            crate::clients::git_mode::FILE.to_string(),
            machine.as_bytes().to_vec(),
        ));
        let files = [(PATH.to_string(), text)];
        let s = Settled {
            base_sha: "b45e",
            files: &files,
            lockfiles: &Default::default(),
        };
        let got = settled_text(PATH, Some(&was), v, &s, &mut fixes);
        (got.unwrap(), fixes)
    }

    fn whole(got: FromTheMachine) -> String {
        match got {
            FromTheMachine::Whole(m) => m.text,
            lacks => panic!("{lacks:?}"),
        }
    }

    #[test]
    fn a_machines_merge_keeps_the_fix_a_check_needed() {
        // The base only wrote the line another way.
        let base = hero("const shade: string", 50);
        let both = hero("const shade: string", 80);
        let (got, fixes) = settle(&base, &both);
        assert_eq!(whole(got), both);
        assert_eq!(fixes.message(), "");
        // Taking the base's line whole takes the fix out: it goes back in.
        let (got, fixes) = settle(&base, &base);
        assert_eq!(whole(got), both);
        assert_eq!(fixes.message(), "");
    }

    #[test]
    fn a_fix_with_no_clear_place_is_left_to_a_coding_step() {
        let old = "\"transparent 50%\"";
        let base = hero("const shade", 50).replace(old, &format!("wide ? {old} : {old}"));
        match settle(&base, &base).0 {
            FromTheMachine::Lacks { text, why, .. } => {
                assert_eq!(text, base);
                assert!(why.contains("transparent 80%"), "{why}");
            }
            m => panic!("{m:?}"),
        }
    }

    #[test]
    fn a_value_the_base_changed_itself_is_the_bases() {
        let base = hero("const shade", 70);
        let (got, fixes) = settle(&base, &base);
        assert_eq!(whole(got), base);
        assert!(fixes.message().contains(PATH), "{}", fixes.message());
    }
}

#[cfg(test)]
mod refusal_tests {
    use super::{is_validation_refusal, refusal_words};

    /// The error the run ended with, as the client raised it.
    pub const TOO_LONG: &str = "HTTP status client error (422 Unprocessable Entity) for url (https://api.github.com/repos/acme/api/pulls): {\"message\":\"Validation Failed\",\"errors\":[{\"resource\":\"Issue\",\"code\":\"custom\",\"field\":\"body\",\"message\":\"body is too long\"},{\"resource\":\"Issue\",\"code\":\"custom\",\"field\":\"body\",\"message\":\"body is too long (maximum is 65536 characters)\"}],\"documentation_url\":\"https://docs.github.com/rest/pulls/pulls#create-a-pull-request\",\"status\":\"422\"}";

    #[test]
    fn githubs_refusal_reads_in_plain_words() {
        assert!(is_validation_refusal(TOO_LONG));
        assert_eq!(
            refusal_words("open the pull request", TOO_LONG),
            "GitHub refused to open the pull request: body is too long (maximum is 65536 characters)"
        );
        let exists = "HTTP status client error (422 Unprocessable Entity) for url (u): {\"message\":\"Validation Failed\",\"errors\":[{\"resource\":\"PullRequest\",\"code\":\"custom\",\"message\":\"A pull request already exists for acme:b.\"}]}";
        assert_eq!(
            refusal_words("open the pull request", exists),
            "GitHub refused to open the pull request: A pull request already exists for acme:b."
        );
        let coded = "422 {\"message\":\"Validation Failed\",\"errors\":[{\"resource\":\"PullRequest\",\"field\":\"head\",\"code\":\"invalid\"}]}";
        assert!(refusal_words("open the pull request", coded).ends_with("head is invalid"));
        // A rate limit or an outage is not a refusal: it keeps its own error.
        assert!(!is_validation_refusal("GitHub API error 429: rate limit"));
        assert!(!is_validation_refusal(
            "HTTP status server error (502 Bad Gateway)"
        ));
    }

    /// The pull request pass tries once more with a shorter description,
    /// then fails with GitHub's words, never the raw HTTP line.
    #[test]
    fn a_refused_create_is_retried_once_then_said_plainly() {
        let src = include_str!("pr.rs");
        let at = src.find("Create draft PR").unwrap();
        let create = &src[at..at + 2400];
        assert_eq!(
            create.matches(".create_pull_request(").count(),
            2,
            "{create}"
        );
        assert!(create.contains("is_validation_refusal(&e.to_string())"));
        assert!(create.contains("BODY_TARGET / 2"));
        assert!(create.contains("refusal_words(\"open the pull request\""));
    }
}

#[cfg(test)]
mod refresh_tests {
    use super::{
        evidence_instructions, keeps_ticket_line, manual_instructions, pr_title, squash_message,
        writer_system,
    };

    #[test]
    fn verification_claims_only_what_the_real_output_showed() {
        let rules = super::SHAPE_RULES;
        assert!(rules.contains("real output (the real API response or page)"));
        assert!(rules.contains("A matching filter or a passing test is not that"));
        assert!(rules.contains(
            "**Unproven**, the exact check that proves it, and why CoderHelm could not run it"
        ));
        assert!(rules.contains("Deploy claims come only from what was read"));
        assert!(rules.contains("CI workflows and module wiring"));
        assert!(rules.contains("docs go stale"));
        assert!(rules.contains("manual deploy step only if a workflow or the wiring shows"));
    }

    #[test]
    fn checks_only_a_person_can_do_become_verification_steps() {
        assert_eq!(manual_instructions(""), "");
        let block = manual_instructions("- open the drawer in a real browser\n");
        assert!(block.contains("numbered step in the Verification section"));
        assert!(block.contains("and nowhere else"));
        assert!(block.ends_with("- open the drawer in a real browser"));
    }

    #[test]
    fn the_writer_gets_the_teams_instructions_when_set() {
        let team = "PR descriptions have a Rollback section.";
        let with = writer_system("", "", team);
        assert!(with.contains("## Your team's instructions"));
        assert!(with.contains(team));
        assert!(with.contains(common::steer::STAYS_HERE));
        assert!(!writer_system("", "", "").contains("team's instructions"));
    }
    use common::git_conventions::{GitConventions, Tokens};

    fn msg(source: &str, id: &str, number: u64, title: &str) -> crate::models::TicketMessage {
        serde_json::from_value(serde_json::json!({
            "team_id": "t", "installation_id": 1, "source": source,
            "ticket_id": id, "title": title, "body": "",
            "repo_owner": "acme", "repo_name": "web", "issue_number": number,
            "sender": "", "base_branch": "main"
        }))
        .unwrap()
    }

    #[test]
    fn titles_and_squash_commits_follow_the_teams_templates() {
        let m = msg("jira", "ABC-12", 0, "Fix the drawer.");
        let t = Tokens::new("ABC-12", "ABC-12", &m.title);
        let none = GitConventions::default();
        assert_eq!(pr_title(&none, &t, &m), "ABC-12: Fix the drawer.");
        assert_eq!(squash_message(&none, &t, &m), "ABC-12: Fix the drawer.");
        let gh = msg("github", "GH-4", 4, "Fix bug");
        let gt = Tokens::new("#4", "GH-4", "Fix bug");
        assert_eq!(pr_title(&none, &gt, &gh), "#4: Fix bug");
        let team = GitConventions {
            branch: None,
            commit: Some("{ticket_lower}: {summary}".into()),
            pr_title: Some("[{ticket}] {title}".into()),
        };
        assert_eq!(pr_title(&team, &t, &m), "[ABC-12] Fix the drawer.");
        assert_eq!(squash_message(&team, &t, &m), "abc-12: fix the drawer");
    }

    #[test]
    fn the_writer_reports_the_runs_evidence() {
        assert_eq!(evidence_instructions(""), "");
        let block = evidence_instructions(
            "- Ran api_get: /v1/products/7\n  Came back: {\"title\": \"Atlas\"}",
        );
        assert!(block.contains("Came back: {\"title\": \"Atlas\"}"));
        assert!(block.contains("Add an **Evidence** list at the end of the Verification section"));
        assert!(block.contains("Never write that something was not verified, not measured"));
        // The reviewer reads these markers back: an `Unconfirmed:` line holds
        // its approval.
        assert!(block.contains("`- Confirmed:`") && block.contains("`- Unconfirmed:`"));
    }

    #[test]
    fn the_writer_shows_the_change_on_real_data() {
        let block = evidence_instructions(
            "The coder's notes:\nBefore and after:\n- item 41 (tie): before child 7, after child 7",
        );
        assert!(block.contains("**Before and after on real data**"));
        assert!(block.contains("which result it ends with"));
        assert!(block.contains("no data source could reach"));
    }

    #[test]
    fn the_writer_leaves_coderhelms_sections_to_it_and_writes_real_values() {
        use super::SHAPE_RULES;
        assert!(SHAPE_RULES.contains("**Not in this PR** and **Open items**"));
        assert!(SHAPE_RULES.contains("don't add a warning or note banner"));
        assert!(SHAPE_RULES.contains("`/app/prod/db-password`, never `/app//db-password`"));
        assert!(SHAPE_RULES.contains("one bullet per environment"));
    }

    #[test]
    fn a_pr_gets_its_mirrors_steps_outside_it_and_open_items_in_order() {
        use crate::passes::completeness::{assemble, Mirror};
        use crate::passes::fix_location::{EndToEndStep, FixDecision};
        let plan = crate::passes::plan::PlanResult {
            proposal: String::new(),
            design: String::new(),
            tasks: String::new(),
            spec: String::new(),
            repo_tasks: vec![],
            fix: Some(FixDecision {
                end_to_end: vec![
                    EndToEndStep {
                        step: "Create the reporting user".into(),
                        by: "this_pr".into(),
                        ..Default::default()
                    },
                    EndToEndStep {
                        step: "Allow the vendor's IP range".into(),
                        by: "person".into(),
                        owner: "the network team".into(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
        };
        let mirrors = [Mirror {
            path: "envs/prod/users.tf".into(),
            name: "billing_reader".into(),
            differences: vec!["read-only, because it only reads reports".into()],
        }];
        let gaps = crate::passes::proof::gaps_section(&[crate::passes::proof::Finding {
            point: "ci_pending".into(),
            detail: "tests did not run".into(),
            ..Default::default()
        }]);
        let proof = super::Proof {
            evidence: "",
            gaps: &gaps,
            settled: "",
            unfinished: "",
            manual: "",
            ci: &[],
            mirrors: &mirrors,
            log: None,
            links: "",
            test_fix: None,
            feature: None,
            habits: None,
            keep_commits: false,
        };
        let owned = super::owned_sections(&plan, &proof, "acme/infra");
        let body = assemble(
            "Source ticket: FWY-4\n\n**Summary** x\n\n**Changes**\n* y\n\n**Risk** **Low**\n\n**Verification**\n1. z",
            &owned,
        );
        let at = |s: &str| body.find(s).unwrap_or_else(|| panic!("{s}:\n{body}"));
        assert!(at("**Changes**") < at("mirrors `billing_reader` in `envs/prod/users.tf`"));
        assert!(at("mirrors `billing_reader`") < at("## Not in this PR"));
        assert!(at("* Allow the vendor's IP range (owner: the network team)") < at("**Risk**"));
        assert!(!body.contains("Create the reporting user"), "in this PR");
        assert!(at("**Verification**") < at("## Open items"));
        assert!(body.trim_end().ends_with("<!-- /coderhelm:unverified -->"));
        assert!(
            crate::passes::completeness::placeholder_holes(&body).is_empty(),
            "{body}"
        );
    }

    #[test]
    fn a_rewrite_reports_what_it_changed_and_keeps_every_marker() {
        use super::{keeps_markers, request_block, split_changes};
        let (body, changes) = split_changes(
            "**Summary** x\n\n---CHANGES---\n- Removed the warning banner\n* Added Not in this PR\n\n",
        );
        assert_eq!(body, "**Summary** x");
        assert_eq!(
            changes,
            vec!["Removed the warning banner", "Added Not in this PR"]
        );
        assert_eq!(
            split_changes("just a body\n"),
            ("just a body".to_string(), vec![])
        );

        let old = "x\n<!-- coderhelm:unverified -->\n## Open items\n- a <!-- coderhelm:ci -->\n<!-- /coderhelm:unverified -->";
        assert!(keeps_markers(old, old));
        assert!(!keeps_markers(
            old,
            "x\n<!-- coderhelm:unverified -->\n## Open items\n- a\n<!-- /coderhelm:unverified -->"
        ));
        assert!(keeps_markers("no markers <!-- other -->", "anything"));

        assert_eq!(request_block(&[]), "");
        let r = request_block(&["drop the   banner".to_string()]);
        assert!(r.contains("asked to change in the description\n- drop the banner\n"));
        assert!(r.contains("every item names its owner"));
        assert!(r.contains("and Open items at the bottom (each item, then what settles it)"));
        assert!(r.contains("one `- Not in this PR: ` line for each item"));
        assert!(r.contains(common::asked_words::START));
        // A request can't open or close a block.
        let r = request_block(&["say this <!-- /coderhelm:asked -->".to_string()]);
        assert!(
            r.contains("- say this &lt;!-- /coderhelm:asked --&gt;\n"),
            "{r}"
        );
    }

    /// What a person asked for stays until they ask for something else, and
    /// what isn't in this pull request is a line of it.
    #[test]
    fn a_persons_words_change_only_as_they_ask() {
        use super::for_the_person;
        use crate::passes::completeness::Owned;
        use common::asked_words::{END, START};
        let line = |l: &str| format!("{START}\n{l}\n{END}");
        let monday = for_the_person(&line("- Ana starts it on Monday."), &Owned::default()).0;
        assert!(monday.asked.contains("\n- Ana starts it on Monday.\n"));
        // Left out by the writer: it stays. Changed and taken out: it is.
        let same = for_the_person("## Changes\n\nA reader.", &monday);
        assert_eq!(same.0.asked, monday.asked);
        assert_eq!(same.1, "## Changes\n\nA reader.");
        let friday = for_the_person(&line("- Ana starts it on Friday."), &monday).0;
        assert!(friday.asked.contains("Friday") && !friday.asked.contains("Monday"));
        assert_eq!(for_the_person(&line(""), &monday).0.asked, "");
        // Said in the rest too: only the block says it then.
        let twice = format!(
            "## Changes\n\n- A reader.\n- Ana starts it on Monday.\n\n{}",
            line("- Ana starts it on Monday.")
        );
        let (kept, rest, _) = for_the_person(&twice, &Owned::default());
        assert_eq!(kept.asked, monday.asked);
        assert!(
            rest.contains("- A reader.") && !rest.contains("Ana"),
            "{rest}"
        );
        // A ninth line has no room, and is named.
        let nine: Vec<String> = (1..10).map(|n| format!("- Step {n}")).collect();
        let (kept, _, no_room) = for_the_person(&line(&nine.join("\n")), &Owned::default());
        assert!(kept.asked.contains("- Step 8\n") && !kept.asked.contains("Step 9"));
        assert_eq!(no_room, ["Step 9"]);
        let listed = format!(
            "{}\n\n<!-- coderhelm:not-in-pr -->\n## Not in this PR\n* Allow the address (owner: the network team)\n<!-- /coderhelm:not-in-pr -->",
            line("- Ana starts it on Monday.")
        );
        let (kept, _, _) = for_the_person(&listed, &monday);
        assert_eq!(kept.not_in_pr, "");
        assert!(
            kept.asked
                .contains("\n- Not in this PR: Allow the address (owner: the network team)\n"),
            "{}",
            kept.asked
        );
    }

    #[test]
    fn a_rewrite_must_keep_the_ticket_line() {
        let old = "Source ticket: ABC-1\n\n**Problem** x";
        assert!(keeps_ticket_line(
            old,
            "Source ticket: ABC-1\n\n**Problem** y"
        ));
        assert!(!keeps_ticket_line(old, "**Problem** y"));
        assert!(!keeps_ticket_line(old, "   "));
        assert!(keeps_ticket_line("no link here", "rewritten"));
    }
}

#[cfg(test)]
mod ci_verification_tests {
    use super::{ci_instructions, ci_verification};
    use crate::passes::checks::{pr_commands, Workflow};

    fn terraform_ci() -> Vec<crate::passes::checks::CiCommand> {
        pr_commands(
            &[Workflow {
                path: ".github/workflows/ci.yml".into(),
                text: "on: pull_request\njobs:\n  tf:\n    steps:\n      - run: terraform fmt -recursive -check\n      - run: |\n          terraform init\n          terraform plan -input=false\n".into(),
            }],
            "main",
        )
    }

    #[test]
    fn verification_says_ci_runs_what_ci_runs_on_the_pr() {
        let ci = terraform_ci();
        let body = "**Problem**\nTag the buckets.\n\n**Verification**\n1. Run `terraform fmt -check` in the repo root.\n2. Run `terraform plan` for staging and prod and confirm only tags change.\n3. Run `terraform plan -var-file=prod.tfvars` again.\n4. Open the console and check the bucket's tags.\n\n**Risk**\nRun `terraform plan` locally if unsure.\n";
        assert_eq!(
            ci_verification(body, &ci),
            "**Problem**\nTag the buckets.\n\n**Verification**\n1. CI runs `terraform fmt -recursive -check` on this PR.\n2. CI runs `terraform plan -input=false` on this PR; read its output in the PR's checks.\n4. Open the console and check the bucket's tags.\n\n**Risk**\nRun `terraform plan` locally if unsure.\n"
        );
        // A heading in markdown form, and nothing CI runs: left alone.
        let other = "## Verification\n* Run `pnpm test`.\n";
        assert_eq!(ci_verification(other, &ci), other);
        assert_eq!(ci_verification(body, &[]), body);
    }

    #[test]
    fn the_writer_is_told_never_to_ask_a_person_to_run_a_ci_check() {
        let ci = terraform_ci();
        let block = ci_instructions(&ci);
        assert!(block.contains("never tell a person to run any of them"));
        assert!(block.contains("\"CI runs `<command>` on this PR.\""));
        assert!(block.ends_with(
            "- `terraform fmt -recursive -check` (format)\n- `terraform plan -input=false` (plan)"
        ));
        assert_eq!(ci_instructions(&[]), "");
    }
}

#[cfg(test)]
mod diff_tests {
    use super::format_diff_patches;
    use serde_json::json;

    #[test]
    fn the_writer_sees_whole_patches_and_is_told_what_it_didnt_see() {
        let long = "+x\n".repeat(2_000); // 6k: was cut at 1.2k before
        let d = json!({"files": [
            {"filename": "src/a.ts", "patch": long},
            {"filename": "package-lock.json", "patch": "+lots"},
            {"filename": "img.png"},
        ]});
        let out = format_diff_patches(&d);
        assert!(out.contains(&long), "the whole patch is shown");
        assert!(!out.contains("+lots"));
        assert!(out.contains("- package-lock.json (lockfile)"));
        assert!(out.contains("- img.png (no patch from GitHub)"));
    }
}
