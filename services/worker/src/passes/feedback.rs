use common::run_ending::EndWrite;
use common::run_status::EndedValues;
use serde_json::json;
use tracing::{error, info, warn};

use crate::agent::llm::{self, ToolDefinition, ToolExecutor};
use crate::agent::provider;
use crate::agent::provider::ModelProvider;
use crate::clients::github::GitHubClient;
use crate::models::{FeedbackMessage, ReviewComment, TicketSource, TokenUsage, WorkerMessage};
use crate::passes::plan;
use crate::WorkerState;
use common::reply_compose::Facts;

pub async fn run(
    state: &WorkerState,
    mut msg: FeedbackMessage,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // This round's own clock (common::run_round): the time budget starts
    // with this invocation, never with the run.
    let start = std::time::Instant::now();
    let mut usage = TokenUsage::default();

    // Feedback waiting for GitHub is sent on in hops until its reset.
    let now = chrono::Utc::now().timestamp().max(0) as u64;
    if let Some(hop) = common::github_wait::hop(msg.github_wait.until, now) {
        if send_feedback_message(state, &msg, hop).await {
            return Ok(());
        }
    }

    // While a person has the run, nothing here touches its branch or its
    // pull request: the whole message waits until the run goes on.
    let asked = msg.clone();
    let again = crate::models::WorkerMessage::Feedback(msg.clone());
    if super::local_run::fix_route::hold(state, &msg.team_id, &msg.run_id, &again).await?
        || super::local_run::fix_route::after_the_fix(state, &asked).await?
    {
        return Ok(());
    }

    // Load team's Anthropic API key (required), gated for this run.
    let provider = ModelProvider::load_for_team(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
    )
    .await?
    .for_run(
        &msg.run_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        "",
        &format!("Feedback on pull request #{}", msg.pr_number),
    );
    // The agent log keeps this round's model calls as feedback.
    crate::agent::run_log::set_pass(&msg.run_id, "feedback");

    let github = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    )?;
    let run = (msg.team_id.as_str(), msg.run_id.as_str());
    super::local_run::land::knows_own_commits(state, &github, run).await;

    // Re-review on a run whose PR was closed (branch superseded, manual
    // close): silently working against a closed PR confused users. Reattach
    // to the branch's current open PR if one exists (GitHub forbids two open
    // PRs per branch), otherwise reopen the original. Also strip the
    // "⚠️ Partial:" salvage marker — someone actively re-reviewing means the
    // work is being finished.
    // A person's comment that states a general rule ("from now on ...",
    // "we never ...") is proposed as a team rule: shown on the run and on
    // For you to keep with one click, never kept by itself.
    // On a person's pull request CoderHelm keeps ready (`pr_care`) a comment
    // is about that change: it makes no rule or lesson, and never closes or
    // reopens what is theirs.
    let kept = crate::clients::kept::current().is_some();
    if !kept {
        propose_rules(state, &msg).await;
    }

    // A person saying the fix belongs outside the code (a setting in another
    // system) is a lesson for the team, not a request to change this code.
    // Checked first: it also holds when they closed the PR.
    let judgment = if kept {
        None
    } else {
        super::lessons::check_comment(state, &provider, &github, &msg, &mut usage).await
    };
    if let Some(judgment) = judgment {
        // Part of the fix outside the code never undoes the code change: a
        // pull request that carries the plan's code stays open, with the
        // outside part attached (`fix_location::route_for_feedback`).
        let (place, why) = (&judgment.where_, &judgment.lesson);
        let stays = match keep_code_with_outside(state, &github, &msg, place, why).await {
            Ok(stays) => stays,
            Err(e) => return comes_later(state, &msg, e, false).await,
        };
        if stays {
            if !judgment.also_wants_code_change {
                finish_without_change(state, &msg).await;
                return Ok(());
            }
            info!(run_id = %msg.run_id, "Feedback also asks for a code change — handled as feedback");
        } else {
            info!(run_id = %msg.run_id, "Feedback says the fix is outside the code — lesson recorded, no code change");
            let closed = close_own_pr_outside(
                state,
                &github,
                &OwnPr {
                    team_id: &msg.team_id,
                    run_id: &msg.run_id,
                    owner: &msg.repo_owner,
                    repo: &msg.repo_name,
                    pr_number: msg.pr_number,
                },
                &judgment.where_,
                &judgment.lesson,
            )
            .await;
            if !closed {
                finish_without_change(state, &msg).await;
            }
            return Ok(());
        }
    }

    if !kept && !ensure_pr_open(state, &github, &mut msg).await {
        // A human closed the PR — respect it and stop.
        return Ok(());
    }

    // A user cancel must halt feedback immediately — don't process or push.
    if run_is_cancelled(state, &msg.team_id, &msg.run_id).await {
        info!(run_id = %msg.run_id, "Run is cancelled — skipping feedback");
        return Ok(());
    }

    // ONE PLATFORM WRITER PER RUN: feedback historically took no claim, so it
    // could interleave branch writes with an in-flight resume (or another
    // feedback) and the two would clobber each other. Take the run's writer
    // slot before touching the branch; if a resume holds it, wait briefly and
    // then defer via delayed re-enqueue (send_delayed_feedback) — never write
    // concurrently, and never fail the run just because a write is in progress.
    let writer_holder = format!(
        "feedback#{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
    );
    let mut writer_guard = None;
    for attempt in 0..4u32 {
        writer_guard =
            super::acquire_run_writer_guard(state, &msg.team_id, &msg.run_id, &writer_holder).await;
        if writer_guard.is_some() {
            break;
        }
        info!(run_id = %msg.run_id, attempt, "run writer slot busy — waiting");
        tokio::time::sleep(std::time::Duration::from_secs(20)).await;
    }
    let _writer_guard = match writer_guard {
        Some(g) => g,
        None => {
            // An in-flight resume (or another feedback) holds the per-run writer
            // slot. This is TRANSIENT, not a failure: re-enqueue this feedback with
            // a delay so it applies once the holder releases the slot. Returning Err
            // here would mark the whole run failed (main.rs writes status=failed on
            // any feedback Err) and silently drop the review — the SQS handler acks
            // the message regardless, so it is never redelivered on its own.
            //
            // The slot's TTL frees it within ~17 min (> Lambda's 15-min max hold),
            // so normal contention clears in a few hops. MAX_FEEDBACK_DEFERS is the
            // backstop for a genuinely wedged slot: past it, fail loudly so the
            // anomaly surfaces instead of churning the queue for its 14-day retention.
            if msg.defer_count >= MAX_FEEDBACK_DEFERS {
                error!(
                    run_id = %msg.run_id,
                    defer_count = msg.defer_count,
                    "writer slot still busy after max feedback defers — wedged; failing so it surfaces"
                );
                return Err(
                    "writer slot did not free within ~30 min (wedged) — cannot apply feedback"
                        .into(),
                );
            }
            info!(
                run_id = %msg.run_id,
                defer_count = msg.defer_count,
                "run writer slot busy — deferring feedback via delayed re-enqueue"
            );
            if !send_delayed_feedback(state, &msg, 120).await {
                // Could not re-enqueue (queue misconfigured / SQS error). Surface it
                // instead of silently dropping the review.
                return Err("could not defer feedback (feedback queue unavailable)".into());
            }
            return Ok(());
        }
    };

    // A fix may have been parked while this waited for the slot.
    if super::local_run::fix_route::after_the_fix(state, &asked).await? {
        return Ok(());
    }

    // The run's ticket and what its requester said not to do in earlier
    // rounds: a stored "one push" skips the extra update push below.
    let ticket_info = super::review_fix::Ticket::load(state, &msg.team_id, &msg.run_id).await;
    // Replies to people are written from the thread and this round's
    // records (`common::reply_compose`), on the team's light model.
    let reply_team = msg.team_id.clone();
    let replier = super::conversation::Replier::with_provider(state, &reply_team, &provider);

    // When the unfinished round ended whose request this one takes up.
    let mut takes_up_unfinished = None;
    // What the rounds were for that this one takes up.
    let mut took_up = common::run_round::TookUp::default();
    // Work an earlier round left held or unfinished on this pull request
    // comes first (common::held_work): this round continues on its WIP
    // branch, checks it again with the current setup and lands it. What it
    // was asked leads the round's instructions, so the scope check judges
    // the held changes against it. A later step of the same round already
    // has it, on the run's record: the round's starting point, its WIP branch
    // and the comments its coder had.
    let mut prior = if msg.round_attempt > 0 {
        match super::token_room::run_item(state, &msg.team_id, &msg.run_id).await {
            Ok(item) => common::run_round::Round::from_item(&item)
                .filter(|r| r.kind == common::run_round::Kind::Feedback),
            Err(e) => return comes_later(state, &msg, e.into(), true).await,
        }
    } else {
        None
    };
    // Its branch is gone: what an earlier step said of it, or found in it,
    // holds for nothing any more, and the round begins again at the pull
    // request's head.
    if let Some(p) = prior.as_mut() {
        let (owner, repo) = (&msg.repo_owner, &msg.repo_name);
        let there = !p.wip_branch.is_empty()
            && github
                .ref_exists(owner, repo, &p.wip_branch)
                .await
                // Not known: `open_wip` reads it again before anything begins.
                .unwrap_or(true);
        if !there {
            p.wip_branch.clear();
            p.base_sha.clear();
            p.last_head.clear();
        }
    }
    let goes_on_its_branch = prior.as_ref().is_some_and(|p| !p.wip_branch.is_empty());
    if !goes_on_its_branch {
        msg.checks_only.clear();
        msg.checks_found.clear();
        msg.checks_open = Default::default();
    }
    let held_work = if prior.is_none() {
        match outstanding_work(state, &github, &msg).await {
            Ok(w) => w,
            Err(e) => return comes_later(state, &msg, e, true).await,
        }
    } else {
        None
    };
    // What an earlier round was asked and wrote nothing for.
    let left = match &held_work {
        Some(_) => None,
        None => match ask_left_on_the_run(state, &msg).await {
            Ok(left) => left,
            Err(e) => return comes_later(state, &msg, e.into(), true).await,
        },
    };
    if let Some(w) = &held_work {
        info!(run_id = %msg.run_id, wip_branch = %w.wip_branch, held = w.held, "Resuming the round's outstanding work first");
        msg.review_body = w.round_body(&msg.review_body);
        also_asked(&mut msg.asked, &w.asked);
        took_up = w.took_up;
        super::local_run::sent_work::taken_up(state, &msg.team_id, &msg.run_id, &w.wip_branch)
            .await;
    } else if let Some(left) = left {
        // This round takes its place on the run.
        msg.review_body = still_to_do(&left.ask, &msg.review_body);
        also_asked(&mut msg.asked, &left.asked);
        took_up = left.took_up;
        takes_up_unfinished = left.unfinished_at;
    }

    // Whether the pre-feedback conflict resolution pushed a merge commit —
    // that push triggers CI, so completing without awaiting_ci would leave
    // the CI result with no consumer (and a salvaged draft PR stuck in
    // draft forever).
    let mut conflicts_pushed = false;
    // The run's status as this feedback cycle found it; decides who owns CI.
    let mut run_status = String::new();
    // Whether a person's Resume (or re-review) set the run running for this
    // round, and the round that didn't finish on it.
    let mut set_running_for_this = false;
    let mut unfinished = None;

    // The run's ticket (id, title, issue number): commit messages made in
    // this round follow the team's commit template with its tokens.
    let mut ticket = (String::new(), String::new(), 0u64);

    // "Rebase", "update branch", "sync with main": one request, done here
    // instead of the plain conflict merge below, in one push.
    let update_ask = super::branch_update::asked(state, &provider, &msg, &mut usage).await;
    let mut update_reply: Option<String> = None;

    // Resolve merge conflicts before processing feedback (especially on re-review)
    {
        let run_record = state
            .dynamo
            .get_item()
            .table_name(&state.config.runs_table_name)
            .key(
                "team_id",
                aws_sdk_dynamodb::types::AttributeValue::S(msg.team_id.clone()),
            )
            .key(
                "run_id",
                aws_sdk_dynamodb::types::AttributeValue::S(msg.run_id.clone()),
            )
            .send()
            .await
            .ok()
            .and_then(|r| r.item);
        if let Some(ref item) = run_record {
            given_back_goes_on(state, &msg.team_id, &msg.run_id, item).await;
            run_status = item
                .get("status")
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default();
            let text = |k: &str| {
                item.get(k)
                    .and_then(|v| v.as_s().ok())
                    .cloned()
                    .unwrap_or_default()
            };
            ticket = (
                text("ticket_id"),
                text("title"),
                item.get("issue_number")
                    .and_then(|v| v.as_n().ok())
                    .and_then(|n| n.parse::<u64>().ok())
                    .unwrap_or(0),
            );
            // This holds the writer's slot. A resume at work names a pass of
            // its own, a round that goes on is on the record, and one may be
            // with a machine, or the run with its person.
            let rec = common::local_runs::store::RunRecord::from_item(item);
            set_running_for_this = run_status == common::run_status::RUNNING
                && text("current_pass") == "feedback"
                && common::run_round::Round::from_item(item).is_none()
                && !rec.is_with_a_machine()
                && super::local_run::fix_route::person_with(&rec).is_none();
            unfinished = common::run_round::Incomplete::from_item(item);
            let branch = item
                .get("branch")
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default();
            // Base for the pre-fix conflict merge — resolved from the LIVE PR, not
            // the run record's possibly-stale `base_branch`. Merging the PR's real
            // base (e.g. `develop`) keeps the branch in sync WITHOUT pulling in
            // `main`-only files that would masquerade as out-of-scope changes and
            // trigger an endless revert/re-merge loop.
            let base_branch = resolve_pr_base(&github, &msg).await;
            // The start-of-round update. "One push" skips it, unless a
            // person explicitly asked for the update (then it is the push).
            let may_update =
                super::branch_update::may_update(&ticket_info.constraints, update_ask.as_ref());
            if !branch.is_empty() && !may_update {
                info!(run_id = %msg.run_id, "The requester asked for one push — not pushing a conflict merge first");
            }
            if !branch.is_empty() && may_update {
                // The run's ticket, so the merge commit carries its real key.
                let ticket_msg = run_ticket_message(&msg, &ticket, base_branch);
                if let Some(ask) = &update_ask {
                    let (line, pushed) = super::branch_update::run(
                        state,
                        &github,
                        &provider,
                        &ticket_msg,
                        &branch,
                        ask,
                        &mut usage,
                    )
                    .await;
                    conflicts_pushed = pushed;
                    update_reply = Some(line);
                } else {
                    // A machine's run settles its conflicts there.
                    let on_a_machine =
                        super::local_run::land::written_by(state, &msg.team_id, &msg.run_id)
                            .await
                            .is_some();
                    match super::pr::resolve_conflicts(
                        state,
                        &ticket_msg,
                        &github,
                        &branch,
                        &provider,
                        &mut usage,
                        if on_a_machine {
                            super::pr::Overlap::Leave
                        } else {
                            super::pr::Overlap::Model
                        },
                    )
                    .await
                    {
                        Ok(true) => {
                            conflicts_pushed = true;
                            info!(run_id = %msg.run_id, "Resolved merge conflicts before feedback")
                        }
                        Ok(false) => {}
                        Err(e) => {
                            warn!(run_id = %msg.run_id, error = %e, "Failed to resolve merge conflicts")
                        }
                    }
                }
            }
        }
    }

    // Updating the branch was all the person asked: the update's line is the
    // whole answer, no agent round.
    if let (Some(ask), Some(line)) = (&update_ask, &update_reply) {
        if ask.only {
            return finish_branch_update(
                state,
                &github,
                &msg,
                &ticket_info,
                line,
                conflicts_pushed,
            )
            .await;
        }
    }

    // If the gateway didn't send inline comments (PR review submitted event),
    // fetch them from the GitHub API using the review_id.
    // When review_id == 0 (re-review), fetch ALL non-bot comments and let
    // filter_unanswered determine which still need a reply.
    let mut unread = None;
    let comments = if msg.comments.is_empty() && msg.review_id > 0 {
        fetch_review_comments(&github, &msg).await
    } else if msg.comments.is_empty() && msg.review_id == 0 {
        match fetch_all_human_comments(&github, &msg).await {
            Ok(comments) => comments,
            Err(e) => {
                warn!(run_id = %msg.run_id, error = %e, "The pull request's comments couldn't be read");
                unread = Some(e);
                vec![]
            }
        }
    } else {
        msg.comments.clone()
    };

    // Check for "wrong repo" signal before processing normal feedback.
    // Combine review body + all comment bodies to detect the signal.
    let all_text = {
        let mut text = msg.review_body.clone();
        for c in &comments {
            text.push('\n');
            text.push_str(&c.body);
        }
        text
    };

    let team_repos = plan::fetch_team_repos(state, &msg.team_id).await;
    let wrong = if kept {
        None
    } else {
        detect_wrong_repo(&all_text, &team_repos, &msg, state, &mut usage).await
    };
    if let Some(target) = wrong {
        info!(run_id = %msg.run_id, target = %target, "LLM confirmed wrong-repo signal");
        return handle_wrong_repo(state, &github, &msg, &target).await;
    }

    // Filter out comments the bot already replied to
    let comments = filter_unanswered(&github, &msg, comments).await;
    // A step for the checks alone answers what the coder before it had. What
    // was written since has a round of its own.
    let checks_only = !msg.checks_only.trim().is_empty();
    let had = match checks_only {
        true => prior.as_ref().and_then(|r| r.comments.clone()),
        false => None,
    };
    let comments = match &had {
        Some(had) => only_these(comments, had),
        None => comments,
    };

    // On re-review (review_id == 0), check CI status and include failures in the prompt.
    // Not while the run is awaiting_ci/running: resume owns CI then (it has the
    // CI budget, stall detection and scope guard), and a second fixer here
    // raced it on the same failures.
    let resume_owns_ci = resume_owns_ci(&run_status);
    if resume_owns_ci && msg.review_id == 0 {
        info!(run_id = %msg.run_id, status = %run_status, "Run is awaiting CI / running — resume owns CI, not attaching CI failures");
    }
    // The failing checks (names, and the log the fix reads).
    let (failing_checks, ci_logs) = if msg.review_id == 0 && !resume_owns_ci {
        let branch = get_pr_branch(state, &msg).await.unwrap_or_default();
        let waiting = super::outside_wait::waiting_checks(state, &msg.team_id, &msg.run_id).await;
        fetch_ci_failures(&github, &msg, &branch, &waiting)
            .await
            .unwrap_or_default()
    } else {
        Default::default()
    };
    // The red this run ended on, which only something outside the code turns
    // green: nothing here to fix. What a person asks is always worked on.
    let ci_logs = if !msg.by_person
        && comments.is_empty()
        && msg.review_body.trim().is_empty()
        && super::outside_wait::same_red(
            state,
            &github,
            (&msg.team_id, &msg.run_id),
            (&msg.repo_owner, &msg.repo_name, msg.pr_number),
            &failing_checks,
            &ci_logs,
        )
        .await
    {
        String::new()
    } else {
        ci_logs
    };
    let mut ci_failure_block = if ci_logs.is_empty() {
        String::new()
    } else {
        format!(
            "\n## CI Failures\nThe following CI checks are failing. Fix these issues as well:\n\n```\n{}\n```\n",
            if ci_logs.len() > 12000 { format!("... (truncated)\n{}", common::tail_str(&ci_logs, 12000)) } else { ci_logs.clone() }
        )
    };

    // A lockfile out of sync with its manifest is repaired by code, before
    // any model round and outside the fix rounds' budget: each package
    // manager writes its own lockfile in the sandbox, one commit on the pull
    // request, and CI decides again. With the lockfiles written the model
    // has no CI failure left to read here.
    if let Some(cause) = common::lockfile_sync::cause(&common::lockfile_sync::mismatches(&ci_logs))
    {
        let pr_branch = get_pr_branch(state, &msg).await.unwrap_or_default();
        if !pr_branch.is_empty() {
            let base = resolve_pr_base(&github, &msg).await;
            let ticket_msg = run_ticket_message(&msg, &ticket, base);
            let repair = super::resume::lock_repair_on_pr(
                state,
                &ticket_msg,
                &github,
                &pr_branch,
                (&[], "", &provider),
                &msg.run_id,
                None,
                msg.round_attempt as usize,
            )
            .await;
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &super::resume::lock_repair_note(&cause, &repair),
            )
            .await;
            if repair.written.is_empty() {
                ci_failure_block.push_str(&format!(
                    "\nLockfiles: CI says {cause}. CoderHelm ran each package manager's own \
                     lockfile command in the sandbox: {}. Never write a lockfile by hand; \
                     change the manifest so its package manager can resolve it.\n",
                    repair.note()
                ));
            } else {
                ci_failure_block.clear();
            }
        }
    }
    // Formatting is the formatter's to write, the same way (`format_fix`).
    else if let Some(cause) = super::format_fix::cause(&ci_logs) {
        let pr_branch = get_pr_branch(state, &msg).await.unwrap_or_default();
        if !pr_branch.is_empty() {
            let base = resolve_pr_base(&github, &msg).await;
            let ticket_msg = run_ticket_message(&msg, &ticket, base);
            let done = super::format_fix::repair(
                &super::generators::LockWork {
                    state,
                    msg: &ticket_msg,
                    github: &github,
                    branch: &pr_branch,
                    run_id: &msg.run_id,
                    deadline: None,
                    provider: &provider,
                },
                msg.round_attempt as usize,
            )
            .await;
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &super::format_fix::repair_note(&cause, &done),
            )
            .await;
        }
    }

    // CI fixing riding along with a human comment is still an automated fix:
    // it draws from the same per-run rounds as CI-only cycles (claimed below),
    // by the supervisor's rule. When the rounds are over, the person's
    // comment is still answered, without the CI fix.
    let ci_only_cycle = comments.is_empty() && msg.review_body.trim().is_empty();
    let mut ci_rung = super::supervisor::Rung::Continue;
    if !ci_failure_block.is_empty() && !ci_only_cycle {
        match super::claim_auto_fix_round(state, &msg.team_id, &msg.run_id, &failing_checks).await {
            super::AutoFix::Round(rung) => ci_rung = rung,
            other => {
                info!(run_id = %msg.run_id, ?other, "No CI fix round — answering feedback without the CI fix");
                ci_failure_block.clear();
            }
        }
    }

    let has_ci_failures = !ci_failure_block.is_empty();

    if comments.is_empty() && msg.review_body.is_empty() && !has_ci_failures && set_running_for_this
    {
        // Comments that couldn't be read aren't answered ones.
        if let Some(e) = unread {
            return Err(e);
        }
        nothing_to_go_on_with(state, &msg, unfinished.as_ref(), conflicts_pushed).await;
        return Ok(());
    }
    if unread.is_some() {
        say_unread(state, &msg).await;
    }

    if comments.is_empty() && msg.review_body.is_empty() && !has_ci_failures && resume_owns_ci {
        // Nothing for feedback to answer, and resume is mid-cycle on CI: leave
        // the run's status and the PR's draft state to resume.
        info!(run_id = %msg.run_id, "All comments already answered; resume owns CI — skipping feedback");
        return Ok(());
    }

    if comments.is_empty() && msg.review_body.is_empty() && !has_ci_failures {
        info!(run_id = %msg.run_id, "All comments already answered and CI green — skipping feedback");
        if goes_on_to_planned_work(state, &msg).await {
            return Ok(());
        }

        // Nothing left to do and CI is green — a salvaged DRAFT PR would
        // otherwise never be marked ready (only resume paths did that).
        crate::passes::resume::mark_pr_ready(
            state,
            &msg.team_id,
            &github,
            &msg.repo_owner,
            &msg.repo_name,
            msg.pr_number,
        )
        .await;

        // Reset status back to completed so the run doesn't stay stuck at "running"
        let now = chrono::Utc::now().to_rfc3339();
        let _ = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key(
                "team_id",
                aws_sdk_dynamodb::types::AttributeValue::S(msg.team_id.clone()),
            )
            .key(
                "run_id",
                aws_sdk_dynamodb::types::AttributeValue::S(msg.run_id.clone()),
            )
            .update_expression(
                "SET #s = :s, status_run_id = :sri, updated_at = :t \
                 REMOVE error_message, #err",
            )
            .expression_attribute_names("#s", "status")
            .expression_attribute_names("#err", "error")
            .run_status(
                ":s",
                &common::run_ending::gate(
                    &msg.run_id,
                    &common::run_ending::delivered(
                        common::run_status::COMPLETED,
                        msg.pr_number,
                        &common::run_ending::pr_url(&msg.repo_owner, &msg.repo_name, msg.pr_number),
                    ),
                ),
            )
            .expression_attribute_values(":t", aws_sdk_dynamodb::types::AttributeValue::S(now))
            .send()
            .await;

        return Ok(());
    }

    // CI-ONLY churn (no unanswered human comment or review to answer — the
    // all-empty case already returned above, so reaching here with both empty
    // means CI failures are the sole driver) is the automated-fix path, under
    // the supervisor's rule (`claim_auto_fix_round`): rounds go on while
    // checks that were red turn green, up to twice the cap and below the
    // spend ceiling; a round without progress changes approach; when the
    // rounds are over the run ends with what fails and why
    // (`end_auto_fix_rounds`), never waiting on a comment. Human feedback is
    // ALWAYS honored, never budget-gated. The claim is a compare-and-set, so
    // concurrent feedback webhooks for one run can't take the same round.
    if comments.is_empty() && msg.review_body.trim().is_empty() {
        match super::claim_auto_fix_round(state, &msg.team_id, &msg.run_id, &failing_checks).await {
            super::AutoFix::Round(rung) => ci_rung = rung,
            super::AutoFix::End(why) => {
                end_auto_fix_rounds(
                    state,
                    &github,
                    &msg,
                    &ticket,
                    &failing_checks,
                    &ci_logs,
                    &why,
                    &usage,
                    start.elapsed().as_secs(),
                )
                .await;
                return Ok(());
            }
            super::AutoFix::Busy => {
                info!(run_id = %msg.run_id, "Another invocation holds this CI round — nothing to do here");
                return Ok(());
            }
        }
    }
    // A round without progress changes approach (`supervisor::next_rung`).
    ci_failure_block.push_str(&super::supervisor::round_instruction(
        ci_rung,
        &format!("the failing checks ({})", failing_checks.join(", ")),
    ));
    // A person asked for this: the run guard's counts start over. A cycle only
    // CI asked for is a pass like any other, and the guard can stop it.
    if comments.is_empty() && msg.review_body.trim().is_empty() {
        super::run_guard::on_pass(state, &msg.team_id, &msg.run_id).await?;
    } else {
        super::run_guard::person_acted(state, &msg.team_id, &msg.run_id).await;
    }

    let formatted = format_review_comments(&msg.review_body, &comments);
    // With what else was asked of this run, for the rounds after this one. A
    // round that waited goes on with the message as it first came, which
    // doesn't say what the round found.
    let found = super::words::keep_asked(state, &msg, &comments).await;
    also_asked(&mut msg.asked, &found);

    // What the person asked CoderHelm not to do ("don't comment", "don't
    // merge", "one push"), read from the ticket and this thread by the
    // model; the passes obey it.
    let human_round = !(comments.is_empty() && msg.review_body.trim().is_empty());
    let constraints = if human_round {
        super::review_fix::read_constraints(
            state,
            &github,
            &provider,
            &msg.team_id,
            &msg.run_id,
            &msg.repo_owner,
            &msg.repo_name,
            msg.pr_number,
            &ticket_info,
            &formatted,
            &mut usage,
        )
        .await
    } else {
        ticket_info.constraints.clone()
    };

    // The person is told what CoderHelm is doing with the held work, in the
    // channel the requester allowed: on the pull request, or on the run and
    // the ticket when they asked for no PR comments.
    if let Some(w) = &held_work {
        let line = w.pickup_line();
        if constraints.may_comment() && !msg.trigger_author.trim().is_empty() {
            super::add_progress_note(state, &msg.team_id, &msg.run_id, &line).await;
            let facts = reply_facts(&msg, &ticket_info)
                .state("picking up the changes an earlier round left held on this pull request");
            if let Err(e) = Box::pin(crate::passes::conversation::reply_github(
                &replier,
                &github,
                &msg.repo_owner,
                &msg.repo_name,
                msg.pr_number,
                common::conversation::Say::reply_all("feedback", line.clone()),
                &facts,
            ))
            .await
            {
                warn!(run_id = %msg.run_id, error = %e, "Could not say the held work is being picked up");
            }
        } else {
            super::review_fix::tell_requester(
                state,
                &github,
                &msg.team_id,
                &msg.run_id,
                &ticket_info,
                &format!("Picking up held changes on pull request #{}", msg.pr_number),
                &line,
            )
            .await;
        }
    }

    // Load voice instructions (repo-specific falls back to global)
    let voice = {
        let repo_voice = super::load_content(
            state,
            &msg.team_id,
            &format!("VOICE#REPO#{}/{}", msg.repo_owner, msg.repo_name),
        )
        .await;
        if repo_voice.is_empty() {
            super::load_content(state, &msg.team_id, "VOICE#GLOBAL").await
        } else {
            repo_voice
        }
    };
    let voice_block = if voice.is_empty() {
        String::new()
    } else {
        format!(" Match the team's voice and tone as described below:\n{voice}")
    };

    // The team's instructions, loaded once for this round: the replies, the
    // code changes and the description rewrite all follow them.
    let team_instructions =
        super::load_team_instructions(state, &msg.team_id, &msg.repo_owner, &msg.repo_name).await;
    // A run that builds only what merged pull requests didn't keeps saying
    // so in this round, the description rewrite included
    // (`common::merged_ticket`).
    let team_instructions = common::merged_ticket::with_note(
        &team_instructions,
        super::run_merged_note(state, &msg.team_id, &msg.run_id)
            .await
            .as_deref(),
    );
    // A failing-test fix's run keeps its failure evidence and rules.
    let team_instructions =
        super::test_fix::with_saved(state, &msg.team_id, &msg.run_id, team_instructions).await;
    let team_block = super::team_instructions_block(&team_instructions);

    // Code changes made while addressing comments follow the same test rule.
    let tests_block =
        if super::review_pr::tests_required(state, &msg.team_id, &msg.repo_owner, &msg.repo_name)
            .await
        {
            super::TESTS_REQUIRED_CODER_SECTION
        } else {
            ""
        };
    // The repository's memories for this round (how to build and test, past
    // fixes, the team's preferences), chosen by relevance to what it fixes.
    let repo_memory = crate::memory::recall::for_agent(
        state,
        crate::memory::recall::Agent::Feedback,
        &msg.team_id,
        &msg.repo_owner,
        &msg.repo_name,
        &format!(
            "{}\n{}",
            common::truncate_str(&formatted, 3000),
            common::truncate_str(&ci_failure_block, 1500)
        ),
        &msg.run_id,
        &format!("PR #{}", msg.pr_number),
    )
    .await;
    let system = feedback_system_prompt(
        &msg.repo_owner,
        &msg.repo_name,
        &voice_block,
        &team_block,
        tests_block,
        &repo_memory.text,
    );
    // Follow-up work has its own strategy and budget brief: picked by the
    // settled value per dollar of follow-up work, kept for the whole run.
    let system = {
        let picked = super::earned::pick_for_run(
            state,
            &msg.team_id,
            &msg.run_id,
            common::rewards::event::AGENT_FEEDBACK,
            &format!("{}/{}", msg.repo_owner, msg.repo_name),
            "",
        )
        .await;
        // The round's calls are held to the follow-up work's budget until
        // the message ends (the message is the round).
        let bound = super::earned::bind_unit_budget(
            common::rewards::event::AGENT_FEEDBACK,
            picked.budget_tokens,
        )
        .map(|g| g.keep())
        .is_some();
        format!("{system}{}", picked.block(bound))
    };

    // The team's commit convention and the run's ticket: every commit this
    // round makes follows them, and the agent is told the real key.
    let conventions = super::load_git_conventions(state, &msg.team_id, &ticket.0).await;
    let tokens = common::git_conventions::Tokens::new(
        &if ticket.2 > 0 {
            format!("#{}", ticket.2)
        } else {
            ticket.0.clone()
        },
        &ticket.0,
        &ticket.1,
    );
    let commit_hint = conventions.commit_hint(&tokens);

    // A later step of the same round: the earlier one's commits are there.
    let continuing = if !msg.checks_found.is_empty() {
        "\n## Continuing this round\nAn earlier step of this round wrote its changes; they are \
         committed on the branch and not on the pull request yet. Read the files first, mend what \
         is listed here, and don't redo or revert the rest.\n"
    } else if goes_on_its_branch {
        "\n## Continuing this round\nAn earlier step of this round ran out of time; everything it \
         wrote is already committed on the branch. Read the files first and finish only what is \
         left; don't redo or revert it.\n"
    } else if held_work.is_some() {
        "\n## Resuming held work\nAn earlier round already wrote the changes for these requests; \
         they are committed on the branch but were not landed. Read the files first, finish only \
         what is still missing, and don't redo or revert it. When nothing is missing, change \
         nothing: CoderHelm checks the work again and lands it.\n"
    } else {
        ""
    };
    let prompt = format!(
        r#"A reviewer left comments on PR #{pr_number}.
{continuing}
## Review Comments
{comments}
{ci_failures}
## Instructions
For each comment:
- **Question** — read the relevant code, answer concisely
- **Change request** — fix the code (prefer edit_file for targeted changes, especially in large files; write_file only for whole-file rewrites), then say what changed, where, and what you checked (e.g. "Pointed `/a` at `/b`; `/b` returns 200."). Never reply with only "Done" or "Fixed"
- **Description change** — call update_pr_description with the change, in the person's words with every value they gave; don't commit anything for it

If there are CI failures listed above, also fix those — read the failing files, diagnose the issue, and commit a fix.

Context messages prefixed with `[username]:` are for background only — reply only to the reviewer's latest comment in each thread.

If multiple comments, write a separate reply for each, separated by `---SPLIT---` on its own line.

Rules:
- Address every comment
- Follow the reviewer's suggestions exactly unless they conflict with codebase conventions
- Don't make unrelated changes: change only what the comment names. Similar code nearby that the comment didn't point at stays as it is
- {commit_hint}
- Use GitHub markdown (backticks for code, triple-backtick for blocks)
- Keep replies SHORT — 1-2 sentences max. Just say what you did, not what was wrong or why. Example: "Fixed — reformatted to multi-line with trailing comma." Do NOT list every file or explain every change in detail."#,
        pr_number = msg.pr_number,
        // Anyone who can comment wrote it: fenced as data, never read as
        // the agent's instructions.
        comments = common::untrusted::review_comments(&formatted),
        ci_failures = ci_failure_block,
    );
    // What people answered on the ticket is settled for this round too, and
    // the description it may rewrite never lists it as pending.
    let mut ticket_answers = super::ticket_comments::know_decisions(
        state,
        msg.installation_id,
        &msg.team_id,
        &ticket.0,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        "",
        &[],
    )
    .await;
    let (asked_since, mut told) =
        super::words::asked_and_told(state, &msg.team_id, &msg.run_id).await;
    common::steer::give_round(&mut ticket_answers, &asked_since);
    let prompt = format!(
        "{prompt}{}",
        common::run_questions::answers_note(&ticket_answers)
    );
    let prompt = format!("{prompt}\n{}\n", common::steer::STAYS_HERE);
    // The branch update was done before this round and its answer is added
    // to the reply for the agent.
    let prompt = match &update_reply {
        Some(line) => format!(
            "{prompt}\n\n## Branch update\nThe request to bring the branch up to date with its base \
             is already handled; this answer is added to your reply: \"{line}\". Don't act on it or \
             mention it."
        ),
        None => prompt,
    };

    // Determine the PR branch — we'll use the run's known branch
    // Try to extract branch from repo metadata. For now, use a convention.
    let branch = get_pr_branch(state, &msg).await?;

    // The round's files (`write_guard`): a CI-ONLY cycle (no unanswered human
    // comment/review — same signal as the budget gate) may edit the files the
    // PR changes, the plan's, and the ones the failing checks' output names;
    // a lint/type warning in any other file pre-exists on base and is not
    // this round's. HUMAN-directed feedback has no boundary — a reviewer
    // asking for an out-of-diff change is authorization, not overreach.
    // The PR's base branch — used both for scope detection and as restore_file's
    // default target so out-of-scope reverts hit the real base, not `main`.
    // Resolved from the LIVE PR (ground truth), never the run record's stored value.
    let base = resolve_pr_base(&github, &msg).await;
    // Correct a stale stored base so the rest of the system stays consistent.
    heal_run_base_branch(state, &msg, &base).await;
    let ci_only = comments.is_empty() && msg.review_body.trim().is_empty();
    // A person's lines on the branch stay theirs (`GitHubClient::
    // hold_for_people`) in a round CoderHelm started; a person's comment or
    // review is their answer, so their round may change them.
    let _person_asked = github.person_asked_round(!ci_only);
    // The PR's changed files: the scope of a CI-only cycle, and what the
    // team's always-applied skills scoped to paths are matched against.
    let pr_files = github
        .compare_changed_files(&msg.repo_owner, &msg.repo_name, &base, &branch)
        .await;
    // The files the replies may name.
    let changed_files: Vec<String> = pr_files.as_ref().cloned().unwrap_or_default();
    let scope_guard = if ci_only {
        match &pr_files {
            Ok(files) => {
                let plan = super::plan_files_of(
                    state,
                    &msg.team_id,
                    &ticket.0,
                    &msg.repo_owner,
                    &msg.repo_name,
                )
                .await;
                super::write_guard::ScopeGuard::for_round(
                    super::write_guard::RoundFor::CiFix,
                    files,
                    plan.as_ref(),
                    &format!("{}/{}", msg.repo_owner, msg.repo_name),
                    &ci_failure_block,
                )
            }
            Err(e) => {
                warn!(run_id = %msg.run_id, error = %e, "Could not list PR files — feedback cycle runs unscoped");
                super::write_guard::ScopeGuard::unscoped()
            }
        }
    } else {
        super::write_guard::ScopeGuard::unscoped()
    };

    let mut tools = feedback_tools();
    // A bounded round's write tools take the reason for an edit outside
    // its files.
    if scope_guard.bounded() {
        for t in tools.iter_mut() {
            if matches!(
                t.name.as_str(),
                "write_file" | "edit_file" | "batch_write" | "restore_file"
            ) {
                super::write_guard::offer_reason(&t.name, &mut t.input_schema);
            }
        }
    }
    // Who may have the description changed: a person with write access or
    // higher, the same check as the comment commands.
    let may_edit_description = !msg.trigger_author.trim().is_empty()
        && github
            .has_write_access(&msg.repo_owner, &msg.repo_name, msg.trigger_author.trim())
            .await;
    // The tool is there in every round: a round with no person behind it
    // (CoderHelm's own review, a security follow-up) was told to call a tool
    // it did not have, and answered that it could not edit the description.
    // There the call asks for the rebuild from the branch.
    let person_asked = !msg.trigger_author.trim().is_empty();
    tools.push(update_description_tool());
    let mut full_system = system.clone();
    full_system.push_str("\n\n");
    full_system.push_str(common::description_handoff::ROUND_NOTE);
    full_system.push_str(common::tool_aliases::NO_SHELL_NOTE);
    // Live systems the team connected for this repo, if any: read-only lookups
    // so the fix rests on the system's real shape.
    let live = super::live_sources::LiveSources::load(
        state,
        super::live_sources::Role::Coder,
        &msg.team_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        msg.pr_number,
    )
    .await
    .map(|l| {
        l.with_run(
            &msg.run_id,
            format!("{}/{}#{}", msg.repo_owner, msg.repo_name, msg.pr_number),
        )
    });
    if let Some(l) = &live {
        tools.extend(l.tools());
        full_system.push_str(&l.prompt_section());
    }
    // Repository history through the GitHub App: no setup.
    let team_repos = plan::fetch_team_repos(state, &msg.team_id).await;
    let history = super::github_history::GithubHistory::new(
        &msg.team_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        team_repos.clone(),
        "coder",
        msg.pr_number,
    )
    .with_run(
        &msg.run_id,
        format!("{}/{}#{}", msg.repo_owner, msg.repo_name, msg.pr_number),
    );
    tools.push(super::github_history::tool());
    full_system.push_str(super::github_history::prompt_line());
    // The code graph: who calls what a reviewer asked to change.
    let graphs = super::code_graph::RepoGraphs::load(
        state,
        &msg.team_id,
        msg.installation_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        team_repos,
        "coder",
        msg.pr_number,
    )
    .await
    .with_run(
        &msg.run_id,
        format!("{}/{}#{}", msg.repo_owner, msg.repo_name, msg.pr_number),
    )
    .with_agent(common::app_map_use::agent::FOLLOW_UP)
    // The installation's maps: the app map and the contract index, so a
    // round a person asked for knows the other repositories it reaches.
    .load_map(state)
    .await;
    super::code_graph::offer(
        &graphs,
        super::code_graph::Role::Coder,
        &mut tools,
        &mut full_system,
    );
    // `check_url` on the team's own public pages.
    let web = super::web_check::WebCheck::load(
        state,
        &msg.team_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        "coder",
        msg.pr_number,
        &msg.comments.iter().fold(msg.review_body.clone(), |acc, c| {
            format!("{acc}\n{}", c.body)
        }),
    )
    .await
    .with_run(
        &msg.run_id,
        format!("{}/{}#{}", msg.repo_owner, msg.repo_name, msg.pr_number),
    );
    tools.push(super::web_check::tool());
    tools.push(super::web_check::probe_tool());
    full_system.push_str(&web.prompt_section());
    full_system.push_str(super::review_directives::FIX_ROUND_RULE);
    let ops = super::ops_tools::OpsTools::load(
        state,
        &msg.team_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        "coder",
        msg.pr_number,
    )
    .await
    .map(|o| {
        o.with_run(
            &msg.run_id,
            format!("{}/{}#{}", msg.repo_owner, msg.repo_name, msg.pr_number),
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
        format!("{}/{}#{}", msg.repo_owner, msg.repo_name, msg.pr_number),
        super::skills::Work::new(
            format!("{}/{}", msg.repo_owner, msg.repo_name),
            // It fixes code and replies to the comments.
            &["coder", "replies"],
            pr_files.unwrap_or_default(),
        ),
    )
    .await
    .map(|s| {
        s.with_run(Some(msg.run_id.as_str())).with_task(&format!(
            "Answering review comments on PR #{}",
            msg.pr_number
        ))
    });
    if let Some(s) = &skills {
        tools.extend(s.tools());
        s.offer(&tools);
        full_system.push_str(&s.prompt_section());
        s.record_applied(state).await;
    }

    // The round on the run record, with its deadline, while it works: the
    // stuck-run sweep waits for that deadline, not the run's age.
    if !super::round::may_start(start, std::time::Instant::now()) {
        // Too little of this invocation is left for the round: the same
        // feedback runs first in a fresh one, with its whole budget.
        info!(run_id = %msg.run_id, "Feedback round deferred to a fresh step for its full budget");
        if send_delayed_feedback(state, &msg, 5).await {
            return Ok(());
        }
    }
    // What an earlier step took up is on the record alone when the message goes
    // on as it first came.
    if let Some(p) = &prior {
        also_asked(&mut msg.asked, &p.asked);
    }
    let mut feedback_round = {
        let resumed_base = prior
            .as_ref()
            .map(|r| r.base_sha.clone())
            .or_else(|| held_work.as_ref().map(|w| w.base_sha.clone()));
        let base_sha = match resumed_base {
            Some(b) if !b.is_empty() => b,
            _ => super::round::branch_head(&github, &msg.repo_owner, &msg.repo_name, &branch).await,
        };
        let mut r = common::run_round::Round::start(
            common::run_round::Kind::Feedback,
            0,
            &base_sha,
            &formatted,
            ci_only,
            chrono::Utc::now(),
        );
        r.attempt = msg.round_attempt + 1;
        r.asked.clone_from(&msg.asked);
        r.comments = match checks_only {
            true => had,
            false => Some(comments.iter().filter_map(id_of).collect()),
        };
        // Its progress so far: a continuing step goes on counting from it.
        if let Some(p) = prior.as_ref() {
            r.last_head = p.last_head.clone();
            r.idle = p.idle;
            took_up = p.took_up;
        }
        r.took_up = took_up;
        r
    };
    // A fresh round may run on the assignee's machine
    // (`local_run::fix_route`); while a machine works on this run's round,
    // the feedback waits its turn.
    let mut from_machine = None;
    if msg.round_attempt == 0 && prior.is_none() && held_work.is_none() {
        let kind = if ci_only {
            common::local_runs::api::run::RoundKind::CiFix
        } else {
            common::local_runs::api::run::RoundKind::HumanReview
        };
        let ticket_msg = run_ticket_message(&msg, &ticket, base.clone());
        match super::local_run::fix_route::route_round(
            state,
            &github,
            &ticket_msg,
            &msg.run_id,
            &branch,
            kind,
            super::local_run::fix_brief::FixSource::from_feedback(&formatted, &msg),
            changed_files.clone(),
            &msg.trigger_author,
            &crate::models::WorkerMessage::Feedback(msg.clone()),
        )
        .await
        {
            super::local_run::fix_route::Routed::Cloud => {
                from_machine = Some(kind);
            }
            super::local_run::fix_route::Routed::Local => {
                // The machine's round has what the unfinished one was asked.
                if let Some(at) = &takes_up_unfinished {
                    super::round::taken_up(state, &msg.team_id, &msg.run_id, at).await;
                }
                return Ok(());
            }
            // A round works on the machine now: this feedback waits for the
            // round after it (`fix_route::release_next`), never re-sent on a
            // timer.
            super::local_run::fix_route::Routed::Busy => return Ok(()),
        }
    }
    // The cloud's from here on: while the team's token limit holds, it waits
    // with the run, before anything of it began.
    if held_by_the_limit(state, &asked).await {
        return Ok(());
    }
    // What a machine sent of this round before.
    let sent = match from_machine {
        Some(kind) => {
            super::local_run::sent_work::for_round(
                state,
                (&msg.team_id, &msg.run_id),
                &crate::models::WorkerMessage::Feedback(msg.clone()),
                (kind, &formatted),
            )
            .await
        }
        None => String::new(),
    };
    // The round writes its checkpoints to its own WIP branch; the pull
    // request gets one commit when the round is done.
    let round_pr = super::round::Pr {
        state,
        run: (&msg.team_id, &msg.run_id),
        github: &github,
        owner: &msg.repo_owner,
        repo: &msg.repo_name,
        branch: &branch,
    };
    feedback_round.wip_branch = super::round::open_wip(
        &round_pr,
        &prior
            .map(|r| r.wip_branch)
            .or_else(|| held_work.as_ref().map(|w| w.wip_branch.clone()))
            .unwrap_or_else(|| sent.clone()),
    )
    .await?;
    if feedback_round.last_head.is_empty() {
        feedback_round.last_head = super::round::branch_head(
            &github,
            &msg.repo_owner,
            &msg.repo_name,
            &feedback_round.wip_branch,
        )
        .await;
    }
    super::round::record(state, &msg.team_id, &msg.run_id, &feedback_round).await;

    let executor = FeedbackToolExecutor {
        github: &github,
        owner: &msg.repo_owner,
        repo: &msg.repo_name,
        branch: &feedback_round.wip_branch,
        base_branch: &base,
        files_modified: std::sync::Mutex::new(false),
        description: DescriptionRequests::for_round(may_edit_description, person_asked)
            .with(&msg.description_asks),
        scope_guard,
        history: Some(&history),
        graphs: Some(&graphs),
        ops: ops.as_ref(),
        live: live.as_ref(),
        skills: skills.as_ref(),
        web: Some(&web),
        state,
        commits: super::words::CommitWords {
            conventions,
            tokens,
            told: told.clone(),
        },
    };

    let prompt = match sent.is_empty() {
        true => prompt,
        false => format!("{prompt}\n\n{}", super::round::CONTINUING),
    };
    let prompt = match msg.checks_found.is_empty() {
        true => prompt,
        false => format!("{prompt}\n\n## What the checks found\n{}", msg.checks_found),
    };
    let mut messages = vec![(
        "user".to_string(),
        vec![serde_json::json!({"type": "text", "text": prompt})],
    )];

    // A round on the ladder's escalate rung takes the strongest model.
    let model_id = if ci_rung == super::supervisor::Rung::Escalate {
        provider.implement_model_id("complex")
    } else {
        provider.primary_model_id()
    };
    // AWS reads refused from here on are this round's.
    let round_started_ms = chrono::Utc::now().timestamp_millis();
    // A step for the checks and the landing alone: the round's work is on
    // its WIP branch with its account, and no model is asked again.
    let mut response = if checks_only {
        msg.checks_only.clone()
    } else {
        provider::converse(
            state,
            &provider,
            common::agent_policy::Agent::Coder,
            model_id,
            &full_system,
            &mut messages,
            &tools,
            &executor,
            &mut usage,
            llm::ConverseOptions {
                max_turns: 40,
                max_tokens: 16384,
                deadline: Some(super::round::deadline(start)),
                effort: None,
            },
            None,
            None,
        )
        .await?
    };
    if let Some(s) = &skills {
        s.drain_usage_into(&mut usage);
    }
    // The message for another step of the round. The description is written
    // when the round ends, so what its coder recorded for it goes along.
    let goes_on = || FeedbackMessage {
        description_asks: executor.description.asks(),
        ..msg.clone()
    };

    // Out of this step's budget with work left: what it wrote is committed.
    // The round continues in a fresh step (the comments are still
    // unanswered, so it picks them up), or the run says it didn't finish.
    // Nothing half-done is posted as a reply.
    if !checks_only
        && super::implement::reached_deadline(
            &response,
            Some(super::round::deadline(start)),
            std::time::Instant::now(),
        )
    {
        // Progress is what its checkpoints saved: the round goes on while
        // its steps move the WIP branch, never for a fixed count.
        feedback_round = feedback_round.stepped(
            &super::round::branch_head(
                &github,
                &msg.repo_owner,
                &msg.repo_name,
                &feedback_round.wip_branch,
            )
            .await,
        );
        if feedback_round.may_continue() {
            super::round::record(state, &msg.team_id, &msg.run_id, &feedback_round).await;
            let mut next = goes_on();
            next.round_attempt = feedback_round.attempt;
            if send_delayed_feedback(state, &next, 5).await {
                // The round's one status line, rewritten in place for the
                // step that comes next.
                let mut shown = feedback_round.clone();
                shown.attempt += 1;
                super::round_step::status(state, &msg.team_id, &msg.run_id, &shown).await;
                return Ok(());
            }
        }
        let land_pr = super::round::Pr {
            state,
            run: (&msg.team_id, &msg.run_id),
            github: &github,
            owner: &msg.repo_owner,
            repo: &msg.repo_name,
            branch: &branch,
        };
        // No step left, and the round's work is on its WIP branch: it is
        // checked and landed in a step of its own with no model call
        // (`round::TimeUp::Check`), never left for a person because the
        // clock ran down. The step's account is the round's reply.
        let files = super::round::round_files(
            &land_pr,
            &feedback_round.wip_branch,
            &feedback_round.base_sha,
            &[],
        )
        .await
        // Not known: the step of its own reads it again.
        .unwrap_or_else(|_| vec![feedback_round.wip_branch.clone()]);
        let ended = super::round::Ended {
            files,
            unchecked: true,
            by_itself: super::implement::ended_by_itself(&response),
            check_left: true,
            ..Default::default()
        };
        if super::round::time_up(&ended) == super::round::TimeUp::Check {
            super::round::record(state, &msg.team_id, &msg.run_id, &feedback_round).await;
            let mut next = goes_on();
            next.round_attempt = feedback_round.attempt;
            next.checks_only = if ended.by_itself {
                response.clone()
            } else {
                CUT_ACCOUNT.to_string()
            };
            next.checks_found.clear();
            if send_delayed_feedback(state, &next, 5).await {
                super::add_progress_note(
                    state,
                    &msg.team_id,
                    &msg.run_id,
                    "The comment round's time ended with its changes written: CoderHelm checks them and pushes them next, without asking the model again.",
                )
                .await;
                return Ok(());
            }
        }
        super::round::finish_incomplete(
            state,
            &msg.team_id,
            &msg.run_id,
            &land_pr,
            &feedback_round,
            &if kept {
                // The next round goes on from what this one wrote.
                format!(
                    "{} before its changes were checked",
                    common::pr_care::TIME_UP
                )
            } else {
                common::run_round::out_of_time(&feedback_round, "")
            },
        )
        .await;
        super::webhooks::emit_run(state, &msg.team_id, &msg.run_id, "completed").await;
        return Ok(());
    }

    info!(
        run_id = %msg.run_id,
        "Feedback complete: {}",
        common::truncate_str(&response, 200)
    );

    // What the round wrote is on its WIP branch. Check it (scope against
    // the threads, logs, the full test suite), give the agent one fix-up
    // turn for what the checks find, check again, then land it as the
    // round's one commit, or hold it.
    let mut checks_round = super::review_fix::Round::new(
        state,
        &github,
        &provider,
        &msg.team_id,
        &msg.run_id,
        &msg.repo_owner,
        &msg.repo_name,
        &feedback_round.wip_branch,
        msg.pr_number,
    );
    checks_round.requests = review_requests(&comments);
    checks_round.review_body = msg.review_body.clone();
    checks_round.ci_failures = has_ci_failures;
    checks_round.deadline = Some(super::round::deadline(start));
    checks_round.ticket_text = std::iter::once(ticket_info.body.clone())
        .chain(constraints.quotes.iter().cloned())
        .collect::<Vec<_>>()
        .join("\n\n");
    let land_pr = super::round::Pr {
        state,
        run: (&msg.team_id, &msg.run_id),
        github: &github,
        owner: &msg.repo_owner,
        repo: &msg.repo_name,
        branch: &branch,
    };
    let mut fix_pushed = false;
    let mut held: Vec<String> = Vec::new();
    let mut evidence_lines: Vec<String> = Vec::new();
    let mut dismissed: Vec<String> = Vec::new();
    let mut commit_subject = String::new();
    let load = || {
        super::review_fix::load_wip(
            &land_pr,
            &feedback_round.base_sha,
            &feedback_round.wip_branch,
        )
    };
    // A later step of the round answers for what the steps before it wrote,
    // also when it changes no file itself.
    let mut wrote = *executor.files_modified.lock().unwrap();
    let mut on_its_branch = super::review_fix::staged::Staged::new();
    if wrote || held_work.is_some() || msg.round_attempt > 0 {
        on_its_branch = match load().await {
            Ok(staged) => staged,
            Err(why) => {
                let round = (&feedback_round, Some(response.as_str()));
                return left_unread(state, &goes_on(), &land_pr, round, &why).await;
            }
        };
        wrote |= !on_its_branch.is_empty();
    }
    // A round that changed nothing because AWS refused a read it needs (the
    // stop judge says so; an answered comment needs none) says on the run
    // which read to grant, and goes on to its replies.
    if !wrote && held_work.is_none() {
        super::stop_judge::hold_for_aws_access(
            state,
            &provider,
            &mut usage,
            &msg.team_id,
            &msg.run_id,
            "feedback",
            round_started_ms,
            &common::run_ending::pr_url(&msg.repo_owner, &msg.repo_name, msg.pr_number),
            &super::stop_judge::Work {
                step: super::stop_judge::AWS_READS_ROUND,
                what: "fix round",
                title: &ticket_info.title,
                body: &ticket_info.body,
                written: &format!(
                    "The round answered these comments and changed no file:\n{}\n\nWhat it \
                     said:\n{}",
                    super::stop_judge::cut(&formatted, 2500),
                    super::stop_judge::cut(&response, 3000)
                ),
            },
        )
        .await;
    }
    // Resumed work is checked and landed even when nothing was missing.
    if wrote || held_work.is_some() {
        let staged = on_its_branch;
        let loaded = staged.changes();
        // With no step left for its coder, the first check is the last one.
        let only = checks_only && !feedback_round.may_continue();
        let first =
            super::review_fix::check(&checks_round, &staged, &mut usage, only, &msg.checks_open)
                .await;
        // What it leaves open goes with the round to its next step.
        let mut carried = goes_on();
        carried.checks_open = first.open.clone();
        super::review_fix::write_back(
            &github,
            &msg.repo_owner,
            &msg.repo_name,
            &feedback_round.wip_branch,
            &loaded,
            &staged,
        )
        .await;
        // The coder's turn to mend what it found was cut off or failed.
        let mut cut_off = false;
        let (staged, last) = match first.retry_prompt() {
            // No coder is in this step: one goes on with it in the next.
            Some(found) if checks_only => {
                if back_to_the_coder(state, &carried, &feedback_round, &found).await {
                    return Ok(());
                }
                let loaded = staged.changes();
                let last =
                    super::review_fix::check(&checks_round, &staged, &mut usage, true, &first.open)
                        .await;
                super::review_fix::write_back(
                    &github,
                    &msg.repo_owner,
                    &msg.repo_name,
                    &feedback_round.wip_branch,
                    &loaded,
                    &staged,
                )
                .await;
                (staged, last)
            }
            Some(fix_up) => {
                info!(run_id = %msg.run_id, findings = first.findings.len(), "Review fix checks found problems — one fix-up turn");
                messages.push((
                    "user".to_string(),
                    vec![serde_json::json!({"type": "text", "text": fix_up.as_str()})],
                ));
                let mended = match provider::converse(
                    state,
                    &provider,
                    common::agent_policy::Agent::Coder,
                    model_id,
                    &full_system,
                    &mut messages,
                    &tools,
                    &executor,
                    &mut usage,
                    llm::ConverseOptions {
                        max_turns: 20,
                        max_tokens: 16384,
                        deadline: Some(super::round::deadline(start)),
                        effort: None,
                    },
                    None,
                    None,
                )
                .await
                {
                    Ok(again)
                        if !again.trim().is_empty()
                            && !super::implement::reached_deadline(
                                &again,
                                Some(super::round::deadline(start)),
                                std::time::Instant::now(),
                            ) =>
                    {
                        response = again;
                        true
                    }
                    Ok(_) => false,
                    Err(e) => {
                        warn!(run_id = %msg.run_id, error = %e, "Fix-up turn failed — its next step goes on with it");
                        false
                    }
                };
                // Cut off or failed: what the coder said before is no proof
                // that it mended what the check found.
                cut_off = !mended;
                if !mended {
                    let stepped = feedback_round.stepped(
                        &super::round::branch_head(
                            &github,
                            &msg.repo_owner,
                            &msg.repo_name,
                            &feedback_round.wip_branch,
                        )
                        .await,
                    );
                    if back_to_the_coder(state, &carried, &stepped, &fix_up).await {
                        return Ok(());
                    }
                }
                // What the first check took out stays on the record.
                evidence_lines.extend(
                    first
                        .evidence
                        .iter()
                        .filter(|l| l.starts_with("Scope: took out"))
                        .cloned(),
                );
                let staged = match load().await {
                    Ok(staged) => staged,
                    Err(why) => {
                        let account = mended.then_some(response.as_str());
                        let round = (&feedback_round, account);
                        return left_unread(state, &carried, &land_pr, round, &why).await;
                    }
                };
                let loaded = staged.changes();
                let last =
                    super::review_fix::check(&checks_round, &staged, &mut usage, true, &first.open)
                        .await;
                super::review_fix::write_back(
                    &github,
                    &msg.repo_owner,
                    &msg.repo_name,
                    &feedback_round.wip_branch,
                    &loaded,
                    &staged,
                )
                .await;
                (staged, last)
            }
            None => (staged, first),
        };
        // Its red tests had no time to run again on what the coder mended: a
        // step of its own runs them, and lands the work or holds it.
        if last.waits_for_its_tests() && !checks_only && !cut_off {
            let mut next = goes_on();
            next.checks_open = last.open.clone();
            let round = after_its_coder(&msg, &feedback_round);
            if checks_next(state, &next, &round, &response, 5).await {
                let line = "The tests were red before the last changes and couldn't run again in this step. CoderHelm runs them in the next one, without asking the model again.";
                super::add_progress_note(state, &msg.team_id, &msg.run_id, line).await;
                return Ok(());
            }
        }
        evidence_lines.extend(last.evidence.iter().cloned());
        held = last.hold.clone();
        if staged.is_empty() && held.is_empty() && wrote {
            held.push(
                "every change was outside what the review comments asked for, so nothing was pushed"
                    .to_string(),
            );
        }
        if held.is_empty() {
            let (message, how) = super::review_fix::commit_message(
                &github,
                &msg.repo_owner,
                &msg.repo_name,
                &base,
                &executor.commits.conventions,
                &executor.commits.tokens,
                &staged.messages(),
            )
            .await;
            evidence_lines.push(format!("Commit message: {how}"));
            // The commit and the round's line in the description are both on
            // GitHub.
            let message = executor.commits.formed(&message);
            commit_subject = message.lines().next().unwrap_or("").to_string();
            let approvers_before = github
                .list_pr_reviews(&msg.repo_owner, &msg.repo_name, msg.pr_number)
                .await
                .map(|r| super::review_fix::approvals::approvers(&r))
                .unwrap_or_default();
            // The round's own landing: one commit, one push.
            match super::round::land(
                &land_pr,
                &feedback_round.wip_branch,
                &feedback_round.base_sha,
                &message,
            )
            .await
            {
                super::round::Landed::Pushed { .. } => {
                    fix_pushed = true;
                    dismissed = super::review_fix::dismissed_after_push(
                        &github,
                        &msg.repo_owner,
                        &msg.repo_name,
                        msg.pr_number,
                        &approvers_before,
                    )
                    .await;
                }
                super::round::Landed::Nothing => {}
                super::round::Landed::Refused(why) if kept && common::pr_care::is_stop(&why) => {
                    super::pr_care::let_go(state, &msg.run_id, super::pr_care::End::Stopped(&why))
                        .await;
                    return Ok(());
                }
                super::round::Landed::Refused(why) => {
                    // The same classified decision as every fix round's
                    // (`round::plan_for_fault`): while the round may
                    // continue it runs again in a fresh step, on its work
                    // branch when only the landing failed, from the pull
                    // request's head otherwise.
                    let plan = super::round::plan_for_fault(
                        feedback_round.kind,
                        &why,
                        super::round::after_fault_parked(feedback_round.may_continue()),
                    );
                    warn!(
                        run_id = %msg.run_id,
                        fault = ?plan.class,
                        way_around = ?super::round::way_around(plan.class),
                        next = ?plan.next,
                        error = %why,
                        "Feedback round met a fault"
                    );
                    if plan.next != super::round::AfterFault::Supervisor {
                        let mut again = feedback_round.clone();
                        if plan.clean {
                            super::round::start_clean(&land_pr, &mut again).await;
                        }
                        super::round::record(state, &msg.team_id, &msg.run_id, &again).await;
                        let mut next = goes_on();
                        next.round_attempt = feedback_round.attempt;
                        // What the checks found is mended, or it wouldn't
                        // have come to the landing.
                        next.checks_found.clear();
                        next.checks_open = Default::default();
                        if plan.clean {
                            // The account is of work that is gone.
                            next.checks_only.clear();
                        }
                        if send_delayed_feedback(state, &next, 5).await {
                            super::add_progress_note(state, &msg.team_id, &msg.run_id, &plan.note)
                                .await;
                            return Ok(());
                        }
                    }
                    super::round::finish_incomplete(
                        state,
                        &msg.team_id,
                        &msg.run_id,
                        &land_pr,
                        &feedback_round,
                        &format!("its changes couldn't land on the pull request: {why}"),
                    )
                    .await;
                    super::webhooks::emit_run(state, &msg.team_id, &msg.run_id, "completed").await;
                    return Ok(());
                }
            }
        } else {
            info!(run_id = %msg.run_id, reasons = ?held, "Review fix held — not landed; its WIP branch is kept");
            // On the record, so a mention or Resume picks it up first.
            super::round::hold(
                state,
                &msg.team_id,
                &msg.run_id,
                &feedback_round,
                &held.join("; "),
            )
            .await;
        }
        told = super::words::read_by_now(state, &msg.team_id, &msg.run_id, told).await;
        let head = if fix_pushed {
            super::round::fold_churn(&github, &msg.repo_owner, &msg.repo_name, &branch).await;
            super::round::branch_head(&github, &msg.repo_owner, &msg.repo_name, &branch).await
        } else {
            String::new()
        };
        let round_record = super::review_fix::evidence::Round {
            date: chrono::Utc::now().format("%Y-%m-%d").to_string(),
            commit: head[..head.len().min(7)].to_string(),
            headline: if fix_pushed {
                commit_subject.clone()
            } else {
                told.clean(&held.join("; "), "CoderHelm's checks held its changes")
            },
            lines: {
                let mut l = evidence_lines.clone();
                if !dismissed.is_empty() {
                    l.push(format!(
                        "Approvals dismissed by the push: {}; told the requester",
                        dismissed.join(", ")
                    ));
                }
                if !constraints.is_empty() {
                    l.push(format!(
                        "Requester constraints obeyed: {}",
                        constraints.lines().join(", ")
                    ));
                }
                let l = l.iter().map(|line| told.clean(line, ""));
                l.filter(|line| !line.is_empty()).collect()
            },
        };
        if fix_pushed || !held.is_empty() {
            super::review_fix::record_round(
                &github,
                &msg.repo_owner,
                &msg.repo_name,
                msg.pr_number,
                &round_record,
            )
            .await;
        }
    }
    if !dismissed.is_empty() {
        super::review_fix::mark_reapproval(state, &msg.team_id, &msg.run_id, &dismissed).await;
        super::review_fix::tell_requester(
            state,
            &github,
            &msg.team_id,
            &msg.run_id,
            &ticket_info,
            "Approval needed again",
            &super::review_fix::approvals::notice_plain(&checks_round.pr_url(), &dismissed),
        )
        .await;
    }
    let told = super::words::read_by_now(state, &msg.team_id, &msg.run_id, told).await;
    if response == CUT_ACCOUNT && !fix_pushed {
        response = CUT_WITHOUT_PUSH.to_string();
    }
    let response = told.clean(&response, PLAIN_ACCOUNT);
    // A held round's replies say so, first.
    let response = super::review_fix::held_replies(&response, &held);
    // What a person asked for and CoderHelm pushed teaches the repository's
    // memory the team's preference behind it (none for a one-off fix).
    if fix_pushed && human_round && !kept {
        let asks: Vec<String> = comments
            .iter()
            .filter(|c| !c.is_context)
            .map(|c| c.body.clone())
            .chain(std::iter::once(msg.review_body.clone()))
            .collect();
        crate::memory::recall::learn_from_feedback(
            state,
            &provider,
            &msg.team_id,
            &msg.repo_owner,
            &msg.repo_name,
            &crate::memory::LearningOrigin {
                run_id: msg.run_id.clone(),
                ticket_id: ticket.0.clone(),
                title: ticket.1.clone(),
            },
            &crate::memory::recall::feedback_summary(&asks, &response),
        )
        .await;
    }
    // Who must approve again, on the reply to the person who asked.
    let reapproval_note = if dismissed.is_empty() {
        String::new()
    } else {
        format!(
            "\n\n{}",
            super::review_fix::approvals::notice(&checks_round.pr_url(), &dismissed)
        )
    };

    // Reply to each review comment in its own thread.
    // Split the response by ---SPLIT--- markers to get per-comment replies.
    let sections: Vec<&str> = response
        .split("---SPLIT---")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect();

    // The description: rewritten when the code changed (so it stays true)
    // or when a person with write access asked for a change to it, even
    // with no code change. What changed goes on the reply.
    // The round's changes landed above, as one commit in one push.
    let asked = executor.description.taken();
    // A sentence the round wrote into a file that says a check passes
    // stands only on a recorded result: here, the round's own run of the
    // full test suite. Before the description is rebuilt from the branch.
    if fix_pushed {
        let recorded = super::proof::RunEvidence {
            sandbox: super::proof::SandboxRecord {
                passed: if suite_passed(&evidence_lines) {
                    vec![super::checks::CheckKind::Tests]
                } else {
                    vec![]
                },
                ..Default::default()
            },
            ..Default::default()
        };
        let removed = super::file_claims::settle(
            state,
            &run_ticket_message(&msg, &ticket, base.clone()),
            &github,
            &branch,
            &recorded,
        )
        .await;
        if !removed.is_empty() {
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &super::file_claims::note(&removed),
            )
            .await;
        }
    }
    // A reply that says the description can't be edited, or leaves an edit
    // of it to a person, loses that sentence; the rebuild then runs whether
    // or not code was pushed.
    let (response, handed_off) = super::description::round_account(&response);
    if handed_off {
        warn!(run_id = %msg.run_id, "A feedback round handed the description to a person; rebuilding it from the branch");
    }
    let description_note = if !kept
        && (fix_pushed || !asked.is_empty() || handed_off || executor.description.wants_rebuild())
    {
        let landed = super::description::head_moved(
            &super::description::Moved {
                state,
                github: &github,
                team_id: &msg.team_id,
                installation_id: msg.installation_id,
                owner: &msg.repo_owner,
                repo: &msg.repo_name,
                number: msg.pr_number,
                // A security follow-up names its ticket; any other round's
                // ticket is the run's.
                ticket_id: if msg.security_ticket.is_empty() {
                    &ticket.0
                } else {
                    &msg.security_ticket
                },
                team_instructions: &team_instructions,
                requests: &asked,
            },
            &provider,
            &mut usage,
        )
        .await;
        description_reply(asked.len(), landed.as_ref())
    } else {
        String::new()
    };
    // The files outside the plan's a CI-only round edited, with why, are on
    // the pull request.
    if fix_pushed {
        super::habits_check::record_outside(
            &github,
            &msg.repo_owner,
            &msg.repo_name,
            msg.pr_number,
            &executor.scope_guard.outside(),
            &told,
        )
        .await;
    }

    // Redirects and links the PR changes are checked again after a push
    // (or when the evidence is a day old) and the description's table
    // updated in the same round; replies point at it, and a bare "Done" is
    // replaced by where the evidence is.
    let links = if kept {
        None
    } else {
        super::link_checks::refresh_pr(
            state,
            &github,
            &msg.team_id,
            &msg.repo_owner,
            &msg.repo_name,
            msg.pr_number,
            &msg.run_id,
            fix_pushed,
        )
        .await
        .ok()
        .flatten()
    };
    // What the failing-test rules refuse in the pushed change is said on
    // the PR (the ready check keeps it a draft), unless the requester asked
    // for no PR comments.
    if fix_pushed && !kept && constraints.may_comment() {
        super::test_fix::after_feedback(
            state,
            &github,
            &msg.team_id,
            &msg.repo_owner,
            &msg.repo_name,
            msg.pr_number,
        )
        .await;
    }
    let head_sha = if fix_pushed {
        github
            .get_pull_request(&msg.repo_owner, &msg.repo_name, msg.pr_number)
            .await
            .ok()
            .and_then(|p| p["head"]["sha"].as_str().map(String::from))
    } else {
        None
    };
    let pr_url = format!(
        "https://github.com/{}/{}/pull/{}",
        msg.repo_owner, msg.repo_name, msg.pr_number
    );
    let sections: Vec<String> = sections
        .iter()
        .map(|s| {
            super::link_checks::evidenced_reply(s, links.as_ref(), &pr_url, head_sha.as_deref())
        })
        .collect();
    let response = if sections.is_empty() {
        response
    } else {
        sections.join("\n---SPLIT---\n")
    };

    // Which team agents were asked goes once, on the last reply, after what
    // changed in the description.
    let consulted = format!(
        "{description_note}{}{reapproval_note}",
        skills
            .as_ref()
            .map(|s| s.consulted_markdown(super::skills::app_url(&state.config.stage)))
            .unwrap_or_default()
    );

    // What this round has on record: the replies name only these.
    let round = {
        let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
        let mut f = reply_facts(&msg, &ticket_info).state(if fix_pushed {
            "this round's change is pushed to the pull request"
        } else {
            "this round pushed no change"
        });
        if let Some(sha) = head_sha.as_deref() {
            f = f.github_commit(&repo, sha, "this round's change");
        }
        for file in changed_files.iter().take(40) {
            f = f.file(file);
        }
        for line in evidence_lines
            .iter()
            .filter(|l| l.starts_with("Full test suite "))
        {
            let outcome = if line.starts_with("Full test suite passed") {
                "passed"
            } else {
                "failed"
            };
            f = f.check("Full test suite", outcome);
        }
        f
    };

    // Only match against actionable (non-context) comments for reply posting
    let actionable_comments: Vec<&ReviewComment> = comments
        .iter()
        .filter(|c| c.comment_id.is_some() && !c.is_context)
        .collect();

    // The branch update's line leads the answer to the person who asked.
    let response = match &update_reply {
        Some(line) if actionable_comments.is_empty() || !constraints.may_comment() => {
            format!("{line}\n\n{response}")
        }
        Some(line) => {
            // Inline threads carry the rest: the update gets its own reply.
            Box::pin(crate::passes::conversation::reply_github(
                &replier,
                &github,
                &msg.repo_owner,
                &msg.repo_name,
                msg.pr_number,
                common::conversation::Say::reply_all("feedback", line.to_string()),
                &round.clone().as_written(),
            ))
            .await?;
            response
        }
        None => response,
    };

    if !constraints.may_comment() {
        // The requester said not to post on the pull request: the replies go
        // to them on the run page and the ticket instead.
        let text = format!("{}{consulted}", response.replace("---SPLIT---", "\n\n"));
        if !actionable_comments.is_empty() || !msg.trigger_author.trim().is_empty() {
            super::review_fix::tell_requester(
                state,
                &github,
                &msg.team_id,
                &msg.run_id,
                &ticket_info,
                &format!("Review fix on pull request #{}", msg.pr_number),
                text.trim(),
            )
            .await;
        }
        info!(run_id = %msg.run_id, "Requester asked for no PR comments — replies sent to the run and the ticket");
    } else if let Some(reply) = top_level_reply(
        &msg.trigger_author,
        actionable_comments.len(),
        &response,
        &consulted,
    ) {
        // A person's top-level comment (or review body) addressed to CoderHelm
        // has no inline thread to answer in: reply on the PR, to them, so
        // nobody is left unanswered.
        Box::pin(crate::passes::conversation::reply_github(
            &replier,
            &github,
            &msg.repo_owner,
            &msg.repo_name,
            msg.pr_number,
            common::conversation::Say::reply_all("feedback", &reply),
            &round,
        ))
        .await?;
        info!(run_id = %msg.run_id, author = %msg.trigger_author, "Replied to a top-level PR comment");
    } else if actionable_comments.is_empty() {
        // CI-only fix — the commit diff speaks for itself, no comment needed
        info!(run_id = %msg.run_id, "CI-only feedback — skipping PR comment (commit is the communication)");
    } else if sections.len() == actionable_comments.len() {
        // Matched — post each section to its corresponding comment thread
        let last = sections.len() - 1;
        for (i, (section, comment)) in sections.iter().zip(actionable_comments.iter()).enumerate() {
            let mut reply = if section.len() > 65000 {
                format!("{}\n\n*(truncated)*", common::truncate_str(section, 65000))
            } else {
                section.to_string()
            };
            if i == last {
                reply.push_str(&consulted);
            }
            Box::pin(crate::passes::conversation::reply_review(
                &replier,
                &github,
                &msg.repo_owner,
                &msg.repo_name,
                msg.pr_number,
                comment.comment_id.unwrap(),
                &reply,
                &round,
            ))
            .await?;
        }
    } else {
        // Fallback — reply to the first review thread
        let reply_text = sections
            .first()
            .map(|s| s.to_string())
            .unwrap_or(response.clone());
        let reply = if reply_text.len() > 65000 {
            format!("{}\n\n*(truncated)*", &reply_text[..65000])
        } else {
            reply_text
        };
        let reply = format!("{reply}{consulted}");
        if let Some(comment_id) = actionable_comments.first().and_then(|c| c.comment_id) {
            Box::pin(crate::passes::conversation::reply_review(
                &replier,
                &github,
                &msg.repo_owner,
                &msg.repo_name,
                msg.pr_number,
                comment_id,
                &reply,
                &round,
            ))
            .await?;
        }
    }

    // Note: We intentionally do NOT auto-resolve review threads.
    // The reviewer should resolve threads themselves once they're satisfied.
    // Auto-resolving kills the conversation when the reviewer wants to follow up.
    if false {
        let node_ids: Vec<&str> = actionable_comments
            .iter()
            .filter_map(|c| c.node_id.as_deref())
            .collect();
        if !node_ids.is_empty() {
            match github
                .get_review_thread_ids(&msg.repo_owner, &msg.repo_name, msg.pr_number, &node_ids)
                .await
            {
                Ok(thread_map) => {
                    let mut resolved = std::collections::HashSet::new();
                    for thread_id in thread_map.values() {
                        if resolved.insert(thread_id.clone()) {
                            if let Err(e) = github.resolve_review_thread(thread_id).await {
                                tracing::warn!(thread_id, error = %e, "Failed to resolve thread");
                            }
                        }
                    }
                    info!(
                        run_id = %msg.run_id,
                        resolved = resolved.len(),
                        "Resolved review threads after replying"
                    );
                }
                Err(e) => {
                    tracing::warn!(error = %e, "Failed to fetch thread IDs for resolution");
                }
            }
        }
    }

    // If feedback committed code changes — OR the pre-feedback conflict
    // resolution pushed a merge commit — set awaiting_ci so the CI result
    // has a consumer.
    // (The description was rewritten above, before the replies went out.)
    let code_pushed = fix_pushed || conflicts_pushed;
    // A push that carried CI failures to fix is a CI fix, counted with its time.
    if fix_pushed && has_ci_failures {
        super::record_ci_outcome(
            state,
            &msg.team_id,
            &msg.run_id,
            super::CiOutcome::FixCommitted,
        )
        .await;
    }
    // What it took up ends as the round it was asked of would have. Held
    // changes keep it on the record with them.
    if held.is_empty() {
        let (team, run_id) = (&msg.team_id, &msg.run_id);
        if took_up.security {
            let installation = msg.installation_id;
            Box::pin(super::resume::check_security_again(
                state,
                team,
                run_id,
                installation,
            ))
            .await;
        }
        if let Some(tried) = took_up.planned.filter(|_| !fix_pushed) {
            super::proof::owe_again(state, team, run_id, &tried).await;
        }
    }
    // So does a run that still owes a round for planned work: the resume starts
    // it. Changes that are held wait for the person, and it for them. So does
    // other work that is still on the round's branch.
    let goes_on = code_pushed
        || (held.is_empty()
            && super::proof::is_owed(state, &msg.team_id, &msg.run_id).await
            && !super::round::planned_work_waits(&land_pr, &feedback_round.wip_branch).await);
    let final_status = if goes_on { "awaiting_ci" } else { "completed" };

    // A terminal completion must leave the PR ready for review. Every other
    // completion path marks it ready (resume review-pass, the CI-green early
    // return above, the budget hand-off); the normal feedback completion skipped
    // it, stranding the PR as a draft even though the run was done. Idempotent.
    if final_status == "completed" {
        crate::passes::resume::mark_pr_ready(
            state,
            &msg.team_id,
            &github,
            &msg.repo_owner,
            &msg.repo_name,
            msg.pr_number,
        )
        .await;
    }

    // What it was asked is answered; a held round's requests wait for it to
    // land.
    if held.is_empty() {
        super::words::answered(state, &msg.team_id, &msg.run_id, &msg.asked).await;
    }

    // Update run record in runs table (including status_run_id for GSI)
    let now = chrono::Utc::now().to_rfc3339();
    let mut update = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key(
            "team_id",
            aws_sdk_dynamodb::types::AttributeValue::S(msg.team_id.clone()),
        )
        .key(
            "run_id",
            aws_sdk_dynamodb::types::AttributeValue::S(msg.run_id.clone()),
        )
        .update_expression(format!(
            "SET tokens_in = if_not_exists(tokens_in, :zero) + :ti, tokens_out = if_not_exists(tokens_out, :zero) + :to, \
             cache_read_tokens = if_not_exists(cache_read_tokens, :zero) + :crt, \
             cache_write_tokens = if_not_exists(cache_write_tokens, :zero) + :cwt, \
             cost_usd = if_not_exists(cost_usd, :zero) + :c, \
             updated_at = :t, #s = :s, current_pass = :p, status_run_id = :sri, \
             pass_history = list_append(if_not_exists(pass_history, :empty), :entry) \
             REMOVE error_message, #err, #round{}",
            // A held round stays on the record (round::hold) until it lands.
            if held.is_empty() { ", #inc" } else { "" }
        ))
        .condition_expression(format!(
            "{} AND {}",
            common::run_status::not_ended("#s"),
            common::local_runs::store::NOT_TAKEN
        ))
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#err", "error")
        // The round finished.
        .expression_attribute_names("#round", common::run_round::FIELD);
    // Every name goes on before the status write, which takes values only
    // (`common::run_ending::StatusUpdate`).
    if held.is_empty() {
        update = update.expression_attribute_names("#inc", common::run_round::INCOMPLETE_FIELD);
    }
    let update = update
        .ended_values()
        .expression_attribute_values(
            ":taken",
            aws_sdk_dynamodb::types::AttributeValue::S(common::local_runs::store::TAKEN.into()),
        )
        .expression_attribute_values(
            ":ti",
            aws_sdk_dynamodb::types::AttributeValue::N(usage.input_tokens.to_string()),
        )
        .expression_attribute_values(
            ":to",
            aws_sdk_dynamodb::types::AttributeValue::N(usage.output_tokens.to_string()),
        )
        .expression_attribute_values(
            ":crt",
            aws_sdk_dynamodb::types::AttributeValue::N(usage.cache_read_tokens.to_string()),
        )
        .expression_attribute_values(
            ":cwt",
            aws_sdk_dynamodb::types::AttributeValue::N(usage.cache_write_tokens.to_string()),
        )
        .expression_attribute_values(
            ":zero",
            aws_sdk_dynamodb::types::AttributeValue::N("0".to_string()),
        )
        .expression_attribute_values(
            ":c",
            aws_sdk_dynamodb::types::AttributeValue::N(format!("{:.4}", usage.estimated_cost())),
        )
        .expression_attribute_values(
            ":t",
            aws_sdk_dynamodb::types::AttributeValue::S(now.clone()),
        )
        // Waiting for CI on what it pushed, or delivered on its pull
        // request, through the one gate (`common::run_ending`).
        .run_status(
            ":s",
            &if goes_on {
                common::run_ending::working(common::run_ending::Working::AwaitingCi, &msg.run_id)
            } else {
                common::run_ending::gate(
                    &msg.run_id,
                    &common::run_ending::delivered(
                        common::run_status::COMPLETED,
                        msg.pr_number,
                        &common::run_ending::pr_url(&msg.repo_owner, &msg.repo_name, msg.pr_number),
                    ),
                )
            },
        )
        .expression_attribute_values(
            ":p",
            aws_sdk_dynamodb::types::AttributeValue::S("feedback".to_string()),
        )
        .expression_attribute_values(
            ":entry",
            aws_sdk_dynamodb::types::AttributeValue::L(vec![
                aws_sdk_dynamodb::types::AttributeValue::M(
                    [
                        (
                            "pass".to_string(),
                            aws_sdk_dynamodb::types::AttributeValue::S("feedback".to_string()),
                        ),
                        (
                            "started_at".to_string(),
                            aws_sdk_dynamodb::types::AttributeValue::S(now),
                        ),
                    ]
                    .into(),
                ),
            ]),
        )
        .expression_attribute_values(":empty", aws_sdk_dynamodb::types::AttributeValue::L(vec![]));
    let update = update.send().await;
    match update {
        Ok(_) => {}
        // The run was cancelled while this pass worked (a person closed the
        // PR, which a parallel pass saw first). That ends the run; it is not
        // this pass failing, and the cancel must stand.
        Err(e) if common::run_fail::is_condition_failed(&e) => {
            info!(run_id = %msg.run_id, "Run was cancelled, closed or merged while feedback ran — left as it is");
            super::resume::record_usage(state, &msg.team_id, &msg.run_id, &usage).await;
            return Ok(());
        }
        Err(e) => return Err(common::run_fail::error_text(&e).into()),
    }

    // The team's counters already have these tokens: each model call is
    // counted as it happens (common::usage).

    // If code was pushed or planned work is owed, schedule a delayed resume
    if goes_on {
        info!(run_id = %msg.run_id, code_pushed, "The run goes on after its feedback — scheduling a resume");
        if !state.config.ci_fix_queue_url.is_empty() {
            let resume_body = serde_json::json!({
                "type": "resume",
                "team_id": msg.team_id,
                "run_id": msg.run_id,
                "installation_id": msg.installation_id,
            });
            let _ = state
                .sqs
                .send_message()
                .queue_url(&state.config.ci_fix_queue_url)
                .message_body(resume_body.to_string())
                .delay_seconds(120)
                .send()
                .await;
        }
    }

    Ok(())
}

/// The general rules a person's review comments on CoderHelm's pull request
/// state ([`common::team_rules::from_review`]), each proposed once (its id
/// comes from the comment) and only when the team keeps no rule saying the
/// same. Automated feedback (CI, CoderHelm's own review) proposes nothing.
async fn propose_rules(state: &WorkerState, msg: &FeedbackMessage) {
    use common::team_rules as tr;
    if msg.trigger_author.trim().is_empty() {
        return;
    }
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let pr_url = format!("https://github.com/{repo}/pull/{}", msg.pr_number);
    let mut said: Vec<(u64, String, String)> = Vec::new();
    if msg.review_id > 0 {
        if let Some(t) = tr::from_review(&msg.review_body) {
            said.push((
                msg.review_id,
                t,
                format!("{pr_url}#pullrequestreview-{}", msg.review_id),
            ));
        }
    }
    for c in msg.comments.iter().filter(|c| !c.is_context) {
        let Some(id) = c.comment_id else { continue };
        if let Some(t) = tr::from_review(&c.body) {
            said.push((id, t, format!("{pr_url}#discussion_r{id}")));
        }
    }
    if said.is_empty() {
        return;
    }
    let table = &state.config.settings_table_name;
    let kept = match tr::load(&state.dynamo, table, &msg.team_id).await {
        Ok(k) => k,
        Err(e) => {
            warn!(error = %e, "Stated rules not read; no rule proposed from the review");
            return;
        }
    };
    let team_repos = plan::fetch_team_repos(state, &msg.team_id).await;
    let now = chrono::Utc::now().to_rfc3339();
    for (comment, text, link) in said {
        let repos = tr::review_scope(&text, &repo, &team_repos);
        if tr::same_as(&text, &repos, &kept).is_some() {
            continue;
        }
        let rule = tr::TeamRule {
            id: tr::review_id(&repo, msg.pr_number, comment),
            // Learned with when it applies, so it never speaks to a change
            // that does none of it.
            applies_when: tr::scope_of(&text),
            text,
            repos,
            status: tr::PROPOSED.into(),
            source: tr::Source {
                kind: tr::kind::REVIEW.into(),
                by: msg.trigger_author.clone(),
                place: format!("{repo}#{}", msg.pr_number),
                link,
                run_id: msg.run_id.clone(),
            },
            created_at: now.clone(),
            updated_at: now.clone(),
            updated_by: String::new(),
        };
        match tr::put(&state.dynamo, table, &msg.team_id, &rule, true).await {
            Ok(true) => {
                info!(run_id = %msg.run_id, rule = %rule.id, "Proposed a team rule from a review comment")
            }
            Ok(false) => {}
            Err(e) => warn!(error = %e, "Team rule proposal not saved"),
        }
    }
}

/// Feedback GitHub refused for a while (its rate limit, a 5xx, no answer) is
/// sent again once GitHub's reset passes, in hops, without spending a model
/// retry (`common::github_wait`). False when the error isn't GitHub's or
/// every wait is taken.
pub(crate) async fn wait_for_github(
    state: &WorkerState,
    msg: &FeedbackMessage,
    e: &(dyn std::error::Error + Send + Sync + 'static),
) -> bool {
    // The error is GitHub's, or GitHub is refusing this installation right
    // now and the round failed under it (`github_pause_of`).
    let Some(paused) = super::github_pause_of(e, msg.installation_id) else {
        return false;
    };
    let cause = paused.cause;
    if !common::github_wait::may_wait(cause, msg.github_wait.waits) {
        return false;
    }
    let now = chrono::Utc::now().timestamp().max(0) as u64;
    let wait = common::github_wait::paced(
        cause,
        paused.until.saturating_sub(now).max(1),
        msg.github_wait.waits,
    );
    let until = common::github_wait::until(now, wait);
    let mut next = msg.clone();
    next.github_wait = common::github_wait::GitHubWait {
        until,
        waits: msg.github_wait.waits + 1,
        pass: String::new(),
        cause,
        looks: msg.github_wait.looks,
    };
    let first =
        common::github_wait::hop(until, now).unwrap_or(common::github_wait::RESET_SLACK_SECS + 1);
    if !send_feedback_message(state, &next, first).await {
        return false;
    }
    let text = common::github_wait::waiting_text(cause, until);
    warn!(run_id = %msg.run_id, until, "github_wait: the feedback round waits for GitHub");
    super::note_github_wait(state, &msg.team_id, &msg.run_id, &text).await;
    true
}

/// Sends this feedback message, as it is, to the feedback queue after
/// `delay` seconds (at most one SQS delay).
pub(super) async fn send_feedback_message(
    state: &WorkerState,
    msg: &FeedbackMessage,
    delay: u64,
) -> bool {
    if state.config.feedback_queue_url.is_empty() {
        return false;
    }
    still_comes(state, msg, delay as i64).await;
    let Ok(body) = serde_json::to_string(&WorkerMessage::Feedback(msg.clone())) else {
        return false;
    };
    state
        .sqs
        .send_message()
        .queue_url(&state.config.feedback_queue_url)
        .message_body(body)
        .delay_seconds(delay.min(common::github_wait::MAX_HOP_SECS) as i32)
        .send()
        .await
        .map_err(|e| warn!(run_id = %msg.run_id, error = %e, "Could not send the feedback on"))
        .is_ok()
}

/// Whether the team's token limit holds the cloud's round for `asked`: the
/// limit is reached, or the run already waits for it. It is kept then.
async fn held_by_the_limit(state: &WorkerState, asked: &FeedbackMessage) -> bool {
    use super::token_room;
    let (team, run_id) = (asked.team_id.as_str(), asked.run_id.as_str());
    // The round is the cloud's, also on a run whose code a machine wrote.
    let why = super::check_budget_exceeded(state, team).await;
    let waits = matches!(token_room::waits(state, team, run_id).await, Ok(Some(_)));
    (why.is_some() || waits) && token_room::comment_waits(state, asked, why.as_deref(), None).await
}

/// The token limit refused a model call of feedback that began at `begun`:
/// what was asked for waits with the run, and comes again once the limit
/// allows it. False for any other error.
pub(crate) async fn wait_for_limit(
    state: &WorkerState,
    msg: &FeedbackMessage,
    e: &(dyn std::error::Error + 'static),
    begun: &str,
) -> bool {
    match super::resume::limit_refused(e) {
        Some(why) => super::token_room::comment_waits(state, msg, Some(&why), Some(begun)).await,
        None => false,
    }
}

/// Sends feedback again after a transient model error, per
/// [`common::model_retry::requeue_delay`]. False once the policy is spent.
pub(crate) async fn requeue_after_model_error(state: &WorkerState, msg: &FeedbackMessage) -> bool {
    let Some(delay) = common::model_retry::requeue_delay(msg.model_retries) else {
        return false;
    };
    let mut next = msg.clone();
    next.model_retries = msg.model_retries + 1;
    let sent = send_delayed_feedback(state, &next, delay as i32).await;
    if sent {
        warn!(run_id = %msg.run_id, retry = next.model_retries, delay, "model_error_requeued: feedback sent again after a transient model error");
    }
    sent
}

/// The next step of a comment's round is queued and comes in `delay` seconds:
/// another comment doesn't take the round for one that nobody works on
/// (`local_run::fix_route::after_the_fix`).
async fn still_comes(state: &WorkerState, msg: &FeedbackMessage, delay: i64) {
    use aws_sdk_dynamodb::types::AttributeValue::S;
    if msg.round_attempt == 0 {
        return;
    }
    let due = chrono::Utc::now() + chrono::Duration::seconds(delay);
    let noted = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", S(msg.team_id.clone()))
        .key("run_id", S(msg.run_id.clone()))
        .update_expression("SET #round.deadline_at = :due")
        .condition_expression("#round.#kind = :comment AND #round.deadline_at < :due")
        .expression_attribute_names("#round", common::run_round::FIELD)
        .expression_attribute_names("#kind", "kind")
        .expression_attribute_values(":due", S(due.to_rfc3339()))
        .expression_attribute_values(
            ":comment",
            S(common::run_round::Kind::Feedback.as_str().to_string()),
        )
        .send()
        .await;
    match noted {
        Ok(_) => {}
        Err(e) if common::run_fail::is_condition_failed(&e) => {}
        Err(e) => {
            warn!(run_id = %msg.run_id, error = %e, "The round's next step wasn't noted on the run")
        }
    }
}

/// Re-enqueue a feedback message to the feedback queue with an SQS delay, so a
/// feedback that lost the per-run writer-slot race retries once the holder
/// releases the slot — instead of failing the run or dropping the review.
/// Fire-and-forget: logs on failure, never propagates (the caller returns Ok).
/// Returns `true` if the feedback was re-enqueued (or intentionally skipped for a
/// cancelled run); `false` if it could not be deferred (misconfig / SQS error) so
/// the caller can surface the loss instead of silently succeeding.
async fn send_delayed_feedback(
    state: &WorkerState,
    msg: &FeedbackMessage,
    delay_seconds: i32,
) -> bool {
    if state.config.feedback_queue_url.is_empty() {
        error!("FEEDBACK_QUEUE_URL not configured — cannot defer feedback (review would be lost)");
        return false;
    }
    // Never re-arm feedback for a cancelled run — nothing to apply, no loss.
    if run_is_cancelled(state, &msg.team_id, &msg.run_id).await {
        info!(run_id = %msg.run_id, "Run cancelled — not deferring feedback");
        return true;
    }
    still_comes(state, msg, delay_seconds.into()).await;
    // Serialize back to the tagged wire form ({"type":"feedback", ...}) the worker
    // consumes. to_value on &FeedbackMessage avoids needing the struct to be Clone.
    let mut body = match serde_json::to_value(msg) {
        Ok(v) => v,
        Err(e) => {
            error!(run_id = %msg.run_id, error = %e, "Failed to serialize feedback for defer");
            return false;
        }
    };
    if let Some(obj) = body.as_object_mut() {
        obj.insert("type".to_string(), json!("feedback"));
        // Bump the defer counter so the caller's cap can bound a wedged slot.
        obj.insert("defer_count".to_string(), json!(msg.defer_count + 1));
    }
    match state
        .sqs
        .send_message()
        .queue_url(&state.config.feedback_queue_url)
        .message_body(body.to_string())
        .delay_seconds(delay_seconds)
        .send()
        .await
    {
        Ok(_) => {
            info!(
                run_id = %msg.run_id,
                delay_seconds,
                next_defer = msg.defer_count + 1,
                "Feedback deferred via delayed re-enqueue"
            );
            true
        }
        Err(e) => {
            error!(run_id = %msg.run_id, error = %e, "Failed to defer feedback");
            false
        }
    }
}

/// The base branch to scope, restore, and merge against — read from the LIVE PR,
/// which is ground truth for what GitHub will actually merge into. A persisted
/// run-record `base_branch` can go stale and poison the whole fix loop: a run was
/// once stamped `main` while its PR was correctly opened against `develop`, and the
/// loop trusted the record — every cycle merged `main` (re-adding `main`-only files
/// that looked like out-of-scope changes) and reverted to `main` (a no-op relative
/// to the real base `develop`, so the files never actually left the diff). Reading
/// the PR's `base.ref` each cycle makes that divergence impossible. Order:
/// PR base → repo default branch → `main` (last resort, warned). Deliberately does
/// NOT read the run record's `base_branch`, which is exactly the value we distrust.
async fn resolve_pr_base(github: &GitHubClient, msg: &FeedbackMessage) -> String {
    if msg.pr_number > 0 {
        if let Ok(pr) = github
            .get_pull_request(&msg.repo_owner, &msg.repo_name, msg.pr_number)
            .await
        {
            if let Some(b) = pr["base"]["ref"].as_str().filter(|s| !s.is_empty()) {
                return b.to_string();
            }
        }
    }
    match github
        .get_default_branch(&msg.repo_owner, &msg.repo_name)
        .await
    {
        Ok(b) if !b.is_empty() => b,
        _ => {
            warn!(
                repo = %format!("{}/{}", msg.repo_owner, msg.repo_name),
                pr_number = msg.pr_number,
                "Could not resolve PR base or default branch — falling back to main"
            );
            "main".to_string()
        }
    }
}

/// Best-effort: overwrite the run record's stored `base_branch` with the
/// authoritative value resolved from the PR, so every OTHER reader (resume loop,
/// dashboard) is consistent and a stale `main` can't linger. Failures are ignored —
/// the fix loop already resolves from the PR directly and does not depend on this.
async fn heal_run_base_branch(state: &WorkerState, msg: &FeedbackMessage, base: &str) {
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key(
            "team_id",
            aws_sdk_dynamodb::types::AttributeValue::S(msg.team_id.clone()),
        )
        .key(
            "run_id",
            aws_sdk_dynamodb::types::AttributeValue::S(msg.run_id.clone()),
        )
        .update_expression("SET base_branch = :b")
        .expression_attribute_values(
            ":b",
            aws_sdk_dynamodb::types::AttributeValue::S(base.to_string()),
        )
        .send()
        .await;
}

async fn get_pr_branch(
    state: &WorkerState,
    msg: &FeedbackMessage,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key(
            "team_id",
            aws_sdk_dynamodb::types::AttributeValue::S(msg.team_id.clone()),
        )
        .key(
            "run_id",
            aws_sdk_dynamodb::types::AttributeValue::S(msg.run_id.clone()),
        )
        .send()
        .await?;

    let item = result.item().ok_or("Run record not found")?;
    let branch = item
        .get("branch")
        .and_then(|v| v.as_s().ok())
        .ok_or("Branch not found in run record")?;
    Ok(branch.clone())
}

/// What stands before a comment's own words among a round's.
const SUMMARY: &str = "### Review Summary\n";

fn format_review_comments(review_body: &str, comments: &[ReviewComment]) -> String {
    let mut parts = Vec::new();

    if !review_body.is_empty() {
        parts.push(format!("{SUMMARY}{review_body}\n"));
    }

    if comments.is_empty() && review_body.is_empty() {
        return "(no comments)".to_string();
    }

    for (i, c) in comments.iter().enumerate() {
        let line_info = c.line.map(|l| format!(" line {l}")).unwrap_or_default();
        parts.push(format!(
            "### Comment #{} \nFile: `{}`{}\n{}\n",
            i + 1,
            c.path,
            line_info,
            c.body,
        ));
    }

    parts.join("\n")
}

/// What each review thread asks, for the scope check: one request per
/// comment to answer, with the earlier comments of its thread (same file
/// and line) as context.
fn review_requests(comments: &[ReviewComment]) -> Vec<super::review_fix::scope::Request> {
    comments
        .iter()
        .filter(|c| !c.is_context)
        .map(|c| super::review_fix::scope::Request {
            path: c.path.clone(),
            line: c.line,
            body: c.body.clone(),
            context: comments
                .iter()
                .filter(|o| o.is_context && o.path == c.path && o.line == c.line)
                .map(|o| o.body.clone())
                .collect(),
        })
        .collect()
}

fn author_type(comment: &serde_json::Value) -> String {
    comment["user"]["type"].as_str().unwrap_or("").to_string()
}

fn written_at(comment: &serde_json::Value) -> String {
    comment["created_at"].as_str().unwrap_or("").to_string()
}

/// Fetch review comments from GitHub API for a given review.
/// Also collects prior thread context (earlier comments on the same file+line)
/// so the LLM sees the full conversation, not just the latest comment.
async fn fetch_review_comments(github: &GitHubClient, msg: &FeedbackMessage) -> Vec<ReviewComment> {
    match github
        .get_review_comments(&msg.repo_owner, &msg.repo_name, msg.pr_number)
        .await
    {
        Ok(api_comments) => {
            // Identify the new comments from this review
            let review_comments: Vec<&serde_json::Value> = api_comments
                .iter()
                .filter(|c| {
                    c.get("pull_request_review_id")
                        .and_then(|v| v.as_u64())
                        .map(|id| id == msg.review_id)
                        .unwrap_or(false)
                })
                .collect();

            // Collect thread keys (path + line) for the new comments
            let thread_keys: std::collections::HashSet<(String, Option<u64>)> = review_comments
                .iter()
                .map(|c| {
                    let path = c["path"].as_str().unwrap_or("").to_string();
                    let line = c["line"].as_u64();
                    (path, line)
                })
                .collect();

            // Collect new comment IDs to avoid duplicating them in context
            let new_ids: std::collections::HashSet<u64> = review_comments
                .iter()
                .filter_map(|c| c["id"].as_u64())
                .collect();

            // Find earlier comments in the same threads (context)
            let mut context: Vec<ReviewComment> = api_comments
                .iter()
                .filter(|c| {
                    let path = c["path"].as_str().unwrap_or("").to_string();
                    let line = c["line"].as_u64();
                    let id = c["id"].as_u64().unwrap_or(0);
                    thread_keys.contains(&(path, line)) && !new_ids.contains(&id)
                })
                .map(|c| {
                    let author = c["user"]["login"].as_str().unwrap_or("unknown");
                    let body = c["body"].as_str().unwrap_or("");
                    ReviewComment {
                        path: c["path"].as_str().unwrap_or("").to_string(),
                        line: c["line"].as_u64(),
                        body: format!("[{author}]: {body}"),
                        comment_id: c["id"].as_u64(),
                        node_id: c["node_id"].as_str().map(|s| s.to_string()),
                        is_context: true,
                        at: written_at(c),
                        author_type: author_type(c),
                    }
                })
                .collect();

            // Append the new review comments (these are the ones to address)
            let mut new: Vec<ReviewComment> = review_comments
                .iter()
                .map(|c| ReviewComment {
                    path: c["path"].as_str().unwrap_or("").to_string(),
                    line: c["line"].as_u64(),
                    body: c["body"].as_str().unwrap_or("").to_string(),
                    comment_id: c["id"].as_u64(),
                    node_id: c["node_id"].as_str().map(|s| s.to_string()),
                    is_context: false,
                    at: written_at(c),
                    author_type: author_type(c),
                })
                .collect();

            context.append(&mut new);
            context
        }
        Err(e) => {
            tracing::warn!("Failed to fetch review comments: {e}");
            vec![]
        }
    }
}

/// Fetch ALL non-bot review comments from a PR (used by re-review path).
/// Returns every comment from an author with standing in the repository
/// (see common::standing); an outsider's inline comment is never taken as an
/// instruction just because someone else started this pass. filter_unanswered
/// will then remove ones the bot has already replied to.
async fn fetch_all_human_comments(
    github: &GitHubClient,
    msg: &FeedbackMessage,
) -> Result<Vec<ReviewComment>, Box<dyn std::error::Error + Send + Sync>> {
    let api_comments = github
        .get_review_comments(&msg.repo_owner, &msg.repo_name, msg.pr_number)
        .await?;
    Ok(api_comments
        .iter()
        .filter(|c| {
            // Skip bot-authored comments
            !c["user"]["login"]
                .as_str()
                .map(|l| l.contains("coderhelm"))
                .unwrap_or(false)
        })
        .filter(|c| common::standing::shown_by_github(c))
        .map(|c| ReviewComment {
            path: c["path"].as_str().unwrap_or("").to_string(),
            line: c["line"].as_u64(),
            body: c["body"].as_str().unwrap_or("").to_string(),
            comment_id: c["id"].as_u64(),
            node_id: c["node_id"].as_str().map(|s| s.to_string()),
            is_context: false,
            at: written_at(c),
            author_type: author_type(c),
        })
        .collect())
}

/// Filter out comments that the bot has already replied to.
async fn filter_unanswered(
    github: &GitHubClient,
    msg: &FeedbackMessage,
    comments: Vec<ReviewComment>,
) -> Vec<ReviewComment> {
    if comments.is_empty() {
        return comments;
    }

    // Fetch all PR comments to check for existing bot replies
    let all_comments = match github
        .get_review_comments(&msg.repo_owner, &msg.repo_name, msg.pr_number)
        .await
    {
        Ok(c) => c,
        Err(_) => return comments, // can't check — process all
    };

    // GitHub review threads are FLAT: every reply's in_reply_to_id points at
    // the thread ROOT, even replies posted to a follow-up comment. Keying
    // "answered" on the replied-to id therefore never matched follow-ups and
    // the bot re-answered them on every re-review. Instead: a comment is
    // answered when the bot has a LATER comment (higher id) in the SAME
    // thread (thread key = in_reply_to_id, or own id for roots).
    let bot_replies: Vec<(u64, u64)> = all_comments
        .iter()
        .filter(|c| {
            c["user"]["login"]
                .as_str()
                .map(|l| l.contains("coderhelm"))
                .unwrap_or(false)
        })
        .filter_map(|c| {
            let id = c["id"].as_u64()?;
            let thread = c["in_reply_to_id"].as_u64().unwrap_or(id);
            Some((thread, id))
        })
        .collect();
    let thread_of: std::collections::HashMap<u64, u64> = all_comments
        .iter()
        .filter_map(|c| {
            let id = c["id"].as_u64()?;
            Some((id, c["in_reply_to_id"].as_u64().unwrap_or(id)))
        })
        .collect();

    let before = comments.len();
    let filtered: Vec<ReviewComment> = comments
        .into_iter()
        .filter(|c| {
            let Some(id) = c.comment_id else { return true };
            let thread = thread_of.get(&id).copied().unwrap_or(id);
            !bot_replies
                .iter()
                .any(|(t, bot_id)| *t == thread && *bot_id > id)
        })
        .collect();

    if filtered.len() < before {
        info!(
            run_id = %msg.run_id,
            skipped = before - filtered.len(),
            remaining = filtered.len(),
            "Skipped already-answered comments"
        );
    }

    filtered
}

fn feedback_tools() -> Vec<ToolDefinition> {
    vec![
        ToolDefinition {
            name: "read_file".to_string(),
            description: "Read a file. Prefer read_file_lines for targeted reads.".to_string(),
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
            description: "Read specific lines from a file (1-indexed, inclusive).".to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                    "start_line": {"type": "integer"},
                    "end_line": {"type": "integer"}
                },
                "required": ["path", "start_line", "end_line"]
            }),
        },
        ToolDefinition {
            name: "search_code".to_string(),
            description: "Search for code by keyword. Returns matching file paths and fragments."
                .to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "query": {"type": "string"}
                },
                "required": ["query"]
            }),
        },
        ToolDefinition {
            name: "read_tree".to_string(),
            description: "Get the full recursive file tree.".to_string(),
            input_schema: json!({"type": "object", "properties": {}}),
        },
        ToolDefinition {
            name: "edit_file".to_string(),
            description: "Make targeted edits to an existing file using search/replace — the right tool for changing a few lines, ESPECIALLY in a large file where rewriting the whole thing is impractical or unsafe. Each edit replaces one occurrence of old_text with new_text; old_text must match the file EXACTLY (whitespace, quotes, commas) and uniquely. Prefer this over write_file for review-comment fixes. If an edit keeps failing on special-character content, fall back to write_file with the COMPLETE file.".to_string(),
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
            name: "write_file".to_string(),
            description: "Create or update a single file.".to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                    "content": {"type": "string"},
                    "message": {"type": "string"}
                },
                "required": ["path", "content", "message"]
            }),
        },
        ToolDefinition {
            name: "batch_write".to_string(),
            description: "Atomically write multiple files in a single commit.".to_string(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "message": {"type": "string"},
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

/// Whether the round's evidence records a passing run of the full test
/// suite (the line `review_fix::suite` writes), and no failing one after.
fn suite_passed(evidence: &[String]) -> bool {
    evidence
        .iter()
        .rev()
        .find(|l| l.starts_with("Full test suite "))
        .is_some_and(|l| l.starts_with("Full test suite passed"))
}

/// The tool a person's comment reaches the PR description through. A fix
/// round CoderHelm started itself has it too (`implement`): there it asks
/// for the description to be rebuilt from the branch.
pub(crate) fn update_description_tool() -> ToolDefinition {
    ToolDefinition {
        name: "update_pr_description".to_string(),
        description: "Change this pull request's description as the person asked (remove a \
                      banner, fix a name, add a section such as Not in this PR with an owner per \
                      item). Pass the change in the person's words, with every value they gave. \
                      CoderHelm rewrites the description once you finish (after any code you \
                      commit), keeps its shape, and adds what changed to your reply. Only people \
                      with write access to the repository can have it changed to order. When a \
                      review finding (not a person) says the description is wrong or out of \
                      date, call this too with what is wrong: CoderHelm then rebuilds the \
                      description from the branch as it stands. You can always call it; never \
                      answer that you cannot edit the description."
            .to_string(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "change": {"type": "string", "description": "What to change in the description, with the exact values"}
            },
            "required": ["change"]
        }),
    }
}

/// What people asked to change in the PR description this round, and
/// whether the person who asked may have it changed.
pub(crate) struct DescriptionRequests {
    allowed: bool,
    /// A person triggered the round (false: CoderHelm's own review or a
    /// follow-up it sent itself).
    person: bool,
    asked: std::sync::Mutex<Vec<String>>,
    /// The round asked for the description to be rebuilt from the branch.
    rebuild: std::sync::atomic::AtomicBool,
}

impl DescriptionRequests {
    #[cfg(test)]
    fn new(allowed: bool) -> Self {
        Self::for_round(allowed, true)
    }

    pub(crate) fn for_round(allowed: bool, person: bool) -> Self {
        Self {
            allowed,
            person,
            asked: std::sync::Mutex::new(Vec::new()),
            rebuild: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// With what earlier steps of the round recorded.
    fn with(self, before: &common::messages::DescriptionAsks) -> Self {
        Self {
            asked: std::sync::Mutex::new(before.changes.clone()),
            rebuild: std::sync::atomic::AtomicBool::new(before.rebuild),
            ..self
        }
    }

    /// What is recorded, for the round's next step.
    fn asks(&self) -> common::messages::DescriptionAsks {
        common::messages::DescriptionAsks {
            changes: self.asked.lock().map(|a| a.clone()).unwrap_or_default(),
            rebuild: self.wants_rebuild(),
        }
    }

    /// The round asked for a rebuild from the branch (no person's words to
    /// apply).
    pub(crate) fn wants_rebuild(&self) -> bool {
        self.rebuild.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Records one request and says what happens with it.
    pub(crate) fn ask(&self, change: &str) -> String {
        let change = change.split_whitespace().collect::<Vec<_>>().join(" ");
        if change.is_empty() {
            return "Say what to change in the description.".to_string();
        }
        if !self.person {
            // Nobody's wording to apply: the description is rebuilt from
            // the branch, which is what makes it right.
            self.rebuild
                .store(true, std::sync::atomic::Ordering::Relaxed);
            return "Recorded. CoderHelm rebuilds the description from the branch as it stands \
                    when you finish (the versions the lockfile resolves, the counts, the changes, \
                    the verification and the open items), so the statement you named is replaced \
                    by what the branch shows. Fix the code if the code is what is wrong; never \
                    write that you cannot edit the description."
                .to_string();
        }
        if !self.allowed {
            return "Not changed: only people with write access to this repository can have the \
                    description changed. Tell the person so in your reply, politely; change \
                    nothing else for it."
                .to_string();
        }
        if let Ok(mut a) = self.asked.lock() {
            if !a.contains(&change) {
                a.push(change);
            }
        }
        "Recorded. CoderHelm rewrites the description when you finish and adds what changed to \
         your reply, so don't describe the description change yourself."
            .to_string()
    }

    /// The requests a person with write access made (none otherwise).
    fn taken(&self) -> Vec<String> {
        if !self.allowed {
            return Vec::new();
        }
        self.asked.lock().map(|a| a.clone()).unwrap_or_default()
    }
}

/// Pure: what the reply says about the description, for `asked` requests.
/// Nothing when nobody asked for a change to it (a rewrite after code changes
/// goes unannounced); else what the description shows of them, and never that
/// it was updated when it doesn't.
fn description_reply(asked: usize, landed: Option<&super::description::Landed>) -> String {
    use super::description::Landed;
    let done = match landed {
        None => return String::new(),
        Some(Landed::NotSaved) => {
            return "\n\nI couldn't update the description this time, so it is unchanged; ask again \
                    and I'll retry."
                .to_string()
        }
        Some(Landed::Unread) => {
            return "\n\nI couldn't read the description again, so I can't confirm that it says \
                    what you asked for."
                .to_string()
        }
        Some(Landed::Read(done)) => done,
    };
    let changed = done.added.len() + done.taken_out.len();
    let list = |said: &str, items: &[String]| -> String {
        items.iter().map(|i| format!("\n- {said}: {i}")).collect()
    };
    let mut out = match changed {
        0 => "\n\nThe description didn't change for what you asked.".to_string(),
        _ => format!(
            "\n\nUpdated the description:{}{}",
            list("Added", &done.added),
            list("Taken out", &done.taken_out)
        ),
    };
    if !done.missing.is_empty() {
        out.push_str(&format!(
            "\n\nNot in it, because the change or its checks don't show it:{}",
            list("Left out", &done.missing)
        ));
    }
    if !done.no_room.is_empty() {
        out.push_str(&format!(
            "\n\nThere is no room for more lines. Ask me to take one out first:{}",
            list("No room", &done.no_room)
        ));
    }
    if changed + done.missing.len() + done.no_room.len() < asked {
        out.push_str(
            "\n\nWhat isn't listed here is there already, or is about Problem, Changes, Risk or \
             Verification, which are written from the change itself. A sentence you ask me to add \
             stays in the description.",
        );
    }
    out
}

struct FeedbackToolExecutor<'a> {
    github: &'a GitHubClient,
    /// What people asked to change in the PR description.
    description: DescriptionRequests,
    owner: &'a str,
    repo: &'a str,
    branch: &'a str,
    /// The PR's base branch — restore_file defaults to it so out-of-scope
    /// reverts target the real base (not a hardcoded `main`).
    base_branch: &'a str,
    files_modified: std::sync::Mutex<bool>,
    /// Which existing files the round may edit (`write_guard`): a CI-only
    /// cycle is bounded, human-directed feedback is not.
    scope_guard: super::write_guard::ScopeGuard,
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
    /// The team's written skills, read-only.
    skills: Option<&'a super::skills::TeamSkills>,
    state: &'a WorkerState,
    /// How its commit messages read.
    commits: super::words::CommitWords,
}

impl FeedbackToolExecutor<'_> {
    /// The guard's refusal of a write to `path`, when it has one. Only an
    /// existing file is ever refused: a path outside the round's files that
    /// isn't on the branch is a new file, and becomes the round's own.
    async fn scope_refusal(&self, path: &str, why: Option<&str>) -> Option<String> {
        let refusal = self.scope_guard.check(path, why).err()?;
        if self
            .github
            .read_file(self.owner, self.repo, path, self.branch)
            .await
            .is_ok()
        {
            crate::agent::tool_outcome::note(crate::agent::tool_outcome::ToolOutcome::soft_fail(
                super::write_guard::refused_summary(path),
            ));
            return Some(refusal);
        }
        self.scope_guard.allow(path);
        None
    }

    fn commit_message(&self, message: &str) -> String {
        self.commits.message(message)
    }
}

#[async_trait::async_trait]
impl<'a> ToolExecutor for FeedbackToolExecutor<'a> {
    async fn execute(
        &self,
        name: &str,
        input: &serde_json::Value,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        if let Some(graphs) = self.graphs {
            if let Some(out) = graphs.handle(self.state, name, input).await {
                return Ok(serde_json::json!(out));
            }
        }
        if let Some(history) = self.history {
            if let Some(out) = history.handle(self.state, self.github, name, input).await {
                return Ok(serde_json::json!(out));
            }
        }
        if let Some(web) = self.web {
            if let Some(out) = web.handle(self.state, self.github, name, input).await {
                // A probe's record is committed on the branch by the round
                // (`live_guard`), as the tool's answer says.
                if name == super::web_check::PROBE_TOOL {
                    if let Some(record) = common::e2e::probe::record_in(&out) {
                        let message = format!("Record the probe of {}", record.origin);
                        if let Err(e) = super::live_guard::commit_record(
                            self.github,
                            (self.owner, self.repo, self.branch),
                            &record,
                            &message,
                        )
                        .await
                        {
                            tracing::warn!(error = %e, "Could not commit the probe record");
                        }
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
                            github: self.github,
                            owner: self.owner,
                            repo: self.repo,
                            git_ref: self.branch,
                            http: &self.state.http,
                        }),
                    ),
                )
                .await
            {
                return Ok(serde_json::json!(out));
            }
        }
        match name {
            "update_pr_description" => Ok(serde_json::json!(self
                .description
                .ask(input["change"].as_str().unwrap_or("")))),
            "read_tree" => {
                let tree = self
                    .github
                    .get_tree(self.owner, self.repo, self.branch)
                    .await?;
                let paths: Vec<&str> = tree
                    .iter()
                    .filter(|e| e.entry_type == "blob")
                    .map(|e| e.path.as_str())
                    .collect();
                Ok(json!(super::truncate_tree(&paths)))
            }
            "read_file" => {
                let path = input
                    .get("path")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing path")?;
                let content = self
                    .github
                    .read_file(self.owner, self.repo, path, self.branch)
                    .await?;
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
                    .read_file_lines(self.owner, self.repo, path, self.branch, start, end)
                    .await?;
                Ok(json!(content))
            }
            "search_code" => {
                let query = input
                    .get("query")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing query")?;
                let results = self
                    .github
                    .search_code(self.owner, self.repo, self.branch, query)
                    .await?;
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
            "edit_file" => {
                let path = input
                    .get("path")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing path")?;
                if super::implement::is_protected_path(path) {
                    crate::agent::tool_outcome::note(
                        crate::agent::tool_outcome::ToolOutcome::soft_fail(
                            "not changed: a protected CI/CD file",
                        ),
                    );
                    return Ok(json!(format!(
                        "Cannot modify {path}: CI/CD workflow files are protected."
                    )));
                }
                if let Some(refusal) = lockfile_write_refusal(path) {
                    crate::agent::tool_outcome::note(
                        crate::agent::tool_outcome::ToolOutcome::soft_fail(
                            "refused: a lockfile is written by its package manager",
                        ),
                    );
                    return Ok(json!(refusal));
                }
                if let Some(refusal) = self
                    .scope_refusal(path, super::write_guard::reason_input(input))
                    .await
                {
                    return Ok(json!(refusal));
                }
                let edits = &super::implement::tool_edits(input)?;
                let message = input
                    .get("message")
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
                    // A missing message never costs the edit a step.
                    .unwrap_or_else(|| format!("Edit {path}"));
                let message: &str = &self.commit_message(&message);
                let original = self
                    .github
                    .read_file(self.owner, self.repo, path, self.branch)
                    .await?;
                let content = match super::implement::apply_text_edits(&original, edits) {
                    Ok(c) => c,
                    Err(errors) => {
                        crate::agent::tool_outcome::note(
                            crate::agent::tool_outcome::ToolOutcome::soft_fail(format!(
                                "no edits applied: {} of {} did not match",
                                errors.len(),
                                edits.len()
                            )),
                        );
                        return Ok(json!(format!(
                            "NO edits applied to {path} — all edits in one call must succeed \
                             atomically, and {} failed: {}. Re-read the file (read_file_lines) \
                             and retry with corrected, UNIQUE old_text; only fall back to \
                             write_file with the complete file if edits keep failing.",
                            errors.len(),
                            errors.join("; ")
                        )));
                    }
                };
                // Same syntax + anti-gut guards the implement pass applies.
                if let Err(problem) =
                    super::syntax_check::validate_change(path, Some(&original), &content)
                {
                    crate::agent::tool_outcome::note(
                        crate::agent::tool_outcome::ToolOutcome::soft_fail(
                            "rejected: it would break the syntax",
                        ),
                    );
                    return Ok(json!(format!(
                        "Edit REJECTED for {path} — it would break the file's syntax: {problem}. \
                         Read the file again and retry with a corrected edit."
                    )));
                }
                if let Some(problem) =
                    super::implement::validate_edit_safety(&original, &content, path)
                {
                    crate::agent::tool_outcome::note(
                        crate::agent::tool_outcome::ToolOutcome::soft_fail(
                            "rejected: it would gut the file",
                        ),
                    );
                    return Ok(json!(format!(
                        "Edit REJECTED for {path}: {problem}. Retry with a smaller, more precise edit."
                    )));
                }
                let sha = self
                    .github
                    .get_file_sha(self.owner, self.repo, path, self.branch)
                    .await
                    .ok();
                self.github
                    .write_file(
                        self.owner,
                        self.repo,
                        path,
                        &content,
                        self.branch,
                        message,
                        sha.as_deref(),
                    )
                    .await?;
                *self.files_modified.lock().unwrap() = true;
                let (add, del) = common::agent_log::line_delta(&original, &content);
                crate::agent::tool_outcome::note(crate::agent::tool_outcome::ToolOutcome::ok(
                    format!("{} edit(s), +{add}/-{del} lines", edits.len()),
                ));
                Ok(json!(format!("Applied {} edit(s) to {path}", edits.len())))
            }
            "write_file" => {
                let path = input
                    .get("path")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing path")?;
                // Guard parity with the implement executor — this path had NONE
                // of the write protections, which is where post-PR churn ran.
                if super::implement::is_protected_path(path) {
                    crate::agent::tool_outcome::note(
                        crate::agent::tool_outcome::ToolOutcome::soft_fail(
                            "not changed: a protected CI/CD file",
                        ),
                    );
                    return Ok(json!(format!(
                        "Cannot modify {path}: CI/CD workflow files are protected."
                    )));
                }
                if let Some(refusal) = lockfile_write_refusal(path) {
                    crate::agent::tool_outcome::note(
                        crate::agent::tool_outcome::ToolOutcome::soft_fail(
                            "refused: a lockfile is written by its package manager",
                        ),
                    );
                    return Ok(json!(refusal));
                }
                if let Some(refusal) = self
                    .scope_refusal(path, super::write_guard::reason_input(input))
                    .await
                {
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
                if let Err(problem) = super::syntax_check::validate_change(path, None, content) {
                    crate::agent::tool_outcome::note(
                        crate::agent::tool_outcome::ToolOutcome::soft_fail(
                            "rejected: syntax problems",
                        ),
                    );
                    return Ok(json!(format!(
                        "Write REJECTED for {path} — content has syntax problems: {problem}. \
                         Fix the content and retry."
                    )));
                }
                // Anti-stub: overwriting a substantial existing file with a
                // drastic shrink is placeholder churn, not a fix.
                if let Ok(old) = self
                    .github
                    .read_file(self.owner, self.repo, path, self.branch)
                    .await
                {
                    if let Some(problem) =
                        super::implement::validate_edit_safety(&old, content, path)
                    {
                        crate::agent::tool_outcome::note(
                            crate::agent::tool_outcome::ToolOutcome::soft_fail(
                                "rejected: it would gut the file",
                            ),
                        );
                        return Ok(json!(format!(
                            "Write REJECTED for {path}: {problem}. Write the COMPLETE file — \
                             never a stub or placeholder."
                        )));
                    }
                }
                // The blob sha is always looked up server-side — a model-supplied
                // one is a guess, and a wrong guess is a false conflict.
                let sha = self
                    .github
                    .get_file_sha(self.owner, self.repo, path, self.branch)
                    .await
                    .ok();
                self.github
                    .write_file(
                        self.owner,
                        self.repo,
                        path,
                        content,
                        self.branch,
                        message,
                        sha.as_deref(),
                    )
                    .await?;
                *self.files_modified.lock().unwrap() = true;
                crate::agent::tool_outcome::note(crate::agent::tool_outcome::ToolOutcome::ok(
                    format!("written, {} lines", content.lines().count()),
                ));
                Ok(json!(format!("Wrote {path}")))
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
                for f in files_arr {
                    let path = f
                        .get("path")
                        .and_then(|v| v.as_str())
                        .ok_or("Missing file path")?;
                    // Guard parity with the implement executor (atomic: one bad
                    // file rejects the whole batch; nothing committed).
                    if super::implement::is_protected_path(path) {
                        crate::agent::tool_outcome::note(
                            crate::agent::tool_outcome::ToolOutcome::soft_fail(
                                "nothing committed: a file was rejected",
                            ),
                        );
                        return Ok(json!(format!(
                            "Batch write REJECTED — {path} is a protected CI/CD workflow file. \
                             Nothing was committed."
                        )));
                    }
                    if let Some(refusal) = self
                        .scope_refusal(path, super::write_guard::reason_input(f))
                        .await
                    {
                        return Ok(json!(format!(
                            "Batch write REJECTED: nothing was committed. {refusal} In a batch, \
                             `{}` goes on that file's entry.",
                            super::write_guard::REASON_INPUT
                        )));
                    }
                    let action = f.get("action").and_then(|v| v.as_str()).unwrap_or("write");
                    if action == "delete" {
                        ops.push(crate::clients::github::FileOp::Delete {
                            path: path.to_string(),
                        });
                    } else {
                        if let Some(refusal) = lockfile_write_refusal(path) {
                            crate::agent::tool_outcome::note(
                                crate::agent::tool_outcome::ToolOutcome::soft_fail(
                                    "nothing committed: a lockfile is written by its package manager",
                                ),
                            );
                            return Ok(json!(format!(
                                "Batch write REJECTED. {refusal} Send the batch again without \
                                 {path}."
                            )));
                        }
                        let content = f.get("content").and_then(|v| v.as_str()).unwrap_or("");
                        if let Err(problem) =
                            super::syntax_check::validate_change(path, None, content)
                        {
                            crate::agent::tool_outcome::note(
                                crate::agent::tool_outcome::ToolOutcome::soft_fail(
                                    "nothing committed: a file was rejected",
                                ),
                            );
                            return Ok(json!(format!(
                                "Batch write REJECTED — {path} has syntax problems: {problem}. \
                                 Nothing was committed."
                            )));
                        }
                        if let Ok(old) = self
                            .github
                            .read_file(self.owner, self.repo, path, self.branch)
                            .await
                        {
                            if let Some(problem) =
                                super::implement::validate_edit_safety(&old, content, path)
                            {
                                crate::agent::tool_outcome::note(
                                    crate::agent::tool_outcome::ToolOutcome::soft_fail(
                                        "nothing committed: a file was rejected",
                                    ),
                                );
                                return Ok(json!(format!(
                                    "Batch write REJECTED — {path}: {problem}. Never replace a \
                                     real file with a stub; write the COMPLETE file. Nothing was \
                                     committed."
                                )));
                            }
                        }
                        ops.push(crate::clients::github::FileOp::Write {
                            path: path.to_string(),
                            content: content.to_string(),
                        });
                    }
                }
                let sha = self
                    .github
                    .batch_write(self.owner, self.repo, self.branch, message, &ops)
                    .await?;
                *self.files_modified.lock().unwrap() = true;
                crate::agent::tool_outcome::note(crate::agent::tool_outcome::ToolOutcome::ok(
                    format!("{} files committed", ops.len()),
                ));
                Ok(json!(format!(
                    "Batch commit {} — {} files",
                    &sha[..8.min(sha.len())],
                    ops.len()
                )))
            }
            "restore_file" => {
                let path = input
                    .get("path")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing path")?;
                if super::implement::is_protected_path(path) {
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
                    .unwrap_or(self.base_branch);
                if let Err(refusal) = self.scope_guard.restore(path, asked_ref, self.base_branch) {
                    crate::agent::tool_outcome::note(
                        crate::agent::tool_outcome::ToolOutcome::soft_fail(format!(
                            "not restored: {path}"
                        )),
                    );
                    return Ok(json!(refusal));
                }
                if let Some(refusal) = self
                    .scope_refusal(path, super::write_guard::reason_input(input))
                    .await
                {
                    return Ok(json!(refusal));
                }
                // Default to the PR's base branch: restoring an out-of-scope file
                // to base is how you remove the change. Guessing "main" was the bug
                // on repos whose base is e.g. `develop`.
                let from_ref = input
                    .get("from_ref")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or(self.base_branch);
                if let Some(no) = super::stack::restore_refusal(from_ref, self.base_branch) {
                    return Ok(json!(no));
                }
                let message = input
                    .get("message")
                    .and_then(|v| v.as_str())
                    .map(|m| m.to_string())
                    .unwrap_or_else(|| format!("Restore {path} from {from_ref}"));
                let message = self.commit_message(&message);
                // Worker-side copy: bytes never enter the LLM context.
                let content = match self
                    .github
                    .read_file(self.owner, self.repo, path, from_ref)
                    .await
                {
                    Ok(c) => c,
                    Err(e) => {
                        let hint = format!(
                            "Could not read {path} at ref '{from_ref}': {e}. Check the path and ref."
                        );
                        return Ok(json!(hint));
                    }
                };
                let sha = self
                    .github
                    .get_file_sha(self.owner, self.repo, path, self.branch)
                    .await
                    .ok();
                self.github
                    .write_file(
                        self.owner,
                        self.repo,
                        path,
                        &content,
                        self.branch,
                        &message,
                        sha.as_deref(),
                    )
                    .await?;
                *self.files_modified.lock().unwrap() = true;
                // The mode comes from the same ref as the bytes.
                let mode = super::mode_repair::restore_mode(
                    self.github,
                    (self.owner, self.repo, self.branch),
                    path,
                    from_ref,
                    &self.commit_message(&format!("Restore the mode of {path} from {from_ref}")),
                )
                .await
                .unwrap_or_default();
                Ok(json!(format!(
                    "Restored {path} from '{from_ref}' ({} bytes) — exact copy, content not loaded into context.{mode}",
                    content.len()
                )))
            }
            super::mode_repair::SET_MODE => {
                let path = input.get("path").and_then(|v| v.as_str()).unwrap_or("");
                if super::implement::is_protected_path(path) {
                    return Ok(json!(format!(
                        "Cannot modify {path}: CI/CD workflow files are protected."
                    )));
                }
                let message = self.commit_message(&format!("Set the mode of {path}"));
                match super::mode_repair::set_mode_call(
                    self.github,
                    (self.owner, self.repo, self.branch, self.base_branch),
                    input,
                    &message,
                )
                .await
                {
                    Ok(said) => {
                        if said.starts_with("Committed") {
                            *self.files_modified.lock().unwrap() = true;
                        }
                        Ok(json!(said))
                    }
                    Err(why) => {
                        crate::agent::tool_outcome::note(
                            crate::agent::tool_outcome::ToolOutcome::soft_fail(format!(
                                "mode not set: {path}"
                            )),
                        );
                        Ok(json!(why))
                    }
                }
            }
            _ => Err(format!("Unknown tool: {name}").into()),
        }
    }
}

/// Use the light model to determine if review comments indicate "wrong repo" and extract target.
/// Returns Some(target_repo) if confirmed, None otherwise.
async fn detect_wrong_repo(
    text: &str,
    team_repos: &[String],
    msg: &FeedbackMessage,
    state: &WorkerState,
    usage: &mut TokenUsage,
) -> Option<String> {
    // Quick pre-filter: if none of the other repo names appear in the text, skip the LLM call
    let current = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let other_repos: Vec<&String> = team_repos.iter().filter(|r| *r != &current).collect();
    let has_repo_mention = other_repos.iter().any(|r| {
        let short = r.split('/').nth(1).unwrap_or(r);
        text.to_lowercase().contains(&short.to_lowercase())
    });
    if !has_repo_mention {
        return None;
    }

    let repo_list = other_repos
        .iter()
        .map(|r| r.as_str())
        .collect::<Vec<_>>()
        .join(", ");

    let provider = ModelProvider::load_for_team(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
    )
    .await
    .ok()?;

    let system = "You classify PR review comments. Respond with ONLY one line: either \
                  `WRONG_REPO: owner/repo` if the reviewer is explicitly requesting this PR be moved \
                  to a different repository, or `NO` if it's normal code review feedback. \
                  Only output WRONG_REPO if the reviewer clearly states this work belongs in another repo.";

    let prompt =
        format!("Current repo: {current}\nAvailable repos: {repo_list}\n\nReview text:\n{text}");

    let model_id = provider.primary_model_id();
    let response = provider::converse_simple(state, &provider, model_id, system, &prompt, usage)
        .await
        .ok()?;

    let response_lower = response.to_lowercase();
    if !response_lower.contains("wrong_repo") {
        return None;
    }

    // LLM confirmed wrong repo — find which repo it mentioned
    for r in team_repos {
        if r == &current {
            continue;
        }
        let short = r.split('/').nth(1).unwrap_or(r);
        if response_lower.contains(&short.to_lowercase()) || response.contains(r.as_str()) {
            return Some(r.clone());
        }
    }
    None
}

/// Handle wrong-repo: close current PR, comment, and re-trigger in the correct repo.
async fn handle_wrong_repo(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &FeedbackMessage,
    target_repo: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (target_owner, target_name) = target_repo.split_once('/').unwrap_or(("", ""));
    if target_owner.is_empty() || target_name.is_empty() {
        return Err("Invalid target repo format".into());
    }

    // Comment on the PR explaining the move
    let comment = format!(
        "Moving this work to `{target_repo}`: this pull request closes and a new one opens there."
    );
    let replier = super::conversation::Replier::new(state, &msg.team_id);
    let facts = Facts::default()
        .github_pr(
            &format!("{}/{}", msg.repo_owner, msg.repo_name),
            msg.pr_number,
            "",
            "open",
        )
        .decision(format!(
            "The work moves to {target_repo}: this pull request is closed and a new one opens there."
        ));
    let _ = Box::pin(crate::passes::conversation::reply_github(
        &replier,
        github,
        &msg.repo_owner,
        &msg.repo_name,
        msg.pr_number,
        common::conversation::Say::reply_all("feedback", &comment),
        &facts,
    ))
    .await;

    // Close the PR
    if let Err(e) = github
        .close_pull_request(&msg.repo_owner, &msg.repo_name, msg.pr_number)
        .await
    {
        warn!(pr_number = msg.pr_number, error = %e, "Failed to close PR during wrong-repo move");
    }

    // Load the original run record to get ticket info for re-trigger
    let run_record = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key(
            "team_id",
            aws_sdk_dynamodb::types::AttributeValue::S(msg.team_id.clone()),
        )
        .key(
            "run_id",
            aws_sdk_dynamodb::types::AttributeValue::S(msg.run_id.clone()),
        )
        .send()
        .await?
        .item
        .ok_or("Run record not found")?;

    let title = run_record
        .get("title")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    let ticket_id = run_record
        .get("ticket_id")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    let ticket_source = run_record
        .get("ticket_source")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_else(|| "github".to_string());
    let issue_number = run_record
        .get("issue_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    let body = run_record
        .get("issue_body")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    // The new run is still for whoever asked for the first one.
    let field = |k: &str| {
        run_record
            .get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let sender = field("sender");
    let requester = common::requester::Requester::from_run(
        &field("requester_key"),
        &field("requester_name"),
        &field("requester_email"),
        &sender,
    );

    let source = TicketSource::parse(ticket_source.as_str());

    // Load image attachments from the run record (stored as JSON string)
    let image_attachments: Vec<crate::models::ImageAttachment> = run_record
        .get("image_attachments")
        .and_then(|v| v.as_s().ok())
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default();

    // Send new ticket message to re-trigger in the correct repo
    let ticket_msg = WorkerMessage::Ticket(crate::models::TicketMessage {
        github_wait: Default::default(),
        team_id: msg.team_id.clone(),
        installation_id: msg.installation_id,
        source,
        ticket_id: ticket_id.clone(),
        title,
        body,
        repo_owner: target_owner.to_string(),
        repo_name: target_name.to_string(),
        issue_number,
        sender,
        requester,
        base_branch: "main".to_string(),
        image_attachments,
        continuation: 0,
        retry_after_secs: 0,
        continuation_run_id: None,
        first_attempt_ms: 0,
        resume_from: None,
        retry_of_run: false,
        plan_yes: None,
        model_retries: 0,
        ticket_type: None,
        ticket_update_note: None,
        ticket_history_note: None,
        plan_cache_key: None,
        team_instructions: String::new(),
        coder_learning: String::new(),
        person_direction: None,
        words: Vec::new(),
        answers: Vec::new(),
        related: Vec::new(),
        new_run_id: None,
        assignee_id: None,
        assignee_link: None,
        assignee_account: None,
        route_override: None,
        plan_on: None,
        followup_of: None,
        after_merge: false,
        merged_note: None,
        attempt: None,
        voyage_item: Some(field(common::voyage_run::FIELD_VOYAGE_ITEM)).filter(|v| !v.is_empty()),
        // A new run: the one step settles who it is for.
        route_from: None,
        started_by: None,
        recorded: false,
        origin: None,
    });

    if state.config.ticket_queue_url.is_empty() {
        warn!("TICKET_QUEUE_URL not configured — cannot start the run in the new repo");
        return Ok(());
    }

    let body_str = serde_json::to_string(&ticket_msg)?;
    state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body_str)
        .send()
        .await?;

    // Mark old run as completed with a note
    let now = chrono::Utc::now().to_rfc3339();
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key(
            "team_id",
            aws_sdk_dynamodb::types::AttributeValue::S(msg.team_id.clone()),
        )
        .key(
            "run_id",
            aws_sdk_dynamodb::types::AttributeValue::S(msg.run_id.clone()),
        )
        .update_expression(
            "SET #s = :s, status_run_id = :sri, updated_at = :t, error_message = :em",
        )
        .expression_attribute_names("#s", "status")
        .run_status(
            ":s",
            &common::run_ending::gate(
                &msg.run_id,
                &common::run_ending::answered(&format!("the work moved to {target_repo}")),
            ),
        )
        .expression_attribute_values(":t", aws_sdk_dynamodb::types::AttributeValue::S(now))
        .expression_attribute_values(
            ":em",
            aws_sdk_dynamodb::types::AttributeValue::S(format!("Moved to {target_repo}")),
        )
        .send()
        .await;

    info!(
        run_id = %msg.run_id,
        from = %format!("{}/{}", msg.repo_owner, msg.repo_name),
        to = %target_repo,
        ticket_id = %ticket_id,
        "Wrong-repo: closed PR and started the run in the correct repo"
    );

    Ok(())
}

/// Puts a run back to `completed` after a feedback cycle that changed nothing,
/// unless it is still working (resume owns those states).
/// CoderHelm's own pull request, by the run that opened it.
pub(crate) struct OwnPr<'a> {
    pub team_id: &'a str,
    pub run_id: &'a str,
    pub owner: &'a str,
    pub repo: &'a str,
    pub pr_number: u64,
}

/// The fix for CoderHelm's own pull request belongs outside the code (a
/// person said so, or its reviewer found the diff overrides another system's
/// data). CoderHelm closes the PR with a short note (the cause and where the
/// fix belongs), deletes its branch, tells the ticket unless the run already
/// reported the outside change there, and the run ends as needing a change
/// outside the code. A PR CoderHelm didn't open is left as it is (false).
pub(crate) async fn close_own_pr_outside(
    state: &WorkerState,
    github: &GitHubClient,
    pr_ref: &OwnPr<'_>,
    where_: &str,
    cause: &str,
) -> bool {
    use super::fix_location::{self, FixDecision, FixLocation, OutsideChange};
    // The run keeps both as they are; GitHub gets them without a message
    // somebody wrote to the run.
    let told = super::words::told(state, pr_ref.team_id, pr_ref.run_id).await;
    let (place, why) = super::words::outside_the_code(&told, (where_, cause));
    let pr = match github
        .get_pull_request(pr_ref.owner, pr_ref.repo, pr_ref.pr_number)
        .await
    {
        Ok(pr) => pr,
        Err(e) => {
            warn!(run_id = %pr_ref.run_id, error = %e, "Could not read the PR to close it");
            return false;
        }
    };
    let author = pr["user"]["login"].as_str().unwrap_or("");
    if !author.contains("coderhelm") {
        return false;
    }
    let replier = super::conversation::Replier::new(state, pr_ref.team_id);
    let facts_of = |where_: &str, cause: &str| {
        Facts::default()
            .github_pr(
                &format!("{}/{}", pr_ref.owner, pr_ref.repo),
                pr_ref.pr_number,
                pr["title"].as_str().unwrap_or(""),
                "open",
            )
            .decision(format!(
                "The fix belongs outside the code ({}): {}",
                where_.trim(),
                cause.trim()
            ))
    };
    let facts = facts_of(&place, &why);
    if pr["state"].as_str() == Some("open") {
        let _ = Box::pin(crate::passes::conversation::reply_github(
            &replier,
            github,
            pr_ref.owner,
            pr_ref.repo,
            pr_ref.pr_number,
            common::conversation::Say::reply_all(
                "feedback",
                super::lessons::closing_note(&place, &why),
            ),
            &facts,
        ))
        .await;
        match github
            .close_pull_request(pr_ref.owner, pr_ref.repo, pr_ref.pr_number)
            .await
        {
            Ok(_) => {
                info!(run_id = %pr_ref.run_id, pr = pr_ref.pr_number, "Closed own PR — the fix belongs outside the code")
            }
            Err(e) => warn!(run_id = %pr_ref.run_id, error = %e, "Could not close own PR"),
        }
    }
    // CoderHelm's own branch only: the PR's author is CoderHelm's app (a
    // team's branch pattern can be anything, so never the prefix alone).
    if let Some(branch) = pr["head"]["ref"]
        .as_str()
        .filter(|_| super::is_own_login(pr["user"]["login"].as_str().unwrap_or("")))
    {
        let base = pr["base"]["ref"].as_str().unwrap_or("");
        let at = (pr_ref.owner, pr_ref.repo, pr_ref.pr_number);
        let gone =
            super::pr_holder::drop_branch(state, github, pr_ref.team_id, at, (branch, base)).await;
        if let Err(e) = gone {
            warn!(run_id = %pr_ref.run_id, error = %e, "Could not delete own branch");
        }
    }

    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", super::attr_s(pr_ref.team_id))
        .key("run_id", super::attr_s(pr_ref.run_id))
        .send()
        .await
        .ok()
        .and_then(|o| o.item);
    let field = |k: &str| {
        item.as_ref()
            .and_then(|i| i.get(k))
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let mut report = field("outside_change_report");
    if report.trim().is_empty() {
        // The planner's own outside change when it named one; otherwise
        // what the person said.
        let decision = serde_json::from_str::<FixDecision>(&field("fix_decision"))
            .ok()
            .filter(|d| d.effective_location() == FixLocation::OutsideCode)
            .unwrap_or_else(|| FixDecision {
                fix_location: FixLocation::OutsideCode,
                cause: cause.trim().to_string(),
                outside_change: Some(OutsideChange {
                    system: if where_.trim().is_empty() {
                        "the system that holds this data".to_string()
                    } else {
                        where_.trim().to_string()
                    },
                    change: cause.trim().to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            });
        let body = fix_location::outside_report(&decision, false);
        let closed_line = format!(
            "\n\nCoderHelm's pull request #{} for this was closed.",
            pr_ref.pr_number
        );
        let ticket = field("ticket_id");
        let issue_number = item
            .as_ref()
            .and_then(|i| i.get("issue_number"))
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<u64>().ok())
            .unwrap_or(0);
        match field("ticket_source").as_str() {
            "jira" if !ticket.is_empty() => {
                if let Err(e) = Box::pin(crate::passes::conversation::reply_jira(
                    &replier,
                    &ticket,
                    common::conversation::Say::reply_all(
                        "feedback",
                        fix_location::jira_text(&format!("{body}{closed_line}")),
                    ),
                    &facts_of(where_, cause),
                    "clarification",
                    "Needs a change outside the code",
                ))
                .await
                .map(|_| ())
                {
                    warn!(run_id = %pr_ref.run_id, error = %e, "Could not post the outside-the-code report on the ticket");
                }
            }
            "github" if issue_number > 0 => {
                let body = told.clean(&body, "The run's page says why.");
                let _ = Box::pin(crate::passes::conversation::reply_github(
                    &replier,
                    github,
                    pr_ref.owner,
                    pr_ref.repo,
                    issue_number,
                    common::conversation::Say::reply_all(
                        "feedback",
                        format!("**Needs a change outside the code**\n\n{body}{closed_line}"),
                    ),
                    &facts,
                ))
                .await;
            }
            _ => {}
        }
        report = format!("**Needs a change outside the code**\n\n{body}");
    }

    let now = chrono::Utc::now().to_rfc3339();
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", super::attr_s(pr_ref.team_id))
        .key("run_id", super::attr_s(pr_ref.run_id))
        .update_expression(
            "SET #s = :s, status_run_id = :sri, updated_at = :t, current_pass = :cp, \
             fix_location = :fl, outside_change_report = :rep",
        )
        .condition_expression(common::run_status::not_ended("#s"))
        .expression_attribute_names("#s", "status")
        // Waiting on the change outside the code, named, through the one
        // gate (`common::run_ending`).
        .run_status(
            ":s",
            &common::run_ending::gate(
                pr_ref.run_id,
                &common::run_ending::RunEnd::Waiting(common::run_ending::Waiting {
                    on: common::run_ending::WaitOn::OutsideChange {
                        what: common::truncate_str(report.trim(), 300).to_string(),
                    },
                    evidence: report.clone(),
                }),
            ),
        )
        .expression_attribute_values(":t", super::attr_s(&now))
        .expression_attribute_values(":cp", super::attr_s("done"))
        .expression_attribute_values(":fl", super::attr_s(FixLocation::OutsideCode.as_str()))
        .expression_attribute_values(
            ":rep",
            super::attr_s(&common::person_gate::sink(&report).text),
        )
        .ended_values()
        .send()
        .await;
    true
}

/// [`super::resume::goes_on_to_planned_work`] for the run of `msg`.
async fn goes_on_to_planned_work(state: &WorkerState, msg: &FeedbackMessage) -> bool {
    let (team_id, run_id) = (&msg.team_id, &msg.run_id);
    Box::pin(super::resume::goes_on_to_planned_work(
        state,
        team_id,
        run_id,
        msg.installation_id,
    ))
    .await
}

/// Puts a run that nobody works on back to completed, or on to the planned
/// work it owes. False when it isn't so: it ended, or a machine or its person
/// has it.
pub(crate) async fn finish_without_change(state: &WorkerState, msg: &FeedbackMessage) -> bool {
    use common::local_runs::store;
    if goes_on_to_planned_work(state, msg).await {
        return true;
    }
    let now = chrono::Utc::now().to_rfc3339();
    let wrote = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key(
            "team_id",
            aws_sdk_dynamodb::types::AttributeValue::S(msg.team_id.clone()),
        )
        .key(
            "run_id",
            aws_sdk_dynamodb::types::AttributeValue::S(msg.run_id.clone()),
        )
        .update_expression("SET #s = :s, status_run_id = :sri, updated_at = :t")
        .condition_expression(format!(
            "#s = :running AND {} AND {}",
            store::NOT_TAKEN,
            store::NO_MACHINE
        ))
        .set_expression_attribute_values(Some(
            store::no_machine_values()
                .map(|(k, v)| (k.to_string(), v))
                .into(),
        ))
        .expression_attribute_values(":taken", super::attr_s(store::TAKEN))
        .expression_attribute_names("#s", "status")
        .run_status(
            ":s",
            &common::run_ending::gate(
                &msg.run_id,
                &common::run_ending::delivered(
                    common::run_status::COMPLETED,
                    msg.pr_number,
                    &common::run_ending::pr_url(&msg.repo_owner, &msg.repo_name, msg.pr_number),
                ),
            ),
        )
        .expression_attribute_values(
            ":running",
            aws_sdk_dynamodb::types::AttributeValue::S("running".to_string()),
        )
        .expression_attribute_values(":t", aws_sdk_dynamodb::types::AttributeValue::S(now))
        .send()
        .await
        .is_ok();
    if wrote {
        super::webhooks::emit_run(state, &msg.team_id, &msg.run_id, "completed").await;
    }
    wrote
}

/// A person said part of the fix is outside the code: when the run's plan
/// coded and its pull request carries that code, the pull request stays
/// open, the outside part is recorded on the run's decision and listed on
/// the pull request (done by CoderHelm where it can, the rest once under
/// "Needed from you"), and true is returned. False when there is no code to
/// keep: the caller closes the pull request as before. `Err`: the pull
/// request or the run couldn't be read, which closes nothing.
pub(crate) async fn keep_code_with_outside(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &FeedbackMessage,
    where_: &str,
    cause: &str,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    use super::fix_location::{self, Route};
    let read = github.get_pull_request(&msg.repo_owner, &msg.repo_name, msg.pr_number);
    let pr = match read.await {
        Ok(pr) => pr,
        // There is no code to keep.
        Err(e) if crate::clients::github::is_not_found(&*e) => return Ok(false),
        Err(e) => return Err(e),
    };
    if pr["state"].as_str() != Some("open") {
        return Ok(false);
    }
    let changed = pr["changed_files"].as_u64().unwrap_or(0);
    let record = super::token_room::run_item(state, &msg.team_id, &msg.run_id).await?;
    let planned = super::outside_exec::decision_of(&record);
    if fix_location::route_for_feedback(planned.as_ref(), changed) != Route::CodeAndOutside {
        return Ok(false);
    }
    let run = (msg.team_id.as_str(), msg.run_id.as_str());
    // The run keeps both as they are; the pull request gets them without a
    // message somebody wrote to the run.
    let d = fix_location::with_outside_part(planned.as_ref(), where_, cause);
    super::outside_exec::save(state, &msg.team_id, &msg.run_id, &d).await;
    let told = super::words::told(state, run.0, run.1).await;
    let (place, why) = super::words::outside_the_code(&told, (where_, cause));
    let d = fix_location::with_outside_part(planned.as_ref(), &place, &why);
    super::outside_exec::refresh_pr(github, &msg.repo_owner, &msg.repo_name, msg.pr_number, &d)
        .await;
    super::add_progress_note(
        state,
        &msg.team_id,
        &msg.run_id,
        "A person said part of the fix is outside the code: the code change stays in the open pull request, and the outside part is listed on it",
    )
    .await;
    Ok(true)
}

/// While a run is awaiting CI or running, the resume flow owns CI fixing
/// (budget, stall detection, scope guard); feedback must not fix CI too.
fn resume_owns_ci(run_status: &str) -> bool {
    matches!(run_status, "awaiting_ci" | "running")
}

/// The failed checks as lines: a check run's name, a commit status's name
/// with its description and link (its log lives outside GitHub).
pub(crate) fn failed_check_lines(failed: &[&serde_json::Value]) -> String {
    let mut runs: Vec<&str> = Vec::new();
    let mut statuses: Vec<String> = Vec::new();
    for r in failed {
        let name = r["name"].as_str().unwrap_or("check");
        if common::commit_ci::is_status(r) {
            let said = r["output"]["summary"].as_str().unwrap_or("").trim();
            let url = r["details_url"].as_str().unwrap_or("").trim();
            let mut line = format!("- {name} (commit status)");
            if !said.is_empty() {
                line.push_str(&format!(": {said}"));
            }
            if !url.is_empty() {
                line.push_str(&format!(" ({url})"));
            }
            statuses.push(line);
        } else {
            runs.push(name);
        }
    }
    let mut out = String::new();
    if !runs.is_empty() {
        out.push_str(&format!("Failed checks: {}", runs.join(", ")));
    }
    if !statuses.is_empty() {
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str("Failed commit statuses (CI outside GitHub Actions):\n");
        out.push_str(&statuses.join("\n"));
    }
    out
}

/// Check CI status for a PR branch. Returns the failing checks' names and
/// their logs if there are failures, None if CI is green or absent.
async fn fetch_ci_failures(
    github: &GitHubClient,
    msg: &FeedbackMessage,
    branch: &str,
    waiting: &[String],
) -> Option<(Vec<String>, String)> {
    if branch.is_empty() {
        return None;
    }

    let checks = github
        .list_ci_for_ref(&msg.repo_owner, &msg.repo_name, branch)
        .await
        .ok()?;

    let check_runs = checks["check_runs"].as_array()?;
    let failed: Vec<&serde_json::Value> = check_runs
        .iter()
        .filter(|r| {
            let conclusion = r["conclusion"].as_str().unwrap_or("");
            conclusion == "failure" || conclusion == "timed_out"
        })
        .collect();

    if failed.is_empty() {
        return None;
    }
    let names: Vec<String> = failed
        .iter()
        .map(|r| r["name"].as_str().unwrap_or("check").to_string())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();

    // Try to get workflow run logs for the first failed check, one that
    // waits on something outside the code last.
    let waits = |r: &serde_json::Value| waiting.iter().any(|w| r["name"] == w.as_str());
    let (last, first): (Vec<&serde_json::Value>, Vec<&serde_json::Value>) =
        failed.iter().copied().partition(|r| waits(r));
    let workflow_run_id = first
        .into_iter()
        .chain(last)
        .find_map(common::commit_ci::actions_run_id)
        .unwrap_or(0);

    if workflow_run_id > 0 {
        if let Ok(logs) = github
            .get_workflow_run_logs(&msg.repo_owner, &msg.repo_name, workflow_run_id)
            .await
        {
            return Some((names, logs));
        }
    }

    // Fallback: check run annotations (uses checks:read, not actions:read)
    if let Ok(annotations) = github
        .get_check_run_annotations(&msg.repo_owner, &msg.repo_name, branch)
        .await
    {
        if !annotations.is_empty() {
            return Some((names, annotations));
        }
    }

    // Last resort: the failed checks' names, and for a commit status (CI
    // outside GitHub Actions) what it said and where its log is.
    let lines = failed_check_lines(&failed);
    Some((names, lines))
}

/// Make sure the run's PR is open before feedback work starts, reattaching or
/// reopening as needed, and drop the "⚠️ Partial:" salvage prefix from the
/// title. Best-effort: failures log and fall through (comments still land on
/// a closed PR).
/// `cancel_reason` for a run stopped because a person closed its PR.
const CANCEL_PR_CLOSED_BY_HUMAN: &str = "pr_closed_by_human";

/// Whether the run has been cancelled (consistent read — cancel must win
/// against a racing pass).
/// End the CI-only fix rounds on a PR once the supervisor's rule ends them
/// (`claim_auto_fix_round` gave `AutoFix::End`): the same ending as the
/// run's own CI loop (`resume::end_red_ci_rounds`). What broke the checks
/// comes out first (back to the last green head, else the last planned
/// task, deferred and named on the pull request) and CI decides again;
/// when nothing can come out, the run ends failed with what fails and why.
/// Never "a comment starts the next round": nothing waits on a person.
///
/// Once per head: a later webhook on the same red head finds the marker
/// and does nothing, so the pull request and the ticket hear it once.
#[allow(clippy::too_many_arguments)]
async fn end_auto_fix_rounds(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &FeedbackMessage,
    ticket: &(String, String, u64),
    failing: &[String],
    logs: &str,
    why: &str,
    usage: &TokenUsage,
    duration: u64,
) {
    use aws_sdk_dynamodb::types::AttributeValue;

    // Respect a cancel (best-effort early out; the endings below are
    // cancel-guarded too).
    if run_is_cancelled(state, &msg.team_id, &msg.run_id).await {
        return;
    }
    let branch = get_pr_branch(state, msg).await.unwrap_or_default();
    let head = super::round::branch_head(github, &msg.repo_owner, &msg.repo_name, &branch).await;
    let first = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(msg.team_id.clone()))
        .key("run_id", AttributeValue::S(msg.run_id.clone()))
        .update_expression("SET auto_fix_end_head = :h")
        .condition_expression("attribute_not_exists(auto_fix_end_head) OR auto_fix_end_head <> :h")
        .expression_attribute_values(":h", AttributeValue::S(head.clone()))
        .send()
        .await
        .is_ok();
    if !first {
        info!(run_id = %msg.run_id, head = %head, "CI fix rounds already ended on this head");
        return;
    }
    warn!(run_id = %msg.run_id, why, "CI fix rounds end: what broke the checks comes out, or the run fails with what fails");
    let base_branch = resolve_pr_base(github, msg).await;
    let ticket_msg = run_ticket_message(msg, ticket, base_branch);
    let url = format!(
        "https://github.com/{}/{}/pull/{}",
        msg.repo_owner, msg.repo_name, msg.pr_number
    );
    let excerpt = super::resume::failure_excerpt(logs);
    if let Err(e) = super::resume::end_red_ci_rounds(
        state,
        &ticket_msg,
        &msg.run_id,
        github,
        (&branch, msg.pr_number, &url),
        usage,
        duration,
        failing,
        &excerpt,
        &auto_fix_rounds_tried(why),
    )
    .await
    {
        warn!(run_id = %msg.run_id, error = %e, "Could not end the CI fix rounds");
    }
}

/// What the CI-only fix rounds tried, as the failing-checks section and the
/// run's failure name it: how many rounds, and why they ended.
pub(crate) fn auto_fix_rounds_tried(why: &str) -> Vec<String> {
    vec![format!(
        "CoderHelm's CI fix rounds on this pull request, each with a different approach once one \
         made no progress; they ended after {why}"
    )]
}

/// The run's ticket as a message, for the passes that work on the pull
/// request (the conflict merge, the end of the CI fix rounds).
fn run_ticket_message(
    msg: &FeedbackMessage,
    ticket: &(String, String, u64),
    base_branch: String,
) -> crate::models::TicketMessage {
    crate::models::TicketMessage {
        github_wait: Default::default(),
        team_id: msg.team_id.clone(),
        installation_id: msg.installation_id,
        source: if ticket.2 > 0 {
            TicketSource::Github
        } else {
            TicketSource::Jira
        },
        ticket_id: ticket.0.clone(),
        title: ticket.1.clone(),
        body: String::new(),
        repo_owner: msg.repo_owner.clone(),
        repo_name: msg.repo_name.clone(),
        issue_number: ticket.2,
        sender: String::new(),
        requester: None,
        base_branch,
        image_attachments: vec![],
        continuation: 0,
        retry_after_secs: 0,
        continuation_run_id: None,
        first_attempt_ms: 0,
        resume_from: None,
        retry_of_run: false,
        plan_yes: None,
        model_retries: 0,
        ticket_type: None,
        ticket_update_note: None,
        ticket_history_note: None,
        plan_cache_key: None,
        team_instructions: String::new(),
        coder_learning: String::new(),
        person_direction: None,
        words: Vec::new(),
        answers: Vec::new(),
        related: Vec::new(),
        new_run_id: None,
        assignee_id: None,
        assignee_link: None,
        assignee_account: None,
        route_override: None,
        plan_on: None,
        followup_of: None,
        after_merge: false,
        merged_note: None,
        attempt: None,
        voyage_item: None,
        // A new run: the one step settles who it is for.
        route_from: None,
        started_by: None,
        recorded: false,
        origin: None,
    }
}

/// A person ended the run (cancelled or closed it): no feedback runs on it.
async fn run_is_cancelled(state: &WorkerState, team_id: &str, run_id: &str) -> bool {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .consistent_read(true)
        .key(
            "team_id",
            aws_sdk_dynamodb::types::AttributeValue::S(team_id.to_string()),
        )
        .key(
            "run_id",
            aws_sdk_dynamodb::types::AttributeValue::S(run_id.to_string()),
        )
        .projection_expression("#s")
        .expression_attribute_names("#s", "status")
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|i| i.get("status").and_then(|v| v.as_s().ok()).cloned())
        .map(|s| common::run_status::ended_by_person(&s))
        .unwrap_or(false)
}

/// Prepare the run's PR for feedback. Returns `false` if the run must NOT
/// proceed — specifically when a human closed the PR (their decision wins;
/// resurrecting it and pushing commits, as the churn-era reopen did, is
/// exactly what we must not do). Returns `true` to continue.
async fn ensure_pr_open(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &mut FeedbackMessage,
) -> bool {
    let Ok(pr) = github
        .get_pull_request(&msg.repo_owner, &msg.repo_name, msg.pr_number)
        .await
    else {
        return true;
    };

    let closed = pr["state"].as_str() == Some("closed");
    let merged = !pr["merged_at"].is_null();
    let branch = pr["head"]["ref"].as_str().unwrap_or("").to_string();

    if merged {
        return true;
    }

    if closed {
        // Who closed it? Only reopen/reattach when CODERHELM closed it (the
        // churn-era force-reset auto-closed its own PRs). If a HUMAN closed
        // it, they made a deliberate decision — stop the run, don't reopen,
        // don't push anything.
        let closer = github
            .get_pr_closed_by(&msg.repo_owner, &msg.repo_name, msg.pr_number)
            .await;
        let closed_by_human = closer
            .as_deref()
            .map(|login| !login.to_lowercase().contains("coderhelm"))
            .unwrap_or(false);
        if closed_by_human {
            let who = closer.as_deref().unwrap_or("a user");
            info!(
                pr_number = msg.pr_number,
                closed_by = who,
                "PR was closed by a human — abandoning the run, not reopening"
            );
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &format!(
                    "PR #{} was closed by {who} — stopping (a human closed it).",
                    msg.pr_number
                ),
            )
            .await;
            let now = chrono::Utc::now().to_rfc3339();
            let _ = state
                .dynamo
                .update_item()
                .table_name(&state.config.runs_table_name)
                .key(
                    "team_id",
                    aws_sdk_dynamodb::types::AttributeValue::S(msg.team_id.clone()),
                )
                .key(
                    "run_id",
                    aws_sdk_dynamodb::types::AttributeValue::S(msg.run_id.clone()),
                )
                // Record WHY and BY WHOM, not just a note — analytics and the
                // dashboard read these fields, and the PR's outcome is known.
                .update_expression(
                    "SET #s = :s, status_run_id = :sri, current_pass = :cp, updated_at = :t, \
                     cancel_reason = :cr, cancelled_by = :cb, pr_outcome = :po",
                )
                .expression_attribute_names("#s", "status")
                .expression_attribute_values(":cr", super::attr_s(CANCEL_PR_CLOSED_BY_HUMAN))
                .expression_attribute_values(":cb", super::attr_s(who))
                .expression_attribute_values(":po", super::attr_s("closed"))
                .run_status(
                    ":s",
                    &common::run_ending::gate(
                        &msg.run_id,
                        &common::run_ending::RunEnd::Stopped(common::run_ending::Stopped {
                            reason: common::run_ending::Stop::CancelledBy {
                                who: who.to_string(),
                            },
                            tried: Default::default(),
                        }),
                    ),
                )
                .expression_attribute_values(
                    ":cp",
                    aws_sdk_dynamodb::types::AttributeValue::S("cancelled".to_string()),
                )
                .expression_attribute_values(":t", aws_sdk_dynamodb::types::AttributeValue::S(now))
                .send()
                .await;
            return false;
        }
    }

    if closed && !merged && !branch.is_empty() {
        // CoderHelm closed it (churn force-reset). Another PR may have taken
        // over the branch (the pre-v0.1.0 churn closed old PRs and minted new
        // ones on the same branch).
        let successor = github
            .find_open_pr_for_branch(&msg.repo_owner, &msg.repo_name, &branch)
            .await
            .ok()
            .flatten();
        if let Some(open_pr) = successor {
            let new_number = open_pr["number"].as_u64().unwrap_or(msg.pr_number);
            let new_url = open_pr["html_url"].as_str().unwrap_or("").to_string();
            info!(
                old_pr = msg.pr_number,
                new_pr = new_number,
                "Run's PR is closed — reattaching feedback to the branch's open PR"
            );
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &format!(
                    "PR #{} is closed — continuing on open PR #{new_number} for the same branch",
                    msg.pr_number
                ),
            )
            .await;
            msg.pr_number = new_number;
            let _ = state
                .dynamo
                .update_item()
                .table_name(&state.config.runs_table_name)
                .key(
                    "team_id",
                    aws_sdk_dynamodb::types::AttributeValue::S(msg.team_id.clone()),
                )
                .key(
                    "run_id",
                    aws_sdk_dynamodb::types::AttributeValue::S(msg.run_id.clone()),
                )
                .update_expression("SET pr_number = :pn, pr_url = :pu")
                .expression_attribute_values(
                    ":pn",
                    aws_sdk_dynamodb::types::AttributeValue::N(new_number.to_string()),
                )
                .expression_attribute_values(
                    ":pu",
                    aws_sdk_dynamodb::types::AttributeValue::S(new_url),
                )
                .send()
                .await;
        } else if github
            .reopen_pull_request(&msg.repo_owner, &msg.repo_name, msg.pr_number)
            .await
            .is_ok()
        {
            info!(
                pr_number = msg.pr_number,
                "Reopened closed PR for re-review"
            );
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &format!("Reopened PR #{} for re-review", msg.pr_number),
            )
            .await;
        } else {
            warn!(
                pr_number = msg.pr_number,
                "Could not reopen closed PR — feedback will post to it anyway"
            );
        }
    }

    // Strip the salvage marker from the title now that the PR is being
    // actively finished.
    if let Some(title) = pr["title"].as_str() {
        if let Some(clean) = title.strip_prefix("⚠️ Partial: ") {
            if github
                .update_pr_title(&msg.repo_owner, &msg.repo_name, msg.pr_number, clean)
                .await
                .is_ok()
            {
                info!(
                    pr_number = msg.pr_number,
                    "Removed Partial marker from PR title"
                );
            }
        }
    }

    true
}

/// The feedback round's system prompt. The marker sits before the memories
/// recalled for this round's comments: what comes before it (the role, the
/// team's voice, instructions and rules) is the same for every round in the
/// repository, so it is cached with the tools and read by the next round
/// instead of written again. The text is unchanged; only the cache point is
/// new (`crate::agent::anthropic::SHARED_PREFIX_END`).
pub(crate) fn feedback_system_prompt(
    owner: &str,
    repo: &str,
    voice_block: &str,
    team_block: &str,
    tests_block: &str,
    memory_block: &str,
) -> String {
    format!(
        "You are the engineer answering reviewer comments on a pull request in the \
         {owner}/{repo} repository, by reading and writing files directly to the PR branch. \
         {stance}Every change a comment asks for is made, checked and working when you \
         finish; a reply says what you did and what you checked. \
         If a comment requests a code change, commit it — use edit_file for targeted edits \
         (the default, and the ONLY safe option for a few lines in a large file), and write_file \
         or batch_write only for new files or whole-file rewrites — then confirm briefly. \
         If a comment asks a question, read the code and answer clearly. \
         If a comment asks to change the pull request's description (its text, a section, a \
         banner, a name in it), call update_pr_description with exactly what to change; never \
         edit files for that. CoderHelm rewrites the description and adds what changed to your \
         reply. \
         Change only what each comment asks for: code next to it that looks alike but that the \
         comment did not name stays exactly as it is. \
         Your changes land on the pull request as one commit in one push when you finish, after \
         CoderHelm checks them (scope, logs, the full test suite). \
         Your output is posted directly as a GitHub comment — write natural replies, no meta-commentary.{voice_block}{team_block}{tests_block}{logs_block}{shared}{memory_block}",
        logs_block = super::review_fix::logs::GUIDANCE,
        shared = crate::agent::anthropic::SHARED_PREFIX_END,
        stance = super::ownership::coder_stance(),
    )
}

#[cfg(test)]
mod review_request_tests {
    use super::*;

    #[test]
    fn failed_commit_statuses_say_what_they_said_and_where() {
        let merged = common::commit_ci::merge(
            serde_json::json!({"total_count": 1, "check_runs": [
                {"name": "unit", "status": "completed", "conclusion": "failure"}
            ]}),
            Some(&serde_json::json!({"statuses": [{
                "context": "ci/circleci: build", "state": "failure",
                "description": "Your tests failed on CircleCI",
                "target_url": "https://ci.example.com/b/1"
            }]})),
        );
        let failed: Vec<&serde_json::Value> =
            merged["check_runs"].as_array().unwrap().iter().collect();
        assert_eq!(
            failed_check_lines(&failed),
            "Failed checks: unit\nFailed commit statuses (CI outside GitHub Actions):\n\
             - ci/circleci: build (commit status): Your tests failed on CircleCI (https://ci.example.com/b/1)"
        );
    }

    fn comment(path: &str, line: u64, body: &str, context: bool) -> ReviewComment {
        ReviewComment {
            path: path.into(),
            line: Some(line),
            body: body.into(),
            comment_id: Some(line),
            node_id: None,
            is_context: context,
            at: String::new(),
            author_type: String::new(),
        }
    }

    #[test]
    fn each_comment_to_answer_is_one_request_with_its_own_thread_as_context() {
        let comments = vec![
            comment("jobs/sync.py", 10, "[alice]: why INFO?", true),
            comment("jobs/sync.py", 30, "[bob]: unrelated", true),
            comment("jobs/sync.py", 10, "Make this DEBUG", false),
            comment("api/views.py", 5, "Rename this", false),
        ];
        let r = review_requests(&comments);
        assert_eq!(r.len(), 2);
        assert_eq!(r[0].body, "Make this DEBUG");
        assert_eq!(r[0].context, vec!["[alice]: why INFO?".to_string()]);
        assert!(r[1].context.is_empty());
    }
}

#[cfg(test)]
mod still_to_do_tests {
    use super::*;

    const ASK: &str = "### Review Summary\nSay it shorter.\n";

    #[test]
    fn a_round_is_asked_what_is_left_and_the_new_comment_each_once() {
        let left = "## Still to do from before\n### Review Summary\nSay it shorter.";
        assert_eq!(still_to_do(ASK, ""), left);
        assert_eq!(still_to_do(ASK, "Say it shorter."), left);
        let both = format!("{left}\n\n## The new comment\nName it.");
        assert_eq!(still_to_do(ASK, "Name it."), both);
        assert_eq!(still_to_do(ASK, &both), both);
        // The record's words tell a round with an earlier one's request.
        assert!(took_up(&format_review_comments(&both, &[])));
        assert!(!took_up(ASK));
    }

    #[test]
    fn a_message_asks_for_what_nobody_kept_yet() {
        let mut msg = FeedbackMessage {
            review_body: "Say it shorter.".into(),
            ..Default::default()
        };
        assert_eq!(ask_of(&msg, ""), ASK);
        assert_eq!(ask_of(&msg, ASK), "");
        msg.comments = vec![ReviewComment {
            path: "src/cart/summary.ts".into(),
            body: "Name it.".into(),
            ..Default::default()
        }];
        let new = ask_of(&msg, ASK);
        assert!(new.contains("Name it.") && !new.contains("Say it shorter."));
        assert_eq!(ask_of(&FeedbackMessage::default(), ""), "");
    }
}

#[cfg(test)]
mod resume_owns_ci_tests {
    use super::resume_owns_ci;

    #[test]
    fn only_active_runs_own_ci() {
        assert!(resume_owns_ci("awaiting_ci"));
        assert!(resume_owns_ci("running"));
        for s in [
            "completed",
            "failed",
            "needs_input",
            "cancelled",
            "closed",
            "",
        ] {
            assert!(!resume_owns_ci(s), "{s}");
        }
    }
}

#[cfg(test)]
mod write_schema_tests {
    use super::*;

    #[test]
    fn feedback_write_file_schema_has_no_sha() {
        let tools = feedback_tools();
        let w = tools.iter().find(|t| t.name == "write_file").unwrap();
        assert!(w.input_schema["properties"].get("sha").is_none());
    }
}

fn id_of(c: &ReviewComment) -> Option<String> {
    c.comment_id.map(|id| id.to_string())
}

/// The `comments` whose ids are in `had`, with those that are only context.
fn only_these(mut comments: Vec<ReviewComment>, had: &[String]) -> Vec<ReviewComment> {
    comments.retain(|c| c.is_context || id_of(c).is_none_or(|id| had.contains(&id)));
    comments
}

/// Adds the requests `more` to those a round answers, once each.
fn also_asked(asked: &mut Vec<String>, more: &[String]) {
    for id in more {
        if !asked.contains(id) {
            asked.push(id.clone());
        }
    }
}

/// What an earlier round was asked and wrote nothing for.
struct Left {
    ask: String,
    /// The requests on the run it was to answer.
    asked: Vec<String>,
    /// When the round ended that didn't finish; None for one on the record.
    unfinished_at: Option<String>,
    /// What the round that takes it up has to see to.
    took_up: common::run_round::TookUp,
}

/// What a round without work of its own (`outstanding_work`) was asked: the one
/// on the record, which this one writes over (with what it took up from an
/// earlier one), or the one that didn't finish. A round for red checks is left
/// out: the checks still say what it was for. `Err`: the run couldn't be read.
async fn ask_left_on_the_run(
    state: &WorkerState,
    msg: &FeedbackMessage,
) -> Result<Option<Left>, String> {
    use common::run_round::{Incomplete, Kind, Round};
    if msg.round_attempt > 0 {
        return Ok(None);
    }
    let item = super::token_room::run_item(state, &msg.team_id, &msg.run_id).await?;
    // A comment's round for red checks alone is `scoped`.
    let for_checks = |kind: Option<Kind>, scoped: bool| match kind {
        Some(Kind::CiFix) => true,
        Some(Kind::Feedback) => scoped,
        _ => false,
    };
    // This has the writer's slot, so no step of the round on the record works.
    let left = if let Some(round) = Round::from_item(&item) {
        if for_checks(Some(round.kind), round.scoped) {
            return Ok(None);
        }
        Left {
            took_up: round.hands_on(),
            ask: round.feedback,
            asked: round.asked,
            unfinished_at: None,
        }
    } else {
        let Some(inc) = Incomplete::from_item(&item) else {
            return Ok(None);
        };
        if for_checks(inc.kind, inc.scoped) {
            return Ok(None);
        }
        Left {
            took_up: inc.hands_on(),
            ask: inc.feedback,
            asked: inc.asked,
            unfinished_at: Some(inc.at),
        }
    };
    Ok((!left.ask.trim().is_empty()).then_some(left))
}

/// What a round is asked that takes up `ask` from an earlier one with `said`,
/// the comment that began it. Neither is said twice: a message that comes
/// again may already have both.
fn still_to_do(ask: &str, said: &str) -> String {
    use super::round::says;
    let (ask, said) = (ask.trim(), said.trim());
    if says(said, ask) {
        return said.to_string();
    }
    let before = format!("{STILL_TO_DO}{ask}");
    match said.is_empty() || says(ask, said) {
        true => before,
        false => format!("{before}\n\n## The new comment\n{said}"),
    }
}

/// What a round's words begin with when they have an earlier round's too.
const STILL_TO_DO: &str = "## Still to do from before\n";

/// Whether a round's words, as the record has them, begin with what an earlier
/// round was asked.
pub(crate) fn took_up(words: &str) -> bool {
    let words = words.strip_prefix(SUMMARY).unwrap_or(words);
    words.starts_with(STILL_TO_DO)
}

/// The pull request's comments couldn't be read, and the round goes on with
/// what else it was asked.
async fn say_unread(state: &WorkerState, msg: &FeedbackMessage) {
    let line = "The comments on the pull request couldn't be read, so this round didn't look at \
                them. The next comment or new look reads them again.";
    super::add_progress_note(state, &msg.team_id, &msg.run_id, line).await;
}

/// A person's Resume (or re-review) that finds nothing to do: the run goes
/// back to where it was, and says why. A round that didn't finish stays on it.
async fn nothing_to_go_on_with(
    state: &WorkerState,
    msg: &FeedbackMessage,
    unfinished: Option<&common::run_round::Incomplete>,
    conflicts_pushed: bool,
) {
    info!(run_id = %msg.run_id, "Set running for this round, and nothing is left to answer");
    let why = "No comment on the pull request waits for an answer, so nothing was changed.";
    let line = match unfinished {
        Some(inc) => format!(
            "{} {why} To have more done, say it in a comment on the pull request.",
            inc.status_line()
        ),
        None => why.to_string(),
    };
    if conflicts_pushed {
        // The checks run on what was merged in.
        wait_for_ci_again(state, msg).await;
    } else if !finish_without_change(state, msg).await {
        return;
    }
    super::add_progress_note(state, &msg.team_id, &msg.run_id, &line).await;
}

/// The request of `msg` as a round's words: the comment that began it and the
/// review comments that came with it, without what `had` already says. Empty
/// when nothing is left.
pub(crate) fn ask_of(msg: &FeedbackMessage, had: &str) -> String {
    use super::round::says;
    let new = |t: &str| !t.trim().is_empty() && !says(had, t);
    let said = match new(&msg.review_body) {
        true => msg.review_body.trim(),
        false => "",
    };
    let theirs = |c: &&ReviewComment| !c.is_context && new(&c.body);
    let comments: Vec<ReviewComment> = msg.comments.iter().filter(theirs).cloned().collect();
    match said.is_empty() && comments.is_empty() {
        true => String::new(),
        false => format_review_comments(said, &comments),
    }
}

/// How often a comment comes back while the run or its branch can't be read,
/// or another step writes: about half an hour at two minutes each, past the
/// time a step may hold the run.
const MAX_FEEDBACK_DEFERS: u32 = 15;

/// What the run has of earlier work can't be read: nothing begins over it, and
/// the comment comes back in a while. When it can't be sent on, or came back
/// too often, the run keeps it for Resume and says so; the queue does when the
/// run can't be written either. `has_slot`: this step is the run's writer.
async fn comes_later(
    state: &WorkerState,
    msg: &FeedbackMessage,
    e: Box<dyn std::error::Error + Send + Sync>,
    has_slot: bool,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    warn!(run_id = %msg.run_id, error = %e, "What the run has can't be read; the comment comes back");
    if wait_for_github(state, msg, &*e).await {
        return Ok(());
    }
    if msg.defer_count < MAX_FEEDBACK_DEFERS && send_delayed_feedback(state, msg, 120).await {
        return Ok(());
    }
    let (team, run_id) = (&msg.team_id, &msg.run_id);
    let error = common::run_fail::error_text(&*e);
    let why = format!("what is there of earlier work couldn't be read: {error}");
    // Another step may be at work on the run: its round isn't ended here.
    let holder = format!("feedback-ends#{}", chrono::Utc::now().timestamp_micros());
    let slot = match has_slot {
        true => None,
        false => super::acquire_run_writer_guard(state, team, run_id, &holder).await,
    };
    if has_slot || slot.is_some() {
        let kind = common::run_round::Kind::Feedback;
        let kept =
            super::round::leaves_unfinished(state, team, run_id, kind, &why, Some(msg)).await;
        if kept == Some(true) {
            let line = "What was asked is kept on the run. Press Resume to have it answered.";
            let said = format!("ask_kept_line_{}", msg.review_id);
            super::add_progress_note_once(state, team, run_id, &said, line).await;
            return Ok(());
        }
    }
    let line = format!("A comment couldn't be answered yet: {why}. Its message is kept.");
    let said = format!("ask_unread_line_{}", msg.review_id);
    super::add_progress_note_once(state, team, run_id, &said, &line).await;
    Err(super::comes_back::NotKept::new(why).into())
}

/// The reply of a comment round whose last step was cut off before it gave
/// its own account: what it changed is on the pull request's commit.
const CUT_ACCOUNT: &str = "The changes for these comments are in the commit pushed to this pull \
                           request; the step's time ended before it wrote its own summary.";

/// The same when the step that checks it pushed nothing.
const CUT_WITHOUT_PUSH: &str = "The step's time ended before it wrote its own summary. CoderHelm \
                                pushed nothing for these comments in its last step.";

/// The reply of a comment round when nobody can say whether its own quotes
/// what somebody wrote to the run.
pub(crate) const PLAIN_ACCOUNT: &str =
    "This round is over. Anything it changed is in the commits of this \
                             pull request.";

/// The next step's coder mends what the checks found in the round's work, which
/// stays on its branch. `false`: the round may not continue, or the step
/// couldn't be sent.
async fn back_to_the_coder(
    state: &WorkerState,
    msg: &FeedbackMessage,
    round: &common::run_round::Round,
    found: &str,
) -> bool {
    if !round.may_continue() {
        return false;
    }
    let (team, run_id) = (&msg.team_id, &msg.run_id);
    super::round::record(state, team, run_id, round).await;
    let mut next = msg.clone();
    next.round_attempt = round.attempt;
    next.checks_only.clear();
    next.checks_found = common::head_tail_str(found, MAX_FOUND).to_string();
    if !send_delayed_feedback(state, &next, 5).await {
        return false;
    }
    let line = "CoderHelm's checks found problems in the round's changes, so nothing is pushed yet. The next step mends them.";
    super::add_progress_note(state, team, run_id, line).await;
    true
}

/// The most of what the checks found that goes to the next step.
const MAX_FOUND: usize = 20_000;

/// The round after a step whose work still has to be checked and landed.
fn after_its_coder(
    msg: &FeedbackMessage,
    round: &common::run_round::Round,
) -> common::run_round::Round {
    let mut round = round.clone();
    if msg.checks_only.trim().is_empty() {
        // Its coder worked in this step: only the checks count from here on.
        round.idle = 0;
    }
    round.stepped("")
}

/// The round's next step checks its work and lands it with the `account` its
/// coder gave: no model is asked again. `false`: the round may not continue, or
/// the step couldn't be sent.
async fn checks_next(
    state: &WorkerState,
    msg: &FeedbackMessage,
    round: &common::run_round::Round,
    account: &str,
    delay_seconds: i32,
) -> bool {
    if !round.may_continue() {
        return false;
    }
    super::round::record(state, &msg.team_id, &msg.run_id, round).await;
    let mut next = msg.clone();
    next.round_attempt = round.attempt;
    next.checks_only = match account.trim().is_empty() {
        true => PLAIN_ACCOUNT.to_string(),
        false => account.to_string(),
    };
    next.checks_found.clear();
    send_delayed_feedback(state, &next, delay_seconds).await
}

/// What the round wrote can't be read, so nothing of it is checked or landed.
/// It is read again in a step of its own, on the branch that keeps the work,
/// with the account the coder gave: no model is asked again. A second read that
/// fails ends the round unfinished, and so does work whose coder left what the
/// checks found (no `account`).
async fn left_unread(
    state: &WorkerState,
    msg: &FeedbackMessage,
    pr: &super::round::Pr<'_>,
    (round, account): (&common::run_round::Round, Option<&str>),
    why: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (team, run_id) = (&msg.team_id, &msg.run_id);
    let round = &after_its_coder(msg, round);
    if let Some(account) = account {
        if checks_next(state, msg, round, account, 60).await {
            let line = format!(
                "The round's changes on branch `{}` couldn't be read from GitHub. CoderHelm reads them again in a minute.",
                round.wip_branch
            );
            super::add_progress_note(state, team, run_id, &line).await;
            return Ok(());
        }
    }
    let why = format!(
        "its changes on branch `{}` couldn't be read from GitHub ({why})",
        round.wip_branch
    );
    super::round::finish_incomplete(state, team, run_id, pr, round, &why).await;
    super::webhooks::emit_run(state, team, run_id, "completed").await;
    Ok(())
}

/// A comment addressed to the person who asked, when one did.
/// Work an earlier round left held or unfinished on the run's pull request
/// (common::held_work): the unfinished round on the run record when its
/// WIP branch has work the pull request lacks, else a WIP branch with changes the pull
/// request lacks (a round held before the record kept held rounds), whose
/// requests are the last review a person submitted before it stopped. `Err`:
/// the run or its branch couldn't be read, which is never "nothing is left".
async fn outstanding_work(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &FeedbackMessage,
) -> Result<Option<common::held_work::Outstanding>, Box<dyn std::error::Error + Send + Sync>> {
    let item = super::token_room::run_item(state, &msg.team_id, &msg.run_id).await?;
    let branch = item.get("branch").and_then(|v| v.as_s().ok());
    let branch = branch.map_or("", String::as_str);
    // This round has the run's writer slot, so nobody works on the one that is
    // on the record: its work and its ask are taken up, never written over.
    if let Some(round) = common::run_round::Round::from_item(&item) {
        let pr = super::round::Pr {
            state,
            run: (&msg.team_id, &msg.run_id),
            github,
            owner: &msg.repo_owner,
            repo: &msg.repo_name,
            branch,
        };
        if branch.is_empty() || !super::round::has_work(&pr, &round.wip_branch).await {
            return Ok(None);
        }
        let why = "another comment came first";
        let left = common::run_round::Incomplete::of(&round, why, &round.started_at);
        return Ok(common::held_work::Outstanding::from_incomplete(&left));
    }
    if branch.is_empty() {
        return Ok(None);
    }
    if let Some(w) = common::run_round::Incomplete::from_item(&item)
        .as_ref()
        .and_then(common::held_work::Outstanding::from_incomplete)
    {
        let pr = super::round::Pr {
            state,
            run: (&msg.team_id, &msg.run_id),
            github,
            owner: &msg.repo_owner,
            repo: &msg.repo_name,
            branch,
        };
        // A round that wrote nothing left only what it was asked
        // (`ask_left_on_the_run`).
        if super::round::has_work(&pr, &w.wip_branch).await {
            return Ok(Some(w));
        }
    }
    let (owner, repo) = (&msg.repo_owner, &msg.repo_name);
    let wip = common::run_round::wip_branch(branch);
    // Without either branch there is no such work.
    for needed in [branch, wip.as_str()] {
        if !github.ref_exists(owner, repo, needed).await? {
            return Ok(None);
        }
    }
    let pr = super::round::Pr {
        state,
        run: (&msg.team_id, &msg.run_id),
        github,
        owner,
        repo,
        branch,
    };
    // None: the branch shares none of the last commits. The next round puts it
    // aside before it begins (`round::open_wip`).
    let Some(compare) = super::round::compared(&pr, &wip).await? else {
        return Ok(None);
    };
    let Some(mut w) = common::held_work::Outstanding::from_wip_compare(&wip, &compare) else {
        return Ok(None);
    };
    if super::local_run::sent_work::is_on(&item, &wip) {
        w.held = false;
        w.reason = "it began on a person's machine".into();
        return Ok(Some(w));
    }
    if let Ok(reviews) = github
        .list_pr_reviews(&msg.repo_owner, &msg.repo_name, msg.pr_number)
        .await
    {
        w.requests = common::held_work::requests_from_reviews(&reviews, &w.since);
    }
    Ok(Some(w))
}

/// The ticket and pull request a round's replies may name.
fn reply_facts(msg: &FeedbackMessage, t: &super::review_fix::Ticket) -> Facts {
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    Facts::default()
        .ticket(
            format!("{} {}", t.id, t.title).trim().to_string(),
            common::truncate_str(t.body.trim(), 1_500).to_string(),
        )
        .github_pr(&repo, msg.pr_number, "", "open")
}

/// A round whose only request was to bring the branch up to date: the
/// update's line answers it (in the thread it came from, else on the PR),
/// and the run waits for CI when the update pushed.
async fn finish_branch_update(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &FeedbackMessage,
    ticket: &super::review_fix::Ticket,
    line: &str,
    pushed: bool,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let thread = msg
        .comments
        .iter()
        .filter(|c| !c.is_context)
        .find_map(|c| c.comment_id);
    let replier = super::conversation::Replier::new(state, &msg.team_id);
    super::words::answered(state, &msg.team_id, &msg.run_id, &msg.asked).await;
    // The update's line is the whole answer: posted as written.
    let facts = reply_facts(msg, ticket)
        .state(if pushed {
            "the branch update is pushed"
        } else {
            "the branch was already up to date; nothing pushed"
        })
        .as_written();
    match thread {
        // The requester said not to post on the pull request: the line goes
        // to them on the run page and the ticket.
        _ if !ticket.constraints.may_comment() => {
            super::review_fix::tell_requester(
                state,
                github,
                &msg.team_id,
                &msg.run_id,
                ticket,
                &format!("Branch update on pull request #{}", msg.pr_number),
                line,
            )
            .await
        }
        Some(id) => {
            Box::pin(crate::passes::conversation::reply_review(
                &replier,
                github,
                &msg.repo_owner,
                &msg.repo_name,
                msg.pr_number,
                id,
                line,
                &facts,
            ))
            .await?;
        }
        None => {
            Box::pin(crate::passes::conversation::reply_github(
                &replier,
                github,
                &msg.repo_owner,
                &msg.repo_name,
                msg.pr_number,
                common::conversation::Say::reply_all("feedback", line.to_string()),
                &facts,
            ))
            .await?;
        }
    }
    info!(run_id = %msg.run_id, pushed, "Answered a request to update the branch");
    if !pushed {
        finish_without_change(state, msg).await;
        return Ok(());
    }
    wait_for_ci_again(state, msg).await;
    Ok(())
}

/// The pushed update runs CI: the run waits for it like any feedback push.
/// Only a run that really ended has nothing left to look at.
pub(crate) async fn wait_for_ci_again(state: &WorkerState, msg: &FeedbackMessage) {
    use aws_sdk_dynamodb::types::AttributeValue as A;
    let now = chrono::Utc::now().to_rfc3339();
    let waits = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", A::S(msg.team_id.clone()))
        .key("run_id", A::S(msg.run_id.clone()))
        .update_expression("SET #s = :s, status_run_id = :sri, updated_at = :t")
        .condition_expression(common::run_status::not_ended("#s"))
        .expression_attribute_names("#s", "status")
        .ended_values()
        .expression_attribute_values(":s", A::S("awaiting_ci".to_string()))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::AwaitingCi, &msg.run_id)
                .sri_attr(),
        )
        .expression_attribute_values(":t", A::S(now))
        .send()
        .await;
    let ended = waits.is_err_and(|e| common::run_fail::is_condition_failed(&e));
    if !ended && !state.config.ci_fix_queue_url.is_empty() {
        let resume = serde_json::json!({
            "type": "resume",
            "team_id": msg.team_id,
            "run_id": msg.run_id,
            "installation_id": msg.installation_id,
        });
        let _ = state
            .sqs
            .send_message()
            .queue_url(&state.config.ci_fix_queue_url)
            .message_body(resume.to_string())
            .delay_seconds(120)
            .send()
            .await;
    }
}

/// Pure: the PR comment that answers a person's top-level comment or review
/// body, when there is no inline thread to reply in. None for automated
/// feedback (no `trigger_author`) or when inline threads carry the answer.
pub(crate) fn top_level_reply(
    trigger_author: &str,
    inline_threads: usize,
    response: &str,
    consulted: &str,
) -> Option<String> {
    let author = trigger_author.trim();
    if author.is_empty() || inline_threads > 0 {
        return None;
    }
    let text = response
        .split("---SPLIT---")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n");
    let text = if text.is_empty() {
        "Done in the latest commit.".to_string()
    } else {
        common::truncate_str(&text, 60_000).to_string()
    };
    // The reply sits under their comment: no @-mention.
    Some(format!("{text}{consulted}"))
}

/// A feedback round's write to a lockfile is refused, like the coder's
/// (`implement::lockfile_write_refusal`); this round has no regenerate
/// tool, so the refusal says CoderHelm regenerates it by code.
pub(crate) fn lockfile_write_refusal(path: &str) -> Option<String> {
    common::lockfile_sync::lock_manager(path)
        .map(|_| common::lockfile_sync::refusal_without_tool(path))
}

#[cfg(test)]
mod description_request_tests {
    use super::{description_reply, update_description_tool, DescriptionRequests};
    use crate::passes::description::Landed;

    #[test]
    fn a_person_with_write_access_gets_the_description_changed_without_code() {
        let d = DescriptionRequests::new(true);
        let out = d.ask("drop the warning banner");
        assert!(out.starts_with("Recorded."));
        d.ask("fix the secret name to `/app/prod/db-password`");
        d.ask("  drop the   warning banner ");
        d.ask("");
        assert_eq!(
            d.taken(),
            vec![
                "drop the warning banner".to_string(),
                "fix the secret name to `/app/prod/db-password`".to_string(),
            ]
        );
    }

    /// The reply says what the description shows, and nothing else.
    #[test]
    fn the_reply_says_what_the_description_shows() {
        let some = |s: &str| vec![s.to_string()];
        let read = |added: &[String], out: &[String], missing: &[String]| {
            Landed::Read(common::asked_words::Done {
                added: added.to_vec(),
                taken_out: out.to_vec(),
                missing: missing.to_vec(),
                no_room: vec![],
            })
        };
        let (monday, friday) = (some("It starts on Monday."), some("It starts on Friday."));
        assert_eq!(
            description_reply(1, Some(&read(&friday, &monday, &[]))),
            "\n\nUpdated the description:\n- Added: It starts on Friday.\n- Taken out: It starts on Monday."
        );
        // One of two is there.
        let half = description_reply(2, Some(&read(&friday, &[], &[])));
        assert!(half.contains("- Added: It starts on Friday."), "{half}");
        assert!(half.contains("What isn't listed here"), "{half}");
        for landed in [
            read(&[], &[], &[]),
            read(&[], &[], &monday),
            Landed::NotSaved,
            Landed::Unread,
        ] {
            let reply = description_reply(1, Some(&landed));
            assert!(!reply.contains("Updated"), "{reply}");
            assert!(reply.contains("description"), "{reply}");
        }
        let out = description_reply(1, Some(&read(&[], &[], &monday)));
        assert!(out.contains("- Left out: It starts on Monday."), "{out}");
        // What has no room is named, and not said to be there.
        let full = Landed::Read(common::asked_words::Done {
            no_room: monday.clone(),
            ..Default::default()
        });
        let out = description_reply(1, Some(&full));
        assert!(out.contains("- No room: It starts on Monday."), "{out}");
        assert!(
            !out.contains("there already") && !out.contains("Updated"),
            "{out}"
        );
        assert!(description_reply(1, Some(&Landed::Unread)).contains("can't confirm"));
    }

    /// What one step of a round recorded, the next one has.
    #[test]
    fn requests_go_along_to_the_rounds_next_step() {
        // The access is asked anew.
        let d = DescriptionRequests::new(true);
        d.ask("Remove the banner.");
        let next = DescriptionRequests::new(true).with(&d.asks());
        assert_eq!(next.taken(), d.taken());
        assert!(!next.taken().is_empty());
        assert!(DescriptionRequests::new(false)
            .with(&d.asks())
            .taken()
            .is_empty());
        let own = DescriptionRequests::for_round(false, false);
        own.ask("The versions are old.");
        let next = DescriptionRequests::for_round(false, false).with(&own.asks());
        assert!(next.wants_rebuild());
    }

    #[test]
    fn without_write_access_nothing_changes_and_the_person_is_told() {
        let d = DescriptionRequests::new(false);
        let out = d.ask("drop the warning banner");
        assert!(out.starts_with("Not changed: only people with write access"));
        assert!(d.taken().is_empty());
        // No request went through: the reply says nothing about the
        // description, and a rewrite after code changes stays unannounced.
        assert_eq!(description_reply(d.taken().len(), None), "");
        let tool = update_description_tool();
        assert_eq!(tool.name, "update_pr_description");
        assert!(tool.description.contains("write access"));
        assert_eq!(tool.input_schema["required"][0], "change");
    }

    /// A feedback round's file claims are held to its own suite result.
    #[test]
    fn a_feedback_rounds_claims_are_checked_against_its_suite_result() {
        use super::suite_passed;
        let passed = vec![
            "Scope: took out 1 file".to_string(),
            "Full test suite passed: `pnpm test` (13 passed)".to_string(),
        ];
        assert!(suite_passed(&passed));
        let failed_after = vec![
            "Full test suite passed: `pnpm test` (13 passed)".to_string(),
            "Full test suite FAILED (exit 1): `pnpm test` (12 passed, 1 failed)".to_string(),
        ];
        assert!(!suite_passed(&failed_after));
        assert!(!suite_passed(&[]));
        let src = include_str!("feedback.rs");
        let claims = src.find("super::file_claims::settle(").unwrap();
        let rebuild = src.find("super::description::head_moved(").unwrap();
        assert!(
            claims < rebuild,
            "claims are settled before the description is rebuilt"
        );
    }

    /// A round with no person behind it (CoderHelm's own review) was told
    /// to call a tool it did not have and said it could not edit the
    /// description. It has the tool now, and the call asks for the rebuild.
    #[test]
    fn a_round_nobody_asked_can_still_have_the_description_rebuilt() {
        let d = DescriptionRequests::for_round(false, false);
        assert!(!d.wants_rebuild());
        let out = d
            .ask("the table lists glob-walk as 2.3.1 to 4.0.4 (major); the manifest keeps it on 2");
        assert!(
            out.starts_with("Recorded. CoderHelm rebuilds the description from the branch"),
            "{out}"
        );
        assert!(d.wants_rebuild());
        assert!(d.taken().is_empty(), "no person's wording is applied");
        assert!(common::description_handoff::handoffs(&out).is_empty());
        let tool = update_description_tool();
        assert!(tool
            .description
            .contains("never answer that you cannot edit the description"));
        // The round's instructions and the tool are in every round.
        let src = include_str!("feedback.rs");
        let run = &src[..src
            .find("\npub(crate) fn update_description_tool()")
            .unwrap()];
        assert!(run.contains("tools.push(update_description_tool());\n    let mut full_system"));
        assert!(run.contains("common::description_handoff::ROUND_NOTE"));
    }
}

#[cfg(test)]
mod top_level_reply_tests {
    use super::top_level_reply;

    #[test]
    fn a_person_s_top_level_ask_gets_a_reply_with_no_mention() {
        let r = top_level_reply("sam", 0, "Renamed the flag.", "").unwrap();
        assert_eq!(r, "Renamed the flag.");
        let r = top_level_reply("sam", 0, "one---SPLIT---two", "").unwrap();
        assert_eq!(r, "one\n\ntwo");
        assert_eq!(
            top_level_reply("sam", 0, "", "").unwrap(),
            "Done in the latest commit."
        );
    }

    #[test]
    fn automated_feedback_and_inline_threads_get_no_top_level_reply() {
        assert_eq!(top_level_reply("", 0, "fixed CI", ""), None);
        assert_eq!(top_level_reply("sam", 2, "fixed", ""), None);
    }
}

#[cfg(test)]
mod graph_tests {
    use super::*;

    #[test]
    fn review_replies_get_the_graph_tools() {
        use super::super::code_graph::{offer, Avail, RepoGraphs, Role, TOOLS};
        let graphs = RepoGraphs::with(
            "t",
            1,
            "acme/app",
            Avail::Building(common::code_graph::Shown::Queued),
            Vec::new(),
            "coder",
            7,
        );
        let mut tools = feedback_tools();
        let mut system = String::new();
        assert!(offer(&graphs, Role::Coder, &mut tools, &mut system));
        for name in TOOLS {
            assert!(tools.iter().any(|t| t.name == name), "{name}");
        }
        assert!(system.contains("graph_callers"));
    }
}

/// A run its person gave back goes on with this round once the cloud has
/// it: nothing sends the round again. Before that this is somebody else's
/// comment, and the run still has to go on.
pub(crate) async fn given_back_goes_on(
    state: &WorkerState,
    team: &str,
    run: &str,
    item: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
) {
    let given = common::local_runs::given::BRANCH;
    let on_run = |k: &str| item.get(k).and_then(|v| v.as_s().ok());
    if on_run(given).is_some_and(|b| !b.is_empty())
        && on_run("executor").is_some_and(|e| e == "cloud")
    {
        let none = [(
            given,
            aws_sdk_dynamodb::types::AttributeValue::S(String::new()),
        )];
        let t = super::local_run::tables(state);
        let _ = t.set_run(team, run, &none).await;
    }
}

/// Sends feedback again after `delay_seconds`: the cloud runs a round a
/// person's machine didn't take, or the feedback waits for the machine's
/// round (`local_run::fix_route`).
pub(crate) async fn feedback_again(
    state: &WorkerState,
    msg: &FeedbackMessage,
    delay_seconds: i32,
) -> bool {
    send_delayed_feedback(state, msg, delay_seconds).await
}
