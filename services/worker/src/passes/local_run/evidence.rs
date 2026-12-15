//! Typed evidence and CI reproduction in the worker:
//!
//! - [`enrich`]: a fix round's brief gets earlier rounds' evidence
//!   (summarised and fenced) and, for a CI fix round, the repro brief built
//!   from the failing job ([`repro_brief`]). A machine's pass that CI then
//!   failed is recorded as `LocalCiDisagreed` (weight 0) with the
//!   environments side by side; two in a row send the next round to the
//!   cloud.
//! - [`record_pr`]: the round's evidence clause in the pull request's
//!   review fixes section, and what only the machine saw in
//!   `coderhelm:unverified`. No logs, nothing about the machine.
//! - [`for_reviewer`]: evidence for CoderHelm's reviewer, fenced and
//!   labelled "Checked on the author's machine only".
//!
//! Never a pass: nothing here moves a check, a merge, the flaky ledger or
//! Learning's scores.

use common::local_runs::api::evidence::{EvidenceRound, StoredItem};
use common::local_runs::api::policy::LocalRunsPolicy;
use common::local_runs::api::repro::ReproBrief;
use common::local_runs::api::run::{Brief, RoundKind};
use common::local_runs::evidence::{self as ev, Record, DISAGREEMENTS_TO_CLOUD};
use common::local_runs::repro::{self, JobInput, VERSION_FILES};
use common::local_runs::store::{RunRecord, Tables};
use common::rewards::event::{RewardEvent, RewardKind};
use std::collections::BTreeMap;
use tracing::{info, warn};

use super::{s, tables};
use crate::clients::github::GitHubClient;
use crate::models::TicketMessage;
use crate::WorkerState;

/// The most earlier rounds whose evidence the next brief carries.
const EARLIER_ROUNDS: usize = 3;

/// What the round does after [`enrich`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Next {
    /// Offer it to the machine.
    Machine,
    /// The machine's passes were contradicted by CI too often: the cloud.
    Cloud,
}

/// A round's evidence, from its record.
pub(crate) async fn round_evidence(
    t: &Tables,
    team: &str,
    run_id: &str,
    round: u32,
) -> Vec<StoredItem> {
    t.blob::<Record>(&Tables::blob_key(team, run_id, round, ev::BLOB))
        .await
        .ok()
        .flatten()
        .map(|r| r.items)
        .unwrap_or_default()
}

/// The last rounds that sent evidence, oldest first.
pub(crate) async fn earlier_rounds(
    t: &Tables,
    team: &str,
    run_id: &str,
    rec: &RunRecord,
    most: usize,
) -> Vec<EvidenceRound> {
    let mut out = Vec::new();
    for d in rec.evidence.iter().rev().filter(|d| d.items > 0).take(most) {
        let items = round_evidence(t, team, run_id, d.round).await;
        if !items.is_empty() {
            out.push(EvidenceRound {
                round: d.round,
                commit: String::new(),
                items,
            });
        }
    }
    out.reverse();
    out
}

async fn pr_number(state: &WorkerState, team: &str, run: &str) -> u64 {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(run))
        .projection_expression("pr_number")
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|i| {
            i.get("pr_number")
                .and_then(|v| v.as_n().ok())
                .and_then(|v| v.parse().ok())
        })
        .unwrap_or(0)
}

/// Someone with write access approved the pull request.
async fn writer_approved(github: &GitHubClient, owner: &str, repo: &str, pr: u64) -> bool {
    if pr == 0 {
        return false;
    }
    let Ok(reviews) = github.list_pr_reviews(owner, repo, pr).await else {
        return false;
    };
    let approvers: Vec<String> = reviews
        .as_array()
        .into_iter()
        .flatten()
        .filter(|r| r["state"].as_str() == Some("APPROVED"))
        .filter_map(|r| r["user"]["login"].as_str().map(str::to_string))
        .collect();
    for a in approvers {
        if github.has_write_access(owner, repo, &a).await {
            return true;
        }
    }
    false
}

/// The repro brief for the failing job at `head`: the jobs API's steps,
/// the workflow at that commit, the failing log (focused), the check's
/// annotations, the version files. `None` when nothing failed there or
/// Actions can't be read.
pub(crate) async fn repro_brief(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    head: &str,
    base_branch: &str,
    pr: u64,
) -> Option<ReproBrief> {
    let runs = github
        .list_workflow_runs_for_sha(owner, repo, head)
        .await
        .ok()?;
    let run = runs.iter().find(|r| {
        matches!(
            r["conclusion"].as_str().unwrap_or(""),
            "failure" | "timed_out"
        )
    })?;
    let run_id = run["id"].as_u64()?;
    let listing = github
        .get_granted(
            "actions",
            &format!("/repos/{owner}/{repo}/actions/runs/{run_id}/jobs?filter=latest&per_page=100"),
        )
        .await
        .ok()
        .flatten()?;
    let failed = common::actions_jobs::read(&listing);
    let job_id = failed.failed.first()?.id;
    let job = listing["jobs"]
        .as_array()?
        .iter()
        .find(|j| j["id"].as_u64() == Some(job_id))?
        .clone();
    let path = run["path"]
        .as_str()
        .unwrap_or("")
        .split('@')
        .next()
        .unwrap_or("")
        .to_string();
    if path.is_empty() {
        return None;
    }
    let sha = job["head_sha"].as_str().unwrap_or(head).to_string();
    let workflow = github.read_file(owner, repo, &path, &sha).await.ok()?;
    let log = github
        .get_check_run_logs(owner, repo, job_id)
        .await
        .unwrap_or_default();
    let log = common::local_runs::api::scan::scrub(&crate::passes::resume::focus_failing_log(
        &log,
        super::fix_route::CI_LOG_MAX,
    ));
    let annotations = github
        .check_run_annotation_list(owner, repo, job_id)
        .await
        .unwrap_or_default();
    let changed = github
        .compare_changed_files(owner, repo, base_branch, &sha)
        .await
        .unwrap_or_default();
    let workflow_changed = changed.iter().any(|f| *f == path);
    let approved = if workflow_changed {
        writer_approved(github, owner, repo, pr).await
    } else {
        false
    };
    let mut files: BTreeMap<String, String> = BTreeMap::new();
    for f in VERSION_FILES {
        if let Ok(Some(t)) = github.read_file_if_exists(owner, repo, f, &sha).await {
            files.insert((*f).to_string(), t);
        }
    }
    let infra = crate::passes::resume::looks_infra(&log);
    Some(repro::build(&JobInput {
        job: &job,
        workflow_path: &path,
        workflow_yaml: &workflow,
        log: &log,
        annotations: &annotations,
        workflow_changed,
        writer_approved: approved,
        repo_files: &files,
        infra_line: infra.as_deref(),
        hidden_fields: common::live::store::default_hidden_fields(),
    }))
}

/// Records a machine's pass that CI contradicted (`LocalCiDisagreed`,
/// weight 0) and the two environments; answers how many rounds in a row
/// it happened.
async fn disagreed(
    state: &WorkerState,
    ticket: &TicketMessage,
    run_id: &str,
    rec: &RunRecord,
    repro: Option<&ReproBrief>,
) -> u32 {
    let team = &ticket.team_id;
    let t = tables(state);
    let Some(last) = rec.evidence.last() else {
        return 0;
    };
    if !last.verdict.is_some_and(|v| v.passed_locally()) {
        return 0;
    }
    let check = repro.map(|r| r.check.clone()).unwrap_or_default();
    if !check.is_empty() && !last.check.is_empty() && check != last.check {
        return 0;
    }
    let items = round_evidence(&t, team, run_id, last.round).await;
    let round = EvidenceRound {
        round: last.round,
        commit: String::new(),
        items,
    };
    let ci_env = repro.map(|r| r.ci_env.clone()).unwrap_or_default();
    let test = repro
        .and_then(|r| r.failing_tests.first().cloned())
        .unwrap_or_default();
    let Some(d) = ev::differs(&round, &check, &ci_env, &test) else {
        return 0;
    };
    // Once per round: a round asked about again answers what it recorded.
    let prev = super::land::rec_text(state, team, run_id, "local_disagree_round").await;
    let prev_n: u32 = super::land::rec_text(state, team, run_id, "local_disagree_n")
        .await
        .parse()
        .unwrap_or(0);
    if prev == last.round.to_string() {
        return prev_n;
    }
    let in_a_row = if !prev.is_empty() && prev == last.round.saturating_sub(1).to_string() {
        prev_n + 1
    } else {
        1
    };
    let _ = t
        .set_run(
            team,
            run_id,
            &[
                (
                    "local_differs",
                    s(&serde_json::to_string(&d).unwrap_or_default()),
                ),
                ("local_disagree_round", s(&last.round.to_string())),
                ("local_disagree_n", s(&in_a_row.to_string())),
            ],
        )
        .await;
    // Recorded, never scored (weight 0): for the run page and for where
    // the next round runs.
    let st = common::rewards::store::Store::new(&state.dynamo, &state.config.settings_table_name);
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let mut e = RewardEvent::new(
        team,
        RewardKind::LocalCiDisagreed,
        &common::local_runs::learning::pool(common::rewards::event::AGENT_CODER, true),
        &now,
        &format!("local_ci_disagreed#{run_id}#{}", last.round),
    )
    .with_repo(&format!("{}/{}", ticket.repo_owner, ticket.repo_name), 0)
    .with_detail(&format!(
        "Passed on the machine, failed in CI: {}",
        d.likeliest
    ))
    .with_source("worker:local_evidence");
    e.run_id = run_id.to_string();
    if let Err(err) = st.record(&e).await {
        warn!(run_id, error = %err, "Local runs: LocalCiDisagreed not recorded");
    }
    crate::passes::add_progress_note(
        state,
        team,
        run_id,
        &format!(
            "Passed on {}'s machine, failed in CI. The likeliest difference is {}.",
            if rec.person_name.is_empty() {
                "the assignee"
            } else {
                &rec.person_name
            },
            d.likeliest
        ),
    )
    .await;
    in_a_row
}

/// Adds earlier rounds' evidence and (CI fix rounds) the repro brief to a
/// fix round's brief. A machine whose passes CI contradicted twice in a
/// row sends the round to the cloud instead.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn enrich(
    state: &WorkerState,
    github: &GitHubClient,
    ticket: &TicketMessage,
    run_id: &str,
    rec: &RunRecord,
    brief: &mut Brief,
    policy: &LocalRunsPolicy,
) -> Next {
    let team = &ticket.team_id;
    let t = tables(state);
    let earlier = earlier_rounds(&t, team, run_id, rec, EARLIER_ROUNDS).await;
    let mut repro = None;
    if brief.kind == RoundKind::CiFix {
        let pr = pr_number(state, team, run_id).await;
        repro = repro_brief(
            github,
            &ticket.repo_owner,
            &ticket.repo_name,
            &brief.base_sha,
            &ticket.base_branch,
            pr,
        )
        .await;
        let in_a_row = disagreed(state, ticket, run_id, rec, repro.as_ref()).await;
        if in_a_row >= DISAGREEMENTS_TO_CLOUD {
            info!(run_id, "Local runs: the machine's passes were contradicted by CI twice; the cloud runs the next round");
            return Next::Cloud;
        }
    }
    if let Some(fix) = brief.fix.as_mut() {
        fix.earlier_evidence = ev::brief_summary(&earlier);
        if policy.ci_reproduce {
            fix.repro = repro;
        }
    }
    Next::Machine
}

/// The review fixes line for a machine's round: the where-and-why part
/// (written by the round's router) followed by the evidence clause.
pub(crate) fn pr_round_line(where_and_why: &str, items: &[StoredItem]) -> String {
    match ev::evidence_clause(items) {
        Some(c) => format!("{} {c}", where_and_why.trim()),
        None => where_and_why.trim().to_string(),
    }
}

/// The description with the round's unverified line in
/// `coderhelm:unverified` (replacing the same round's earlier line).
pub(crate) fn with_unverified(body: &str, round: u32, line: &str) -> String {
    let start = crate::passes::proof::UNVERIFIED_START;
    let end = crate::passes::proof::UNVERIFIED_END;
    let marker = ev::unverified_marker(round);
    let item = format!("- {line} {marker}");
    let kept: Vec<&str> = body.lines().filter(|l| !l.contains(&marker)).collect();
    let body = kept.join("\n");
    match (body.find(start), body.find(end)) {
        (Some(_), Some(e)) => format!("{}{item}\n{}", &body[..e], &body[e..]),
        _ => format!(
            "{}\n\n{start}\n## Open items\n{item}\n{end}",
            body.trim_end()
        ),
    }
}

/// Writes the round's evidence into the pull request: its line in the
/// review fixes section and what only the machine saw. No logs, no
/// commands' output, nothing about the machine.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_pr(
    state: &WorkerState,
    github: &GitHubClient,
    team: &str,
    run_id: &str,
    round: u32,
    owner: &str,
    repo: &str,
    where_and_why: &str,
    commit: &str,
) {
    let t = tables(state);
    let items = round_evidence(&t, team, run_id, round).await;
    let pr = pr_number(state, team, run_id).await;
    if pr == 0 {
        return;
    }
    // The machine's person, for "Reviewed on Dana's machine".
    let person = t
        .run_local(team, run_id)
        .await
        .ok()
        .flatten()
        .map(|r| r.person_name)
        .unwrap_or_default();
    let r = crate::passes::review_fix::evidence::Round {
        date: chrono::Utc::now().format("%Y-%m-%d").to_string(),
        commit: commit.chars().take(7).collect(),
        headline: where_and_why.to_string(),
        lines: ev::evidence_clause_for(&items, &person)
            .into_iter()
            .collect(),
    };
    crate::passes::review_fix::record_round(github, owner, repo, pr, &r).await;
    let Some(line) = ev::unverified_line_for(round, &items, &person) else {
        return;
    };
    let Ok(p) = github.get_pull_request(owner, repo, pr).await else {
        return;
    };
    let body = p["body"].as_str().unwrap_or("").to_string();
    let updated = with_unverified(&body, round, &line);
    if updated != body {
        if let Err(e) = crate::passes::description::save(github, owner, repo, pr, &updated).await {
            warn!(run_id, error = %e, "Local runs: the unverified line wasn't written");
        }
    }
}

/// The run's evidence for CoderHelm's reviewer: fenced, labelled, never a
/// pass. Empty when the run's machine sent none.
pub(crate) async fn for_reviewer(state: &WorkerState, team: &str, run_id: &str) -> String {
    let t = tables(state);
    let Ok(Some(rec)) = t.run_local(team, run_id).await else {
        return String::new();
    };
    if rec.evidence.is_empty() {
        return String::new();
    }
    let rounds = earlier_rounds(&t, team, run_id, &rec, EARLIER_ROUNDS).await;
    let block = ev::reviewer_block(&rounds);
    if block.is_empty() {
        String::new()
    } else {
        format!("\n\n## Evidence from the author's machine\n{block}")
    }
}

/// The reason to rerun the check on the server instead of a fix, kept by
/// the evidence route when a machine's round didn't reproduce the failure
/// (taken once).
pub(crate) async fn take_rerun_reason(
    state: &WorkerState,
    team: &str,
    run_id: &str,
) -> Option<String> {
    let why = super::land::rec_text(state, team, run_id, "local_repro_rerun").await;
    if why.is_empty() {
        return None;
    }
    let _ = tables(state)
        .set_run(team, run_id, &[("local_repro_rerun", s(""))])
        .await;
    Some(why)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_unverified_line_is_kept_once_per_round() {
        let body = "## Summary\nx";
        let b = with_unverified(
            body,
            2,
            "Round 2, on the author's machine only: test (node 22) was reproduced, then passed.",
        );
        assert!(b.contains("<!-- coderhelm:unverified -->"));
        assert_eq!(b.matches("coderhelm:local-evidence r2").count(), 1);
        let again = with_unverified(
            &b,
            2,
            "Round 2, on the author's machine only: test (node 22) didn't reproduce.",
        );
        assert_eq!(again.matches("coderhelm:local-evidence r2").count(), 1);
        assert!(again.contains("didn't reproduce"));
        assert!(!again.contains("then passed"));
        assert_eq!(again.matches("## Open items").count(), 1);
    }

    /// Never a pass: the merge gate, the checks, the flaky ledger and
    /// Learning read nothing a machine sent back. A new reader of evidence
    /// in one of these files fails here and has to say why it is safe.
    #[test]
    fn nothing_that_gates_or_scores_reads_evidence() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let mut files: Vec<std::path::PathBuf> = [
            "worker/src/passes/await_merge.rs",
            "worker/src/passes/checks.rs",
            "worker/src/passes/push_checks.rs",
            "worker/src/passes/flaky.rs",
            "worker/src/passes/rewards.rs",
            "worker/src/passes/outcome_learning.rs",
            "worker/src/passes/learning_wait.rs",
            "worker/src/passes/pr_outcomes.rs",
            "worker/src/passes/local_run/merge_rule.rs",
            "common/src/merge_gate.rs",
            "common/src/merge_standing.rs",
            "common/src/flaky_checks.rs",
            "common/src/push_gate.rs",
            "common/src/local_runs/learning.rs",
        ]
        .iter()
        .map(|f| root.join(f))
        .collect();
        for dir in ["common/src/rewards", "common/src/push_gate"] {
            for e in std::fs::read_dir(root.join(dir)).unwrap().flatten() {
                files.push(e.path());
            }
        }
        let readers = [
            "local_evidence",
            "local_runs::evidence",
            "api::evidence",
            "evidence::Verdict",
            "StoredItem",
            "EvidenceRound",
            "ci_repro_verdict",
            "reproduced_then_passed",
            "local_repro_rerun",
        ];
        for f in files
            .iter()
            .filter(|f| f.extension().is_some_and(|e| e == "rs"))
        {
            let text = std::fs::read_to_string(f).unwrap();
            for r in readers {
                assert!(
                    !text.contains(r),
                    "{} reads machine evidence ({r}); evidence is never a pass",
                    f.display()
                );
            }
        }
        // The one evidence-shaped signal Learning records is worth nothing.
        assert_eq!(
            common::rewards::score::default_weight(RewardKind::LocalCiDisagreed),
            0.0
        );
    }

    #[test]
    fn the_round_line_is_where_and_why_then_evidence() {
        assert_eq!(
            pr_round_line("Round 2, on Dana's machine: CI fix.", &[]),
            "Round 2, on Dana's machine: CI fix."
        );
    }
}
