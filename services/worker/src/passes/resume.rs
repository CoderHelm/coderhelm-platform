use aws_sdk_dynamodb::types::AttributeValue;
use common::run_ending::EndWrite;
use common::run_status::EndedValues;
use common::run_wait::{NeedsInput, WaitingOn};
use serde_json::Value;
use tracing::{error, info, warn};

use crate::agent::provider::ModelProvider;
use crate::clients::github::GitHubClient;
use crate::models::{ResumeMessage, TicketMessage, TicketSource, TokenUsage};
use crate::passes::quarantine::{self, Gate};
use crate::passes::RunUsageValues;
use crate::passes::{
    attr_n, attr_s, implement, plan, review, save_checkpoint, write_pass_trace, FileCache,
};
use crate::WorkerState;
use common::flaky_checks::Rerun;
use common::run_round;

const MAX_CI_FIX_CYCLES: usize = 10;
const MAX_LOG_CHARS: usize = 15_000;
/// Cap on how long a run may sit in awaiting_ci before being finalized.
const MAX_AWAITING_CI_HOURS: i64 = 24;
/// Times the CI wait loop may re-arm in one run (about a day of two-minute
/// checks). Counted on the run record, so writing the record on every check
/// can't reset it, as the wall-clock backstop's last-write age could.
const MAX_RESUME_POLLS: i64 = 720;
/// Halt the fix loop once the SAME failure has recurred this many times in a
/// row. This is the real "stop thrashing" signal: if the errors don't change,
/// the fixes are making no progress (noop commits, placeholder stubs, wrong
/// fixes), so churning further just mangles the PR — hand it to a human. Sits
/// UNDER the coarse MAX_CI_FIX_CYCLES ceiling and fires much sooner.
const MAX_STALL_CYCLES: u32 = 2;

/// What every CI fix round is told before its failure: the single
/// repository loop's and each pull request's of a run that spans several
/// (`resume_multi_repo`).
pub(crate) const CI_FIX_RULES: &str = "Rules:\n\
             - Only fix what CI is complaining about. Don't refactor or add features.\n\
             - Fix ONLY failures caused by this PR's own changes. NEVER fix pre-existing \
               lint warnings/unused imports/style issues in files this PR does not touch, \
               even when CI logs mention them — they pre-date this PR; note them in your \
               summary instead.\n\
             - If the failure is in a test, fix the code (not the test) unless the test itself is wrong.\n\
             - A test that still expects what this change was asked to change (the old text, label, \
               selector, count, URL, snapshot or visual baseline) is out of date, not wrong code: \
               find it and what it uses (its page object, fixtures, test map, stored snapshot), \
               update its expectations to the new behaviour the way the repository's own \
               instructions (given above) say tests are written, and name each test you updated and why in your \
               account. Never delete, skip or loosen an assertion to make it pass, and never bend a \
               test that checks one of the ticket's acceptance criteria to fit the code: when that \
               test is right, fix the code.\n\
             - A test that runs only in CI (a browser suite on the preview, a visual baseline, a \
               content service's data) is updated in code all the same: change its expected text, \
               selector or count without running it, and say that CI runs it on your push. A stored \
               image baseline you can't render: update what you can and name the baseline to \
               regenerate and the repository's command for it.\n\
             - Leave a failing test for a person only when it shows a real bug you can't fix here, \
               or what it needs is outside this repository; say exactly which, and why.\n\
             - For lint/formatting failures (Prettier, ESLint): read the existing file first, match its style exactly (trailing commas, line length, quote style, indentation). Write the COMPLETE file content.\n\
             - NEVER replace a real file with a stub or placeholder to make an error go away — write the complete, working implementation. If you broke a file, use restore_file to recover it, then fix it properly.\n\
             - Before you finish, call run_checks to verify your fix builds and type-checks against real output. Do not finish on a red result if run_checks is available.\n\
             - You may create new test files or edit existing ones if needed.\n\n";

/// Deterministic FNV-1a hash — stable across processes/deploys (unlike a
/// randomized hasher), so a stored signature compares correctly next invocation.
fn stable_hash(s: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// A stable signature of WHAT is failing, so "same failure again" (no progress)
/// is distinguishable from "different failure" (the fix changed something).
/// Extracts error lines, normalizes whitespace, sorts + dedupes, then hashes the
/// set — so log timestamps and ordering don't perturb it.
fn ci_failure_signature(logs: &str) -> String {
    // GitHub Actions prefixes EVERY log line with an ISO-8601 timestamp
    // ("2026-07-24T22:01:03.202Z  <content>"). Strip it per line so (a) the
    // anchored ESLint matcher below sees the real content and (b) the captured
    // lines don't drift by timestamp every cycle — that drift is exactly what
    // defeated stall detection and let the fix loop churn to the wall clock.
    let ts = regex::Regex::new(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z\s*").ok();
    // ESLint "stylish" output: a line like `12:5  error  '_' is unused`. Repos
    // that run `--max-warnings 0` fail CI on `warning` lines too. Without this,
    // lint failures matched none of the substring patterns below and fell
    // through to the drifting tail hash.
    let eslint = regex::Regex::new(r"^\d+:\d+\s+(error|warning)\b").ok();
    let mut errs: Vec<String> = logs
        .lines()
        .map(|l| {
            let l = l.trim();
            match &ts {
                Some(re) => re.replace(l, "").into_owned(),
                None => l.to_string(),
            }
        })
        .filter(|l| {
            let low = l.to_ascii_lowercase();
            low.contains("error ts")
                || low.contains(": error")
                || low.starts_with("error:")
                || low.contains("failed with exit")
                || eslint.as_ref().is_some_and(|re| re.is_match(&low))
        })
        .map(|l| l.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect();
    errs.sort_unstable();
    errs.dedup();
    if errs.is_empty() {
        // No recognizable error lines — fall back to a hash of the tail.
        return format!("{:016x}", stable_hash(common::tail_str(logs, 2000)));
    }
    format!("{:016x}", stable_hash(&errs.join("\n")))
}

/// Pure decision: given the previous failure signature + stall count and the
/// current signature, return the new count and whether to HALT. Halts when the
/// exact same failure set has recurred MAX_STALL_CYCLES times — i.e. the fixes
/// are making no progress.
///
/// `last_fix_noop`: the previous fix commit changed nothing (see
/// `fix_made_no_progress`). That cycle was already counted when the fix
/// landed, so a changed signature must not reset the count — the set of
/// failing workflows can shift between cycles while the tree stands still
/// (8 cycles once "restored" a lockfile to the same empty bytes this way).
fn stall_decision(
    prev_sig: &str,
    prev_stall: u32,
    current_sig: &str,
    last_fix_noop: bool,
) -> (u32, bool) {
    if last_fix_noop {
        (prev_stall, prev_stall >= MAX_STALL_CYCLES)
    } else if !prev_sig.is_empty() && prev_sig == current_sig {
        let n = prev_stall + 1;
        (n, n >= MAX_STALL_CYCLES)
    } else {
        (0, false)
    }
}

/// Did a fix cycle leave the code where it was? True when the tree after the
/// fix equals the tree before it (no commit, or files rewritten with
/// identical bytes) or equals a tree an earlier cycle already produced (a
/// change undone, back where CI already failed). Trees are content-addressed,
/// so this is exact. Unknown trees (a lookup failed) never count.
fn fix_made_no_progress(before: Option<&str>, after: Option<&str>, seen: &[String]) -> bool {
    let Some(after) = after.filter(|s| !s.is_empty()) else {
        return false;
    };
    before == Some(after) || seen.iter().any(|t| t == after)
}

/// Pure decision for a fix that just landed: a no-progress fix counts as a
/// stall cycle on its own, whatever CI says next. Returns the new count and
/// whether to HALT now.
fn noop_fix_decision(prev_stall: u32, noop: bool) -> (u32, bool) {
    if noop {
        let n = prev_stall + 1;
        (n, n >= MAX_STALL_CYCLES)
    } else {
        (prev_stall, false)
    }
}

#[cfg(test)]
mod final_squash_tests {
    use super::first_own_commit_message;
    use serde_json::json;

    #[test]
    fn the_final_squash_keeps_coderhelms_first_commit_message() {
        let commits = vec![
            json!({"committer": {"login": "web-flow"}, "author": {"login": "a-person"},
                   "commit": {"message": "wip"}}),
            json!({"committer": {"login": "coderhelm[bot]"}, "author": null,
                   "commit": {"message": "abc-12: fix the drawer"}}),
            json!({"committer": {"login": "coderhelm[bot]"},
                   "commit": {"message": "abc-12: fix the lint"}}),
        ];
        assert_eq!(
            first_own_commit_message(&commits).as_deref(),
            Some("abc-12: fix the drawer")
        );
        assert_eq!(first_own_commit_message(&commits[..1]), None);
    }
}

#[cfg(test)]
mod stall_tests {
    use super::{
        ci_failure_signature, fix_made_no_progress, noop_fix_decision, stall_decision,
        MAX_STALL_CYCLES,
    };

    #[test]
    fn signature_is_order_and_noise_independent() {
        let a = "src/x.tsx(13,50): error TS2344: bad\n2026 12:03:04 noise\nsrc/y.tsx(1,1): error TS2339: nope";
        let b = "99:99 other-timestamp\nsrc/y.tsx(1,1): error TS2339: nope\nsrc/x.tsx(13,50): error TS2344: bad";
        assert_eq!(ci_failure_signature(a), ci_failure_signature(b));
    }

    #[test]
    fn different_errors_produce_different_signatures() {
        let a = "src/x.tsx(1,1): error TS2344: bad";
        let b = "src/x.tsx(1,1): error TS2339: other";
        assert_ne!(ci_failure_signature(a), ci_failure_signature(b));
    }

    #[test]
    fn halts_after_the_same_failure_repeats() {
        let (s1, h1) = stall_decision("", 0, "SIG", false); // first sight
        assert_eq!((s1, h1), (0, false));
        let (s2, _) = stall_decision("SIG", 0, "SIG", false); // 1st repeat
        assert_eq!(s2, 1);
        let (s3, h3) = stall_decision("SIG", 1, "SIG", false); // 2nd repeat → cap
        assert_eq!(s3, MAX_STALL_CYCLES);
        assert!(h3);
    }

    #[test]
    fn progress_resets_the_counter() {
        // errors changed → not stalled, count resets even if it was high.
        assert_eq!(stall_decision("SIG_A", 5, "SIG_B", false), (0, false));
    }

    #[test]
    fn a_noop_fix_is_not_reset_by_a_shifting_signature() {
        // The prod loop: each cycle's failing workflow set differed, so the
        // signature never repeated, while the fix rewrote the same bytes.
        assert_eq!(stall_decision("SIG_A", 1, "SIG_B", true), (1, false));
        assert_eq!(
            stall_decision("SIG_A", MAX_STALL_CYCLES, "SIG_B", true),
            (MAX_STALL_CYCLES, true)
        );
        // Counted once at the fix; the same signature after it adds nothing.
        assert_eq!(stall_decision("SIG", 1, "SIG", true), (1, false));
    }

    #[test]
    fn an_unchanged_or_revisited_tree_is_no_progress() {
        let seen = vec!["t1".to_string(), "t2".to_string()];
        // Identical bytes rewritten (or nothing committed): same tree.
        assert!(fix_made_no_progress(Some("t3"), Some("t3"), &[]));
        // Back to a tree an earlier cycle already had.
        assert!(fix_made_no_progress(Some("t3"), Some("t1"), &seen));
        // A new tree is progress.
        assert!(!fix_made_no_progress(Some("t3"), Some("t4"), &seen));
        // A failed lookup proves nothing.
        assert!(!fix_made_no_progress(Some("t3"), None, &seen));
        assert!(!fix_made_no_progress(None, Some(""), &[String::new()]));
    }

    #[test]
    fn noop_fixes_halt_on_their_own() {
        let (s1, h1) = noop_fix_decision(0, true);
        assert_eq!((s1, h1), (1, false));
        let (s2, h2) = noop_fix_decision(s1, true);
        assert_eq!((s2, h2), (MAX_STALL_CYCLES, true));
        // A fix that changed the tree leaves the count to the signature check.
        assert_eq!(noop_fix_decision(1, false), (1, false));
    }

    #[test]
    fn eslint_failures_are_recognized_and_stable() {
        // A known failure mode: a repo's CI fails on pre-existing ESLint
        // warnings-as-errors. Real GitHub Actions logs prefix EVERY line with an
        // ISO timestamp (which differs every cycle) — the signature must strip it
        // so the same two lint findings hash identically across cycles and stall
        // detection fires instead of churning to the wall-clock timeout.
        let a = "2026-07-24T22:01:03.202Z ./src/services/schoolBreakCampService.ts\n\
                 2026-07-24T22:01:03.210Z   12:5  error  '_' is defined but never used  @typescript-eslint/no-unused-vars\n\
                 2026-07-24T22:01:03.400Z ::group::lint\n\
                 2026-07-24T22:01:03.999Z   8:10  warning  Unexpected ternary  no-ternary";
        let b = "2026-07-24T23:59:59.111Z ./src/services/schoolBreakCampService.ts\n\
                 2026-07-24T23:59:59.222Z   8:10  warning  Unexpected ternary  no-ternary\n\
                 2026-07-24T23:59:59.333Z   12:5  error  '_' is defined but never used  @typescript-eslint/no-unused-vars";
        let sig_a = ci_failure_signature(a);
        assert_eq!(
            sig_a,
            ci_failure_signature(b),
            "same lint failures (differing timestamps) must hash identically"
        );
        // And it must not collapse to the drifting tail-hash fallback: a log with
        // no recognized error/warning lines hashes differently.
        assert_ne!(
            sig_a,
            ci_failure_signature(
                "2026-07-24T22:01:03.202Z just some\n2026-07-24T22:01:03.500Z random output"
            )
        );
    }
}

/// Authoritative CI verdict for a branch head, derived from GitHub's aggregate
/// check-run list. CI *events* are only wake-ups: a repo with N workflows fires
/// N independent `workflow_run` completions, so "a ci_passed arrived" says
/// nothing about the other workflows. A pass on one workflow (e.g. `Lint`) must
/// never be read as "CI is green" while another (e.g. `Test Suite`) is still
/// running or has failed — that exact masking shipped a red PR (run 01KZ5AJW:
/// Lint passed, Test Suite failed, the old `has_ci_fail && !has_ci_pass` guard
/// skipped the fix path). This aggregate is the single source of truth.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CiVerdict {
    /// The repo runs no CI on this ref.
    NoChecks,
    /// At least one check is still queued/in_progress — or the check-runs API
    /// call itself failed, which is treated as pending so a transient error is
    /// never read as "green" (fail-closed; the 24h awaiting_ci cap is the
    /// ultimate backstop).
    Pending,
    /// At least one check concluded failure/timed_out.
    Failed,
    /// Every check concluded and none failed.
    Green,
}

/// Pure verdict from a GitHub `check-runs-for-ref` JSON body. Split from the API
/// call so it is unit-testable against crafted payloads. A failure anywhere wins
/// over any number of passes; anything still running keeps the verdict Pending.
fn ci_verdict_from_checks(checks: &Value) -> CiVerdict {
    if checks["total_count"].as_u64().unwrap_or(0) == 0 {
        return CiVerdict::NoChecks;
    }
    let runs = checks["check_runs"].as_array();
    let any_pending = runs
        .map(|rs| {
            rs.iter().any(|r| {
                let s = r["status"].as_str().unwrap_or("");
                s == "in_progress" || s == "queued"
            })
        })
        .unwrap_or(false);
    if any_pending {
        return CiVerdict::Pending;
    }
    let any_failed = runs
        .map(|rs| {
            rs.iter().any(|r| {
                let c = r["conclusion"].as_str().unwrap_or("");
                c == "failure" || c == "timed_out"
            })
        })
        .unwrap_or(false);
    if any_failed {
        CiVerdict::Failed
    } else {
        CiVerdict::Green
    }
}

/// Query GitHub for the aggregate check state on `branch`'s head. A failed API
/// call is treated as `Pending` (fail-closed: wait and re-check rather than
/// falsely concluding "no checks → complete").
async fn evaluate_ci_verdict(
    github: &GitHubClient,
    owner: &str,
    name: &str,
    branch: &str,
) -> CiVerdict {
    match github.list_ci_for_ref(owner, name, branch).await {
        Ok(checks) => ci_verdict_from_checks(&checks),
        Err(e) => {
            warn!(owner, name, branch, error = %e, "CI query failed — treating CI as pending");
            CiVerdict::Pending
        }
    }
}

/// What a quarantine check does to a CI verdict: a failure made only of
/// quarantined tests counts as green, one whose test report isn't read yet
/// counts as still running. Anything else is left as is.
fn apply_quarantine(verdict: CiVerdict, gate: &Gate) -> CiVerdict {
    match (verdict, gate) {
        (CiVerdict::Failed, Gate::OnlyQuarantined(_)) => CiVerdict::Green,
        (CiVerdict::Failed, Gate::Waiting) => CiVerdict::Pending,
        (v, _) => v,
    }
}

/// [`evaluate_ci_verdict`], with failures made only of quarantined tests
/// treated as passing (see `passes::quarantine`). Returns the quarantined tests
/// when that happened.
#[allow(clippy::too_many_arguments)]
async fn evaluate_ci_verdict_with_quarantine(
    state: &WorkerState,
    github: &GitHubClient,
    team_id: &str,
    owner: &str,
    name: &str,
    branch: &str,
    head: Option<&str>,
) -> (CiVerdict, Option<Vec<String>>) {
    let verdict = evaluate_ci_verdict(github, owner, name, branch).await;
    if verdict != CiVerdict::Failed {
        return (verdict, None);
    }
    let gate = quarantine::gate(state, github, team_id, owner, name, head.unwrap_or(branch)).await;
    let names = match &gate {
        Gate::OnlyQuarantined(n) => Some(n.clone()),
        _ => None,
    };
    (apply_quarantine(verdict, &gate), names)
}

/// Where a resume goes once the quarantine check has looked at a CI failure.
#[derive(Debug, PartialEq, Eq)]
enum FailRoute {
    /// Start a fix attempt.
    Fix,
    /// A test report isn't read yet: look again shortly, change nothing.
    Wait,
    /// Only quarantined tests failed: carry on as if CI passed.
    TreatAsPassed(Vec<String>),
    /// Every failing end-to-end test fails for a reason outside the change
    /// and is fixed in a separate pull request: no fix round; the run is
    /// blocked on that fix.
    Blocked(Vec<String>),
}

fn fail_route(gate: Gate) -> FailRoute {
    match gate {
        Gate::Real => FailRoute::Fix,
        Gate::Waiting => FailRoute::Wait,
        Gate::OnlyQuarantined(names) => FailRoute::TreatAsPassed(names),
        Gate::Unrelated(lines) => FailRoute::Blocked(lines),
    }
}

/// The run branch's current head commit, or None when the run record lacks
/// repo/branch or GitHub can't be reached.
async fn current_branch_head(
    state: &WorkerState,
    msg: &ResumeMessage,
    run_record: &std::collections::HashMap<String, AttributeValue>,
) -> Option<String> {
    let repo = run_record.get("repo").and_then(|v| v.as_s().ok())?;
    let (owner, name) = repo.split_once('/')?;
    let branch = run_record
        .get("branch")
        .and_then(|v| v.as_s().ok())
        .filter(|b| !b.is_empty())?;
    let github = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    )
    .ok()?;
    match github.get_ref(owner, name, branch).await {
        Ok(sha) => Some(sha),
        Err(e) => {
            warn!(run_id = %msg.run_id, error = %e, "Could not read branch head — CI events filtered by recency only");
            None
        }
    }
}

/// Record a synthetic `ci_failed` event so a follow-up resume routes the run into
/// the fix path. Used when GitHub's aggregate says a check failed but no
/// `ci_failed` webhook event is present yet — a missed webhook, a straggler
/// that failed after a `ci_passed` already landed, a check that no workflow
/// webhook reports, or a round sent back to fixing. The failing checks are
/// read from GitHub now and written the way a webhook writes them (each
/// workflow's name, its run id, its conclusion: [`synthetic_payloads`]), so
/// the fix round names the check, reads its job log, can re-run it and
/// compares it against the base branch. An event that named nothing was
/// described as "Workflow 'unknown' failed (run_id: 0)", and the round
/// started with no check to compare, no log and nothing to re-run.
async fn record_synthetic_ci_failed(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    head_sha: Option<&str>,
    github: Option<(&GitHubClient, &str, &str, &str)>,
) {
    let head = head_sha.unwrap_or("");
    let failing = match github {
        Some((gh, owner, repo, branch)) => {
            failing_now(
                gh,
                owner,
                repo,
                Some(head).filter(|h| !h.is_empty()).unwrap_or(branch),
            )
            .await
        }
        None => Vec::new(),
    };
    let payloads = synthetic_payloads(head, &failing);
    record_synthetic(state, team_id, run_id, "ci_failed", &payloads).await;
}

/// Writes CI events of `kind` (`ci_failed`, `ci_passed`) the way a webhook
/// does, for a result read from GitHub.
async fn record_synthetic(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    kind: &str,
    payloads: &[Value],
) {
    let now = chrono::Utc::now();
    for (i, payload) in payloads.iter().enumerate() {
        let stamp = now.format("%Y%m%dT%H%M%S%.3fZ");
        let event_sk = if i == 0 {
            format!("EVENT#{stamp}#{kind}")
        } else {
            format!("EVENT#{stamp}-{i}#{kind}")
        };
        if let Err(e) = common::run_events::put(
            &state.dynamo,
            &state.config.events_table_name,
            team_id,
            run_id,
            &event_sk,
        )
        .item("event_type", attr_s(kind))
        .item("payload", attr_s(&payload.to_string()))
        .item("processed", AttributeValue::Bool(false))
        .item("created_at", attr_s(&now.to_rfc3339()))
        // The events table's TTL attribute (infra database-stack).
        .item(
            "expires_at",
            attr_n((now.timestamp() as u64 + 30 * 86400).to_string()),
        )
        .send()
        .await
        {
            warn!(run_id, kind, error = %e, "Failed to write a synthetic CI event");
        }
    }
}

/// The checks failing on `git_ref` now, each with the name of the workflow
/// its run belongs to when GitHub gives it. Empty when the checks can't be
/// read.
async fn failing_now(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    git_ref: &str,
) -> Vec<(quarantine::FailedCheck, Option<String>)> {
    let Ok(listing) = github.list_check_runs_for_ref(owner, repo, git_ref).await else {
        return Vec::new();
    };
    let checks = listing["check_runs"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let mut names: std::collections::HashMap<u64, Option<String>> = Default::default();
    let mut out = Vec::new();
    for c in quarantine::failed_checks(&checks) {
        let workflow = match c.workflow_run_id {
            Some(id) => match names.get(&id) {
                Some(n) => n.clone(),
                None => {
                    let n = github
                        .get_workflow_run(owner, repo, id)
                        .await
                        .ok()
                        .and_then(|r| r["name"].as_str().map(str::to_string))
                        .filter(|n| !n.trim().is_empty());
                    names.insert(id, n.clone());
                    n
                }
            },
            None => None,
        };
        out.push((c, workflow));
    }
    out
}

/// The `ci_failed` payloads for what fails on `head`, one per workflow run
/// (its jobs are one workflow's) and one per failing check outside GitHub
/// Actions, in the shape the webhook writes: `workflow_name` (the
/// workflow's, else the check's own name), `workflow_run_id`, `conclusion`,
/// and `check_names`. When nothing could be read, one payload naming the
/// head alone.
pub(crate) fn synthetic_payloads(
    head: &str,
    failing: &[(quarantine::FailedCheck, Option<String>)],
) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::new();
    for (c, workflow) in failing {
        let same_run = c.workflow_run_id.and_then(|id| {
            out.iter_mut()
                .find(|p| p["workflow_run_id"].as_u64() == Some(id))
        });
        if let Some(p) = same_run {
            if let Some(list) = p["check_names"].as_array_mut() {
                list.push(Value::String(c.name.clone()));
            }
            continue;
        }
        let mut p = serde_json::json!({
            "head_sha": head,
            "workflow_name": workflow.clone().unwrap_or_else(|| c.name.clone()),
            "conclusion": c.conclusion,
            "check_names": [c.name],
            "synthetic": true,
        });
        if let Some(id) = c.workflow_run_id {
            p["workflow_run_id"] = Value::from(id);
        }
        out.push(p);
    }
    if out.is_empty() {
        out.push(serde_json::json!({ "head_sha": head, "synthetic": true }));
    }
    out
}

#[cfg(test)]
mod ci_verdict_tests {
    use super::{apply_quarantine, ci_verdict_from_checks, fail_route, CiVerdict, FailRoute, Gate};
    use serde_json::json;

    #[test]
    fn quarantined_only_failures_never_start_a_fix() {
        assert_eq!(
            fail_route(Gate::OnlyQuarantined(vec!["a".into()])),
            FailRoute::TreatAsPassed(vec!["a".into()])
        );
        assert_eq!(fail_route(Gate::Waiting), FailRoute::Wait);
        assert_eq!(fail_route(Gate::Real), FailRoute::Fix);
        assert_eq!(
            fail_route(Gate::Unrelated(vec!["Blocked on #9".into()])),
            FailRoute::Blocked(vec!["Blocked on #9".into()])
        );
    }

    #[test]
    fn quarantine_turns_only_a_failed_verdict() {
        let only = Gate::OnlyQuarantined(vec!["a".into()]);
        assert_eq!(apply_quarantine(CiVerdict::Failed, &only), CiVerdict::Green);
        assert_eq!(
            apply_quarantine(CiVerdict::Failed, &Gate::Waiting),
            CiVerdict::Pending
        );
        assert_eq!(
            apply_quarantine(CiVerdict::Failed, &Gate::Real),
            CiVerdict::Failed
        );
        assert_eq!(
            apply_quarantine(CiVerdict::Pending, &only),
            CiVerdict::Pending
        );
        assert_eq!(
            apply_quarantine(CiVerdict::NoChecks, &only),
            CiVerdict::NoChecks
        );
    }

    #[test]
    fn no_checks_when_total_zero() {
        assert_eq!(
            ci_verdict_from_checks(&json!({"total_count": 0, "check_runs": []})),
            CiVerdict::NoChecks
        );
    }

    #[test]
    fn green_when_all_completed_and_none_failed() {
        let checks = json!({"total_count": 2, "check_runs": [
            {"status": "completed", "conclusion": "success"},
            {"status": "completed", "conclusion": "success"},
        ]});
        assert_eq!(ci_verdict_from_checks(&checks), CiVerdict::Green);
    }

    #[test]
    fn pending_when_any_still_running() {
        // A "Lint passed, Test Suite still running" snapshot must NOT read green.
        let checks = json!({"total_count": 2, "check_runs": [
            {"status": "completed", "conclusion": "success", "name": "Lint"},
            {"status": "in_progress", "conclusion": null, "name": "Test Suite"},
        ]});
        assert_eq!(ci_verdict_from_checks(&checks), CiVerdict::Pending);
    }

    #[test]
    fn failed_masks_any_number_of_passes() {
        // The 01KZ5AJW shape: one workflow green, the failing one red. Verdict
        // must be Failed regardless of the pass.
        let checks = json!({"total_count": 2, "check_runs": [
            {"status": "completed", "conclusion": "success", "name": "Lint"},
            {"status": "completed", "conclusion": "failure", "name": "Test Suite"},
        ]});
        assert_eq!(ci_verdict_from_checks(&checks), CiVerdict::Failed);
    }

    #[test]
    fn pending_wins_over_a_failure_that_already_landed() {
        // If something failed but another check is still running, stay Pending so
        // the fix path waits for the full failure set before acting.
        let checks = json!({"total_count": 2, "check_runs": [
            {"status": "completed", "conclusion": "failure"},
            {"status": "queued", "conclusion": null},
        ]});
        assert_eq!(ci_verdict_from_checks(&checks), CiVerdict::Pending);
    }

    #[test]
    fn timed_out_counts_as_failed() {
        let checks = json!({"total_count": 1, "check_runs": [
            {"status": "completed", "conclusion": "timed_out"},
        ]});
        assert_eq!(ci_verdict_from_checks(&checks), CiVerdict::Failed);
    }
}

/// Wall-clock duration from run created_at, falling back to Lambda start time.
fn wall_clock_secs(
    created_at: Option<chrono::DateTime<chrono::Utc>>,
    start: &std::time::Instant,
) -> u64 {
    created_at
        .map(|t| {
            chrono::Utc::now()
                .signed_duration_since(t)
                .num_seconds()
                .max(0) as u64
        })
        .unwrap_or_else(|| start.elapsed().as_secs())
}

#[derive(Debug, Clone)]
pub(crate) struct RunEvent {
    pub(crate) sk: String,
    pub(crate) event_type: String,
    pub(crate) payload: Value,
}

/// Split CI events into (current, stale). A ci_failed/ci_passed event is stale
/// when it names a head_sha that is no longer the branch head (a newer push
/// superseded it), or when a later event for the same workflow exists. Events
/// without a head_sha (written before it was recorded) are judged only by
/// recency. Non-CI events always stay current. `events` must be in sk order
/// (oldest first), which is how the events query returns them.
fn split_stale_ci_events(
    events: Vec<RunEvent>,
    branch_head: Option<&str>,
) -> (Vec<RunEvent>, Vec<RunEvent>) {
    let is_ci = |e: &RunEvent| e.event_type == "ci_failed" || e.event_type == "ci_passed";
    let workflow_of = |e: &RunEvent| {
        e.payload["workflow_name"]
            .as_str()
            .unwrap_or("")
            .to_string()
    };
    // Index of the newest CI event per workflow.
    let mut latest: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for (i, e) in events.iter().enumerate() {
        if is_ci(e) {
            latest.insert(workflow_of(e), i);
        }
    }
    let mut current = Vec::new();
    let mut stale = Vec::new();
    for (i, e) in events.into_iter().enumerate() {
        if !is_ci(&e) {
            current.push(e);
            continue;
        }
        let sha = e.payload["head_sha"].as_str().unwrap_or("");
        let old_commit = match branch_head {
            Some(head) => !sha.is_empty() && !sha.eq_ignore_ascii_case(head),
            None => false,
        };
        let superseded = latest.get(&workflow_of(&e)) != Some(&i);
        if old_commit || superseded {
            stale.push(e);
        } else {
            current.push(e);
        }
    }
    (current, stale)
}

#[cfg(test)]
mod stale_ci_event_tests {
    use super::{split_stale_ci_events, RunEvent};
    use serde_json::json;

    fn ev(sk: &str, kind: &str, payload: serde_json::Value) -> RunEvent {
        RunEvent {
            sk: sk.into(),
            event_type: kind.into(),
            payload,
        }
    }

    fn sks(v: &[RunEvent]) -> Vec<&str> {
        v.iter().map(|e| e.sk.as_str()).collect()
    }

    const HEAD: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const OLD: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    #[test]
    fn failure_for_an_older_commit_is_stale() {
        let events = vec![
            ev(
                "1",
                "ci_failed",
                json!({"workflow_name": "Test", "head_sha": OLD}),
            ),
            ev(
                "2",
                "ci_failed",
                json!({"workflow_name": "Lint", "head_sha": HEAD}),
            ),
        ];
        let (cur, stale) = split_stale_ci_events(events, Some(HEAD));
        assert_eq!(sks(&cur), vec!["2"]);
        assert_eq!(sks(&stale), vec!["1"]);
    }

    #[test]
    fn only_the_latest_result_per_workflow_counts() {
        let events = vec![
            ev("1", "ci_failed", json!({"workflow_name": "Test"})),
            ev("2", "ci_failed", json!({"workflow_name": "Test"})),
            ev("3", "ci_passed", json!({"workflow_name": "Lint"})),
            ev("4", "ci_passed", json!({"workflow_name": "Test"})),
        ];
        let (cur, stale) = split_stale_ci_events(events, None);
        assert_eq!(sks(&cur), vec!["3", "4"]);
        assert_eq!(sks(&stale), vec!["1", "2"]);
    }

    #[test]
    fn events_without_head_sha_and_non_ci_events_are_kept() {
        let events = vec![
            ev("1", "pr_comment", json!({"body": "please rename"})),
            ev("2", "ci_failed", json!({})),
        ];
        let (cur, stale) = split_stale_ci_events(events, Some(HEAD));
        assert_eq!(sks(&cur), vec!["1", "2"]);
        assert!(stale.is_empty());
    }

    #[test]
    fn unknown_head_filters_by_recency_only() {
        let events = vec![ev(
            "1",
            "ci_failed",
            json!({"workflow_name": "Test", "head_sha": OLD}),
        )];
        let (cur, _) = split_stale_ci_events(events, None);
        assert_eq!(sks(&cur), vec!["1"]);
    }
}

/// Names of the checks that concluded failure or timed_out.
pub(crate) fn failing_check_names(checks: &Value) -> std::collections::BTreeSet<String> {
    checks["check_runs"]
        .as_array()
        .map(|rs| {
            rs.iter()
                .filter(|r| {
                    matches!(
                        r["conclusion"].as_str().unwrap_or(""),
                        "failure" | "timed_out"
                    )
                })
                .filter_map(|r| r["name"].as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// The head's failing checks split into this PR's own and those that also
/// fail on the base branch's latest commit. A check failing on the base too
/// was red before this PR: not CoderHelm's to fix, and not counted against it.
pub(super) fn split_base_failures(
    head: &std::collections::BTreeSet<String>,
    base: &std::collections::BTreeSet<String>,
) -> (Vec<String>, Vec<String>) {
    head.iter().cloned().partition(|n| !base.contains(n))
}

/// Re-run a failure once before spending a fix attempt on it? Only when this
/// head was not re-run already and a failing workflow passed earlier on this
/// PR: a check that was green and went red on a small change is the shape a
/// flaky test takes (a random id matching a pattern, a timing race). A check
/// that never passed is fixed straight away.
/// A failure whose logs read as the runner's or a service's (`infra`, see
/// [`looks_infra`]) is re-run once too, whether or not it passed before.
fn should_rerun(
    head: Option<&str>,
    rerun_heads: &[String],
    failing_workflows: &[String],
    passed_before: &std::collections::HashSet<String>,
    infra: bool,
) -> bool {
    let Some(head) = head.filter(|h| !h.is_empty()) else {
        return false;
    };
    !rerun_heads.iter().any(|h| h == head)
        && (infra || failing_workflows.iter().any(|w| passed_before.contains(w)))
}

/// Lines that say a check failed for the runner's or a service's reason,
/// not the code's: a DNS miss, a refused or reset connection, a gateway
/// error, a runner that went away, a full disk, a rate limit.
const INFRA_MARKS: &[&str] = &[
    "getaddrinfo enotfound",
    "getaddrinfo eai_again",
    "econnreset",
    "econnrefused",
    "etimedout",
    "socket hang up",
    "could not resolve host",
    "temporary failure in name resolution",
    "502 bad gateway",
    "503 service unavailable",
    "504 gateway time",
    "the runner has received a shutdown signal",
    "lost communication with the server",
    "no space left on device",
    "api rate limit exceeded",
    "toomanyrequests",
    "tls handshake timeout",
    "the hosted runner encountered an error",
];

/// The infrastructure line a failure's logs show, when they show one: the
/// failure is re-run once before any code changes for it.
pub(crate) fn looks_infra(logs: &str) -> Option<String> {
    logs.lines().find_map(|l| {
        let low = l.to_lowercase();
        INFRA_MARKS
            .iter()
            .any(|m| low.contains(m))
            .then(|| common::truncate_str(l.trim(), 300).to_string())
    })
}

/// The line a failure's logs show when a deploy step hit a limit of the
/// team's cloud account, not anything in the code: AWS answers with an
/// error code `TooMany…` (other than a rate limit's `TooManyRequests…`),
/// `…LimitExceeded…` or `…QuotaExceeded…`, or says "You have reached the
/// maximum number of". A re-run meets the same limit and no code change
/// lifts it: someone frees what holds it (the repository's cleanup
/// workflow, when it has one) or raises the limit. Fix rounds on the code
/// were spent on it, and a run once took its own work out for it.
pub(crate) fn looks_account_limit(logs: &str) -> Option<String> {
    logs.lines().find_map(|l| {
        let low = l.to_lowercase();
        // Only the cloud's own error codes count: the one in "An error
        // occurred (Code) when calling ...", or an SDK's `...Exception`. The
        // same words thrown by the code under test (a browser's
        // `QuotaExceededError`, a client's `TooManyRedirects`) are the
        // change's failures, never the account's.
        let cli_code = low.find("an error occurred (").and_then(|i| {
            let rest = &l[i + "an error occurred (".len()..];
            rest.split(')').next()
        });
        let limit = |w: &str| {
            (w.starts_with("TooMany")
                && !w.starts_with("TooManyRequests")
                && w.len() > "TooMany".len())
                || (w.contains("LimitExceeded") && !w.contains("Rate"))
                || w.contains("QuotaExceeded")
        };
        let code = cli_code.is_some_and(limit)
            || l.split(|c: char| !c.is_ascii_alphanumeric())
                .any(|w| w.ends_with("Exception") && limit(w));
        (code
            || low.contains("you have reached the maximum number of")
            || low.contains("service quota exceeded"))
        .then(|| common::truncate_str(l.trim(), 300).to_string())
    })
}

/// The repository's workflows that free preview or test resources, by file
/// name (`cleanup-previews.yml`, `teardown.yml`, `prune-stacks.yml`): what
/// a person runs when a deploy hit the account's limit.
pub(crate) fn cleanup_workflows(files: &[String]) -> Vec<String> {
    const MARKS: &[&str] = &[
        "cleanup",
        "clean-up",
        "clean_up",
        "teardown",
        "tear-down",
        "prune",
        "destroy",
        "reap",
    ];
    files
        .iter()
        .filter(|f| f.ends_with(".yml") || f.ends_with(".yaml"))
        .filter(|f| {
            let low = f.rsplit('/').next().unwrap_or(f).to_lowercase();
            MARKS.iter().any(|m| low.contains(m))
        })
        .cloned()
        .collect()
}

/// What the pull request and the run page say when a check failed on the
/// cloud account's limit (`line`): not this change's, nothing in the code
/// changed for it, and what frees it.
pub(crate) fn account_limit_note(checks: &[String], line: &str, cleanup: &[String]) -> String {
    let which = if checks.is_empty() {
        "A check".to_string()
    } else {
        format!("`{}`", checks.join("`, `"))
    };
    let free =
        match cleanup {
            [] => "Someone with access to the account frees what holds the limit (old preview \
               environments, for one) or raises it, then re-runs the check."
                .to_string(),
            c => format!(
            "The repository's cleanup workflow ({}) frees old preview resources; once it has run \
             (or the limit is raised), re-run the check.",
            c.iter().map(|w| format!("`{w}`")).collect::<Vec<_>>().join(", ")
        ),
        };
    format!(
        "{which} failed on a limit of the team's cloud account, not on this change: `{line}`. \
         A re-run meets the same limit and no code change lifts it, so CoderHelm changed no code \
         for it and took none of this change's work out. {free}"
    )
}

/// What a round on a check only CI can run is told: CI is the judge, so
/// each push carries one real hypothesis, measured locally where it can be.
pub(crate) const CI_ONLY_ROUND: &str = "## This check runs only in CI\n\
The failing check runs where the sandbox can't (the preview, a browser, a visual baseline or \
a content service), so CI judges your fix after it is pushed. Make one change for one cause \
you can name, never the same change as an earlier push (they are listed below when there \
were any). Measure what you can before you close: compute a contrast ratio from the colors, \
read the selector or the copy the test looks for, run the unit tests and the type check that \
cover what you changed. Then close with the cause, the change and what you measured; CoderHelm \
pushes it and reads CI's result. If CoderHelm wrote the failing test itself, first check that \
it asks what the ticket asks: you may correct a test that asks for more than the ticket, \
saying so, but never loosen one that checks a criterion of the ticket.";

/// How many fix attempts one CI failure gets, each with fresh evidence and,
/// after one that changed nothing, a different approach
/// (`CODERHELM_CI_FIX_ATTEMPTS`, 1 to 10, default 3).
pub(crate) fn ci_fix_attempts() -> usize {
    std::env::var("CODERHELM_CI_FIX_ATTEMPTS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|n| (1..=10).contains(n))
        .unwrap_or(3)
}

/// The first lines of a failure that say what failed (the failing test or
/// the error), for the pull request and the run page. Empty when the logs
/// say nothing that reads as a failure.
pub(crate) fn failure_excerpt(logs: &str) -> String {
    // A formatter's report names files and no error.
    if let Some(cause) = super::format_fix::cause(logs) {
        return common::truncate_str(&cause, 400).to_string();
    }
    const MARKS: &[&str] = &[
        "error",
        "failed",
        "failure",
        "✘",
        "✕",
        "×",
        "assert",
        "expected",
        "exception",
        "timed out",
        "panicked",
    ];
    let clean = |l: &str| -> String {
        // GitHub's timestamp prefix (`2030-03-11T19:52:01.1234567Z `).
        let t = l.trim();
        // A step's command echoed back (`\u{1b}[36;1m...`) is the script,
        // never what failed: a pull request once quoted a comment line of
        // the workflow as its error.
        if t.contains("\u{1b}[36;1m") || t.contains("[36;1m") {
            return String::new();
        }
        let t = match t.split_once(' ') {
            Some((ts, rest)) if ts.len() >= 20 && ts.as_bytes()[4] == b'-' && ts.ends_with('Z') => {
                rest
            }
            _ => t,
        };
        t.trim().to_string()
    };
    let read = |raw: &mut dyn Iterator<Item = &str>| -> Vec<String> {
        raw
            // A warning that says "prone to errors" and a download's
            // progress say nothing failed.
            .filter(|l| !common::format_check::is_noise(l))
            .map(clean)
            .filter(|l| {
                !l.is_empty() && !l.starts_with("##[group]") && !l.starts_with("##[endgroup]")
            })
            .collect()
    };
    let says_failed = |l: &String| {
        let low = l.to_lowercase();
        MARKS.iter().any(|m| low.contains(m))
            && !low.contains("0 failed")
            && !low.contains("failed: 0")
            && !zero_errors(&low)
            && !low.contains("potentially fixable")
    };
    // The step that failed says why first; the job's other steps (installs,
    // caches, a tool's warnings) only when it printed nothing that does.
    let step = read(&mut common::format_check::failing_step_output(logs).into_iter());
    let all = read(&mut logs.lines());
    let (lines, i) = match step.iter().position(says_failed) {
        Some(i) => (step, i),
        None => match all.iter().position(says_failed) {
            Some(i) => (all, i),
            None => return String::new(),
        },
    };
    // Only the runner's own line says it failed: the command says what.
    if lines[i].starts_with("##[error]Process completed") {
        if let Some(cmd) = common::format_check::failing_script(logs).last() {
            return common::truncate_str(&format!("`{cmd}` failed: {}", &lines[i][9..]), 400)
                .to_string();
        }
    }
    let joined = lines[i..lines.len().min(i + 4)].join(" / ");
    common::truncate_str(&joined, 400).to_string()
}

/// A summary that counts no errors (`0 errors and 1 warning`, `(0 errors,`)
/// says nothing failed.
fn zero_errors(low: &str) -> bool {
    low.match_indices("0 error")
        .any(|(i, _)| i == 0 || !low.as_bytes()[i - 1].is_ascii_digit())
}

/// Whether a pull request comment is a CI reporter's (a bot that isn't
/// CoderHelm): end-to-end and coverage reporters post the failing test's
/// name and error there, where the job's own log only says it uploaded them.
fn is_ci_reporter(c: &Value) -> bool {
    let login = c["user"]["login"].as_str().unwrap_or("");
    let bot = c["user"]["type"].as_str() == Some("Bot") || login.ends_with("[bot]");
    bot && !super::is_own_login(login) && !c["body"].as_str().unwrap_or("").trim().is_empty()
}

/// The newest CI reporter comments on the pull request (at most three).
async fn ci_reporter_comments(gh: &GitHubClient, owner: &str, repo: &str, pr: u64) -> String {
    let Ok(comments) = gh.list_issue_comments(owner, repo, pr).await else {
        return String::new();
    };
    comments
        .iter()
        .rev()
        .filter(|c| is_ci_reporter(c))
        .take(3)
        .map(|c| {
            format!(
                "--- comment by {} at {} ---\n{}",
                c["user"]["login"].as_str().unwrap_or("a bot"),
                c["created_at"].as_str().unwrap_or(""),
                common::truncate_str(c["body"].as_str().unwrap_or(""), 4000)
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// Everything a fix attempt reads about the failure, fresh each attempt: the
/// failing jobs' logs (`logs`), the failing checks' annotations and output,
/// and what CI reporters posted on the pull request.
async fn ci_evidence(
    gh: &GitHubClient,
    owner: &str,
    repo: &str,
    branch: &str,
    pr: u64,
    logs: &str,
) -> String {
    let mut out = logs.to_string();
    if !out.contains("Check run annotations:") {
        if let Ok(a) = gh.get_check_run_annotations(owner, repo, branch).await {
            if !a.trim().is_empty() {
                out.push_str("\n\nCheck run annotations and output:\n");
                out.push_str(&a);
            }
        }
    }
    let comments = ci_reporter_comments(gh, owner, repo, pr).await;
    if !comments.is_empty() {
        out.push_str("\n\nWhat CI reporters posted on the pull request (newest first):\n");
        out.push_str(&comments);
    }
    out
}

/// The next attempt's instructions after one that changed nothing: the same
/// failure, what was tried, a different approach (reproduce first), and the
/// evidence read again.
/// How hard a CI fix attempt thinks: the last attempt of a round that
/// hasn't changed the code yet runs on the strongest model, never the same
/// loop a third time.
pub(crate) fn ci_fix_effort(attempt: usize, max: usize) -> &'static str {
    if attempt > 1 && attempt >= max {
        "complex"
    } else {
        "medium"
    }
}

/// The run page's line for a lockfile repair: the cause CI printed, and
/// what regenerating came to.
pub(crate) fn lock_repair_note(cause: &str, repair: &super::generators::LockRepair) -> String {
    let then = if repair.written.is_empty() {
        "The fix round goes on from there"
    } else {
        "No model round was needed; CI decides again"
    };
    format!(
        "CI is failing because {cause}. CoderHelm {}. {then}.",
        repair.note()
    )
}

/// What CoderHelm's own guard refused in a fix round, by file.
pub(crate) fn guard_refused(guarded: &[super::write_guard::Refusal]) -> String {
    let files: Vec<String> = guarded
        .iter()
        .take(6)
        .map(|r| format!("`{}`", r.path))
        .collect();
    format!(
        "CoderHelm's own write guard refused the fix to {}",
        files.join(", ")
    )
}

/// The one failing-CI ending text: what was open, and what the record says
/// fails, said once (the same sentence used to be joined to itself).
pub(crate) fn red_ending_text(reason: &str, red: &str, pr_number: u64) -> String {
    let reason = reason.trim().trim_end_matches('.');
    let red = red.trim().trim_end_matches('.');
    let what = if reason.is_empty() || reason == red || reason.contains(red) {
        if reason.is_empty() { red } else { reason }.to_string()
    } else if red.contains(reason) {
        red.to_string()
    } else {
        format!("{reason}; {red}")
    };
    format!("{what}. Every fix and revert CoderHelm tried is on pull request #{pr_number}.")
}

/// Regenerates the lockfiles the pull request's changes call for, on the
/// pull request's branch, as one commit (`generators::repair_lockfiles`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn lock_repair_on_pr(
    state: &WorkerState,
    ticket_msg: &TicketMessage,
    github: &GitHubClient,
    branch: &str,
    (rules, repo_instructions, provider): (&[String], &str, &crate::agent::provider::ModelProvider),
    run_id: &str,
    deadline: Option<std::time::Instant>,
    nonce: usize,
) -> super::generators::LockRepair {
    let plan = plan::PlanResult {
        proposal: String::new(),
        tasks: String::new(),
        spec: String::new(),
        design: String::new(),
        repo_tasks: vec![],
        fix: None,
    };
    let file_cache = FileCache::default();
    super::generators::repair_lockfiles(
        &super::plan_coverage::Work {
            state,
            msg: ticket_msg,
            github,
            plan: &plan,
            branch,
            rules,
            repo_instructions,
            provider,
            file_cache: &file_cache,
            run_id,
            deadline,
        },
        nonce,
    )
    .await
}

/// What fails in CI, kept on the run record (`ci_cause`) so every later
/// message names it instead of "the pull request's checks".
async fn record_ci_cause(state: &WorkerState, team_id: &str, run_id: &str, cause: &str) {
    let cause = common::truncate_str(cause.trim(), 600);
    if cause.is_empty() {
        return;
    }
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET ci_cause = :c")
        .expression_attribute_values(":c", attr_s(cause))
        .send()
        .await;
}

/// What another attempt at the same failure is told. `held`: the last one
/// made a fix that wasn't pushed, and this attempt goes on from it.
pub(crate) fn next_attempt_feedback(
    base: &str,
    attempt: usize,
    max: usize,
    tried: &[String],
    fresh: &str,
    held: bool,
) -> String {
    let tried: Vec<String> = tried
        .iter()
        .enumerate()
        .map(|(i, t)| format!("- Attempt {}: {}", i + 1, t))
        .collect();
    if held {
        return format!(
            "{base}\n\nThis is CI fix attempt {attempt} of {max}. The last attempt made a fix; it \
             is on this branch and was not pushed:\n{}\n\n\
             Go on from it, never start over:\n\
             1. Deal with what held it, below. Keep the rest of the fix.\n\
             2. Run run_checks once on your last edit. Never repeat a step whose failures you \
             already have and haven't changed code for.\n\
             3. Never take this pull request's work out to make a check pass.\n\n\
             What held it:\n{fresh}",
            tried.join("\n")
        );
    }
    format!(
        "{base}\n\nThis is CI fix attempt {attempt} of {max}. No earlier attempt put a change \
         on the branch, and CI is still failing:\n{}\n\n\
         Take a different approach this time:\n\
         1. Reproduce first: call run_checks, and run the failing check's own command (the test \
         file or job the evidence names) in the sandbox, before deciding anything.\n\
         2. Read the evidence below line by line: the failing test's name, its assertion or error, \
         the file and line. CI reporters' comments often hold the failing test when the job log \
         only shows an upload step.\n\
         3. If a test this pull request added or changed fails, read that test and the code it \
         drives, and fix whichever is wrong.\n\
         4. Never call the failure the base branch's, flaky or not this pull request's unless the \
         comparison of the failing test against the base branch (above) shows it fails there \
         too; then fix the test, or the code it checks, on this branch and say so in one line \
         starting `Fails on the base branch too:`. Never take this pull request's work out to \
         make a check pass.\n\n\
         Fresh evidence:\n{fresh}",
        tried.join("\n")
    )
}

/// The pull request's section while CI fails and CoderHelm stopped fixing
/// it: the checks, the error, what was tried, what is needed.
#[cfg(test)]
pub(crate) const CI_FAILING_START: &str = common::ci_lines::FAILING_START;

/// The section names the head it was written on (`common::ci_lines`): every
/// build of the description takes it out once the head moved or its checks
/// show no failure.
pub(crate) fn ci_failing_section(
    head: &str,
    checks: &[String],
    excerpt: &str,
    tried: &[String],
    needed: &str,
) -> String {
    let names = if checks.is_empty() {
        "the repository's CI".to_string()
    } else {
        checks
            .iter()
            .map(|c| format!("`{c}`"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let mut lines = vec![format!("**CI is failing:** {names}.")];
    if !excerpt.trim().is_empty() {
        lines.push(format!(
            "- **Error:** `{}`",
            excerpt.trim().replace('`', "'")
        ));
    }
    if tried.is_empty() {
        lines.push("- **Tried:** nothing yet.".to_string());
    } else {
        lines.push(format!("- **Tried:** {}", tried.join("; ")));
    }
    lines.push(format!("- **Needed:** {}", needed.trim()));
    common::ci_lines::failing_section(head, &format!("## CI is failing\n{}", lines.join("\n")))
}

/// The description with the CI failing section in place (replacing an older
/// one), right after the ticket line.
pub(crate) fn with_ci_failing(body: &str, section: &str) -> String {
    let rest = common::ci_lines::without_failing(body);
    let first = rest.lines().next().unwrap_or("").trim().to_string();
    let ticket_first = first.starts_with("Source ticket:")
        || first.starts_with("Closes #")
        || first.starts_with("Fixes #");
    if ticket_first {
        let after = rest[rest.find('\n').unwrap_or(rest.len())..].trim_start();
        format!("{first}\n\n{section}\n\n{after}")
    } else {
        format!("{section}\n\n{}", rest.trim_start())
    }
}

/// The CI fix rounds a run ran and the fixes it pushed, as its record has
/// them (`ci_fix_attempts`, `ci_fix_commits`): what every red ending counts,
/// never the attempts of the last round alone. `held`: what keeps a fix a
/// round made from being pushed ("" when none is held).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Tally {
    pub rounds: u32,
    pub pushed: u32,
    pub held: String,
    /// A round ran out of time before it had a fix.
    pub short: bool,
}

/// [`Tally`] from the run record.
pub(crate) async fn ci_tally(state: &WorkerState, team_id: &str, run_id: &str) -> Tally {
    let held = super::held_fix::load(state, team_id, run_id).await;
    Tally {
        rounds: run_number(state, team_id, run_id, "ci_fix_attempts").await,
        pushed: run_number(state, team_id, run_id, "ci_fix_commits").await,
        held: held.why,
        short: held.out_of_time,
    }
}

/// `text` without its links: a storage or CI address means nothing to the
/// person reading the run page, and the pull request has the check's own
/// link. `(screenshot: https://…)` goes whole.
pub(crate) fn without_links(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text.trim();
    while let Some(i) = rest.find("http://").or_else(|| rest.find("https://")) {
        let (before, from) = rest.split_at(i);
        let end = from
            .find(|c: char| c.is_whitespace() || c == ')' || c == '`' || c == '"')
            .unwrap_or(from.len());
        let mut before = before.to_string();
        let mut after = &from[end..];
        // A parenthesis that held only the link (and its label) goes too.
        if let Some(open) = before.rfind('(') {
            if after.starts_with(')') && !before[open..].contains(')') {
                before.truncate(open);
                after = &after[1..];
            }
        }
        out.push_str(before.trim_end());
        rest = after;
    }
    out.push_str(rest);
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The run's reason while its pull request's CI fails, in one sentence.
/// Rounds that changed no code are said as such (`common::ci_unrelated::rounds_said`).
pub(crate) fn ci_failing_reason(checks: &[String], excerpt: &str, tally: Tally) -> String {
    let names = if checks.is_empty() {
        "the repository's CI".to_string()
    } else {
        checks.join(", ")
    };
    let mut r = format!("CI is failing: {names}");
    let excerpt = without_links(excerpt);
    if !excerpt.is_empty() {
        r.push_str(&format!(": {}", common::truncate_str(&excerpt, 240)));
    }
    let rounds =
        common::ci_unrelated::rounds_said(tally.rounds, tally.pushed, &tally.held, tally.short);
    if !rounds.is_empty() {
        r.push_str(&format!(". {rounds}"));
    }
    r
}

/// How long a failure waits for the rest of its head's checks to finish
/// before it is fixed anyway (a check can sit queued forever).
const MAX_FULL_CI_WAIT_MINUTES: i64 = 45;

/// When an event arrived, from its key (`EVENT#20261021T231915.657Z#...`).
fn event_time(sk: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    let ts = sk.strip_prefix("EVENT#")?.split('#').next()?;
    chrono::NaiveDateTime::parse_from_str(ts, "%Y%m%dT%H%M%S%.3fZ")
        .ok()
        .map(|t| t.and_utc())
}

/// The oldest CI failure among `events` has waited longer than
/// `MAX_FULL_CI_WAIT_MINUTES` for the rest of the checks.
fn waited_long_for_full_ci(events: &[RunEvent], now: chrono::DateTime<chrono::Utc>) -> bool {
    events
        .iter()
        .filter(|e| e.event_type == "ci_failed")
        .filter_map(|e| event_time(&e.sk))
        .min()
        .is_some_and(|t| (now - t).num_minutes() >= MAX_FULL_CI_WAIT_MINUTES)
}

/// Lines kept before each error marker of a job log.
const ERROR_WINDOW_LINES: usize = 80;

/// The part of a failed job's log that explains the failure. GitHub marks
/// the failing step's errors with `##[error]`; the lines just before each
/// marker are the failing step's own output. A long job (an end-to-end
/// suite, a deploy) fails mid-log and then runs its upload and comment
/// steps, so a head-and-tail cut showed only those and the fixer read the
/// wrong part. Logs without markers keep the head and the tail.
pub(crate) fn focus_failing_log(log: &str, budget: usize) -> String {
    let lines: Vec<&str> = log.lines().collect();
    let marks: Vec<usize> = lines
        .iter()
        .enumerate()
        .filter(|(_, l)| l.contains("##[error]"))
        .map(|(i, _)| i)
        .collect();
    if marks.is_empty() {
        return common::head_tail_str(log, budget);
    }
    let mut out: Vec<String> = Vec::new();
    let mut shown_to = 0usize;
    for &m in &marks {
        let from = m.saturating_sub(ERROR_WINDOW_LINES).max(shown_to);
        // The failing step's own commands, when its output is longer than
        // the window: without them nothing says which command failed.
        let step = lines[shown_to..from]
            .iter()
            .rposition(|l| l.contains("##[group]Run "))
            .map(|i| i + shown_to);
        if let Some(at) = step {
            let end = lines[at..from]
                .iter()
                .position(|l| l.contains("##[endgroup]"))
                .map_or(at, |n| at + n)
                .min(at + 14);
            out.extend(lines[at..=end].iter().map(|l| l.to_string()));
        }
        if from > shown_to {
            out.push(format!("… ({} lines not shown)", from - shown_to));
        }
        out.extend(lines[from..=m].iter().map(|l| l.to_string()));
        shown_to = m + 1;
    }
    common::head_tail_str(&out.join("\n"), budget)
}

#[cfg(test)]
mod ci_triage_tests {
    use super::*;
    use serde_json::json;
    use std::collections::{BTreeSet, HashSet};

    fn set(v: &[&str]) -> BTreeSet<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn failing_checks_are_named() {
        let checks = json!({"check_runs": [
            {"name": "Lint", "conclusion": "success"},
            {"name": "Test Suite", "conclusion": "failure"},
            {"name": "Deploy Preview", "conclusion": "timed_out"},
            {"name": "Skipped", "conclusion": "skipped"},
        ]});
        assert_eq!(
            failing_check_names(&checks),
            set(&["Deploy Preview", "Test Suite"])
        );
    }

    #[test]
    fn checks_red_on_base_are_not_this_prs() {
        let (own, base) = split_base_failures(
            &set(&["Lint", "Test Suite"]),
            &set(&["Test Suite", "Other"]),
        );
        assert_eq!(own, vec!["Lint"]);
        assert_eq!(base, vec!["Test Suite"]);
        // Everything red on base: nothing of this PR's own to fix.
        let (own, _) = split_base_failures(&set(&["Test Suite"]), &set(&["Test Suite"]));
        assert!(own.is_empty());
    }

    #[test]
    fn a_once_green_check_is_rerun_once_per_head() {
        let passed: HashSet<String> = ["Test Suite".to_string()].into();
        let failing = vec!["Test Suite".to_string()];
        assert!(should_rerun(Some("abc"), &[], &failing, &passed, false));
        // Already re-run on this head: spend the attempt.
        assert!(!should_rerun(
            Some("abc"),
            &["abc".to_string()],
            &failing,
            &passed,
            false
        ));
        // Never green on this PR: fix it, a re-run would only wait.
        assert!(!should_rerun(
            Some("abc"),
            &[],
            &["Lint".to_string()],
            &passed,
            false
        ));
        // Unknown head: can't track the one re-run.
        assert!(!should_rerun(None, &[], &failing, &passed, false));
    }

    /// A check that never passed but failed on a service outside the code
    /// (the e2e job's staging API didn't resolve) is re-run once, not
    /// "fixed"; on a head already re-run, the attempt is spent.
    #[test]
    fn an_infrastructure_failure_is_rerun_once() {
        let logs = "2030-03-11T19:50:01.0000000Z  FAIL  src/test/integration/real-server.test.ts\n\
                    2030-03-11T19:50:01.0000000Z Error: getaddrinfo ENOTFOUND search-staging.example.internal";
        let infra = looks_infra(logs);
        assert!(
            infra.as_deref().unwrap_or("").contains("ENOTFOUND"),
            "{infra:?}"
        );
        let passed: HashSet<String> = HashSet::new();
        let failing = vec!["E2E".to_string()];
        assert!(should_rerun(
            Some("abc"),
            &[],
            &failing,
            &passed,
            infra.is_some()
        ));
        assert!(!should_rerun(
            Some("abc"),
            &["abc".into()],
            &failing,
            &passed,
            true
        ));
        // A plain assertion failure is the code's: no re-run.
        assert!(
            looks_infra("expect(received).toBe(expected)\nExpected: 16\nReceived: 12").is_none()
        );
    }

    #[test]
    fn the_run_page_reads_no_storage_links() {
        let e = "`Preview checks` failed: Error: heading contrast 3.1 is below 4.5 (screenshot: https://fernway-artifacts.example.com/visual/1/plans.png)";
        let r = without_links(e);
        assert_eq!(
            r,
            "`Preview checks` failed: Error: heading contrast 3.1 is below 4.5"
        );
        assert_eq!(
            without_links("see https://example.com/a for more"),
            "see for more"
        );
        assert_eq!(without_links("no links"), "no links");
        let reason = ci_failing_reason(&["Preview checks".into()], e, Tally::default());
        assert!(!reason.contains("http"), "{reason}");
    }

    #[test]
    fn the_failure_excerpt_is_read_from_the_step_that_failed() {
        // An earlier step's output says "error" and "failed" in passing; the
        // lint step's own report is the cause.
        let logs = "2030-03-11T19:50:01.1234567Z ##[group]Run npm ci\n\
2030-03-11T19:50:01.1234567Z \u{1b}[36;1mnpm ci\u{1b}[0m\n\
2030-03-11T19:50:01.1234567Z ##[endgroup]\n\
2030-03-11T19:50:02.1234567Z (node:2166) [DEP0169] DeprecationWarning: `url.parse()` behavior is not standardized and prone to errors\n\
2030-03-11T19:50:02.1234567Z Received 1342 of 4194304 (0.0%), 0.1 MBs/sec\n\
2030-03-11T19:50:03.1234567Z retrying a failed download of fernway-icons\n\
2030-03-11T19:51:00.1234567Z ##[group]Run npm run lint\n\
2030-03-11T19:51:00.1234567Z \u{1b}[36;1mnpm run lint\u{1b}[0m\n\
2030-03-11T19:51:00.1234567Z ##[endgroup]\n\
2030-03-11T19:51:04.1234567Z /home/runner/work/shop/src/cart/total.ts\n\
2030-03-11T19:51:04.1234567Z   12:7  error  'tax' is assigned a value but never used  no-unused-vars\n\
2030-03-11T19:51:04.1234567Z ✖ 1 problem (1 error, 0 warnings)\n\
2030-03-11T19:51:05.1234567Z ##[error]Process completed with exit code 1.\n";
        let e = failure_excerpt(logs);
        assert!(
            e.contains("'tax' is assigned a value but never used"),
            "{e}"
        );
        assert!(
            !e.contains("DeprecationWarning") && !e.contains("download"),
            "{e}"
        );
    }

    #[test]
    fn the_failure_excerpt_is_the_error_not_the_upload_step() {
        let logs = "2030-03-11T19:50:00.1234567Z ##[group]Upload report\n\
                    2030-03-11T19:50:00.1234567Z Uploaded 14 files\n\
                    2030-03-11T19:49:58.1234567Z   1) [chromium] libraries.spec.ts:131 the Info heading lines up\n\
                    2030-03-11T19:49:58.1234567Z     Error: expect(received).toBeLessThanOrEqual(expected)\n\
                    2030-03-11T19:49:58.1234567Z     Expected: <= 1\n\
                    2030-03-11T19:49:58.1234567Z     Received:    32";
        let e = failure_excerpt(logs);
        assert!(
            e.starts_with("Error: expect(received).toBeLessThanOrEqual(expected)"),
            "{e}"
        );
        assert!(e.contains("Received:    32"), "{e}");
        assert_eq!(failure_excerpt("all good\n12 passed, 0 failed"), "");
    }

    #[test]
    fn ci_reporters_are_bots_other_than_coderhelm() {
        let c = |login: &str, kind: &str| json!({"user": {"login": login, "type": kind}, "body": "E2E: Playwright\n1 failed"});
        assert!(is_ci_reporter(&c("github-actions[bot]", "Bot")));
        assert!(!is_ci_reporter(&c("a-person", "User")));
    }

    /// The red-CI run: one fix attempt changed nothing. The next attempt is
    /// told what was tried, to reproduce first, and gets the evidence again;
    /// once attempts run out the pull request says exactly what fails.
    #[test]
    fn a_fix_that_changed_nothing_gets_a_different_attempt_then_a_precise_hold() {
        assert_eq!(ci_fix_attempts(), 3);
        let fb = next_attempt_feedback(
            "CI workflow failed on PR #21.",
            2,
            3,
            &["changed nothing: the log only showed the report upload".into()],
            "--- comment by e2e-reporter[bot] ---\n1 failed: libraries.spec.ts:131",
            false,
        );
        assert!(fb.contains("CI fix attempt 2 of 3"));
        assert!(fb.contains("Reproduce first: call run_checks"));
        assert!(fb.contains("- Attempt 1: changed nothing"));
        assert!(fb.contains("libraries.spec.ts:131"));
        let checks = vec!["Deploy Preview".to_string()];
        let excerpt = "Error: expect(received).toBeLessThanOrEqual(expected) / Expected: <= 1";
        let section = ci_failing_section(
            "abc1234",
            &checks,
            excerpt,
            &["3 attempts changed nothing".into()],
            "a person reads the end-to-end report",
        );
        let body = with_ci_failing("Source ticket: WEB-14\n\n## Summary\nx", &section);
        assert!(body.starts_with("Source ticket: WEB-14\n\n<!-- coderhelm:ci-failing head=abc1234 -->\n## CI is failing\n**CI is failing:** `Deploy Preview`."), "{body}");
        assert!(body.contains("- **Error:** `Error: expect(received)"));
        assert!(body.contains("## Summary\nx"));
        // Written again, it replaces the old section.
        let again = with_ci_failing(&body, &section);
        assert_eq!(again.matches(CI_FAILING_START).count(), 1);
        let reason = ci_failing_reason(
            &checks,
            excerpt,
            Tally {
                rounds: 3,
                ..Default::default()
            },
        );
        assert!(reason.starts_with("CI is failing: Deploy Preview: Error: expect"));
        assert!(
            reason.contains("3 CI fix rounds changed no code"),
            "{reason}"
        );
        assert!(!reason.contains("without getting it green"));
        // Whether it leaves draft is the ready decision's to say.
        assert!(!reason.contains("draft"), "{reason}");
    }

    #[test]
    fn the_failing_step_is_kept_not_the_steps_after_it() {
        let mut log: Vec<String> = (0..500).map(|i| format!("setup line {i}")).collect();
        log.push("  1) checkout › pays with a saved card".into());
        log.push("     Error: expected 200, got 500".into());
        log.push("##[error]Process completed with exit code 1.".into());
        log.extend((0..2000).map(|i| format!("upload report chunk {i}")));
        let focused = focus_failing_log(&log.join("\n"), 4000);
        assert!(
            focused.contains("Error: expected 200, got 500"),
            "{focused}"
        );
        assert!(focused.contains("##[error]Process completed"));
        assert!(!focused.contains("upload report chunk"));
        assert!(focused.starts_with("… ("));
    }

    #[test]
    fn a_failure_waits_for_the_full_check_set_but_not_forever() {
        let ev = |sk: &str| RunEvent {
            sk: sk.into(),
            event_type: "ci_failed".into(),
            payload: json!({}),
        };
        let t = |s: &str| {
            chrono::DateTime::parse_from_rfc3339(s)
                .unwrap()
                .with_timezone(&chrono::Utc)
        };
        let events = vec![ev("EVENT#20261021T231915.657Z#ci_failed")];
        assert!(!waited_long_for_full_ci(&events, t("2026-10-21T23:30:00Z")));
        assert!(waited_long_for_full_ci(&events, t("2026-10-22T00:05:00Z")));
        // No parsable failure time: keep waiting (the day cap still holds).
        assert!(!waited_long_for_full_ci(
            &[ev("EVENT#garbage")],
            t("2026-10-22T00:05:00Z")
        ));
    }

    #[test]
    fn a_log_without_markers_keeps_head_and_tail() {
        let log: String = (0..3000).map(|i| format!("line {i}\n")).collect();
        let focused = focus_failing_log(&log, 2000);
        assert!(focused.contains("line 0"));
        assert!(focused.contains("line 2999"));
    }
}

/// The run's record as it is now.
async fn fresh_run_record(
    state: &WorkerState,
    msg: &ResumeMessage,
) -> Result<std::collections::HashMap<String, AttributeValue>, String> {
    let read = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .consistent_read(true)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .send()
        .await;
    let item = read.map_err(|e| format!("{e:?}"))?.item;
    item.ok_or_else(|| "Run record not found".to_string())
}

/// Resume a run after receiving a webhook event (CI pass/fail, PR comment, etc).
pub async fn run(
    state: &WorkerState,
    msg: ResumeMessage,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let start = std::time::Instant::now();

    // A round waiting for GitHub is sent on in hops until its reset.
    let now = chrono::Utc::now().timestamp().max(0) as u64;
    if let Some(hop) = common::github_wait::hop(msg.github_wait.until, now) {
        if send_resume_message(state, &msg, hop).await {
            return Ok(());
        }
    }
    if msg.github_wait.waits > 0 {
        // The wait is over: the run page stops saying so.
        super::clear_github_wait(state, &msg.team_id, &msg.run_id).await;
    }

    // Load run record
    info!(run_id = %msg.run_id, table = %state.config.runs_table_name, "Loading run record");
    let run_record = match state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .send()
        .await
    {
        Ok(resp) => resp.item.ok_or("Run record not found")?,
        Err(e) => {
            error!(run_id = %msg.run_id, "Failed to load run record: {e:?}");
            return Err(format!("{e:?}").into());
        }
    };

    let status = run_record
        .get("status")
        .and_then(|v| v.as_s().ok())
        .unwrap_or(&String::new())
        .clone();

    // The run is its person's: the checks are looked at once it goes on, and
    // nothing here sets its status meanwhile.
    if matches!(status.as_str(), "awaiting_ci" | "running") {
        let again = crate::models::WorkerMessage::Resume(msg.clone());
        if super::local_run::fix_route::hold(state, &msg.team_id, &msg.run_id, &again).await? {
            return Ok(());
        }
    }

    // A person's Retry sent the run back to its red check: the fix loop
    // counts its cycles afresh, once. What the earlier fixes learned stays.
    if status == "awaiting_ci" && run_record.contains_key(run_round::RETRY_RED_CI_FIELD) {
        fresh_ci_budget(state, &msg.team_id, &msg.run_id).await;
    }

    // Only resume runs that are awaiting_ci
    if status != "awaiting_ci" {
        if status == "running" {
            // Check if the run is stale (running but no progress for > 10 min)
            let updated_at = run_record
                .get("updated_at")
                .and_then(|v| v.as_s().ok())
                .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok());
            let stale = updated_at
                .map(|t| {
                    // Must exceed the worker Lambda's max lifetime (900s): a
                    // 600s threshold let a second resume claim a run whose
                    // 12-minute implement was still alive, double-writing the
                    // same branch.
                    chrono::Utc::now().signed_duration_since(t).num_seconds() > 960
                })
                .unwrap_or(false);

            if stale {
                warn!(
                    run_id = msg.run_id,
                    "Run stuck in running state for >10min — force-resetting to awaiting_ci"
                );
                let _ = state
                    .dynamo
                    .update_item()
                    .table_name(&state.config.runs_table_name)
                    .key("team_id", attr_s(&msg.team_id))
                    .key("run_id", attr_s(&msg.run_id))
                    .update_expression("SET #s = :s, current_pass = :cp, status_run_id = :sri")
                    .condition_expression(common::run_status::not_ended("#s"))
                    .expression_attribute_names("#s", "status")
                    .expression_attribute_values(":s", attr_s("awaiting_ci"))
                    .expression_attribute_values(":cp", attr_s("awaiting_ci"))
                    .expression_attribute_values(
                        ":sri",
                        common::run_ending::working(
                            common::run_ending::Working::AwaitingCi,
                            &msg.run_id,
                        )
                        .sri_attr(),
                    )
                    // Never resurrect a cancelled run — the condition makes this
                    // force-reset a no-op once the run is cancelled.
                    .ended_values()
                    .send()
                    .await
                    .ok();
                // Fall through to normal resume logic below
            } else {
                // Run is still being processed by another invocation.
                // Don't re-queue — the safety-net resume (sent after awaiting_ci)
                // and any new webhook events will pick it up. Re-queuing here
                // causes an exponential cascade of bouncing messages.
                info!(
                    run_id = msg.run_id,
                    status, "Run is currently running — dropping resume (safety-net will cover)"
                );
                return Ok(());
            }
        } else {
            // A run handed off while red can still go green afterwards (a
            // person's push, a re-run, a flaky check passing). Record it, or
            // the run counts as "ended red" forever.
            if matches!(status.as_str(), "completed" | "merged") {
                record_late_green(state, &msg, &run_record).await;
            }
            info!(
                run_id = msg.run_id,
                status, "Run not in awaiting_ci status, skipping resume"
            );
            return Ok(());
        }
    }

    // ONE PLATFORM WRITER PER RUN: take the writer slot NOW — before ANY branch
    // write, including the squash / mark-ready fast-paths below (wall-clock cap,
    // missed-webhook CI pass) which call squash_branch, a force-push. Acquiring
    // it here (not just before the status claim) means a slot held by an
    // in-flight feedback pass defers this resume (delayed re-enqueue) instead of
    // squashing away its concurrent commit. Held to the end of the invocation;
    // the guard releases on every exit path (Drop), TTL as the crash backstop.
    let writer_holder = format!(
        "resume#{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
    );
    let mut writer_guard = None;
    for attempt in 0..5u32 {
        writer_guard = crate::passes::acquire_run_writer_guard(
            state,
            &msg.team_id,
            &msg.run_id,
            &writer_holder,
        )
        .await;
        if writer_guard.is_some() {
            break;
        }
        info!(
            run_id = msg.run_id,
            attempt, "run writer slot busy — waiting"
        );
        tokio::time::sleep(std::time::Duration::from_secs(20)).await;
    }
    let _writer_guard = match writer_guard {
        Some(g) => g,
        None => {
            // Another pass (an in-flight feedback or a concurrent resume) holds the
            // per-run writer slot. This is a TRANSIENT condition under the per-run
            // lock, NOT a failure — re-enqueue this resume with a short delay so it
            // retries once the holder releases the slot (or its TTL frees it).
            // Returning Err here would mark the run failed (the SQS handler acks the
            // message either way, so it is never actually redelivered on its own).
            info!(
                run_id = msg.run_id,
                "run writer slot busy — deferring resume via delayed re-enqueue"
            );
            send_delayed_resume(state, &msg, 120).await;
            return Ok(());
        }
    };

    // Read again: whoever had the slot meanwhile may have ended the run or
    // left a round on it.
    let run_record = match fresh_run_record(state, &msg).await {
        Ok(record) => record,
        Err(e) => {
            warn!(run_id = msg.run_id, error = %e, "The run couldn't be read again; the resume comes again");
            send_delayed_resume(state, &msg, 120).await;
            return Ok(());
        }
    };
    let status = run_record.get("status").and_then(|v| v.as_s().ok());
    if status.is_none_or(|s| s != common::run_status::AWAITING_CI) {
        if status.is_some_and(|s| matches!(s.as_str(), "completed" | "merged")) {
            record_late_green(state, &msg, &run_record).await;
        }
        info!(run_id = msg.run_id, status = ?status, "The run moved on while this waited for its writer slot");
        return Ok(());
    }

    // GitHub's hourly limit is spent for this installation (this worker or
    // another met it): no read here would be answered, and a read that
    // fails is how a round was once ended. The resume waits for the reset
    // before it asks for anything; the run is untouched.
    if let Some(until) = crate::clients::github_budget::limited_until(msg.installation_id, now) {
        if send_github_wait(
            state,
            &msg,
            common::github_wait::Cause::RateLimit,
            until.saturating_sub(now).max(1),
        )
        .await
        {
            return Ok(());
        }
    }

    // Parse created_at for wall-clock duration (spans multiple Lambda invocations)
    let created_at = run_record
        .get("created_at")
        .and_then(|v| v.as_s().ok())
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|t| t.with_timezone(&chrono::Utc));

    // A run that opened pull requests in several repositories waits on each
    // pull request's own CI and fixes each red one in rounds of its own
    // (`resume_multi_repo`, `common::repo_ci`): its record's one repo and
    // branch describe only its primary pull request.
    let pr_urls: Vec<String> = run_record
        .get("pr_urls")
        .and_then(|v| v.as_l().ok())
        .map(|l| l.iter().filter_map(|x| x.as_s().ok().cloned()).collect())
        .unwrap_or_default();
    if pr_urls.len() > 1 {
        return resume_multi_repo(state, &msg, &run_record, created_at, &start).await;
    }

    // A check's fix an earlier round took back comes back before the checks
    // are read, a failure is fixed or a parked round goes on. The checks run
    // on that first; the events stay for the next look.
    if super::green_fix::before_resume(state, &msg, &run_record).await {
        send_delayed_resume(state, &msg, 120).await;
        return Ok(());
    }

    // A fix round parked for a fresh invocation runs first, with its whole
    // budget: its own clock, never the run's.
    if let Some(pending) =
        run_round::Round::from_item(&run_record).filter(|r| r.state == run_round::State::Pending)
    {
        if pull_is_over(state, &msg, &run_record).await.is_err() {
            return Ok(());
        }
        return run_pending_round(state, &msg, &run_record, pending, created_at, &start).await;
    }

    // Wall-clock backstop: the reschedule loop has no cycle cap of its own
    // (unlike CI fixes), so a check that never concludes would keep a run in
    // awaiting_ci forever. Past the cap, hand the PR to a human as-is.
    // Age = time since the last state write (updated_at), NOT run creation:
    // a re-review on a days-old run re-enters awaiting_ci with an ancient
    // created_at, and the creation-age version finalized it instantly —
    // skipping the CI result it had just been handed.
    let age_hours = run_record
        .get("updated_at")
        .and_then(|v| v.as_s().ok())
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|t| chrono::Utc::now().signed_duration_since(t).num_hours())
        .or_else(|| created_at.map(|t| chrono::Utc::now().signed_duration_since(t).num_hours()))
        .unwrap_or(0);
    if age_hours >= MAX_AWAITING_CI_HOURS {
        warn!(
            run_id = msg.run_id,
            age_hours,
            "Run exceeded awaiting_ci wall-clock cap — finishing with the pull request open"
        );
        let repo_full = run_record
            .get("repo")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default();
        let pr_number = run_record
            .get("pr_number")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<u64>().ok())
            .unwrap_or(0);
        if let (Some((owner, name)), true) = (repo_full.split_once('/'), pr_number > 0) {
            if let Ok(github) = GitHubClient::new(
                &state.secrets.github_app_id,
                &state.secrets.github_private_key,
                msg.installation_id,
                &state.http,
            ) {
                mark_pr_ready(state, &msg.team_id, &github, owner, name, pr_number).await;
            }
        }
        super::add_progress_note(
            state,
            &msg.team_id,
            &msg.run_id,
            "CI didn't finish within 24 hours, so CoderHelm stopped waiting on it and finished the \
             run with the pull request open; the ready decision holds it until its checks pass.",
        )
        .await;
        set_run_complete(state, &msg.team_id, &msg.run_id, created_at).await;
        return Ok(());
    }

    // Load all unprocessed events
    info!(run_id = %msg.run_id, events_table = %state.config.events_table_name, "Loading events");
    let events = match load_unprocessed_events(state, &msg.team_id, &msg.run_id).await {
        Ok(evts) => evts,
        Err(e) => {
            error!(run_id = %msg.run_id, "Failed to load events: {e:?}");
            return Err(e);
        }
    };
    // The branch head right now: CI results for any older commit are stale and
    // must not be "fixed" again (that replayed failures a later push had
    // already fixed). A failed lookup filters by recency only.
    let branch_head = current_branch_head(state, &msg, &run_record).await;
    // A pull request that merged has no checks left to fix, and a closed one
    // has none for now: a failed check, or a branch that can't be read, is
    // when to ask.
    if branch_head.is_none() || events.iter().any(|e| e.event_type == "ci_failed") {
        match pull_is_over(state, &msg, &run_record).await {
            Err(()) => return Ok(()),
            // Neither the branch nor the pull request could be read: what
            // the events say is no reason for a round now.
            Ok(super::pull_ended::Pull::Unread) if branch_head.is_none() => {
                send_delayed_resume(state, &msg, 120).await;
                return Ok(());
            }
            Ok(_) => {}
        }
    }
    let (events, stale_events) = split_stale_ci_events(events, branch_head.as_deref());
    if !stale_events.is_empty() {
        info!(
            run_id = %msg.run_id,
            stale = stale_events.len(),
            head = branch_head.as_deref().unwrap_or(""),
            "Dropping stale CI events (older commit or superseded by a later result)"
        );
        mark_events_processed(state, &msg.run_id, &stale_events).await;
    }
    // Whatever moved the head (a fix round here or on a machine, a person):
    // planned work the pull request still lists is judged on it, and so is a
    // change no check could judge yet. A failed check's fix comes first, and
    // moves it again.
    if let Some(head) = branch_head.as_deref() {
        if !events.iter().any(|e| e.event_type == "ci_failed") {
            let look = Box::pin(recheck_listed_work(
                state,
                &msg,
                &run_record,
                head,
                created_at,
                &start,
            ))
            .await?;
            if look == Look::Over {
                return Ok(());
            }
            // The pull request isn't offered before the last look. What a
            // person asked meanwhile doesn't wait for it.
            if look == Look::Again && events.iter().all(|e| e.event_type == "ci_passed") {
                send_delayed_resume(state, &msg, 120).await;
                return Ok(());
            }
        }
    }
    // The ticket's outside steps CoderHelm runs (a deploy, the end-to-end
    // run, a staging migration): an approval answered or a workflow ended
    // since the last look carries them on. A failed end-to-end run goes to
    // the CI fix round; while a step is under way the run doesn't finish
    // (a CI failure is still fixed meanwhile).
    match super::outside_exec::on_resume(state, &msg, &run_record).await {
        super::outside_exec::OnResume::Failed(f) => {
            info!(
                run_id = msg.run_id,
                workflow_run_id = f.workflow_run_id,
                "Started end-to-end run failed — sending it to the CI fix round"
            );
            super::outside_exec::record_failed(state, &msg.team_id, &msg.run_id, &f).await;
            send_delayed_resume(state, &msg, 0).await;
            return Ok(());
        }
        super::outside_exec::OnResume::Waiting(line)
            if !events.iter().any(|e| e.event_type == "ci_failed") =>
        {
            info!(
                run_id = msg.run_id,
                waiting = %line,
                "An outside step waits on an approval or a workflow run — checking again later"
            );
            // The run's status says what it waits on and until when (the
            // same words each look stay one note).
            super::add_progress_note(state, &msg.team_id, &msg.run_id, &line).await;
            // The CI wait follows the head while the outside step waits: it
            // once kept a day-old head's pending checks while the pull
            // request had moved on, because this wait returned before CI
            // was ever looked at again.
            if track_ci_for_head(state, &msg, &run_record, branch_head.as_deref(), created_at).await
            {
                mark_events_processed(state, &msg.run_id, &events).await;
                return Ok(());
            }
            send_delayed_resume(state, &msg, 120).await;
            return Ok(());
        }
        _ => {}
    }
    if events.is_empty() {
        // No events — webhook may have been missed or repo has no CI.
        // Only check GitHub if we've been in awaiting_ci for >90 seconds,
        // otherwise we'd see stale check results from the previous commit.
        let updated_at = run_record
            .get("updated_at")
            .and_then(|v| v.as_s().ok())
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok());
        let secs_since_update = updated_at
            .map(|t| chrono::Utc::now().signed_duration_since(t).num_seconds())
            .unwrap_or(0);

        if secs_since_update < 90 {
            info!(
                run_id = msg.run_id,
                secs_since_update,
                "No events but run just entered awaiting_ci — waiting for CI webhooks"
            );
            send_delayed_resume(state, &msg, 90).await;
            return Ok(());
        }

        info!(
            run_id = msg.run_id,
            "No unprocessed events — checking GitHub PR status"
        );

        let repo_owner = run_record
            .get("repo")
            .and_then(|v| v.as_s().ok())
            .and_then(|r| r.split('/').next())
            .unwrap_or("")
            .to_string();
        let repo_name = run_record
            .get("repo")
            .and_then(|v| v.as_s().ok())
            .and_then(|r| r.split('/').nth(1))
            .unwrap_or("")
            .to_string();
        let branch = run_record
            .get("branch")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default();
        let pr_number = run_record
            .get("pr_number")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<u64>().ok())
            .unwrap_or(0);

        if repo_owner.is_empty() || repo_name.is_empty() || branch.is_empty() {
            info!(
                run_id = msg.run_id,
                "Missing repo/branch info, can't check CI"
            );
            return Ok(());
        }

        let github = GitHubClient::new(
            &state.secrets.github_app_id,
            &state.secrets.github_private_key,
            msg.installation_id,
            &state.http,
        )?;

        // Aggregate check state is the source of truth (see CiVerdict). A failed
        // API call yields Pending here — never a false "no checks → complete".
        // A failure made only of quarantined tests counts as green.
        let (verdict, quarantined) = evaluate_ci_verdict_with_quarantine(
            state,
            &github,
            &msg.team_id,
            &repo_owner,
            &repo_name,
            &branch,
            branch_head.as_deref(),
        )
        .await;
        if matches!(verdict, CiVerdict::NoChecks | CiVerdict::Green)
            && super::pr_care::let_go(state, &msg.run_id, super::pr_care::End::Done).await
        {
            return Ok(());
        }
        match verdict {
            CiVerdict::NoChecks => {
                // No CI workflows at all — mark PR ready and complete
                info!(
                    run_id = msg.run_id,
                    "No CI checks found — marking PR ready and completing"
                );
                super::record_ci_outcome(
                    state,
                    &msg.team_id,
                    &msg.run_id,
                    super::CiOutcome::Passed,
                )
                .await;
                ready_or_prove(
                    state,
                    &github,
                    &msg.team_id,
                    &repo_owner,
                    &repo_name,
                    pr_number,
                )
                .await;
                set_run_complete(state, &msg.team_id, &msg.run_id, created_at).await;
                return Ok(());
            }
            CiVerdict::Pending => {
                // CI still running — send another delayed resume to check again later
                info!(
                    run_id = msg.run_id,
                    "CI still in progress — scheduling re-check"
                );
                send_delayed_resume(state, &msg, 120).await;
                return Ok(());
            }
            CiVerdict::Failed => {
                // CI failed but the webhook was missed — record a synthetic event
                // and re-trigger so the next resume routes into the fix path.
                info!(
                    run_id = msg.run_id,
                    "CI failed (missed webhook) — writing the event and starting the fix"
                );
                record_synthetic_ci_failed(
                    state,
                    &msg.team_id,
                    &msg.run_id,
                    branch_head.as_deref(),
                    Some((&github, &repo_owner, &repo_name, &branch)),
                )
                .await;
                send_delayed_resume(state, &msg, 0).await;
                return Ok(());
            }
            CiVerdict::Green => {
                // All checks passed but webhook was missed — mark ready and complete
                info!(
                    run_id = msg.run_id,
                    "CI passed (missed webhook) — marking PR ready and completing"
                );
                // A green CI counts however CoderHelm learned of it: without
                // this, a fixed run that missed its webhook read "ended red".
                record_flaky_pass(state, &msg, &run_record, branch_head.as_deref()).await;
                super::record_ci_outcome(
                    state,
                    &msg.team_id,
                    &msg.run_id,
                    passed_outcome(&run_record, branch_head.as_deref()),
                )
                .await;
                if let Some(names) = &quarantined {
                    super::add_progress_note(
                        state,
                        &msg.team_id,
                        &msg.run_id,
                        &quarantine::passing_line(names),
                    )
                    .await;
                }
                super::pr::settle_unverified_by_ci(&github, &repo_owner, &repo_name, pr_number)
                    .await;
                ready_or_prove(
                    state,
                    &github,
                    &msg.team_id,
                    &repo_owner,
                    &repo_name,
                    pr_number,
                )
                .await;
                set_run_complete(state, &msg.team_id, &msg.run_id, created_at).await;
                return Ok(());
            }
        }
    }

    // Determine what happened
    let mut has_ci_pass = events.iter().any(|e| e.event_type == "ci_passed");
    let mut has_ci_fail = events.iter().any(|e| e.event_type == "ci_failed");
    let has_review_feedback = events
        .iter()
        .any(|e| e.event_type == "pr_review" || e.event_type == "pr_comment");

    info!(
        run_id = msg.run_id,
        event_count = events.len(),
        has_ci_pass,
        has_ci_fail,
        has_review_feedback,
        "Processing resume events"
    );

    // Extract run context from record
    let branch = run_record
        .get("branch")
        .and_then(|v| v.as_s().ok())
        .ok_or("Missing branch on run record")?
        .clone();
    let repo_owner = run_record
        .get("repo")
        .and_then(|v| v.as_s().ok())
        .and_then(|r| r.split('/').next())
        .unwrap_or("")
        .to_string();
    let repo_name = run_record
        .get("repo")
        .and_then(|v| v.as_s().ok())
        .and_then(|r| r.split('/').nth(1))
        .unwrap_or("")
        .to_string();
    let pr_number = run_record
        .get("pr_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    let pr_url = run_record
        .get("pr_url")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    let ticket_id = run_record
        .get("ticket_id")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    let title = run_record
        .get("title")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    let issue_number = run_record
        .get("issue_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    let base_branch = run_record
        .get("base_branch")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_else(|| "main".to_string());

    // (writer slot already held — acquired right after the awaiting_ci gate so
    // it also covers the squash fast-paths above.)

    // Quarantined tests don't fail CoderHelm's decisions: when every failing
    // check failed only on quarantined tests, there's nothing to fix and the
    // run carries on as if CI passed. Decided before claiming the run, so a
    // wait for an unread test report leaves the run untouched.
    //
    // Before that, and before any fix attempt is spent, the whole check set on
    // the CURRENT head decides (events are only wake-ups):
    //  - still running → wait for the full set: fixing on the first failure
    //    to land fed the fixer a partial set, so the stall signature drifted
    //    every cycle and never caught a loop;
    //  - green → the failure belonged to an older commit (an event without a
    //    head sha can't be judged stale otherwise): nothing to fix;
    //  - failed → checks also failing on the base branch are not this PR's;
    //    and a check that passed earlier on this PR is re-run once first.
    let mut on_base: Vec<String> = Vec::new();
    let mut red_on_base_only = false;
    if has_ci_fail && !repo_owner.is_empty() && !repo_name.is_empty() {
        if let Ok(gh) = GitHubClient::new(
            &state.secrets.github_app_id,
            &state.secrets.github_private_key,
            msg.installation_id,
            &state.http,
        ) {
            let git_ref = branch_head.as_deref().unwrap_or(&branch).to_string();
            match gh.list_ci_for_ref(&repo_owner, &repo_name, &git_ref).await {
                Ok(checks) => match ci_verdict_from_checks(&checks) {
                    CiVerdict::Pending if !waited_long_for_full_ci(&events, chrono::Utc::now()) => {
                        info!(
                            run_id = msg.run_id,
                            "A check failed but others still run on this head — waiting for the full set before fixing"
                        );
                        send_delayed_resume(state, &msg, 90).await;
                        return Ok(());
                    }
                    // A check stuck queued must not hold the fix for a day.
                    CiVerdict::Pending => {}
                    CiVerdict::Green => {
                        info!(
                            run_id = msg.run_id,
                            "The failure is not on the current head, which is green — treating CI as passed"
                        );
                        has_ci_fail = false;
                        has_ci_pass = true;
                    }
                    CiVerdict::NoChecks => {}
                    CiVerdict::Failed => {
                        let head_failing = failing_check_names(&checks);
                        let base_failing = match gh
                            .list_ci_for_ref(&repo_owner, &repo_name, &base_branch)
                            .await
                        {
                            Ok(b) => failing_check_names(&b),
                            Err(e) => {
                                warn!(run_id = msg.run_id, error = %e, "Could not read the base branch's checks");
                                Default::default()
                            }
                        };
                        let (own, base) = split_base_failures(&head_failing, &base_failing);
                        on_base = base;
                        // An end-to-end check red on the base too names a
                        // check, not a test: a different test can fail
                        // there. It is compared test by test in the fix
                        // round (`ci_repro`) before anything is called not
                        // this change's.
                        let e2e_on_base = on_base.iter().any(|c| super::e2e_reads::is_e2e_name(c));
                        red_on_base_only = own.is_empty() && !on_base.is_empty() && !e2e_on_base;
                        if !red_on_base_only
                            && try_rerun_once(
                                state,
                                &msg,
                                &gh,
                                &run_record,
                                &repo_owner,
                                &repo_name,
                                branch_head.as_deref(),
                                &events,
                                None,
                                false,
                            )
                            .await
                                == Some(Rerun::Started)
                        {
                            return Ok(());
                        }
                    }
                },
                Err(e) => {
                    warn!(run_id = msg.run_id, error = %e, "Could not read the head's checks — fixing from the events");
                }
            }
        }
    }

    let mut quarantined_only: Option<Vec<String>> = None;
    let mut blocked_on: Option<Vec<String>> = None;
    if has_ci_fail && !red_on_base_only && !repo_owner.is_empty() && !repo_name.is_empty() {
        if let Ok(gh) = GitHubClient::new(
            &state.secrets.github_app_id,
            &state.secrets.github_private_key,
            msg.installation_id,
            &state.http,
        ) {
            let git_ref = branch_head.as_deref().unwrap_or(&branch);
            let gate =
                quarantine::gate(state, &gh, &msg.team_id, &repo_owner, &repo_name, git_ref).await;
            match fail_route(gate) {
                FailRoute::Fix => {}
                FailRoute::Wait => {
                    info!(
                        run_id = msg.run_id,
                        "CI failed; waiting for the test report to tell whether only quarantined tests failed"
                    );
                    send_delayed_resume(state, &msg, 60).await;
                    return Ok(());
                }
                FailRoute::TreatAsPassed(names) => {
                    info!(
                        run_id = msg.run_id,
                        tests = ?names,
                        "Only quarantined tests failed — treating CI as passed"
                    );
                    has_ci_fail = false;
                    has_ci_pass = true;
                    quarantined_only = Some(names);
                }
                FailRoute::Blocked(lines) => {
                    info!(
                        run_id = msg.run_id,
                        "Every E2E failure is outside this change and fixed separately; no fix round"
                    );
                    blocked_on = Some(lines);
                }
            }
        }
    }

    // If another Resume Lambda already claimed it, this fails and we exit.
    if !claim_waiting(state, &msg.team_id, &msg.run_id).await {
        info!(
            run_id = msg.run_id,
            "Could not claim run (already picked up by another Resume), skipping"
        );
        return Ok(());
    }

    let FixContext {
        mut ticket_msg,
        provider,
        github,
        mut usage,
        rules,
        repo_instructions,
    } = fix_context(
        state,
        &msg,
        &run_record,
        &FixTarget {
            owner: &repo_owner,
            repo: &repo_name,
            base_branch: &base_branch,
            ticket_id: &ticket_id,
            title: &title,
            issue_number,
        },
    )
    .await?;

    // Collect any review feedback (comments on the PR) — useful for both CI fix and review paths
    let review_feedback = collect_review_feedback(&events);

    if has_ci_fail {
        // A workflow failed — try to fix. A failure takes precedence over any
        // pass: on a multi-workflow repo (e.g. Lint + Test Suite),
        // Lint passing must NOT mask Test Suite failing. The old guard
        // (`has_ci_fail && !has_ci_pass`) skipped this path whenever any workflow
        // passed, shipping red PRs as "completed" (run 01KZ5AJW).
        if !on_base.is_empty() {
            super::record_ci_outcome(
                state,
                &msg.team_id,
                &msg.run_id,
                super::CiOutcome::RedOnBase(on_base.clone()),
            )
            .await;
        }
        if let Some(lines) = &blocked_on {
            // The failures aren't this change's: they are fixed in a
            // separate pull request, and this one waits for it as a draft.
            super::add_progress_note(state, &msg.team_id, &msg.run_id, &lines.join(" ")).await;
            super::record_ci_outcome(
                state,
                &msg.team_id,
                &msg.run_id,
                super::CiOutcome::HandedOff(super::GaveUp::UnrelatedTest),
            )
            .await;
            mark_events_processed(state, &msg.run_id, &events).await;
            complete_run_with_status(
                state,
                &ticket_msg,
                &msg.run_id,
                "completed",
                &pr_url,
                pr_number,
                &branch,
                &usage,
                wall_clock_secs(created_at, &start),
            )
            .await?;
            return Ok(());
        }
        if red_on_base_only {
            // Every failing check fails on the base branch too: red before
            // this PR. Not a fix attempt, and not CoderHelm's to "fix". The
            // comparison is kept on the run first (`ci_repro`).
            if let Some(h) = branch_head.as_deref().filter(|h| !h.is_empty()) {
                super::ci_repro::from_ci(state, &github, &ticket_msg, &msg.run_id, h, &on_base)
                    .await;
            }
            info!(
                run_id = msg.run_id,
                checks = ?on_base,
                "CI is red only on checks that fail on the base branch too — finishing"
            );
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &format!(
                    "CI is red only on checks that also fail on {base_branch} ({}), so this pull request didn't cause them. CoderHelm finished the run with this change's own work done; those checks are the base branch's to fix.",
                    on_base.join(", ")
                ),
            )
            .await;
            super::record_ci_outcome(
                state,
                &msg.team_id,
                &msg.run_id,
                super::CiOutcome::HandedOff(super::GaveUp::RedOnBase),
            )
            .await;
            mark_events_processed(state, &msg.run_id, &events).await;
            mark_pr_ready(
                state,
                &msg.team_id,
                &github,
                &repo_owner,
                &repo_name,
                pr_number,
            )
            .await;
            complete_run_with_status(
                state,
                &ticket_msg,
                &msg.run_id,
                "completed",
                &pr_url,
                pr_number,
                &branch,
                &usage,
                wall_clock_secs(created_at, &start),
            )
            .await?;
            return Ok(());
        }
        // A failure the CI fix round already showed isn't this change's,
        // red again after its one re-run on the same head: classified, no
        // fix round (`common::ci_unrelated`).
        let head_now = branch_head.clone().unwrap_or_default();
        if let Some(s) = load_unrelated(state, &msg.team_id, &msg.run_id)
            .await
            .filter(|s| {
                s.rerun == common::ci_unrelated::Rerun::Started
                    && s.on(&head_now)
                    && failing_workflows(&events)
                        .iter()
                        .all(|c| s.checks.is_empty() || s.checks.contains(c))
            })
        {
            return finish_unrelated(
                state,
                &ticket_msg,
                &msg.run_id,
                &github,
                &PrRef {
                    owner: &repo_owner,
                    repo: &repo_name,
                    branch: &branch,
                    number: pr_number,
                    url: &pr_url,
                },
                &usage,
                wall_clock_secs(created_at, &start),
                &events,
                s,
            )
            .await;
        }
        info!(run_id = msg.run_id, "CI failed — attempting fix");
        super::record_ci_outcome(
            state,
            &msg.team_id,
            &msg.run_id,
            super::CiOutcome::FixAttempt,
        )
        .await;

        // Collect failure logs from events
        let failure_logs = collect_ci_failure_info(&events);

        // Download actual workflow logs via GitHub API
        // Collect all genuinely failed workflow run IDs (skip "skipped" conclusions)
        let failed_run_ids: Vec<u64> = events
            .iter()
            .filter(|e| e.event_type == "ci_failed")
            .filter(|e| {
                let conclusion = e.payload["conclusion"].as_str().unwrap_or("");
                conclusion == "failure" || conclusion == "timed_out"
            })
            .filter_map(|e| e.payload["workflow_run_id"].as_u64())
            .collect();

        let mut all_logs = Vec::new();
        // Set when the installation can't read Actions: said once, in the
        // fix's context, instead of a failed download per run.
        let mut logs_note: Option<String> = None;
        for wf_run_id in &failed_run_ids {
            match github
                .get_workflow_run_logs(&repo_owner, &repo_name, *wf_run_id)
                .await
            {
                Ok(l) => {
                    // The failing step's own output (see focus_failing_log);
                    // head+tail when the log has no error markers, since
                    // compile cascades put the root cause at the head.
                    let budget = MAX_LOG_CHARS / failed_run_ids.len().max(1);
                    all_logs.push(focus_failing_log(&l, budget));
                }
                Err(e) if e.to_string() == crate::clients::github::actions_unreadable() => {
                    logs_note = Some(e.to_string());
                    break;
                }
                Err(e) => {
                    warn!(
                        workflow_run_id = wf_run_id,
                        "Failed to download workflow logs: {e}"
                    );
                }
            }
        }

        // No job log read: the fixer reproduces the failure locally first.
        let logs_unread = all_logs.is_empty();
        let logs = if !all_logs.is_empty() {
            all_logs.join("\n\n--- Next workflow ---\n\n")
        } else {
            // Fallback: fetch annotations from failed check runs (uses checks:read, not actions:read)
            if logs_note.is_none() {
                warn!("No workflow logs available — falling back to check run annotations");
            }
            let found = match github
                .get_check_run_annotations(&repo_owner, &repo_name, &branch)
                .await
            {
                Ok(annotations) if !annotations.is_empty() => {
                    info!(
                        run_id = msg.run_id,
                        len = annotations.len(),
                        "Got check run annotations as fallback"
                    );
                    format!("{failure_logs}\n\nCheck run annotations:\n{annotations}")
                }
                _ => failure_logs.clone(),
            };
            match &logs_note {
                Some(note) => format!("{note}\n\n{found}"),
                None => found,
            }
        };

        // Every attempt reads the whole failure: the jobs' logs, the failing
        // checks' annotations and output, and what CI reporters posted on the
        // pull request (an end-to-end job's log can show only its upload step).
        let job_logs = logs;
        let logs = ci_evidence(
            &github,
            &repo_owner,
            &repo_name,
            &branch,
            pr_number,
            &job_logs,
        )
        .await;
        // Flaky or broken: before any code changes for the failure, it is
        // judged against the files this pull request changed and the
        // repository's record of checks that fail and pass on one commit
        // (`flaky`). A failure on the runner or a service, or of a check
        // with such a record that names no changed file, is re-run once and
        // the pull request says so. When GitHub won't let CoderHelm re-run
        // it, the pull request says that too, and no code changes for a
        // check with a flaky record.
        let failing_wf = failing_workflows(&events);
        // A deploy step that hit the cloud account's limit: not the change's
        // failure, and nothing a re-run or a code change gets past. The pull
        // request says so, names what frees it, and moves on with its work
        // whole; no fix round is spent on it.
        if let Some(line) = looks_account_limit(&logs) {
            let workflows: Vec<String> = github
                .list_directory(&repo_owner, &repo_name, ".github/workflows", &branch)
                .await
                .map(|e| e.into_iter().map(|d| d.path).collect())
                .unwrap_or_default();
            let note = account_limit_note(&failing_wf, &line, &cleanup_workflows(&workflows));
            info!(run_id = msg.run_id, checks = ?failing_wf, line = %line, "CI failed on the cloud account's limit — no fix round, the pull request says why");
            super::flaky::note_on_pr(&github, &repo_owner, &repo_name, pr_number, note.clone())
                .await;
            super::add_progress_note(state, &msg.team_id, &msg.run_id, &note).await;
            super::record_ci_outcome(
                state,
                &msg.team_id,
                &msg.run_id,
                super::CiOutcome::HandedOff(super::GaveUp::UnrelatedTest),
            )
            .await;
            super::pr_watch::mark_ci_head(
                state,
                &msg.team_id,
                &msg.run_id,
                branch_head.as_deref().unwrap_or_default(),
            )
            .await;
            mark_events_processed(state, &msg.run_id, &events).await;
            mark_pr_ready(
                state,
                &msg.team_id,
                &github,
                &repo_owner,
                &repo_name,
                pr_number,
            )
            .await;
            complete_run_with_status(
                state,
                &ticket_msg,
                &msg.run_id,
                "completed",
                &pr_url,
                pr_number,
                &branch,
                &usage,
                wall_clock_secs(created_at, &start),
            )
            .await?;
            return Ok(());
        }
        // A machine that ran the failing check three times and saw it pass
        // (or saw no failure and CI's log shows an infrastructure line)
        // asks for one rerun on the server, never a fix.
        let infra = looks_infra(&logs).or(super::local_run::evidence::take_rerun_reason(
            state,
            &msg.team_id,
            &msg.run_id,
        )
        .await);
        let (judgement, touch) = super::flaky::judge(
            state,
            &github,
            &super::flaky::Failure {
                team_id: &msg.team_id,
                owner: &repo_owner,
                repo: &repo_name,
                pr: pr_number,
                failing: &failing_wf,
                on_base: &on_base,
                logs: &logs,
                infra: infra.as_deref(),
            },
        )
        .await;
        let known_flaky = infra.is_none() && judgement.none_ours();
        let mut logs = logs;
        if infra.is_some() || known_flaky {
            let rerun = try_rerun_once(
                state,
                &msg,
                &github,
                &run_record,
                &repo_owner,
                &repo_name,
                branch_head.as_deref(),
                &events,
                infra.clone(),
                known_flaky,
            )
            .await;
            match after_rerun_try(rerun.as_ref(), known_flaky) {
                NotOursNext::Wait | NotOursNext::Finish => {
                    let rerun = rerun.unwrap_or(Rerun::NotActions);
                    super::flaky::note_on_pr(
                        &github,
                        &repo_owner,
                        &repo_name,
                        pr_number,
                        common::flaky_checks::section(&judgement, &base_branch, &rerun, &touch),
                    )
                    .await;
                    if rerun == Rerun::Started {
                        if let Some(line) = &infra {
                            super::flaky::observe(
                                state,
                                &msg.team_id,
                                &format!("{repo_owner}/{repo_name}"),
                                &failing_wf,
                                &common::flaky_checks::Observation {
                                    kind: common::flaky_checks::Kind::Infra,
                                    at: chrono::Utc::now().to_rfc3339(),
                                    pr: pr_number,
                                    sha: branch_head.clone().unwrap_or_default(),
                                    line: line.clone(),
                                },
                            )
                            .await;
                        }
                        // The re-run's result wakes the run: it waits for CI
                        // again, not as "running" until a sweep resets it.
                        set_run_awaiting_ci(
                            state,
                            &ticket_msg,
                            &msg.run_id,
                            &pr_url,
                            pr_number,
                            &branch,
                            &usage,
                            wall_clock_secs(created_at, &start),
                        )
                        .await?;
                        return Ok(());
                    }
                    // No re-run could start and the check is not this
                    // change's: the run finishes with its own work done, as
                    // it does for a check that is red on the base branch.
                    info!(
                        run_id = msg.run_id,
                        checks = ?failing_wf,
                        ?rerun,
                        "CI is red only on checks with a flaky record that name no changed file; no re-run could start — finishing without changing code"
                    );
                    super::add_progress_note(
                        state,
                        &msg.team_id,
                        &msg.run_id,
                        &super::flaky::progress_note(&judgement, &rerun),
                    )
                    .await;
                    super::record_ci_outcome(
                        state,
                        &msg.team_id,
                        &msg.run_id,
                        super::CiOutcome::HandedOff(super::GaveUp::UnrelatedTest),
                    )
                    .await;
                    super::pr_watch::mark_ci_head(
                        state,
                        &msg.team_id,
                        &msg.run_id,
                        branch_head.as_deref().unwrap_or_default(),
                    )
                    .await;
                    mark_events_processed(state, &msg.run_id, &events).await;
                    mark_pr_ready(
                        state,
                        &msg.team_id,
                        &github,
                        &repo_owner,
                        &repo_name,
                        pr_number,
                    )
                    .await;
                    complete_run_with_status(
                        state,
                        &ticket_msg,
                        &msg.run_id,
                        "completed",
                        &pr_url,
                        pr_number,
                        &branch,
                        &usage,
                        wall_clock_secs(created_at, &start),
                    )
                    .await?;
                    return Ok(());
                }
                NotOursNext::Fix => {
                    // It failed again after its re-run, or the failure is an
                    // infrastructure one no re-run could start for: the fix
                    // round reads it, with what the record says.
                    let note = common::flaky_checks::fixer_note(&judgement);
                    if !note.is_empty() {
                        logs = format!("{note}\n\n{logs}");
                    }
                }
            }
        }

        // The failure as its own report says (the failing test, its error,
        // the screenshot), and the failing test run against the base
        // branch's deployment and this pull request's: on record before any
        // fix, revert or "not this change's" (`ci_repro`).
        let repro_head = branch_head.clone().unwrap_or_default();
        let evidence = match failing_wf.first() {
            Some(check) => {
                super::ci_repro::read_failure(
                    &github,
                    &repo_owner,
                    &repo_name,
                    pr_number,
                    check,
                    &logs,
                )
                .await
            }
            None => None,
        };
        if !repro_head.is_empty() {
            // The machine reproduces the failing check itself in its round.
            let there = super::local_run::machine_checks::load(state, &msg.team_id, &msg.run_id)
                .await
                .is_some();
            if let Some(ev) = evidence.as_ref().filter(|e| !there && !e.tests.is_empty()) {
                if super::round::may_start(start, std::time::Instant::now()) {
                    super::ci_repro::compare(
                        state,
                        &ticket_msg,
                        &github,
                        &provider,
                        &msg.run_id,
                        (pr_number, &branch, &repro_head),
                        ev,
                    )
                    .await;
                }
            }
            super::ci_repro::from_ci(
                state,
                &github,
                &ticket_msg,
                &msg.run_id,
                &repro_head,
                &failing_wf,
            )
            .await;
        }
        let repro = super::ci_repro::load(state, &msg.team_id, &msg.run_id).await;
        let repro_brief = common::ci_repro::brief(evidence.as_ref(), &repro, &repro_head);
        // What the pull request and the run say fails: the report's test and
        // error when it was read, never a line of the workflow script.
        let excerpt_line = evidence
            .as_ref()
            .map(|e| e.line())
            .unwrap_or_else(|| failure_excerpt(&logs));
        // CI's job log couldn't be read: the fixer gets the owning packages'
        // own commands to reproduce the failure in the sandbox, never a
        // reason to stop (`common::push_gate::logs_unread_brief`).
        let logs_brief = if logs_unread {
            let changed = github
                .compare_changed_files(&repo_owner, &repo_name, &base_branch, &branch)
                .await
                .unwrap_or_default();
            let cmds: Vec<String> = super::push_checks::package_steps(
                &github,
                &repo_owner,
                &repo_name,
                &branch,
                &changed,
            )
            .await
            .steps
            .into_iter()
            .map(|s| s.cmd)
            .collect();
            common::push_gate::logs_unread_brief(&failing_wf, &cmds)
        } else {
            String::new()
        };
        // The screenshot the failure comment carries is the fixer's to see.
        if let Some(shot) = evidence.as_ref().and_then(|e| e.shots.first()) {
            if let Some(img) =
                super::ci_repro::screenshot(state, &msg.team_id, &msg.run_id, shot).await
            {
                ticket_msg.image_attachments.push(img);
            }
        }

        // Load checkpoint for review cycle count
        let cycle = load_cycle_from_checkpoint(state, &msg.team_id, &msg.run_id).await;

        // What fails, on the run record: every later message names it.
        let lock_cause = common::lockfile_sync::cause(&common::lockfile_sync::mismatches(&logs));
        let format_cause = lock_cause
            .is_none()
            .then(|| super::format_fix::cause(&logs))
            .flatten();
        record_ci_cause(
            state,
            &msg.team_id,
            &msg.run_id,
            lock_cause
                .as_deref()
                .or(format_cause.as_deref())
                .unwrap_or(&excerpt_line),
        )
        .await;
        // A lockfile out of sync with its manifest is repaired by code:
        // each package manager writes its own lockfile in the sandbox and
        // the result is one commit on the pull request. No model round, and
        // before the fix budget and the stall check: it is not a guess that
        // can repeat (a second repair of the same files writes nothing).
        let mut lock_tried = false;
        let mut lock_context = String::new();
        let mut written_by_code = false;
        if let Some(cause) = &lock_cause {
            lock_tried = true;
            let repair = lock_repair_on_pr(
                state,
                &ticket_msg,
                &github,
                &branch,
                (&rules, &repo_instructions, &provider),
                &msg.run_id,
                Some(super::round::deadline(start)),
                cycle,
            )
            .await;
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &lock_repair_note(cause, &repair),
            )
            .await;
            written_by_code = !repair.written.is_empty();
            lock_context = format!(
                "\n\nLockfiles: CI says {cause}. CoderHelm ran each package manager's own \
                 lockfile command in the sandbox: {}. Never write a lockfile by hand; change \
                 the manifest so its package manager can resolve it, then call run_codegen.",
                repair.note()
            );
        }
        // Formatting is the same: the formatter CI checks with writes the
        // changed files (`format_fix`), before any model round and without an
        // attempt. A model once spent every attempt on it, one edit at a
        // time.
        let mut format_tried = false;
        if let Some(cause) = &format_cause {
            format_tried = true;
            let done = super::format_fix::repair(
                &super::generators::LockWork {
                    state,
                    msg: &ticket_msg,
                    github: &github,
                    branch: &branch,
                    run_id: &msg.run_id,
                    deadline: Some(super::round::deadline(start)),
                    provider: &provider,
                },
                cycle,
            )
            .await;
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &super::format_fix::repair_note(cause, &done),
            )
            .await;
            written_by_code = !done.written.is_empty();
            lock_context = format!(
                "\n\nFormatting: {cause}. CoderHelm {}. If it is still wrong, run the \
                 repository's formatter in its writing form on those files and commit all of its \
                 output.",
                done.note()
            );
        }
        if written_by_code {
            super::record_ci_outcome(
                state,
                &msg.team_id,
                &msg.run_id,
                super::CiOutcome::FixCommitted,
            )
            .await;
            save_checkpoint(
                state,
                &msg.team_id,
                &msg.run_id,
                "pr",
                &branch,
                (cycle + 1) as u8,
                &usage,
            )
            .await;
            mark_events_processed(state, &msg.run_id, &events).await;
            if set_run_awaiting_ci(
                state,
                &ticket_msg,
                &msg.run_id,
                &pr_url,
                pr_number,
                &branch,
                &usage,
                wall_clock_secs(created_at, &start),
            )
            .await?
            {
                send_delayed_resume(state, &msg, 120).await;
            }
            return Ok(());
        }
        // Red on a check that is green on the base: before any model round,
        // the files the pull request changes are compared with the base, and
        // a mode CoderHelm's own commits dropped is put back in one commit
        // (`mode_repair::on_red`). A sandbox `chmod` never reached the
        // commit, and a restore once wrote every file plain.
        if failing_wf.iter().any(|c| !on_base.contains(c)) {
            if let Some(done) = mode_cause(
                state,
                &msg,
                &ticket_msg,
                &github,
                &PrRef {
                    owner: &repo_owner,
                    repo: &repo_name,
                    branch: &branch,
                    number: pr_number,
                    url: &pr_url,
                },
                &usage,
                wall_clock_secs(created_at, &start),
                &events,
            )
            .await
            {
                return done;
            }
        }
        // A red check that names missing content, data or a migration is
        // read before any fix round, so it never spends the budget
        // (`common::content_gap`): a failing test that waits only on the
        // change's own content step CoderHelm can't run ends the CI loop
        // with that step before merge; any other content gap has the round
        // make the code tolerate it first.
        let gap_text = format!("{excerpt_line}\n{logs}");
        let test_failed = evidence.as_ref().is_some_and(|e| !e.tests.is_empty());
        let mut content_brief = String::new();
        match content_verdict(state, &msg.team_id, &msg.run_id, &gap_text, test_failed).await {
            common::content_gap::Verdict::AwaitsStep { gap, step } => {
                super::round::clear(state, &msg.team_id, &msg.run_id).await;
                let check = failing_wf.first().cloned().unwrap_or_default();
                return finish_awaits_content(
                    state,
                    &ticket_msg,
                    &msg.run_id,
                    &github,
                    &PrRef {
                        owner: &repo_owner,
                        repo: &repo_name,
                        branch: &branch,
                        number: pr_number,
                        url: &pr_url,
                    },
                    &usage,
                    wall_clock_secs(created_at, &start),
                    &events,
                    (&gap, &step, &check, branch_head.as_deref().unwrap_or("")),
                )
                .await;
            }
            common::content_gap::Verdict::TolerateFirst(gap) => {
                content_brief = common::content_gap::tolerance_brief(&gap);
            }
            common::content_gap::Verdict::NotContent => {}
        }
        // A red an earlier run on this ticket read as a change outside the
        // repository or a permission the app lacks, met again: the same
        // reading ends the loop before a fix round is claimed, unless the
        // branch now changes what it names (`common::red_reach::before_round`).
        let reach_check = failing_wf.first().cloned().unwrap_or_default();
        let reach_error = evidence
            .as_ref()
            .map(|e| e.error.clone())
            .filter(|e| !e.trim().is_empty())
            .unwrap_or_else(|| excerpt_line.clone());
        let readings = load_reach_readings(state, &msg.team_id, &ticket_msg.ticket_id).await;
        if !readings.is_empty() {
            let changed = github
                .compare_changed_files(&repo_owner, &repo_name, &base_branch, &branch)
                .await
                .unwrap_or_default();
            let red = common::red_reach::Red {
                check: &reach_check,
                error: &reach_error,
                repo: &repo_name,
                changed: &changed,
                red_on_default: failing_wf.iter().any(|c| on_base.contains(c)),
            };
            if let Some(reach) = common::red_reach::before_round(&red, &readings) {
                super::round::clear(state, &msg.team_id, &msg.run_id).await;
                return finish_reach(
                    state,
                    &ticket_msg,
                    &msg.run_id,
                    &github,
                    &PrRef {
                        owner: &repo_owner,
                        repo: &repo_name,
                        branch: &branch,
                        number: pr_number,
                        url: &pr_url,
                    },
                    (&usage, wall_clock_secs(created_at, &start)),
                    &events,
                    (&reach, &red, branch_head.as_deref().unwrap_or(""), true),
                )
                .await;
            }
        }
        // A round that didn't finish on this same head left its work on
        // the WIP branch: this round goes on from it instead of resetting
        // that branch to the head and doing the work again. Asked before
        // anything is counted: a look GitHub didn't answer is no attempt.
        let carried = match super::round::carried(&github, &repo_owner, &repo_name, &branch).await {
            Ok(wip) => wip,
            Err(e) => {
                warn!(run_id = msg.run_id, error = %e, "Could not read whether an earlier fix is left; looking again shortly");
                if set_run_awaiting_ci(
                    state,
                    &ticket_msg,
                    &msg.run_id,
                    &pr_url,
                    pr_number,
                    &branch,
                    &usage,
                    wall_clock_secs(created_at, &start),
                )
                .await?
                {
                    send_delayed_resume(state, &msg, 120).await;
                }
                return Ok(());
            }
        };
        // Halt-on-no-progress: if the SAME failure keeps recurring, the fixes
        // aren't working (noop commits, placeholder stubs, wrong fixes). Stop
        // churning the PR and end on CoderHelm's own typed stop with what
        // fails (`hand_off_red_ci`); this fires long before the coarse cycle
        // cap above.
        let (idle, stalled) =
            check_and_record_stall(state, &msg.team_id, &msg.run_id, &gap_text).await;
        if stalled {
            warn!(
                run_id = msg.run_id,
                "CI fixes stalled on the same failure — the run ends with what fails"
            );
            return hand_off_red_ci(
                state,
                &msg,
                &ticket_msg,
                &github,
                &PrRef {
                    owner: &repo_owner,
                    repo: &repo_name,
                    branch: &branch,
                    number: pr_number,
                    url: &pr_url,
                },
                &usage,
                wall_clock_secs(created_at, &start),
                &events,
                super::GaveUp::Stalled,
                &excerpt_line,
                &["the same failure came back after each fix".to_string()],
                "The same failure came back after each different fix CoderHelm pushed; each fix and CI's answer to it are listed on the pull request. The next step is a look at the cause these fixes missed, on this branch, or Retry once something outside it changed.",
            )
            .await;
        }

        // Another cycle while the fixes make progress (`run_round`'s rule):
        // past the usual count only while the last cycle changed what fails.
        let over_cycle = !run_round::ci_cycle_goes_on(cycle as u32, MAX_CI_FIX_CYCLES as u32, idle);
        // Atomically claim a shared auto-fix slot (skipped when the cycle cap has
        // already tripped, so we don't consume a slot on the way out).
        let claimed = !over_cycle
            && super::claim_auto_fix_slot_upto(
                state,
                &msg.team_id,
                &msg.run_id,
                run_round::ci_push_cap(super::MAX_AUTO_FIX_PUSHES, idle),
            )
            .await;
        if over_cycle || !claimed {
            warn!(
                run_id = msg.run_id,
                cycle, "Fix budget reached — the run ends with what fails"
            );
            return hand_off_red_ci(
                state,
                &msg,
                &ticket_msg,
                &github,
                &PrRef {
                    owner: &repo_owner,
                    repo: &repo_name,
                    branch: &branch,
                    number: pr_number,
                    url: &pr_url,
                },
                &usage,
                wall_clock_secs(created_at, &start),
                &events,
                super::GaveUp::Budget,
                &excerpt_line,
                &[format!("{cycle} fix cycle(s) on this pull request")],
                "CoderHelm stopped at its ceiling of automatic fixes for this pull request, after its last fixes stopped moving CI's result; each fix and CI's answer to it are listed on the pull request. Retry lets it go on from there, or fix the check on this branch.",
            )
            .await;
        }

        // Two pushed fixes per failing test (`common::push_gate::FixLedger`):
        // a test still red after them stops the rounds, named with its error
        // on the pull request and the run. No more pushes, and never a
        // rollback of the branch.
        let failing_keys = super::push_checks::failing_keys(
            evidence.as_ref().map_or(&[][..], |e| &e.tests[..]),
            &logs,
            &failing_wf,
        );
        let ledger = super::push_checks::load_ledger(state, &msg.team_id, &msg.run_id).await;
        // Only when the last cycle made no progress elsewhere: while other
        // failures change, the loop goes on by its next route.
        if let Some(stop) = ledger
            .stop(&failing_keys)
            .filter(|_| run_round::test_cap_stops(idle))
        {
            let error = evidence
                .as_ref()
                .map(|e| e.error.clone())
                .filter(|e| !e.trim().is_empty())
                .unwrap_or_else(|| excerpt_line.clone());
            let text = stop.text(&error);
            warn!(
                run_id = msg.run_id,
                test = stop.test,
                "A failing test stayed red after two pushed fixes: the fix rounds stop"
            );
            return hand_off_red_ci(
                state,
                &msg,
                &ticket_msg,
                &github,
                &PrRef {
                    owner: &repo_owner,
                    repo: &repo_name,
                    branch: &branch,
                    number: pr_number,
                    url: &pr_url,
                },
                &usage,
                wall_clock_secs(created_at, &start),
                &events,
                super::GaveUp::Stalled,
                &excerpt_line,
                std::slice::from_ref(&text),
                &text,
            )
            .await;
        }

        // Implement fix
        let repo_full = format!("{repo_owner}/{repo_name}");
        let ci_fix = super::webhooks::CiFix {
            team_id: &msg.team_id,
            run_id: &msg.run_id,
            repo: &repo_full,
            pr_number,
            branch: &branch,
            attempt: cycle + 1,
        };
        let failing_checks: Vec<String> = events
            .iter()
            .filter(|e| e.event_type == "ci_failed")
            .filter_map(|e| e.payload["workflow_name"].as_str().map(str::to_string))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        super::webhooks::emit_ci_fix_started(state, &ci_fix, &failing_checks).await;
        let pass_start = std::time::Instant::now();
        let usage_before = usage.clone();
        // A red check with its error is new evidence on a shipped run: a stop
        // that shipped the work (its tasks done) never keeps this round from
        // starting. The round's own bounds (the fix ledger, the pushes, the
        // run's ceiling) still hold.
        super::run_guard::lift_shipped_stop(state, &msg.team_id, &msg.run_id).await;
        super::update_pass(state, &msg.team_id, &msg.run_id, "implement").await?;

        let plan_result = plan::PlanResult {
            proposal: String::new(),
            tasks: String::new(),
            spec: String::new(),
            design: String::new(),
            repo_tasks: vec![],
            fix: None,
        };
        let file_cache = FileCache::default();

        // Include review feedback if any PR comments arrived alongside CI failure
        let review_context = if review_feedback.is_empty() {
            String::new()
        } else {
            format!(
                "\n\nPR review comments (also address if relevant):\n{}",
                common::untrusted::review_comments(&review_feedback)
            )
        };
        // A check red on the base too is left alone, except an end-to-end
        // one: its failing test is compared with the base below.
        let base_plain: Vec<&String> = on_base
            .iter()
            .filter(|c| !super::e2e_reads::is_e2e_name(c))
            .collect();
        let base_note = if base_plain.is_empty() {
            String::new()
        } else {
            format!(
                "\n\nThese checks also fail on {base_branch}, so this PR did not cause them. \
                 Leave them alone: {}.",
                base_plain
                    .iter()
                    .map(|c| c.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };

        let mut feedback = format!(
            "CI workflow failed on PR #{pr_number} (branch: {branch}). Fix the failures.\n\n\
             {CI_FIX_RULES}\
             Failure summary:\n{failure_logs}{repro_brief}{logs_brief}\
             {}{review_context}{base_note}{lock_context}",
            run_round::logs_part(&logs)
        );
        // The same failure met again with no progress: this round is told
        // what the last one concluded and takes another approach
        // (`common::content_gap::repeat_brief`), before the stall halt.
        let repeats = run_number(state, &msg.team_id, &msg.run_id, "stall_count").await;
        if repeats > 0 {
            let last = run_text(state, &msg.team_id, &msg.run_id, "last_fix_account").await;
            let gap = common::content_gap::names_gap(&gap_text);
            feedback.push_str(&common::content_gap::repeat_brief(
                repeats,
                &last,
                gap.as_ref(),
            ));
        }
        feedback.push_str(&content_brief);
        // The round's verdict on what the failure needs, read after it
        // (`common::content_gap::after_round`).
        feedback.push_str(common::content_gap::CAUSE_ASK);
        // Where the fix lives, typed (`common::red_reach::after_round`).
        feedback.push_str(common::red_reach::ASK);

        // The CI fix is a round of its own (common::run_round): its own
        // budget, on the run record while it works, and parked for a fresh
        // invocation when this one has too little left to finish it.
        let round_base = match branch_head.as_deref() {
            Some(h) if !h.is_empty() => h.to_string(),
            _ => super::round::branch_head(&github, &repo_owner, &repo_name, &branch).await,
        };
        // What CI reported and what held an earlier fix (`held_fix`): the
        // push gate and the round's next steps read it.
        let held = super::held_fix::load(state, &msg.team_id, &msg.run_id)
            .await
            .begin(
                &format!("{repo_owner}/{repo_name}"),
                evidence.as_ref().map_or(&[][..], |e| &e.tests[..]),
                &logs,
                &failing_keys,
                !carried.is_empty(),
            )
            // What CI said after the last pushed fix: the result it is
            // judged by, kept with what that fix changed.
            .ci_said(&excerpt_line);
        super::held_fix::save(state, &msg.team_id, &msg.run_id, &held).await;
        if !carried.is_empty() {
            feedback = format!("{feedback}\n\n{}", super::round::CONTINUING);
            feedback = super::held_fix::held_first(&feedback, &held);
        }
        // What every fix pushed before this round changed and what CI said
        // after it: this round starts from that, never from nothing.
        feedback = super::held_fix::tried_first(&feedback, &held);
        let mut ci_round = run_round::Round::start(
            run_round::Kind::CiFix,
            (cycle + 1).min(u32::MAX as usize) as u32,
            &round_base,
            &feedback,
            review_feedback.is_empty(),
            chrono::Utc::now(),
        );
        // What the round is judged by: the failing assertion CI reported,
        // and whether the sandbox can run that check at all
        // (`common::round_step`).
        super::round_step::begin(
            &mut ci_round,
            &excerpt_line,
            &failing_checks,
            &format!("{excerpt_line}\n{failure_logs}"),
        );
        let pr_ref = PrRef {
            owner: &repo_owner,
            repo: &repo_name,
            branch: &branch,
            number: pr_number,
            url: &pr_url,
        };
        // A check the sandbox can't run is judged by CI on a pushed fix,
        // one cause per push (`CI_ONLY_ROUND`): the loop's own rules end
        // it (the same failure after really different fixes, the push
        // ceiling), never a smaller count for this kind of check.
        if !ci_round.ci_only.is_empty() {
            feedback = run_round::with_note(&feedback, CI_ONLY_ROUND);
            ci_round.feedback = run_round::cut_feedback(&feedback);
        }
        // The preview, for a check that runs on it: read once here, never
        // probed from inside the step.
        let preview = if ci_round.ci_only.is_empty() {
            None
        } else {
            super::round_step::read_preview(state, &msg.team_id, &msg.run_id).await
        };
        if let Some(p) = &preview {
            feedback = run_round::with_note(&feedback, &p.line);
            ci_round.feedback = run_round::cut_feedback(&feedback);
            super::round_step::with_fact(&mut ci_round, &p.line);
        }
        // Work a person's machine wrote: the round is offered there first
        // (`run_fix_round`), so it starts from a step of its own.
        let theirs = super::local_run::land::written_by(state, &msg.team_id, &msg.run_id)
            .await
            .is_some();
        if theirs || !super::round::may_start(start, std::time::Instant::now()) {
            mark_events_processed(state, &msg.run_id, &events).await;
            park_round(
                state,
                &msg,
                (&ticket_msg, &usage),
                &pr_ref,
                &ci_round,
                false,
                created_at,
                &start,
            )
            .await?;
            return Ok(());
        }
        let round_pr = super::round::Pr {
            state,
            run: (&msg.team_id, &msg.run_id),
            github: &github,
            owner: &repo_owner,
            repo: &repo_name,
            branch: &branch,
        };
        // The fix writes its checkpoints to its own WIP branch; the pull
        // request gets one commit when it's done.
        // (Each attempt below makes sure the branch is there before it
        // writes; one that can't be made here is that attempt's fault.)
        ci_round.wip_branch = super::round::open_wip(&round_pr, &carried)
            .await
            .unwrap_or(carried);
        super::round::record(state, &msg.team_id, &msg.run_id, &ci_round).await;

        // The tree before the fix: compared with the tree after it to tell a
        // fix that changed code from one that only rewrote the same bytes.
        let tree_before = github
            .get_tree_sha(&repo_owner, &repo_name, &branch)
            .await
            .ok();

        // Up to `ci_fix_attempts` attempts on this failure in this round: a
        // fix the push gate held, or a fault, is followed by another with
        // fresh evidence. One that changes no code ends the loop with its
        // reading of where the fix lives (`common::red_reach`).
        let max_attempts = ci_fix_attempts();
        let mut attempt = 1usize;
        let mut guard_lifted = false;
        let mut tried: Vec<String> = Vec::new();
        // What another attempt is told besides its fresh evidence: all but
        // the logs, and what each attempt is asked to end with.
        let (before, after) = run_round::without_logs(&feedback);
        let base_feedback = format!("{before}{after}")
            .replace(common::content_gap::CAUSE_ASK, "")
            .replace(common::red_reach::ASK, "");
        'fix: loop {
            // Every attempt starts with its WIP branch there: an attempt
            // that changed nothing had it cleaned up when it landed, and the
            // next one used to write to a branch that no longer existed
            // (every write a 404, then "its changes couldn't be read").
            let opened = super::round::open_wip(&round_pr, &ci_round.wip_branch).await;
            // A branch that only couldn't be opened stays, with its work.
            let unopened = opened.is_err();
            let ran = match opened {
                Ok(wip) => {
                    ci_round.wip_branch = wip;
                    // Where its WIP branch stands before this step: a step
                    // that leaves it there saved nothing new.
                    if ci_round.last_head.is_empty() {
                        ci_round.last_head = super::round::branch_head(
                            &github,
                            &repo_owner,
                            &repo_name,
                            &ci_round.wip_branch,
                        )
                        .await;
                    }
                    super::round_step::status(state, &msg.team_id, &msg.run_id, &ci_round).await;
                    let step = implement::run(
                        state,
                        &ticket_msg,
                        &github,
                        &plan_result,
                        &ci_round.wip_branch,
                        &rules,
                        &repo_instructions,
                        Some(&feedback),
                        ci_fix_effort(attempt, max_attempts),
                        &provider,
                        &mut usage,
                        &file_cache,
                        Some(&msg.run_id),
                        Some(super::round::deadline(start)),
                        // Bounded only when this cycle is purely CI-driven; if human
                        // review comments ride along, the human's ask wins.
                        super::write_guard::RoundFor::CiFix
                            .unless_person(!review_feedback.is_empty()),
                    );
                    let step = super::round_step::with_preview(preview.clone(), step);
                    let ran = super::round_step::leased(
                        &msg.team_id,
                        super::round::deadline(start),
                        step,
                    )
                    .await;
                    // Every step writes its conversation, whatever came of it.
                    if let Ok(r) = &ran {
                        super::round_step::log_step(
                            state,
                            &msg.team_id,
                            &msg.run_id,
                            &ci_round,
                            &r.conversation_log,
                        )
                        .await;
                    }
                    ran
                }
                Err(e) => Err(e),
            };
            // A step that ended at its time is decided once
            // (`round::time_up`): finished work goes to the push gate like
            // any other, never dropped for the clock; unchecked work gets a
            // step for its checks and the push with no model call.
            let ran = match ran {
                Ok(mut result) if result.timed_out => {
                    let gh = super::round::Pr {
                        state,
                        run: (&msg.team_id, &msg.run_id),
                        github: &github,
                        owner: &repo_owner,
                        repo: &repo_name,
                        branch: &branch,
                    };
                    match at_time(state, &msg, &gh, &ci_round, &result, &start).await {
                        AtTime::Finished => {
                            result.timed_out = false;
                            Ok(result)
                        }
                        AtTime::GoOn | AtTime::OutOfTime => Ok(result),
                        AtTime::Park => {
                            write_pass_trace(
                                state,
                                &msg.team_id,
                                &msg.run_id,
                                &format!("ci_fix:{}", cycle + 1),
                                pass_start,
                                &usage_before,
                                &usage,
                                None,
                            )
                            .await;
                            mark_events_processed(state, &msg.run_id, &events).await;
                            park_round(
                                state,
                                &msg,
                                (&ticket_msg, &usage),
                                &pr_ref,
                                &ci_round,
                                false,
                                created_at,
                                &start,
                            )
                            .await?;
                            return Ok(());
                        }
                        AtTime::Keep(why) => {
                            mark_events_processed(state, &msg.run_id, &events).await;
                            super::round::clear(state, &msg.team_id, &msg.run_id).await;
                            // On the record, so Retry goes on from the kept fix.
                            super::round::hold(state, &msg.team_id, &msg.run_id, &ci_round, &why)
                                .await;
                            tried.push(format!("attempt {attempt} wasn't pushed: {why}"));
                            return hand_off_red_ci(
                                state,
                                &msg,
                                &ticket_msg,
                                &github,
                                &pr_ref,
                                &usage,
                                wall_clock_secs(created_at, &start),
                                &events,
                                super::GaveUp::Held,
                                &excerpt_line,
                                &tried,
                                &super::held_fix::needed(&why, &ci_round.wip_branch),
                            )
                            .await;
                        }
                    }
                }
                other => other,
            };
            // A fault inside the attempt (its changes couldn't land, the
            // pass errored) leaves here with its text: the round takes the
            // way around it below, never "the round didn't finish".
            let fault: Option<String> = 'attempt: {
                match ran {
                    Ok(result) if result.timed_out => {
                        // Out of its budget with work left: what it wrote is
                        // committed; the rest continues in a fresh step, or the run
                        // says the round didn't finish.
                        write_pass_trace(
                            state,
                            &msg.team_id,
                            &msg.run_id,
                            &format!("ci_fix:{}", cycle + 1),
                            pass_start,
                            &usage_before,
                            &usage,
                            None,
                        )
                        .await;
                        mark_events_processed(state, &msg.run_id, &events).await;
                        // What it was too short to start is run first by the
                        // next step, and what it settled stays settled, as
                        // after any other step of the round.
                        ci_round.feedback =
                            super::implement::owed_first(&ci_round.feedback, &result.owed);
                        ci_round.feedback =
                            run_round::settled_first(&ci_round.feedback, &result.conversation_log);
                        // Progress is what the round is for: a step that
                        // left the same failing assertion made none, however
                        // many files it wrote (`common::round_step`).
                        ci_round = super::round_step::after_step(
                            &ci_round,
                            &super::round::branch_head(
                                &github,
                                &repo_owner,
                                &repo_name,
                                &ci_round.wip_branch,
                            )
                            .await,
                            &result,
                        );
                        if ci_round.may_continue() {
                            park_round(
                                state,
                                &msg,
                                (&ticket_msg, &usage),
                                &pr_ref,
                                &ci_round,
                                true,
                                created_at,
                                &start,
                            )
                            .await?;
                            return Ok(());
                        }
                        // Its invocations are used with the checks still red:
                        // the supervisor's ending (what broke the checks comes
                        // out, else the run ends with exactly what fails).
                        super::round::clear(state, &msg.team_id, &msg.run_id).await;
                        tried.push(run_round::out_of_time(
                            &ci_round,
                            &super::implement::owed_line(&result.owed),
                        ));
                        return hand_off_red_ci(
                        state,
                        &msg,
                        &ticket_msg,
                        &github,
                        &PrRef {
                            owner: &repo_owner,
                            repo: &repo_name,
                            branch: &branch,
                            number: pr_number,
                            url: &pr_url,
                        },
                        &usage,
                        wall_clock_secs(created_at, &start),
                        &events,
                        super::GaveUp::Budget,
                        &excerpt_line,
                        &tried,
                        "CoderHelm's fix round ran out of time twice in a row without saving a fix for this check. Retry goes on from where it stopped, with what it learned; or fix the check on this branch.",
                    )
                    .await;
                    }
                    Ok(mut result) => {
                        let gh = super::round::Pr {
                            state,
                            run: (&msg.team_id, &msg.run_id),
                            github: &github,
                            owner: &repo_owner,
                            repo: &repo_name,
                            branch: &branch,
                        };
                        // The push gate (`push_checks::before_push`): a fix
                        // whose checks are red or never ran on its last
                        // edit, or that takes out what a test still names,
                        // isn't pushed. One the sandbox couldn't check goes
                        // with an `Unverified:` line.
                        let mut unverified = None;
                        // A step that goes on from a held fix may write
                        // nothing itself: what the round changes is what its
                        // WIP branch holds, and the gate reads all of it.
                        let files = super::round::round_files(
                            &gh,
                            &ci_round.wip_branch,
                            &ci_round.base_sha,
                            &result.files_modified,
                        )
                        .await;
                        let red = keep_red(
                            state,
                            &msg,
                            &gh,
                            &ci_round.wip_branch,
                            &files,
                            &mut result.evidence,
                        )
                        .await;
                        if matches!(red, Red::RunAgain | Red::Unread | Red::Gone) {
                            ci_round.feedback = super::held_fix::held_first(
                                &ci_round.feedback,
                                &super::held_fix::load(state, &msg.team_id, &msg.run_id).await,
                            );
                            write_pass_trace(
                                state,
                                &msg.team_id,
                                &msg.run_id,
                                &format!("ci_fix:{}", cycle + 1),
                                pass_start,
                                &usage_before,
                                &usage,
                                None,
                            )
                            .await;
                            mark_events_processed(state, &msg.run_id, &events).await;
                            if waits_to_read(
                                state,
                                &msg,
                                (&ticket_msg, &usage),
                                &pr_ref,
                                &ci_round,
                                &files,
                                (created_at, &start),
                            )
                            .await?
                            {
                                return Ok(());
                            }
                            park_round(
                                state,
                                &msg,
                                (&ticket_msg, &usage),
                                &pr_ref,
                                &ci_round,
                                red != Red::RunAgain,
                                created_at,
                                &start,
                            )
                            .await?;
                            return Ok(());
                        }
                        let files = files.unwrap_or_default();
                        if !files.is_empty() {
                            match super::push_checks::before_push(
                                &gh,
                                &ci_round.wip_branch,
                                &ci_round.base_sha,
                                &result.evidence.sandbox,
                                &result.evidence.checks,
                                &files,
                            )
                            .await
                            {
                                super::push_checks::Gate::Push(line) => unverified = line,
                                super::push_checks::Gate::Hold(hold) => {
                                    let head = super::round::branch_head(
                                        &github,
                                        &repo_owner,
                                        &repo_name,
                                        &ci_round.wip_branch,
                                    )
                                    .await;
                                    let mut held =
                                        hold_fix(state, &msg, &hold, &result.evidence, &head, red)
                                            .await;
                                    tried.push(format!(
                                        "attempt {attempt} wasn't pushed: {}",
                                        hold.said
                                    ));
                                    save_fix_account(
                                        state,
                                        &msg.team_id,
                                        &msg.run_id,
                                        &result.evidence.notes,
                                    )
                                    .await;
                                    if !held.stuck()
                                        && !hold.compare_owed
                                        && attempt < max_attempts
                                        && super::round::may_start(start, std::time::Instant::now())
                                    {
                                        attempt += 1;
                                        super::add_progress_note(
                                            state,
                                            &msg.team_id,
                                            &msg.run_id,
                                            &format!(
                                                "CI fix attempt {} wasn't pushed: {}. Attempt {attempt} continues on its edits.",
                                                attempt - 1,
                                                hold.said
                                            ),
                                        )
                                        .await;
                                        feedback = next_attempt_feedback(
                                            &super::held_fix::held_first(&base_feedback, &held),
                                            attempt,
                                            max_attempts,
                                            &tried,
                                            &hold.ask,
                                            true,
                                        ) + common::content_gap::CAUSE_ASK
                                            + common::red_reach::ASK;
                                        continue 'fix;
                                    }
                                    // Too little of this step left, not a
                                    // dead end: the fix goes on in a fresh
                                    // step, from its WIP branch.
                                    ci_round =
                                        super::round_step::after_step(&ci_round, &head, &result);
                                    if goes_on_from_red(state, &msg, &mut held, &ci_round, red)
                                        .await
                                    {
                                        ci_round.feedback =
                                            super::held_fix::held_first(&ci_round.feedback, &held);
                                        mark_events_processed(state, &msg.run_id, &events).await;
                                        park_round(
                                            state,
                                            &msg,
                                            (&ticket_msg, &usage),
                                            &pr_ref,
                                            &ci_round,
                                            true,
                                            created_at,
                                            &start,
                                        )
                                        .await?;
                                        return Ok(());
                                    }
                                    super::round::clear(state, &msg.team_id, &msg.run_id).await;
                                    // On the record, so Retry goes on from the kept fix.
                                    super::round::hold(
                                        state,
                                        &msg.team_id,
                                        &msg.run_id,
                                        &ci_round,
                                        &hold.said,
                                    )
                                    .await;
                                    super::webhooks::emit_ci_fix_completed(
                                        state, &ci_fix, "held", 0,
                                    )
                                    .await;
                                    return hand_off_red_ci(
                                        state,
                                        &msg,
                                        &ticket_msg,
                                        &github,
                                        &pr_ref,
                                        &usage,
                                        wall_clock_secs(created_at, &start),
                                        &events,
                                        super::GaveUp::Held,
                                        &excerpt_line,
                                        &tried,
                                        &super::held_fix::needed(&hold.said, &ci_round.wip_branch),
                                    )
                                    .await;
                                }
                            }
                        }
                        // One commit, one push: the fix lands on the pull request.
                        let mut message = super::round::round_message(
                            state,
                            &msg.team_id,
                            &ticket_msg,
                            &ci_round,
                        )
                        .await;
                        if let Some(line) = &unverified {
                            message = format!("{message}\n\n{line}");
                        }
                        match super::round::land_agreeing(
                            &gh,
                            &ci_round.wip_branch,
                            &ci_round.base_sha,
                            &message,
                            pr_number,
                            result.evidence.latest_notes(),
                            &excerpt_line,
                        )
                        .await
                        {
                            super::round::Landed::Pushed { .. } => {
                                // One more pushed fix for each failing test.
                                super::push_checks::record_push(
                                    state,
                                    &msg.team_id,
                                    &msg.run_id,
                                    &failing_keys,
                                )
                                .await;
                                super::held_fix::landed(
                                    state,
                                    &msg.team_id,
                                    &msg.run_id,
                                    &result.evidence.notes,
                                )
                                .await;
                                // The round's own files, whichever step of
                                // it wrote them: this fix was pushed.
                                result.files_modified = files;
                            }
                            super::round::Landed::Nothing => result.files_modified.clear(),
                            super::round::Landed::Refused(why) => break 'attempt Some(why),
                        }
                        save_fix_account(state, &msg.team_id, &msg.run_id, &result.evidence.notes)
                            .await;
                        if !result.files_modified.is_empty() {
                            super::round::clear(state, &msg.team_id, &msg.run_id).await;
                        }
                        info!(
                            run_id = msg.run_id,
                            files = result.files_modified.len(),
                            attempt,
                            "CI fix implemented"
                        );
                        write_pass_trace(
                            state,
                            &msg.team_id,
                            &msg.run_id,
                            &format!("ci_fix:{}", cycle + 1),
                            pass_start,
                            &usage_before,
                            &usage,
                            None,
                        )
                        .await;

                        // CoderHelm's own guard refused the round's fix:
                        // the round did find what to change. The formatter
                        // gets it, else one more try with those files open
                        // to it (`LiveGuard::for_round` reads them from its
                        // instructions). Never "changed no code", and never
                        // an attempt spent.
                        if result.files_modified.is_empty()
                            && !result.guarded.is_empty()
                            && !guard_lifted
                        {
                            guard_lifted = true;
                            let refused = guard_refused(&result.guarded);
                            warn!(
                                run_id = msg.run_id,
                                files = result.guarded.len(),
                                "CI fix refused by CoderHelm's own write guard"
                            );
                            super::add_progress_note(
                                state,
                                &msg.team_id,
                                &msg.run_id,
                                &format!("{refused}. The fix goes on with those files open to it."),
                            )
                            .await;
                            if !format_tried {
                                format_tried = true;
                                let done = super::format_fix::repair(
                                    &super::generators::LockWork {
                                        state,
                                        msg: &ticket_msg,
                                        github: &github,
                                        branch: &branch,
                                        run_id: &msg.run_id,
                                        deadline: Some(super::round::deadline(start)),
                                        provider: &provider,
                                    },
                                    cycle + attempt,
                                )
                                .await;
                                if !done.written.is_empty() {
                                    super::add_progress_note(
                                        state,
                                        &msg.team_id,
                                        &msg.run_id,
                                        &format!("CoderHelm {}. CI decides again.", done.note()),
                                    )
                                    .await;
                                    super::round::clear(state, &msg.team_id, &msg.run_id).await;
                                    super::webhooks::emit_ci_fix_completed(
                                        state,
                                        &ci_fix,
                                        "pushed",
                                        done.written.len(),
                                    )
                                    .await;
                                    break 'fix;
                                }
                            }
                            feedback = format!(
                                "{base_feedback}\n\n{refused}. That was CoderHelm's mistake. \
                                 Make the same change again now: these files are open to it, \
                                 formatting included."
                            ) + common::content_gap::CAUSE_ASK
                                + common::red_reach::ASK;
                            if super::round::may_start(start, std::time::Instant::now()) {
                                continue 'fix;
                            }
                            ci_round.feedback = run_round::cut_feedback(&feedback);
                            mark_events_processed(state, &msg.run_id, &events).await;
                            park_round(
                                state,
                                &msg,
                                (&ticket_msg, &usage),
                                &pr_ref,
                                &ci_round,
                                true,
                                created_at,
                                &start,
                            )
                            .await?;
                            return Ok(());
                        }

                        if result.files_modified.is_empty() {
                            // The round changed no code and showed the
                            // failure isn't this change's: re-run once, then
                            // classified. Never another attempt at code that
                            // isn't wrong, never a failed run.
                            let report_tests = evidence
                                .as_ref()
                                .map(|e| e.tests.clone())
                                .unwrap_or_default();
                            if let Some(standing) = unrelated_standing(
                                state,
                                &ticket_msg,
                                &github,
                                &msg.run_id,
                                (&repro_head, &branch),
                                &failing_wf,
                                &report_tests,
                                result.evidence.latest_notes(),
                            )
                            .await
                            {
                                super::round::clear(state, &msg.team_id, &msg.run_id).await;
                                super::webhooks::emit_ci_fix_completed(
                                    state,
                                    &ci_fix,
                                    "no_changes",
                                    0,
                                )
                                .await;
                                return rerun_unrelated(
                                    state,
                                    &msg,
                                    &ticket_msg,
                                    &github,
                                    &pr_ref,
                                    &usage,
                                    wall_clock_secs(created_at, &start),
                                    &events,
                                    &failed_run_ids,
                                    standing,
                                )
                                .await;
                            }
                            // The round changed no code: what it found
                            // missing decides (`common::content_gap::after_round`).
                            // Content the test reads that isn't there ends
                            // the loop with that content named before merge,
                            // never a failed run, whether or not the change
                            // carries a step that supplies it.
                            if let common::content_gap::Verdict::AwaitsStep { gap, step } =
                                content_after_round(
                                    state,
                                    &msg.team_id,
                                    &msg.run_id,
                                    result.evidence.latest_notes(),
                                    &gap_text,
                                    test_failed,
                                )
                                .await
                            {
                                super::round::clear(state, &msg.team_id, &msg.run_id).await;
                                super::webhooks::emit_ci_fix_completed(
                                    state,
                                    &ci_fix,
                                    "no_changes",
                                    0,
                                )
                                .await;
                                let check = failing_wf.first().cloned().unwrap_or_default();
                                return finish_awaits_content(
                                    state,
                                    &ticket_msg,
                                    &msg.run_id,
                                    &github,
                                    &pr_ref,
                                    &usage,
                                    wall_clock_secs(created_at, &start),
                                    &events,
                                    (&gap, &step, &check, &repro_head),
                                )
                                .await;
                            }
                            // Where the fix lives, read from the round's
                            // typed verdict against the branch's own diff
                            // and the default branch (`common::red_reach`).
                            // A round that changed no code ends the loop
                            // with that reading: never a next round asked
                            // to retry the same approach.
                            let changed = github
                                .compare_changed_files(
                                    &repo_owner,
                                    &repo_name,
                                    &base_branch,
                                    &branch,
                                )
                                .await
                                .unwrap_or_default();
                            let red = common::red_reach::Red {
                                check: &reach_check,
                                error: &reach_error,
                                repo: &repo_name,
                                changed: &changed,
                                red_on_default: failing_wf.iter().any(|c| on_base.contains(c)),
                            };
                            let reach = common::red_reach::after_round(
                                &red,
                                result.evidence.latest_notes(),
                            );
                            let why_here = match &reach {
                                common::red_reach::Reach::Here { why } => why.clone(),
                                _ => {
                                    super::round::clear(state, &msg.team_id, &msg.run_id).await;
                                    super::webhooks::emit_ci_fix_completed(
                                        state,
                                        &ci_fix,
                                        "no_changes",
                                        0,
                                    )
                                    .await;
                                    return finish_reach(
                                        state,
                                        &ticket_msg,
                                        &msg.run_id,
                                        &github,
                                        &pr_ref,
                                        (&usage, wall_clock_secs(created_at, &start)),
                                        &events,
                                        (&reach, &red, &repro_head, false),
                                    )
                                    .await;
                                }
                            };
                            let said = result
                                .evidence
                                .notes
                                .lines()
                                .map(str::trim)
                                .find(|l| !l.is_empty())
                                .unwrap_or("no explanation");
                            // Its account goes on the pull request only as
                            // far as the record bears it out.
                            let said =
                                held_tried(&[said.to_string()], &repro, &repro_head, &excerpt_line)
                                    .remove(0);
                            tried.push(format!(
                                "attempt {attempt} changed nothing ({})",
                                common::truncate_str(&said, 240)
                            ));
                            // The fix lives here and the round made none.
                            // The one different approach left is code, not
                            // the model asked again: the deterministic
                            // lockfile repair, when it hasn't run.
                            if !lock_tried {
                                let repair = lock_repair_on_pr(
                                    state,
                                    &ticket_msg,
                                    &github,
                                    &branch,
                                    (&rules, &repo_instructions, &provider),
                                    &msg.run_id,
                                    Some(super::round::deadline(start)),
                                    cycle + attempt,
                                )
                                .await;
                                if !repair.written.is_empty() {
                                    super::add_progress_note(
                                        state,
                                        &msg.team_id,
                                        &msg.run_id,
                                        &format!("CoderHelm {}. CI decides again.", repair.note()),
                                    )
                                    .await;
                                    super::round::clear(state, &msg.team_id, &msg.run_id).await;
                                    super::webhooks::emit_ci_fix_completed(
                                        state,
                                        &ci_fix,
                                        "pushed",
                                        repair.written.len(),
                                    )
                                    .await;
                                    break 'fix;
                                }
                                if !repair.failed.is_empty() {
                                    tried.push(repair.note());
                                }
                            }
                            warn!(
                                run_id = msg.run_id,
                                attempts = attempt,
                                why = %why_here,
                                "CI fix changed no code and the fix lives here: the loop ends, the run ends with what fails"
                            );
                            super::round::clear(state, &msg.team_id, &msg.run_id).await;
                            super::webhooks::emit_ci_fix_completed(state, &ci_fix, "no_changes", 0)
                                .await;
                            return hand_off_red_ci(
                                state,
                                &msg,
                                &ticket_msg,
                                &github,
                                &pr_ref,
                                &usage,
                                wall_clock_secs(created_at, &start),
                                &events,
                                super::GaveUp::NoChange,
                                &excerpt_line,
                                &tried,
                                &format!(
                                    "The fix lives in this repository, but {why_here}, and the lockfile repair was its other route: so CoderHelm stops here. The failing check's report (its test name and error) is above.",
                                ),
                            )
                            .await;
                        }
                        super::webhooks::emit_ci_fix_completed(
                            state,
                            &ci_fix,
                            "pushed",
                            result.files_modified.len(),
                        )
                        .await;
                    }
                    Err(e) => {
                        if wait_for_github(state, &msg, &*e).await
                            || requeue_after_model_error(state, &msg, &*e).await
                        {
                            return Ok(());
                        }
                        // The team's daily or monthly limit refused the
                        // attempt's model calls: it never ran, and another
                        // attempt meets the same limit. Not a fix attempt
                        // spent: the run waits on the limit, and after it the
                        // round goes on from its work, or starts again from
                        // the head when it has none (the ending a parked
                        // round takes, `RoundEnd::Limited`).
                        if let Some(why) = limit_refused(&*e) {
                            warn!(run_id = msg.run_id, reason = %why, "CI fix attempt refused by the usage limit: it never ran, the run waits on the limit");
                            super::round::waits_for_the_limit(&round_pr, &ci_round).await;
                            mark_events_processed(state, &msg.run_id, &events).await;
                            return super::end_at_usage_limit(
                                state,
                                &ticket_msg,
                                &msg.run_id,
                                &why,
                                &usage,
                                wall_clock_secs(created_at, &start),
                            )
                            .await;
                        }
                        warn!(run_id = msg.run_id, error = %e, "CI fix attempt errored; taking the way around it");
                        break 'attempt Some(common::run_fail::error_text(&*e));
                    }
                }
                None
            };
            if let Some(why) = fault {
                // The classified decision: every fault has a way around it,
                // and the catch-all runs the round again from a clean state
                // (now, then once in a fresh step) before the supervisor's
                // ending is asked. Never a dead round, never "failed" here.
                let redrives = run_number(state, &msg.team_id, &msg.run_id, "round_redrives").await;
                let fault_plan = super::round::plan_for_fault(
                    ci_round.kind,
                    &why,
                    super::round::after_fault(
                        attempt,
                        max_attempts,
                        super::round::may_start(start, std::time::Instant::now()),
                        redrives,
                    ),
                );
                let next = fault_plan.next.clone();
                warn!(
                    run_id = msg.run_id,
                    fault = ?fault_plan.class,
                    way_around = ?super::round::way_around(fault_plan.class),
                    next = ?next,
                    error = %why,
                    "CI fix attempt met a fault"
                );
                super::add_progress_note(state, &msg.team_id, &msg.run_id, &fault_plan.note).await;
                tried.push(format!(
                    "attempt {attempt} didn't land: {}",
                    common::truncate_str(&why, 240)
                ));
                // A fault around the work keeps the WIP branch and the round's
                // starting point for whatever runs next (`round::keeps_work`):
                // deleting it threw the work away. Work that can't land goes,
                // and the round starts from the pull request's head as it is.
                let clean = fault_plan.clean && !unopened;
                if clean {
                    super::round::drop_wip(&round_pr, &ci_round.wip_branch).await;
                }
                // A branch that only couldn't be opened may hold work too.
                let saved = !clean && super::round::has_work(&round_pr, &ci_round.wip_branch).await;
                match next {
                    super::round::AfterFault::RetryClean => {
                        attempt += 1;
                        if clean {
                            ci_round.base_sha = super::round::branch_head(
                                &github,
                                &repo_owner,
                                &repo_name,
                                &branch,
                            )
                            .await;
                        }
                        let fresh = ci_evidence(
                            &github,
                            &repo_owner,
                            &repo_name,
                            &branch,
                            pr_number,
                            &job_logs,
                        )
                        .await;
                        // It goes on from what is on its branch, or is told
                        // of no earlier work: there is none.
                        let (base, fresh) = if saved {
                            let why = common::truncate_str(&why, 240);
                            let met = format!(
                                "The attempt met an error before its fix was pushed, so it may be \
                                 unfinished ({why}).\n\nFresh evidence:\n{fresh}"
                            );
                            (base_feedback.clone(), met)
                        } else {
                            let none = super::held_fix::HeldFix::default();
                            let base = base_feedback.replace(super::round::CONTINUING, "");
                            (super::held_fix::held_first(&base, &none), fresh)
                        };
                        feedback = next_attempt_feedback(
                            &base,
                            attempt,
                            max_attempts,
                            &tried,
                            &fresh,
                            saved,
                        ) + common::content_gap::CAUSE_ASK
                            + common::red_reach::ASK;
                        continue;
                    }
                    super::round::AfterFault::Redrive => {
                        add_run_number(state, &msg.team_id, &msg.run_id, "round_redrives").await;
                        super::round::clear(state, &msg.team_id, &msg.run_id).await;
                        super::webhooks::emit_ci_fix_completed(state, &ci_fix, "failed", 0).await;
                        mark_events_processed(state, &msg.run_id, &events).await;
                        record_synthetic_ci_failed(
                            state,
                            &msg.team_id,
                            &msg.run_id,
                            branch_head.as_deref(),
                            Some((&github, &repo_owner, &repo_name, &branch)),
                        )
                        .await;
                        if set_run_awaiting_ci(
                            state,
                            &ticket_msg,
                            &msg.run_id,
                            &pr_url,
                            pr_number,
                            &branch,
                            &usage,
                            wall_clock_secs(created_at, &start),
                        )
                        .await?
                        {
                            send_delayed_resume(state, &msg, 30).await;
                        }
                        return Ok(());
                    }
                    super::round::AfterFault::Supervisor => {
                        super::round::clear(state, &msg.team_id, &msg.run_id).await;
                        // What it saved stays, on the record: Retry goes on
                        // from it.
                        let mut needed =
                            "Retry the run from its page, or fix the failing check on this branch."
                                .to_string();
                        if saved {
                            let why = common::truncate_str(why.trim(), 240);
                            super::round::hold(state, &msg.team_id, &msg.run_id, &ci_round, why)
                                .await;
                            needed = format!(
                                "{} {needed}",
                                super::held_fix::needed(why, &ci_round.wip_branch)
                            );
                        }
                        super::webhooks::emit_ci_fix_completed(state, &ci_fix, "failed", 0).await;
                        return hand_off_red_ci(
                            state,
                            &msg,
                            &ticket_msg,
                            &github,
                            &PrRef {
                                owner: &repo_owner,
                                repo: &repo_name,
                                branch: &branch,
                                number: pr_number,
                                url: &pr_url,
                            },
                            &usage,
                            wall_clock_secs(created_at, &start),
                            &events,
                            super::GaveUp::FixError,
                            &excerpt_line,
                            &tried,
                            &needed,
                        )
                        .await;
                    }
                }
            }
            break;
        }

        // A fix that left the tree unchanged (or returned it to an earlier
        // cycle's state) is a stall cycle in its own right; enough of them
        // hand the PR to a human now rather than after the next CI run.
        let tree_after = github
            .get_tree_sha(&repo_owner, &repo_name, &branch)
            .await
            .ok();
        if record_fix_progress(
            state,
            &msg.team_id,
            &msg.run_id,
            tree_before.as_deref(),
            tree_after.as_deref(),
        )
        .await
        {
            warn!(
                run_id = msg.run_id,
                "CI fixes are not changing the code — the run ends with what fails"
            );
            return hand_off_red_ci(
                state,
                &msg,
                &ticket_msg,
                &github,
                &PrRef {
                    owner: &repo_owner,
                    repo: &repo_name,
                    branch: &branch,
                    number: pr_number,
                    url: &pr_url,
                },
                &usage,
                wall_clock_secs(created_at, &start),
                &events,
                super::GaveUp::NoProgress,
                &excerpt_line,
                &["fixes stopped changing the code (same files, same bytes)".to_string()],
                "CoderHelm's last fixes left the code as an earlier fix had it, so another push would repeat itself; each fix and CI's answer to it are listed on the pull request. The next step is a look at the cause these fixes missed, on this branch.",
            )
            .await;
        }

        // The fix changed code: count it before going back to wait for CI.
        super::record_ci_outcome(
            state,
            &msg.team_id,
            &msg.run_id,
            super::CiOutcome::FixCommitted,
        )
        .await;

        // Save checkpoint with incremented cycle, go back to awaiting_ci
        save_checkpoint(
            state,
            &msg.team_id,
            &msg.run_id,
            "pr",
            &branch,
            (cycle + 1) as u8,
            &usage,
        )
        .await;

        // Mark events processed BEFORE setting awaiting_ci to prevent a race
        // where another resume grabs the run and re-processes stale events
        mark_events_processed(state, &msg.run_id, &events).await;

        let still_active = set_run_awaiting_ci(
            state,
            &ticket_msg,
            &msg.run_id,
            &pr_url,
            pr_number,
            &branch,
            &usage,
            wall_clock_secs(created_at, &start),
        )
        .await?;

        if !still_active {
            return Ok(()); // run cancelled — do not reschedule
        }

        // Schedule a safety-net resume in case the CI webhook is missed
        send_delayed_resume(state, &msg, 120).await;

        info!(
            run_id = msg.run_id,
            "Fix pushed, back to awaiting_ci for next CI run"
        );
    } else if has_ci_pass {
        // A ci_passed event arrived and no ci_failed did — but that reflects only
        // the workflows reported SO FAR. Confirm against GitHub that the whole
        // check set is complete and green before running review + completing: a
        // fast workflow (Lint) finishing ahead of a slow one (Test Suite) must
        // not conclude the run while tests are still running — or after a straggler
        // has already failed. Events are wake-ups; the aggregate is the source of
        // truth (see CiVerdict).
        let (verdict, quarantined) = evaluate_ci_verdict_with_quarantine(
            state,
            &github,
            &msg.team_id,
            &repo_owner,
            &repo_name,
            &branch,
            branch_head.as_deref(),
        )
        .await;
        if quarantined.is_some() {
            quarantined_only = quarantined;
        }
        match verdict {
            CiVerdict::Pending => {
                info!(
                    run_id = msg.run_id,
                    "A workflow passed but others are still running — waiting for full CI"
                );
                // A wait with no progress ends (`common::ci_watch`): the
                // stuck checks are re-run once, then the run stops waiting
                // and names them.
                if ci_wait_watchdog(
                    state,
                    &msg,
                    &github,
                    (&repo_owner, &repo_name, pr_number),
                    branch_head.as_deref().unwrap_or(&branch),
                    created_at,
                )
                .await
                {
                    mark_events_processed(state, &msg.run_id, &events).await;
                    return Ok(());
                }
                // Leave events unprocessed so the next resume re-evaluates with the
                // full set (and still sees any review feedback that rode along).
                let still_active = set_run_awaiting_ci(
                    state,
                    &ticket_msg,
                    &msg.run_id,
                    &pr_url,
                    pr_number,
                    &branch,
                    &usage,
                    wall_clock_secs(created_at, &start),
                )
                .await?;
                if still_active {
                    send_delayed_resume(state, &msg, 120).await;
                }
                return Ok(());
            }
            CiVerdict::Failed => {
                // A check failed even though a ci_passed landed first. Record a
                // synthetic ci_failed and re-drive so the next resume routes into
                // the fix path (the real ci_failed webhook, when it arrives, carries
                // the workflow_run_id for full logs).
                info!(
                    run_id = msg.run_id,
                    "A workflow passed but another check failed — routing to the fix path"
                );
                record_synthetic_ci_failed(
                    state,
                    &msg.team_id,
                    &msg.run_id,
                    branch_head.as_deref(),
                    Some((&github, &repo_owner, &repo_name, &branch)),
                )
                .await;
                let still_active = set_run_awaiting_ci(
                    state,
                    &ticket_msg,
                    &msg.run_id,
                    &pr_url,
                    pr_number,
                    &branch,
                    &usage,
                    wall_clock_secs(created_at, &start),
                )
                .await?;
                if still_active {
                    send_delayed_resume(state, &msg, 0).await;
                }
                return Ok(());
            }
            // Green (or NoChecks — a pass with no checks now visible) → review.
            // The wait on checks is over: its record never outlives it
            // (`common::wait_model`; it once kept naming two checks as
            // running on a run that finished green).
            CiVerdict::Green | CiVerdict::NoChecks => {
                super::wait_settle::clear_ci_wait(state, &msg.team_id, &msg.run_id).await;
                // Every fix pushed so far left its test green: a red that
                // comes back later is a new failure with its own attempts
                // (`push_checks::clear_ledger`), never "one pushed fix that
                // left it red".
                if verdict == CiVerdict::Green {
                    super::push_checks::clear_ledger(state, &msg.team_id, &msg.run_id).await;
                    let head = branch_head.as_deref().unwrap_or("");
                    super::held_fix::passed(state, &msg.team_id, &msg.run_id, head).await;
                }
                // A person's pull request ends its round here: its review,
                // its description and its proof are theirs.
                if super::pr_care::let_go(state, &msg.run_id, super::pr_care::End::Done).await {
                    mark_events_processed(state, &msg.run_id, &events).await;
                    return Ok(());
                }
            }
        }

        // CI passed — run review (include any PR review/comment feedback)
        let review_repo_instructions = if review_feedback.is_empty() {
            repo_instructions.clone()
        } else {
            format!(
                "{repo_instructions}\n\n## Reviewer feedback\nThe following feedback was left on the PR. Address these comments:\n\n{}",
                common::untrusted::review_comments(&review_feedback)
            )
        };
        info!(
            run_id = msg.run_id,
            feedback_len = review_feedback.len(),
            "CI passed — running review"
        );
        if let Some(names) = &quarantined_only {
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &quarantine::passing_line(names),
            )
            .await;
        }
        record_flaky_pass(state, &msg, &run_record, branch_head.as_deref()).await;
        super::record_ci_outcome(
            state,
            &msg.team_id,
            &msg.run_id,
            passed_outcome(&run_record, branch_head.as_deref()),
        )
        .await;
        // CI's green result settles the checks the PR opened without.
        if verdict == CiVerdict::Green {
            super::pr::settle_unverified_by_ci(&github, &repo_owner, &repo_name, pr_number).await;
        }
        super::update_pass(state, &msg.team_id, &msg.run_id, "review").await?;

        let plan_result = plan::PlanResult {
            proposal: String::new(),
            tasks: String::new(),
            spec: String::new(),
            design: String::new(),
            repo_tasks: vec![],
            fix: None,
        };
        let file_cache = FileCache::default();

        let pass_start = std::time::Instant::now();
        let usage_before = usage.clone();
        // The person's machine reviewed the change before it sent it, with
        // the team's rules (`local_run::machine_checks`): the run's own
        // review isn't made a second time here. The team's Reviewer, when
        // it is on, reviews the pull request as it does any other.
        let reviewed_there =
            super::local_run::machine_checks::load(state, &msg.team_id, &msg.run_id)
                .await
                .filter(|k| k.recheck.reviewed && review_feedback.is_empty());
        let review_result = match reviewed_there {
            Some(k) => Ok(review::ReviewResult {
                passed: true,
                summary: format!("Reviewed on {}'s machine before it was sent.", k.person),
            }),
            None => {
                review::run(
                    state,
                    &ticket_msg,
                    &github,
                    &plan_result,
                    &branch,
                    &rules,
                    &review_repo_instructions,
                    &provider,
                    &mut usage,
                    &file_cache,
                )
                .await
            }
        };
        let review_result = match review_result {
            Ok(r) => r,
            Err(e) => {
                warn!(run_id = msg.run_id, error = %e, "Review pass errored, treating as pass");
                review::ReviewResult {
                    passed: true,
                    summary: format!("Review error: {e}"),
                }
            }
        };

        write_pass_trace(
            state,
            &msg.team_id,
            &msg.run_id,
            "review:resume",
            pass_start,
            &usage_before,
            &usage,
            None,
        )
        .await;

        // One review authority: the run's own checks passing is not enough.
        // The PR reviewer gives its verdict on this head now, and the run
        // completes only when that verdict doesn't block.
        let mut review_result = review_result;
        // Findings of CoderHelm's own review the run must fix before the PR
        // is marked ready (`own_review`).
        let mut own_open: Vec<String> = Vec::new();
        // The PR reviewer reviews every head the run pushes, whatever the
        // run's own review pass said: its posted review is what people see,
        // and a fix round driven by the run's own pass once left the posted
        // review on an old head for nine rounds, until a person typed
        // "re-review". Its verdict decides the run only when the run's own
        // pass passed.
        let own_pass_passed = review_result.passed;
        {
            let budget =
                std::time::Duration::from_secs(super::remaining_secs(&start).saturating_sub(150));
            if let Some(rr) = super::review_pr::review_for_run(
                state,
                &msg.team_id,
                msg.installation_id,
                &repo_owner,
                &repo_name,
                pr_number,
                branch_head.as_deref().unwrap_or(""),
                budget,
            )
            .await
            {
                if let Some(finding) = rr.override_finding.as_deref() {
                    // The diff overrides data another system owns: the fix
                    // belongs there, not in another commit on this PR.
                    let planned = run_record
                        .get("fix_decision")
                        .and_then(|v| v.as_s().ok())
                        .and_then(|j| {
                            serde_json::from_str::<super::fix_location::FixDecision>(j).ok()
                        });
                    let where_ = planned
                        .as_ref()
                        .and_then(|d| d.outside_change.as_ref())
                        .map(|c| c.system.clone())
                        .unwrap_or_default();
                    let cause = planned
                        .as_ref()
                        .map(|d| d.cause.trim().to_string())
                        .filter(|c| !c.is_empty())
                        .unwrap_or_else(|| finding.to_string());
                    info!(
                        run_id = msg.run_id,
                        "PR reviewer found the diff overrides another system's data — closing own PR"
                    );
                    let closed = super::feedback::close_own_pr_outside(
                        state,
                        &github,
                        &super::feedback::OwnPr {
                            team_id: &msg.team_id,
                            run_id: &msg.run_id,
                            owner: &repo_owner,
                            repo: &repo_name,
                            pr_number,
                        },
                        &where_,
                        &cause,
                    )
                    .await;
                    if closed {
                        mark_events_processed(state, &msg.run_id, &events).await;
                        return Ok(());
                    }
                }
                if !super::own_review::round_after_green(own_pass_passed, Some(rr.blocks())) {
                    // CI is green and the PR reviewer holds nothing: the
                    // run's own pass raising more is no reason for a round
                    // (`own_review::round_after_green`).
                    if !own_pass_passed {
                        info!(
                            run_id = msg.run_id,
                            "CI green and the PR reviewer holds nothing — the run's own pass findings start no round"
                        );
                        review_result = review::ReviewResult {
                            passed: true,
                            summary: review_result.summary.clone(),
                        };
                    }
                } else if own_pass_passed && rr.blocks() {
                    info!(
                        run_id = msg.run_id,
                        open = rr.open_findings.len(),
                        "PR reviewer requested changes — the run doesn't complete as passed"
                    );
                    let summary = if rr.open_findings.is_empty() {
                        format!("The PR reviewer requested changes:\n\n{}", rr.body)
                    } else {
                        super::own_review::fix_feedback(
                            &rr.open_findings,
                            &rr.body,
                            &own_review_progress(&run_record).notes,
                        )
                    };
                    review_result = review::ReviewResult {
                        passed: false,
                        summary,
                    };
                    own_open = rr.open_findings.clone();
                }
            }
        }

        if review_result.passed {
            info!(run_id = msg.run_id, "Review passed — completing run");
            ready_or_prove(
                state,
                &github,
                &msg.team_id,
                &repo_owner,
                &repo_name,
                pr_number,
            )
            .await;
            complete_run_with_status(
                state,
                &ticket_msg,
                &msg.run_id,
                "completed",
                &pr_url,
                pr_number,
                &branch,
                &usage,
                wall_clock_secs(created_at, &start),
            )
            .await?;
        } else {
            // Own review findings, by the supervisor's rule: another round
            // while the rounds make progress (up to twice the cap), a round
            // without progress changes approach. When the rounds end, a
            // finding with a typed person-only reason is deferred; anything
            // else is CoderHelm's own limit (`end_on_own_limit`), alerted
            // and never deferred.
            // Each finding is tracked on its own (`own_review_ledger`): a
            // round a tool or a guard blocked is not a stall, a stalled
            // finding climbs its own ladder, a finding the ticket rules out
            // is settled by it, and only a person-gate reason defers one.
            // First of all what an unfinished round left: a look GitHub
            // didn't answer counts for no finding.
            let carried = match super::round::carried_or_asks_again(
                &github,
                &repo_owner,
                &repo_name,
                &branch,
            )
            .await
            {
                Ok(wip) => wip,
                Err(e) => {
                    warn!(run_id = msg.run_id, error = %e, "Could not read whether an earlier fix is left; looking again shortly");
                    if set_run_awaiting_ci(
                        state,
                        &ticket_msg,
                        &msg.run_id,
                        &pr_url,
                        pr_number,
                        &branch,
                        &usage,
                        wall_clock_secs(created_at, &start),
                    )
                    .await?
                    {
                        send_delayed_resume(state, &msg, 120).await;
                    }
                    return Ok(());
                }
            };
            let mut own_scope = OwnScope::default();
            if !own_open.is_empty() {
                let decided = Box::pin(own_review_decide(
                    state,
                    &msg.team_id,
                    &msg.run_id,
                    &run_record,
                    &own_open,
                ))
                .await;
                match decided.plan {
                    super::own_review_ledger::Plan::Ready => {}
                    super::own_review_ledger::Plan::Settle {
                        deferred,
                        by_ticket,
                        noted,
                        kept,
                    } => {
                        // Only a typed person-only reason defers; anything
                        // else is CoderHelm's own and keeps its review open.
                        let ledger_now =
                            super::own_review_ledger::load(state, &msg.team_id, &msg.run_id).await;
                        let lines = match super::own_review_ledger::typed_settle(
                            &ledger_now,
                            &deferred,
                            &by_ticket,
                            &noted,
                            &kept,
                        ) {
                            Ok(lines) => lines,
                            Err(own) => {
                                end_on_own_limit(
                                    state,
                                    &ticket_msg,
                                    &msg.run_id,
                                    &own,
                                    &pr_url,
                                    pr_number,
                                    &branch,
                                    &usage,
                                    wall_clock_secs(created_at, &start),
                                )
                                .await?;
                                mark_events_processed(state, &msg.run_id, &events).await;
                                return Ok(());
                            }
                        };
                        finish_on_own_findings(
                            state,
                            &ticket_msg,
                            &github,
                            &msg.run_id,
                            &lines,
                            "each with the reason it is not fixed in the code",
                            &pr_url,
                            pr_number,
                            &branch,
                            &usage,
                            wall_clock_secs(created_at, &start),
                        )
                        .await?;
                        mark_events_processed(state, &msg.run_id, &events).await;
                        return Ok(());
                    }
                    super::own_review_ledger::Plan::Unfixed { why } => {
                        // CoderHelm's own rounds took every approach they
                        // have: its limit, never a person's to-do and never
                        // deferred. The run stops naming what its review
                        // still asks for; its maintainers are alerted.
                        let own: Vec<String> =
                            own_open.iter().map(|i| format!("{i}: {why}")).collect();
                        end_on_own_limit(
                            state,
                            &ticket_msg,
                            &msg.run_id,
                            &own,
                            &pr_url,
                            pr_number,
                            &branch,
                            &usage,
                            wall_clock_secs(created_at, &start),
                        )
                        .await?;
                        mark_events_processed(state, &msg.run_id, &events).await;
                        return Ok(());
                    }
                    super::own_review_ledger::Plan::Round {
                        focus,
                        approach,
                        unscoped,
                        fresh,
                    } => {
                        let progress = own_review_progress(&run_record);
                        record_own_review_progress(
                            state,
                            &msg.team_id,
                            &msg.run_id,
                            own_open.len(),
                            progress.stalled,
                            progress.rounds.saturating_add(1),
                        )
                        .await;
                        let mut summary = super::own_review::fix_feedback(
                            &focus,
                            &review_result.summary,
                            &progress.notes,
                        );
                        summary.push_str(&super::own_review_ledger::instruction(&approach, &focus));
                        summary.push_str(&super::own_review_ledger::round_rules(&decided.ticket));
                        review_result.summary = summary;
                        own_scope = OwnScope { unscoped, fresh };
                    }
                }
            }
            // Review found issues — implement fix and go back to awaiting_ci.
            // Draws on the SAME bounded budget as CI fixes: this branch used
            // to run uncapped AND reset the shared counter to zero, so an
            // oscillating review could loop until the 24h wall clock.
            let cycle = load_cycle_from_checkpoint(state, &msg.team_id, &msg.run_id).await;
            // Rounds on the own review's findings are bounded finding by
            // finding (`own_review_ledger`), never by the shared CI budget:
            // that budget once ended them with a defect left for a person.
            let own_round = !own_open.is_empty();
            let over_cycle = cycle >= MAX_CI_FIX_CYCLES && !own_round;
            let claimed = !over_cycle
                && (own_round
                    || super::claim_auto_fix_slot(state, &msg.team_id, &msg.run_id).await);
            if over_cycle || !claimed {
                warn!(
                    run_id = msg.run_id,
                    cycle, "Fix budget spent with CI green — finishing the run"
                );
                super::add_progress_note(
                    state,
                    &msg.team_id,
                    &msg.run_id,
                    "The review fix rounds for this pull request are used and its CI is green: CoderHelm \
                     finished the run with the pull request ready, and the review's remaining \
                     notes are on it.",
                )
                .await;
                super::record_ci_outcome(
                    state,
                    &msg.team_id,
                    &msg.run_id,
                    super::CiOutcome::HandedOff(super::GaveUp::Budget),
                )
                .await;
                mark_pr_ready(
                    state,
                    &msg.team_id,
                    &github,
                    &repo_owner,
                    &repo_name,
                    pr_number,
                )
                .await;
                complete_run_with_status(
                    state,
                    &ticket_msg,
                    &msg.run_id,
                    "completed",
                    &pr_url,
                    pr_number,
                    &branch,
                    &usage,
                    wall_clock_secs(created_at, &start),
                )
                .await?;
                mark_events_processed(state, &msg.run_id, &events).await;
                return Ok(());
            }
            info!(
                run_id = msg.run_id,
                "Review found issues — implementing fix"
            );
            // The fix is a round of its own: its own budget, parked for a
            // fresh invocation when the review used most of this one, and
            // never a failed run when it can't finish.
            let base_sha =
                super::round::branch_head(&github, &repo_owner, &repo_name, &branch).await;
            let mut fix_round = run_round::Round::start(
                run_round::Kind::ReviewFix,
                (cycle + 1).min(u32::MAX as usize) as u32,
                &base_sha,
                &review_result.summary,
                // Bot self-review fix — scoped, unless human comments were
                // folded into the review context, or the last round on the
                // finding had an edit it needed refused.
                review_feedback.is_empty() && !own_scope.unscoped,
                chrono::Utc::now(),
            );
            // A round that didn't finish on this same head left its work on
            // the WIP branch: this one goes on from it (`run_fix_round` reads
            // it as a continuing round), never from a reset one.
            fix_round.wip_branch = carried;
            let mut ctx = FixContext {
                ticket_msg,
                provider,
                github,
                usage,
                rules,
                repo_instructions,
            };
            let pr = PrRef {
                owner: &repo_owner,
                repo: &repo_name,
                branch: &branch,
                number: pr_number,
                url: &pr_url,
            };
            // A round whose last attempt ran out of time starts in a fresh
            // invocation with its full budget, never after a review.
            let end = if own_scope.fresh {
                park_round(
                    state,
                    &msg,
                    (&ctx.ticket_msg, &ctx.usage),
                    &pr,
                    &fix_round,
                    false,
                    created_at,
                    &start,
                )
                .await?
            } else {
                run_fix_round(
                    state,
                    &msg,
                    &mut ctx,
                    &pr,
                    fix_round,
                    &mut Vec::new(),
                    created_at,
                    &start,
                )
                .await?
            };
            mark_events_processed(state, &msg.run_id, &events).await;
            match end {
                RoundEnd::Parked => return Ok(()),
                RoundEnd::Limited(why, _) => {
                    return super::end_at_usage_limit(
                        state,
                        &ctx.ticket_msg,
                        &msg.run_id,
                        &why,
                        &ctx.usage,
                        wall_clock_secs(created_at, &start),
                    )
                    .await;
                }
                // A review-fix round that used every step it had: what it
                // landed and its account are the head's to review now, and
                // the ledger takes the next round in a fresh step. Never a
                // run that finishes on a round cut short.
                // (Only a CI fix round is ever held.)
                RoundEnd::Incomplete | RoundEnd::Held { .. } => {
                    if set_run_awaiting_ci(
                        state,
                        &ctx.ticket_msg,
                        &msg.run_id,
                        &pr_url,
                        pr_number,
                        &branch,
                        &ctx.usage,
                        wall_clock_secs(created_at, &start),
                    )
                    .await?
                    {
                        send_delayed_resume(state, &msg, 5).await;
                    }
                    return Ok(());
                }
                RoundEnd::Done { files: 0 } if !own_open.is_empty() => {
                    // A round without changes made no progress on the own
                    // review's findings: the next review decides whether
                    // that is the second in a row.
                    warn!(
                        run_id = msg.run_id,
                        open = own_open.len(),
                        "Review fix produced no changes with own review findings open — reviewing again"
                    );
                    let progress = own_review_progress(&run_record);
                    record_own_review_progress(
                        state,
                        &msg.team_id,
                        &msg.run_id,
                        own_open.len(),
                        progress.stalled,
                        progress.rounds.saturating_add(1),
                    )
                    .await;
                    if set_run_awaiting_ci(
                        state,
                        &ctx.ticket_msg,
                        &msg.run_id,
                        &pr_url,
                        pr_number,
                        &branch,
                        &ctx.usage,
                        wall_clock_secs(created_at, &start),
                    )
                    .await?
                    {
                        send_delayed_resume(state, &msg, 5).await;
                    }
                    return Ok(());
                }
                RoundEnd::Done { files: 0 } => {
                    warn!(
                        run_id = msg.run_id,
                        "Review fix produced no changes — completing anyway"
                    );
                    mark_pr_ready(
                        state,
                        &msg.team_id,
                        &ctx.github,
                        &repo_owner,
                        &repo_name,
                        pr_number,
                    )
                    .await;
                    complete_run_with_status(
                        state,
                        &ctx.ticket_msg,
                        &msg.run_id,
                        "completed",
                        &pr_url,
                        pr_number,
                        &branch,
                        &ctx.usage,
                        wall_clock_secs(created_at, &start),
                    )
                    .await?;
                    return Ok(());
                }
                RoundEnd::Done { .. } => {}
            }

            // Back to awaiting_ci for the next CI run. Increment the shared
            // fix counter — writing 0 here reset the CI-fix budget each time.
            save_checkpoint(
                state,
                &msg.team_id,
                &msg.run_id,
                "pr",
                &branch,
                (cycle + 1).min(u8::MAX as usize) as u8,
                &ctx.usage,
            )
            .await;
            let still_active = set_run_awaiting_ci(
                state,
                &ctx.ticket_msg,
                &msg.run_id,
                &pr_url,
                pr_number,
                &branch,
                &ctx.usage,
                wall_clock_secs(created_at, &start),
            )
            .await?;

            // Schedule a safety-net resume in case the CI webhook is missed
            if still_active {
                send_delayed_resume(state, &msg, 120).await;
            }
            return Ok(());
        }
    }

    // Review/comment-only events (no CI signal): the two branches above both
    // skipped, but the run was already claimed to "running" — without this,
    // it wedged there and the reviewer's feedback was silently discarded.
    // Restore awaiting_ci and keep the safety net alive; comment feedback is
    // handled by the feedback pass once the run completes.
    if !has_ci_fail && !has_ci_pass {
        info!(
            run_id = msg.run_id,
            "Resume had no CI events (review/comments only) — restoring awaiting_ci"
        );
        let still_active = set_run_awaiting_ci(
            state,
            &ticket_msg,
            &msg.run_id,
            &pr_url,
            pr_number,
            &branch,
            &usage,
            wall_clock_secs(created_at, &start),
        )
        .await?;
        if still_active {
            send_delayed_resume(state, &msg, 120).await;
        }
    }

    // Mark events processed only after all work completes successfully
    mark_events_processed(state, &msg.run_id, &events).await;

    Ok(())
}

/// What a fix round on the run's pull request works with.
struct FixContext {
    ticket_msg: TicketMessage,
    provider: ModelProvider,
    github: GitHubClient,
    usage: TokenUsage,
    rules: Vec<String>,
    repo_instructions: String,
}

/// The pull request's repository and ticket, read from the run record.
struct FixTarget<'a> {
    owner: &'a str,
    repo: &'a str,
    base_branch: &'a str,
    ticket_id: &'a str,
    title: &'a str,
    issue_number: u64,
}

/// Loads what a fix round needs: the ticket (with its design mockups), the
/// team's model provider, GitHub, the run's usage so far, rules and the
/// repository's instructions.
async fn fix_context(
    state: &WorkerState,
    msg: &ResumeMessage,
    run_record: &std::collections::HashMap<String, AttributeValue>,
    t: &FixTarget<'_>,
) -> Result<FixContext, Box<dyn std::error::Error + Send + Sync>> {
    // Rehydrate the ticket's design mockups from the run record so the review
    // pass (and review-fix implement) can check the code AGAINST the design —
    // the empty vec here meant post-CI passes never saw the mockups.
    let image_attachments: Vec<crate::models::ImageAttachment> = run_record
        .get("image_attachments")
        .and_then(|v| v.as_s().ok())
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default();

    let mut answers = super::ticket_comments::know_decisions(
        state,
        msg.installation_id,
        &msg.team_id,
        t.ticket_id,
        &format!("{}/{}", t.owner, t.repo),
        "",
        &[],
    )
    .await;
    let asked = super::words::asked_since(state, &msg.team_id, &msg.run_id).await;
    common::steer::give_round(&mut answers, &asked);

    // Build a minimal TicketMessage for the implement/review passes
    let ticket_msg = TicketMessage {
        github_wait: Default::default(),
        team_id: msg.team_id.clone(),
        installation_id: msg.installation_id,
        source: TicketSource::Github,
        ticket_id: t.ticket_id.to_string(),
        title: t.title.to_string(),
        body: String::new(),
        repo_owner: t.owner.to_string(),
        repo_name: t.repo.to_string(),
        issue_number: t.issue_number,
        sender: String::new(),
        requester: None,
        base_branch: t.base_branch.to_string(),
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
        // Loaded once here; the fix and review rounds read it from the
        // message, with what already merged for the ticket when the run
        // builds only the rest (`common::merged_ticket`).
        team_instructions: common::merged_ticket::with_note(
            &super::load_team_instructions(state, &msg.team_id, t.owner, t.repo).await,
            common::merged_ticket::note_of(run_record).as_deref(),
        ),
        coder_learning: String::new(),
        person_direction: None,
        words: Vec::new(),
        // What people answered on the ticket: every fix and review round
        // builds with it, and the description never lists it as pending.
        // With what was asked for since the plan was made.
        answers,
        related: Vec::new(),
        new_run_id: None,
        assignee_id: None,
        assignee_link: None,
        assignee_account: None,
        route_override: None,
        plan_on: None,
        followup_of: None,
        after_merge: false,
        merged_note: common::merged_ticket::note_of(run_record),
        attempt: common::two_attempts::link_of_item(run_record),
        voyage_item: None,
        // A new run: the one step settles who it is for.
        route_from: None,
        started_by: None,
        recorded: false,
        origin: None,
    };

    let provider = ModelProvider::load_for_team(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
    )
    .await?;

    let github = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    )?;
    let run = (msg.team_id.as_str(), msg.run_id.as_str());
    super::local_run::land::knows_own_commits(state, &github, run).await;

    // This invocation's calls only: every run write adds them to what the
    // record holds. (Restoring a running total from the checkpoint and SETting
    // it wiped the run's cost once that checkpoint's 7-day TTL expired.)
    let usage = TokenUsage::default();

    // Load rules and repo instructions so CI fix / review fix have full context
    let rules = super::load_rules(state, &ticket_msg).await;
    let repo_instructions = super::load_repo_instructions(&github, t.owner, t.repo).await;
    Ok(FixContext {
        ticket_msg,
        provider,
        github,
        usage,
        rules,
        repo_instructions,
    })
}

/// The run's pull request, as a round needs it.
struct PrRef<'a> {
    owner: &'a str,
    repo: &'a str,
    branch: &'a str,
    number: u64,
    url: &'a str,
}

/// How a round's invocation ended.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RoundEnd {
    /// The round's work is done; `files` changed.
    Done { files: usize },
    /// Parked: it continues in a fresh invocation with its own budget.
    Parked,
    /// It can't finish: the run is completed with the round named as not
    /// finished, and Resume can run it again.
    Incomplete,
    /// A CI fix was made and the push gate holds it, and its steps stopped
    /// making progress on what holds it: `why`, with the fix kept on `wip`.
    Held { why: String, wip: String },
    /// The team's usage limit refused its model calls: it never ran, and no
    /// round runs until the limit is raised or the month turns. The limit's
    /// words, and whether the round stays on the run to go on then.
    Limited(String, bool),
}

/// Parks a round for a fresh invocation: the run waits (awaiting_ci) with
/// the round on its record, and a resume picks it up first thing.
#[allow(clippy::too_many_arguments)]
async fn park_round(
    state: &WorkerState,
    msg: &ResumeMessage,
    ctx: (&TicketMessage, &TokenUsage),
    pr: &PrRef<'_>,
    round: &run_round::Round,
    next_attempt: bool,
    created_at: Option<chrono::DateTime<chrono::Utc>>,
    start: &std::time::Instant,
) -> Result<RoundEnd, Box<dyn std::error::Error + Send + Sync>> {
    let parked = round.parked(next_attempt);
    super::round::record(state, &msg.team_id, &msg.run_id, &parked).await;
    // One status line per round, rewritten in place as its steps go
    // (`common::round_step::status`), never the same note appended each step.
    super::round_step::status(state, &msg.team_id, &msg.run_id, &parked).await;
    let still_active = set_run_awaiting_ci(
        state,
        ctx.0,
        &msg.run_id,
        pr.url,
        pr.number,
        pr.branch,
        ctx.1,
        wall_clock_secs(created_at, start),
    )
    .await?;
    if still_active {
        send_delayed_resume(state, msg, 5).await;
    }
    Ok(RoundEnd::Parked)
}

/// What a CI fix round does next with a step that ended at its time, once
/// [`round::time_up`](super::round::time_up) decided it and what that
/// needs is saved.
#[derive(Debug, Clone, PartialEq, Eq)]
enum AtTime {
    /// Finished: on to the push gate like any finished step.
    Finished,
    /// A step for the checks and the push, or the push alone, with no
    /// model call: the round is parked without spending an attempt.
    Park,
    /// Cut short mid-work with steps left: a fresh step goes on.
    GoOn,
    /// Written and not pushed, kept on its WIP branch, and why.
    Keep(String),
    /// Out of time before it had a fix.
    OutOfTime,
}

/// What [`round::time_up`](super::round::time_up) reads of a step that
/// ended at its time: `files` the round has on its WIP branch, `head` that
/// branch's head after the step, `check_left` whether that head still has
/// its one step for checks alone. Whether steps remain is the round's own
/// count after this step (`round_step::after_step`).
pub(crate) fn ended_at_time(
    round: &run_round::Round,
    head: &str,
    result: &super::implement::ImplementResult,
    files: Vec<String>,
    check_left: bool,
) -> super::round::Ended {
    super::round::Ended {
        files,
        owed: result.owed.clone(),
        unchecked: result.evidence.sandbox.refused_for_time,
        by_itself: result.ended_by_itself,
        may_continue: super::round_step::after_step(round, head, result).may_continue(),
        check_left,
    }
}

/// Decides a CI fix step that ended at its time (`round::time_up`) and
/// keeps what the next step or the run's words need on the held fix:
/// the owed checks, the push owed for want of time, or that the round ran
/// out of time.
async fn at_time(
    state: &WorkerState,
    msg: &ResumeMessage,
    gh: &super::round::Pr<'_>,
    round: &run_round::Round,
    result: &super::implement::ImplementResult,
    start: &std::time::Instant,
) -> AtTime {
    use super::round::TimeUp;
    let head = super::round::branch_head(gh.github, gh.owner, gh.repo, &round.wip_branch).await;
    let files = super::round::round_files(
        gh,
        &round.wip_branch,
        &round.base_sha,
        &result.files_modified,
    )
    .await
    // Not known: read as work, and the push gate reads it again.
    .unwrap_or_else(|_| vec![round.wip_branch.clone()]);
    let held = super::held_fix::load(state, &msg.team_id, &msg.run_id).await;
    let ended = ended_at_time(round, &head, result, files, held.check_left(&head));
    let waiting = || super::held_fix::Waiting {
        head: head.clone(),
        sandbox: result.evidence.sandbox.clone(),
        checks: result.evidence.checks.clone(),
        notes: result.evidence.notes.clone(),
    };
    let decided = super::round::time_up(&ended);
    info!(run_id = msg.run_id, decided = ?decided, files = ended.files.len(), by_itself = ended.by_itself, "A CI fix step ended at its time");
    match decided {
        TimeUp::Gate if ended.files.is_empty() => AtTime::Finished,
        TimeUp::Gate if super::round::may_push(*start, std::time::Instant::now()) => {
            AtTime::Finished
        }
        // Checked and whole, with no time left in this invocation to push:
        // only the push waits for the next one.
        TimeUp::Gate => {
            let held = held.owe_push(waiting());
            super::held_fix::save(state, &msg.team_id, &msg.run_id, &held).await;
            AtTime::Park
        }
        TimeUp::GoOn => AtTime::GoOn,
        TimeUp::Check => {
            let held = held.owe_checks("its checks hadn't run on its last edit", waiting());
            super::held_fix::save(state, &msg.team_id, &msg.run_id, &held).await;
            AtTime::Park
        }
        TimeUp::Keep(why) => {
            let held = held.held(&why, &[], None);
            super::held_fix::save(state, &msg.team_id, &msg.run_id, &held).await;
            AtTime::Keep(why)
        }
        TimeUp::Nothing => {
            let held = held.ran_out();
            super::held_fix::save(state, &msg.team_id, &msg.run_id, &held).await;
            AtTime::OutOfTime
        }
    }
}

/// What a step's result says of the code it left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Red {
    /// Its own: the checks ran in it, or no red is known for that code.
    Own,
    /// An earlier step's red, and the checks haven't run again since: the
    /// round's next step runs them, with no model call.
    RunAgain,
    /// An earlier step's red the checks gave twice: it stands.
    Stands,
    /// GitHub didn't say what the round changes. Nothing is pushed or ended
    /// on that: the round's next step goes on.
    Unread,
    /// The checks of a held fix ran, and there is no fix: the round's next
    /// step makes it.
    Gone,
}

/// GitHub didn't say what the round changes (`files`) for a while (its limit,
/// a 5xx, no answer): the round waits for it as it stands and spends no
/// attempt. False: it said it, or the wait can't be taken.
async fn waits_to_read(
    state: &WorkerState,
    msg: &ResumeMessage,
    ctx: (&TicketMessage, &TokenUsage),
    pr: &PrRef<'_>,
    round: &run_round::Round,
    files: &Result<Vec<String>, String>,
    at: (Option<chrono::DateTime<chrono::Utc>>, &std::time::Instant),
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    let known = crate::clients::github::outside_for(msg.installation_id);
    let Some(wait) = files
        .as_ref()
        .err()
        .and_then(|why| super::round::read_wait_of(why, known))
    else {
        return Ok(false);
    };
    wait_round_for_github(state, msg, ctx, pr, round, wait, at).await
}

/// Gives a step that ran no check the red result its code is held on
/// (`HeldFix::stands`), so the push gate reads that and never "no sandbox
/// could run the checks". A red that happened once may be luck: before it
/// stands for code nobody changed, the checks run once more
/// (`HeldFix::run_again`).
async fn keep_red(
    state: &WorkerState,
    msg: &ResumeMessage,
    gh: &super::round::Pr<'_>,
    wip: &str,
    files: &Result<Vec<String>, String>,
    evidence: &mut super::proof::RunEvidence,
) -> Red {
    let empty = files.as_ref().is_ok_and(Vec::is_empty);
    if empty && !evidence.sandbox.again {
        return Red::Own;
    }
    let held = super::held_fix::load(state, &msg.team_id, &msg.run_id).await;
    if empty {
        // The checks of a held fix ran, and the round has no fix: nothing was
        // done, and the next step makes it.
        super::held_fix::save(state, &msg.team_id, &msg.run_id, &held.gone()).await;
        return Red::Gone;
    }
    if let Err(e) = files {
        warn!(run_id = msg.run_id, error = %e, "Could not read what the round changes; it is read again");
        let held = held.read_again(super::held_fix::Waiting {
            head: super::round::branch_head(gh.github, gh.owner, gh.repo, wip).await,
            sandbox: evidence.sandbox.clone(),
            checks: evidence.checks.clone(),
            notes: evidence.notes.clone(),
        });
        super::held_fix::save(state, &msg.team_id, &msg.run_id, &held).await;
        return Red::Unread;
    }
    let kept = evidence.sandbox.kept
        && !evidence.sandbox.compare_owed
        && !evidence.sandbox.holding().is_empty();
    if held.red_on.is_none() && !kept && evidence.sandbox.failure.is_none() {
        return Red::Own;
    }
    let head = super::round::branch_head(gh.github, gh.owner, gh.repo, wip).await;
    if let Some(why) = held.held_before(&head, &evidence.sandbox).filter(|_| !kept) {
        evidence.sandbox.held_before = why;
        return Red::Own;
    }
    if head.is_empty() {
        return Red::Own;
    }
    if !kept {
        let Some(red) = held.stands(&head, &evidence.sandbox) else {
            return Red::Own;
        };
        evidence.sandbox = red.sandbox.clone();
        evidence.checks = red.checks.clone();
    }
    if !held.again_left(&head) {
        return Red::Stands;
    }
    info!(
        run_id = msg.run_id,
        "The fix is held on a red nobody changed anything for; its checks run once more"
    );
    let held = held.run_again(&head, &evidence.notes);
    super::held_fix::save(state, &msg.team_id, &msg.run_id, &held).await;
    Red::RunAgain
}

/// Keeps a held CI fix for the round's next step (`held_fix`): what held it,
/// and its result when a red step still waits to be compared with the code
/// before it. `red`: whose result it is held on ([`keep_red`]); one no check
/// ran for in this step counts as no second time.
async fn hold_fix(
    state: &WorkerState,
    msg: &ResumeMessage,
    hold: &super::push_checks::Hold,
    evidence: &super::proof::RunEvidence,
    head: &str,
    red: Red,
) -> super::held_fix::HeldFix {
    let again = evidence.sandbox.again;
    let result = super::held_fix::Waiting {
        head: head.to_string(),
        sandbox: super::proof::SandboxRecord {
            kept: false,
            again: false,
            ..evidence.sandbox.clone()
        },
        checks: evidence.checks.clone(),
        notes: evidence.notes.clone(),
    };
    let waiting = hold.compare_owed.then(|| result.clone());
    let held = super::held_fix::load(state, &msg.team_id, &msg.run_id).await;
    let mut held = if red == Red::Stands {
        held.still_held(&hold.said)
    } else {
        held.held(&hold.said, &hold.failures, waiting)
    };
    if again {
        held.again_head = head.to_string();
    }
    held.red_on = Some(result).filter(|r| !r.sandbox.holding().is_empty());
    super::held_fix::save(state, &msg.team_id, &msg.run_id, &held).await;
    held
}

/// Whether the round takes another step on the fix it holds: while it may
/// continue, and once more when its steps are used and the last one ended
/// with a red no step has started from (`HeldFix::last_look`). Never when the
/// same failures held it twice, or a step changed nothing for the red and the
/// checks gave it again ([`Red::Stands`]).
async fn goes_on_from_red(
    state: &WorkerState,
    msg: &ResumeMessage,
    held: &mut super::held_fix::HeldFix,
    round: &run_round::Round,
    red: Red,
) -> bool {
    if held.stuck() {
        return false;
    }
    if round.may_continue() {
        return true;
    }
    if red == Red::Stands || !held.last_look() {
        return false;
    }
    super::held_fix::save(state, &msg.team_id, &msg.run_id, held).await;
    true
}

/// Runs one fix round's implement inside its own budget. A round that would
/// start with too little of this invocation left, or that uses its budget
/// with work left, is parked for a fresh invocation and goes on from its
/// checkpoint while its steps save work (`run_round::Round::stepped`, up to
/// `run_round::MAX_STEPS`); a round at a dead end lands what it finished on
/// the pull request and says what it couldn't do.
#[allow(clippy::too_many_arguments)]
async fn run_fix_round(
    state: &WorkerState,
    msg: &ResumeMessage,
    ctx: &mut FixContext,
    pr: &PrRef<'_>,
    round: run_round::Round,
    // The edits the round was refused and never made (`write_guard`): what
    // decides the next round reads them (`supervisor::progressed`).
    refused: &mut Vec<super::write_guard::Refusal>,
    created_at: Option<chrono::DateTime<chrono::Utc>>,
    start: &std::time::Instant,
) -> Result<RoundEnd, Box<dyn std::error::Error + Send + Sync>> {
    if !super::round::may_start(*start, std::time::Instant::now()) {
        return park_round(
            state,
            msg,
            (&ctx.ticket_msg, &ctx.usage),
            pr,
            &round,
            false,
            created_at,
            start,
        )
        .await;
    }
    // A round resumed by a person starts from the branch as it is now.
    let mut round = round;
    if round.base_sha.is_empty() {
        round.base_sha = super::round::branch_head(&ctx.github, pr.owner, pr.repo, pr.branch).await;
    }
    // The gate every round passes: the same findings on the same commit
    // round after round, or a pull request nobody has touched for days,
    // hand the run to a person instead of taking another round
    // (`round_gate`). A round already working (a later step of it) was
    // admitted when it started.
    if round.wip_branch.is_empty()
        && super::round_gate::stopped(state, &msg.team_id, &msg.run_id, &round).await
    {
        return Ok(RoundEnd::Parked);
    }
    // A fresh code round may run on the assignee's machine
    // (`local_run::fix_route`): it is offered there and this step ends.
    if round.wip_branch.is_empty() {
        if let Some(kind) = super::local_run::fix_route::kind_of(round.kind, !round.scoped) {
            let scope = ctx
                .github
                .compare_changed_files(pr.owner, pr.repo, &ctx.ticket_msg.base_branch, pr.branch)
                .await
                .unwrap_or_default();
            match super::local_run::fix_route::route_round(
                state,
                &ctx.github,
                &ctx.ticket_msg,
                &msg.run_id,
                pr.branch,
                kind,
                super::local_run::fix_brief::FixSource::text(&round.feedback),
                scope,
                "",
                &crate::models::WorkerMessage::Resume(msg.clone()),
            )
            .await
            {
                super::local_run::fix_route::Routed::Cloud => {
                    // What a machine sent of this round before.
                    round.wip_branch = super::local_run::sent_work::for_round(
                        state,
                        (&msg.team_id, &msg.run_id),
                        &crate::models::WorkerMessage::Resume(msg.clone()),
                        (kind, &round.feedback),
                    )
                    .await;
                }
                super::local_run::fix_route::Routed::Local
                | super::local_run::fix_route::Routed::Busy => {
                    super::round::record(state, &msg.team_id, &msg.run_id, &round.parked(false))
                        .await;
                    set_run_awaiting_ci(
                        state,
                        &ctx.ticket_msg,
                        &msg.run_id,
                        pr.url,
                        pr.number,
                        pr.branch,
                        &ctx.usage,
                        wall_clock_secs(created_at, start),
                    )
                    .await?;
                    return Ok(RoundEnd::Parked);
                }
            }
        }
    }
    // The round writes to its own WIP branch, never the pull request's: a
    // continuing round picks up the one it has.
    let continuing = !round.wip_branch.is_empty();
    let round_pr = super::round::Pr {
        state,
        run: (&msg.team_id, &msg.run_id),
        github: &ctx.github,
        owner: pr.owner,
        repo: pr.repo,
        branch: pr.branch,
    };
    round.wip_branch = super::round::open_wip(&round_pr, &round.wip_branch).await?;
    // Where its WIP branch stands before this step: a step that leaves it
    // there saved nothing new.
    if round.last_head.is_empty() {
        round.last_head =
            super::round::branch_head(&ctx.github, pr.owner, pr.repo, &round.wip_branch).await;
    }
    // What the round is judged by: the findings it is to close
    // (`common::round_step`). A CI round's failing assertion came with it.
    super::round_step::begin(&mut round, "", &[], "");
    // The preview, for a check only it runs: read once before the step.
    let preview = if round.ci_only.is_empty() {
        None
    } else {
        super::round_step::read_preview(state, &msg.team_id, &msg.run_id).await
    };
    if let Some(p) = &preview {
        super::round_step::with_fact(&mut round, &p.line);
    }
    super::round::record(state, &msg.team_id, &msg.run_id, &round).await;
    super::round_step::status(state, &msg.team_id, &msg.run_id, &round).await;
    super::update_pass(state, &msg.team_id, &msg.run_id, "implement").await?;
    // A continuing step starts from the round's checkpoint, never by reading
    // the branch, its history and the first step's logs again.
    let feedback = if round.attempt > 1 || continuing {
        format!(
            "{}\n\n{}",
            super::round_step::brief(&round),
            super::round::CONTINUING
        )
    } else {
        round.feedback.clone()
    };
    let plan_result = plan::PlanResult {
        proposal: String::new(),
        tasks: String::new(),
        spec: String::new(),
        design: String::new(),
        repo_tasks: vec![],
        fix: None,
    };
    let pass_start = std::time::Instant::now();
    let usage_before = ctx.usage.clone();
    let step_cache = FileCache::default();
    let step = implement::run(
        state,
        &ctx.ticket_msg,
        &ctx.github,
        &plan_result,
        &round.wip_branch,
        &ctx.rules,
        &ctx.repo_instructions,
        Some(&feedback),
        // A round on the ladder's escalate rung takes the strongest model.
        if round.feedback.contains(super::supervisor::ESCALATED) {
            "complex"
        } else {
            "medium"
        },
        &ctx.provider,
        &mut ctx.usage,
        &step_cache,
        Some(&msg.run_id),
        Some(super::round::deadline(*start)),
        super::write_guard::RoundFor::of_round(round.kind, round.scoped),
    );
    let step = super::round_step::with_preview(preview, step);
    let result =
        super::round_step::leased(&msg.team_id, super::round::deadline(*start), step).await;
    // Every step writes its conversation, whatever came of it.
    if let Ok(r) = &result {
        super::round_step::log_step(
            state,
            &msg.team_id,
            &msg.run_id,
            &round,
            &r.conversation_log,
        )
        .await;
    }
    write_pass_trace(
        state,
        &msg.team_id,
        &msg.run_id,
        &format!("{}:{}", round.kind.as_str(), round.number),
        pass_start,
        &usage_before,
        &ctx.usage,
        None,
    )
    .await;
    let gh = super::round::Pr {
        state,
        run: (&msg.team_id, &msg.run_id),
        github: &ctx.github,
        owner: pr.owner,
        repo: pr.repo,
        branch: pr.branch,
    };
    // A step that ended at its time is decided once (`round::time_up`):
    // finished work goes on like any finished step, never dropped or kept
    // for the clock alone.
    let mut result = result;
    if let Ok(r) = &mut result {
        if r.timed_out && round.kind == run_round::Kind::CiFix {
            match at_time(state, msg, &gh, &round, r, start).await {
                AtTime::Finished => r.timed_out = false,
                AtTime::GoOn | AtTime::OutOfTime => {}
                AtTime::Park => {
                    return park_round(
                        state,
                        msg,
                        (&ctx.ticket_msg, &ctx.usage),
                        pr,
                        &round,
                        false,
                        created_at,
                        start,
                    )
                    .await;
                }
                AtTime::Keep(why) => {
                    super::round::clear(state, &msg.team_id, &msg.run_id).await;
                    // On the record, so Retry goes on from the kept fix.
                    super::round::hold(state, &msg.team_id, &msg.run_id, &round, &why).await;
                    return Ok(RoundEnd::Held {
                        why,
                        wip: round.wip_branch.clone(),
                    });
                }
            }
        } else if r.timed_out {
            let head =
                super::round::branch_head(&ctx.github, pr.owner, pr.repo, &round.wip_branch).await;
            let ended = ended_at_time(&round, &head, r, r.files_modified.clone(), false);
            if super::round::time_up(&ended) == super::round::TimeUp::Gate {
                r.timed_out = false;
            }
        }
    }
    match result {
        Ok(mut r) if r.timed_out => {
            // What this step was too short to start is owed: the next step
            // of the round runs it first, with its full time.
            round.feedback = super::implement::owed_first(&round.feedback, &r.owed);
            // What it wrote and put back on purpose is settled: the next
            // step goes on from it instead of deciding it again.
            round.feedback = run_round::settled_first(&round.feedback, &r.conversation_log);
            // Progress is what the round is for (`common::round_step`): a
            // changed failing check, a closed finding, or for other rounds
            // new work saved. Its checkpoint seeds the next step.
            round = super::round_step::after_step(
                &round,
                &super::round::branch_head(&ctx.github, pr.owner, pr.repo, &round.wip_branch).await,
                &r,
            );
            if round.may_continue() {
                park_round(
                    state,
                    msg,
                    (&ctx.ticket_msg, &ctx.usage),
                    pr,
                    &round,
                    true,
                    created_at,
                    start,
                )
                .await
            } else {
                if round.kind == run_round::Kind::ReviewFix {
                    // Cut short, not blocked: the review of the head reads
                    // what it did, and the ledger's next round starts in a
                    // fresh step that runs what is owed first.
                    if !r.owed.is_empty() {
                        r.evidence.notes.push_str(&format!(
                            "\n\nOwed (cut short by the step's time, to run first next): {}",
                            r.owed
                                .iter()
                                .map(|c| format!("`{c}`"))
                                .collect::<Vec<_>>()
                                .join("; ")
                        ));
                    }
                    record_own_round_note(
                        state,
                        &msg.team_id,
                        &msg.run_id,
                        &round.feedback,
                        &r.evidence,
                    )
                    .await;
                    Box::pin(super::own_review_ledger::record_round_end(
                        state,
                        &msg.team_id,
                        &msg.run_id,
                        vec![super::own_review_ledger::Blocker::NoTime],
                        r.evidence.latest_notes(),
                    ))
                    .await;
                }
                // A dead end: what it finished lands on the pull request,
                // never stranded on its WIP branch, and the run says what
                // it couldn't do.
                let message =
                    super::round::round_message(state, &msg.team_id, &ctx.ticket_msg, &round).await;
                let landed = super::round::stop_landing(
                    state,
                    &msg.team_id,
                    &msg.run_id,
                    &gh,
                    &round,
                    &run_round::out_of_time(&round, &super::implement::owed_line(&r.owed)),
                    (&message, pr.number, r.evidence.latest_notes()),
                )
                .await;
                if landed > 0 {
                    // A sentence it wrote into a file that says a check
                    // passes stands only on a recorded result.
                    super::file_claims::settle(
                        state,
                        &ctx.ticket_msg,
                        &ctx.github,
                        pr.branch,
                        &r.evidence,
                    )
                    .await;
                    let _ = super::description::head_moved(
                        &super::description::Moved {
                            state,
                            github: &ctx.github,
                            team_id: &msg.team_id,
                            installation_id: ctx.ticket_msg.installation_id,
                            owner: pr.owner,
                            repo: pr.repo,
                            number: pr.number,
                            ticket_id: &ctx.ticket_msg.ticket_id,
                            team_instructions: &ctx.ticket_msg.team_instructions,
                            requests: &[],
                        },
                        &ctx.provider,
                        &mut ctx.usage,
                    )
                    .await;
                }
                Ok(RoundEnd::Incomplete)
            }
        }
        Ok(mut r) => {
            // The description is CoderHelm's to rebuild: an account that
            // says it can't be edited, or leaves an edit of it to a person,
            // loses that sentence and the rebuild runs below, whether or not
            // the round pushed code.
            let (account, handed_off) =
                super::description::round_account(r.evidence.latest_notes());
            if handed_off {
                warn!(run_id = %msg.run_id, "A fix round handed the description to a person; rebuilding it from the branch");
                r.evidence.notes = account;
            }
            // The round asked for the description through its tool, or
            // handed it to a person: either way it is rebuilt now.
            let rebuild_description = handed_off || r.description_rebuild;
            // A CI round's account says where the fix lives: what runs the
            // next round reads it (`common::red_reach`).
            if round.kind == run_round::Kind::CiFix {
                save_fix_account(state, &msg.team_id, &msg.run_id, &r.evidence.notes).await;
            }
            *refused = std::mem::take(&mut r.refused);
            let outside_plan = std::mem::take(&mut r.outside_plan);
            // What this round was asked and looked up reaches the next one.
            if round.kind == run_round::Kind::ReviewFix {
                record_own_round_note(
                    state,
                    &msg.team_id,
                    &msg.run_id,
                    &round.feedback,
                    &r.evidence,
                )
                .await;
                // What blocked it (a refused edit, checks skipped for time,
                // a tool's input) is not the model failing: the next review
                // reads it per finding (`own_review_ledger`).
                Box::pin(super::own_review_ledger::record_round_end(
                    state,
                    &msg.team_id,
                    &msg.run_id,
                    super::own_review_ledger::blockers_of(refused, &r.conversation_log),
                    r.evidence.latest_notes(),
                ))
                .await;
            }
            // A CI fix passes the same push gate whichever step of its round
            // finished it (`push_checks::before_push`).
            let mut checked = None;
            let files = if round.kind == run_round::Kind::CiFix {
                super::round::round_files(
                    &gh,
                    &round.wip_branch,
                    &round.base_sha,
                    &r.files_modified,
                )
                .await
            } else {
                Ok(Vec::new())
            };
            let red = keep_red(state, msg, &gh, &round.wip_branch, &files, &mut r.evidence).await;
            let goes_on = matches!(red, Red::RunAgain | Red::Unread | Red::Gone);
            if goes_on {
                round.feedback = super::held_fix::held_first(
                    &round.feedback,
                    &super::held_fix::load(state, &msg.team_id, &msg.run_id).await,
                );
            }
            if waits_to_read(
                state,
                msg,
                (&ctx.ticket_msg, &ctx.usage),
                pr,
                &round,
                &files,
                (created_at, start),
            )
            .await?
            {
                return Ok(RoundEnd::Parked);
            }
            if matches!(red, Red::Unread | Red::Gone) && !round.may_continue() {
                let why = match red {
                    Red::Gone => super::held_fix::GONE,
                    _ => super::held_fix::UNREAD,
                }
                .to_string();
                super::round::clear(state, &msg.team_id, &msg.run_id).await;
                super::round::hold(state, &msg.team_id, &msg.run_id, &round, &why).await;
                return Ok(RoundEnd::Held {
                    why,
                    wip: round.wip_branch.clone(),
                });
            }
            if goes_on {
                return park_round(
                    state,
                    msg,
                    (&ctx.ticket_msg, &ctx.usage),
                    pr,
                    &round,
                    red != Red::RunAgain,
                    created_at,
                    start,
                )
                .await;
            }
            let files = files.unwrap_or_default();
            if !files.is_empty() {
                match super::push_checks::before_push(
                    &gh,
                    &round.wip_branch,
                    &round.base_sha,
                    &r.evidence.sandbox,
                    &r.evidence.checks,
                    &files,
                )
                .await
                {
                    super::push_checks::Gate::Push(line) => checked = line,
                    super::push_checks::Gate::Hold(hold) => {
                        let head = super::round::branch_head(
                            &ctx.github,
                            pr.owner,
                            pr.repo,
                            &round.wip_branch,
                        )
                        .await;
                        let mut held = hold_fix(state, msg, &hold, &r.evidence, &head, red).await;
                        round = super::round_step::after_step(&round, &head, &r);
                        if goes_on_from_red(state, msg, &mut held, &round, red).await {
                            round.feedback = super::held_fix::held_first(&round.feedback, &held);
                            super::add_progress_note(
                                state,
                                &msg.team_id,
                                &msg.run_id,
                                &format!("The CI fix isn't pushed yet: {}.", hold.said),
                            )
                            .await;
                            return park_round(
                                state,
                                msg,
                                (&ctx.ticket_msg, &ctx.usage),
                                pr,
                                &round,
                                true,
                                created_at,
                                start,
                            )
                            .await;
                        }
                        super::round::clear(state, &msg.team_id, &msg.run_id).await;
                        // On the record, so Retry goes on from the kept fix.
                        super::round::hold(state, &msg.team_id, &msg.run_id, &round, &hold.said)
                            .await;
                        return Ok(RoundEnd::Held {
                            why: hold.said,
                            wip: round.wip_branch.clone(),
                        });
                    }
                }
            }
            // Done: the round's changes land on the pull request as one
            // commit, one push.
            let mut message =
                super::round::round_message(state, &msg.team_id, &ctx.ticket_msg, &round).await;
            if let Some(line) = &checked {
                message = format!("{message}\n\n{line}");
            }
            // What CI said when the round started, not what a step's own
            // edits broke since.
            let broken = if round.kind == run_round::Kind::CiFix {
                super::held_fix::load(state, &msg.team_id, &msg.run_id)
                    .await
                    .red
            } else {
                String::new()
            };
            match super::round::land_agreeing(
                &gh,
                &round.wip_branch,
                &round.base_sha,
                &message,
                pr.number,
                r.evidence.latest_notes(),
                &broken,
            )
            .await
            {
                super::round::Landed::Pushed { files } => {
                    super::round::clear(state, &msg.team_id, &msg.run_id).await;
                    if round.kind == run_round::Kind::CiFix && files > 0 {
                        // One more pushed fix for each failing test.
                        let keys = super::held_fix::load(state, &msg.team_id, &msg.run_id)
                            .await
                            .keys;
                        super::push_checks::record_push(state, &msg.team_id, &msg.run_id, &keys)
                            .await;
                        super::held_fix::landed(
                            state,
                            &msg.team_id,
                            &msg.run_id,
                            &r.evidence.notes,
                        )
                        .await;
                    }
                    // The pull request changed: its description is rewritten
                    // from the whole diff now, never left on the earlier
                    // version.
                    if files > 0 {
                        // A sentence the round wrote into a file that says
                        // a check passes stands only on a recorded result.
                        super::file_claims::settle(
                            state,
                            &ctx.ticket_msg,
                            &ctx.github,
                            pr.branch,
                            &r.evidence,
                        )
                        .await;
                    }
                    if files > 0 || rebuild_description {
                        let _ = super::description::head_moved(
                            &super::description::Moved {
                                state,
                                github: &ctx.github,
                                team_id: &msg.team_id,
                                installation_id: ctx.ticket_msg.installation_id,
                                owner: pr.owner,
                                repo: pr.repo,
                                number: pr.number,
                                ticket_id: &ctx.ticket_msg.ticket_id,
                                team_instructions: &ctx.ticket_msg.team_instructions,
                                requests: &[],
                            },
                            &ctx.provider,
                            &mut ctx.usage,
                        )
                        .await;
                    }
                    // The files outside the plan's the round edited, with
                    // why, are on the pull request.
                    if files > 0 {
                        let told = super::words::told(state, &msg.team_id, &msg.run_id).await;
                        super::habits_check::record_outside(
                            &ctx.github,
                            pr.owner,
                            pr.repo,
                            pr.number,
                            &outside_plan,
                            &told,
                        )
                        .await;
                    }
                    Ok(RoundEnd::Done { files })
                }
                super::round::Landed::Nothing => {
                    super::round::clear(state, &msg.team_id, &msg.run_id).await;
                    if rebuild_description {
                        let _ = super::description::head_moved(
                            &super::description::Moved {
                                state,
                                github: &ctx.github,
                                team_id: &msg.team_id,
                                installation_id: ctx.ticket_msg.installation_id,
                                owner: pr.owner,
                                repo: pr.repo,
                                number: pr.number,
                                ticket_id: &ctx.ticket_msg.ticket_id,
                                team_instructions: &ctx.ticket_msg.team_instructions,
                                requests: &[],
                            },
                            &ctx.provider,
                            &mut ctx.usage,
                        )
                        .await;
                    }
                    Ok(RoundEnd::Done { files: 0 })
                }
                super::round::Landed::Refused(why) => {
                    // A review fix round refused for undoing an earlier
                    // review fix: the reviews disagree, and the findings it
                    // took are kept open for people, never flipped back and
                    // forth in more rounds.
                    if round.kind == run_round::Kind::ReviewFix
                        && why.contains(super::round_agree::UNDO_MARK)
                    {
                        let mut l =
                            super::own_review_ledger::load(state, &msg.team_id, &msg.run_id).await;
                        if l.keep_undoing_open() > 0 {
                            super::own_review_ledger::save(state, &msg.team_id, &msg.run_id, &l)
                                .await;
                            info!(run_id = %msg.run_id, "A review fix would undo an earlier review fix: its findings are kept open for people");
                        }
                    }
                    // A planned-work round refused for undoing a review fix
                    // met the review's decision on those files: the check
                    // after it follows that decision (`after_planned_round`).
                    if round.kind == run_round::Kind::PlannedWork {
                        refused.extend(super::round_agree::undone_files(&why).into_iter().map(
                            |t| super::write_guard::Refusal {
                                path: t.path,
                                why: format!("{} ({})", super::round_agree::UNDO_MARK, t.sha),
                            },
                        ));
                    }
                    // It would take back a fix the checks passed with: that
                    // is settled, no step of this round may do it another
                    // way. Nothing landed, so it counts as no progress, and
                    // the ticket's owner is asked when the ticket wants the
                    // other version (`green_fix`).
                    if why.contains(super::green_fix::GREEN_MARK) {
                        info!(run_id = %msg.run_id, reason = %why, "The round would take back a fix the checks passed with: it stays");
                        super::green_fix::after_refusal(
                            state,
                            &ctx.github,
                            &ctx.ticket_msg,
                            &msg.run_id,
                            pr.branch,
                            &why,
                        )
                        .await;
                        super::round::start_clean(&gh, &mut round).await;
                        super::round::clear(state, &msg.team_id, &msg.run_id).await;
                        return Ok(RoundEnd::Done { files: 0 });
                    }
                    round_fault(
                        state,
                        msg,
                        (&ctx.ticket_msg, &ctx.usage),
                        pr,
                        &gh,
                        round,
                        (&why, true),
                        crate::clients::github::outside_for(msg.installation_id),
                        (created_at, start),
                    )
                    .await
                }
            }
        }
        Err(e) => {
            let err: &(dyn std::error::Error + 'static) = &*e;
            // A transient model failure is another step of the same round
            // (bounded by its attempts), not the round failing.
            if common::model_retry::is_transient_model_error(err) && round.may_continue() {
                warn!(run_id = msg.run_id, error = %e, "Fix round hit a transient model error — continuing in a fresh step");
                return park_round(
                    state,
                    msg,
                    (&ctx.ticket_msg, &ctx.usage),
                    pr,
                    &round,
                    true,
                    created_at,
                    start,
                )
                .await;
            }
            // The team's usage limit refused the round's model calls: it
            // never ran, and running it again meets the same limit. Typed by
            // the call that refused (`model_retry::ModelErrorKind`), never read
            // from the words.
            if let Some(m) = common::model_retry::model_error(err)
                .filter(|m| m.kind == common::model_retry::ModelErrorKind::LimitReached)
            {
                let why = m.to_string();
                warn!(run_id = msg.run_id, reason = %why, "Fix round refused by the usage limit: it never ran");
                let kept = super::round::waits_for_the_limit(&gh, &round).await;
                return Ok(RoundEnd::Limited(why, kept));
            }
            warn!(run_id = msg.run_id, error = %e, "Fix round met an error; taking the way around it");
            // GitHub refusing for a while (its hourly limit, a 5xx, no
            // answer) is known from the error itself, else from what this
            // process saw of the installation's limit.
            let known = crate::clients::github::outside_wait(err)
                .or_else(|| crate::clients::github::outside_for(msg.installation_id));
            round_fault(
                state,
                msg,
                (&ctx.ticket_msg, &ctx.usage),
                pr,
                &gh,
                round,
                (&common::run_fail::error_text(err), false),
                known,
                (created_at, start),
            )
            .await
        }
    }
}

/// A fix round met a fault (its changes couldn't land, its pass errored):
/// the same classified decision as the CI fix round's
/// (`round::plan_for_fault`). While the round may continue it runs again
/// in a fresh step: on its work branch when only the landing failed, from
/// the pull request's head otherwise. Only a round with no step left is
/// recorded as the one that didn't finish.
#[allow(clippy::too_many_arguments)]
async fn round_fault(
    state: &WorkerState,
    msg: &ResumeMessage,
    ctx: (&TicketMessage, &TokenUsage),
    pr: &PrRef<'_>,
    gh: &super::round::Pr<'_>,
    mut round: run_round::Round,
    // The fault, and whether it met the landing of a fix that had passed the
    // push gate.
    (why, landing): (&str, bool),
    // What is known of GitHub refusing right now: the cause and the
    // seconds left (`round::github_wait_of`).
    github_known: Option<(common::github_wait::Cause, u64)>,
    (created_at, start): (Option<chrono::DateTime<chrono::Utc>>, &std::time::Instant),
) -> Result<RoundEnd, Box<dyn std::error::Error + Send + Sync>> {
    // GitHub's limit is a wait, never a fault: the round goes on as itself
    // (its work branch, its attempt) once the limit resets.
    if let Some((cause, wait)) = super::round::github_wait_of(why, github_known) {
        if wait_round_for_github(
            state,
            msg,
            ctx,
            pr,
            &round,
            (cause, wait),
            (created_at, start),
        )
        .await?
        {
            return Ok(RoundEnd::Parked);
        }
    }
    let plan = super::round::plan_for_fault(
        round.kind,
        why,
        super::round::after_fault_parked(round.may_continue()),
    );
    warn!(
        run_id = msg.run_id,
        fault = ?plan.class,
        way_around = ?super::round::way_around(plan.class),
        next = ?plan.next,
        error = %why,
        "Fix round met a fault"
    );
    if plan.next == super::round::AfterFault::Supervisor {
        // A step that broke on a held fix takes nothing from it: the round
        // ends as held, with what holds the code its branch has now, and
        // Retry goes on from the fix. One whose landing failed passed the
        // push gate: nothing held it, and the fault is what is said.
        if round.kind == run_round::Kind::CiFix && !plan.clean && !landing {
            let held = super::held_fix::load(state, &msg.team_id, &msg.run_id).await;
            let head =
                super::round::branch_head(gh.github, gh.owner, gh.repo, &round.wip_branch).await;
            let here = held.repo == format!("{}/{}", pr.owner, pr.repo);
            let holds = held.holds_at(&head).filter(|_| here);
            if let Some(why) = holds {
                if super::round::has_work(gh, &round.wip_branch).await {
                    super::round::clear(state, &msg.team_id, &msg.run_id).await;
                    super::round::hold(state, &msg.team_id, &msg.run_id, &round, &why).await;
                    return Ok(RoundEnd::Held {
                        why,
                        wip: round.wip_branch.clone(),
                    });
                }
            }
        }
        super::round::finish_incomplete(
            state,
            &msg.team_id,
            &msg.run_id,
            gh,
            &round,
            &format!("its changes couldn't land on the pull request: {why}"),
        )
        .await;
        return Ok(RoundEnd::Incomplete);
    }
    super::add_progress_note(state, &msg.team_id, &msg.run_id, &plan.note).await;
    if plan.clean {
        super::round::start_clean(gh, &mut round).await;
    }
    // A change refused for undoing an earlier review fix: the next step is
    // told why, so it keeps that fix or says why it must go
    // (`round_agree::undoes`).
    if why.contains(super::round_agree::UNDO_MARK) || why.contains(super::green_fix::LOOSEN_MARK) {
        round.feedback = run_round::with_note(
            &round.feedback,
            &format!("Your last change wasn't landed: {why}."),
        );
    }
    park_round(state, msg, ctx, pr, &round, true, created_at, start).await
}

/// A fix round GitHub refused for a while waits for GitHub as the same
/// round. It is parked as it stands (the attempt it was on, its work branch
/// with everything it saved) and the resume that runs it is sent for
/// GitHub's reset, in hops (`common::github_wait`): no attempt is spent, no
/// work is thrown away, and nothing is asked of GitHub meanwhile. False
/// when the run has taken every wait it may or the wait couldn't be sent:
/// the fault's usual way follows then.
async fn wait_round_for_github(
    state: &WorkerState,
    msg: &ResumeMessage,
    ctx: (&TicketMessage, &TokenUsage),
    pr: &PrRef<'_>,
    round: &run_round::Round,
    (cause, wait): (common::github_wait::Cause, u64),
    (created_at, start): (Option<chrono::DateTime<chrono::Utc>>, &std::time::Instant),
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    if !super::round::may_wait_for_github(cause, msg.github_wait.waits)
        || state.config.ci_fix_queue_url.is_empty()
    {
        return Ok(false);
    }
    super::round::record(state, &msg.team_id, &msg.run_id, &round.parked(false)).await;
    let still_active = set_run_awaiting_ci(
        state,
        ctx.0,
        &msg.run_id,
        pr.url,
        pr.number,
        pr.branch,
        ctx.1,
        wall_clock_secs(created_at, start),
    )
    .await?;
    if !still_active {
        // Cancelled or ended meanwhile: nothing to send on.
        return Ok(true);
    }
    Ok(send_github_wait(state, msg, cause, wait).await)
}

/// A parked CI fix round ended with nothing changed. CI is as it was, so that
/// ends neither the round's work nor the run: the checks are read again. Red
/// still, the next round is told what this one concluded and takes another
/// way (`common::content_gap::repeat_brief`); green meanwhile, the run goes
/// on. It counts as a cycle without progress, and as many in a row as end the
/// loop anywhere else (`MAX_STALL_CYCLES`) end it here, with what fails named.
async fn another_way(
    state: &WorkerState,
    msg: &ResumeMessage,
    ctx: &FixContext,
    pr: &PrRef<'_>,
    number: u32,
    created_at: Option<chrono::DateTime<chrono::Utc>>,
    start: &std::time::Instant,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (team, run) = (msg.team_id.as_str(), msg.run_id.as_str());
    let tree = ctx.github.get_tree_sha(pr.owner, pr.repo, pr.branch).await;
    let tree = tree.ok();
    if record_fix_progress(state, team, run, tree.as_deref(), tree.as_deref()).await {
        let at = common::repo_ci::PrCi {
            repo: format!("{}/{}", pr.owner, pr.repo),
            branch: pr.branch.to_string(),
            number: pr.number,
            url: pr.url.to_string(),
            ..Default::default()
        };
        let head = super::round::branch_head(&ctx.github, pr.owner, pr.repo, pr.branch).await;
        let red = repo_red(&ctx.github, &at, &head).await;
        if !red.checks.is_empty() {
            let said = run_text(state, team, run, "last_fix_account").await;
            let said = said.lines().map(str::trim).find(|l| !l.is_empty());
            let said = common::truncate_str(said.unwrap_or("no explanation"), 240);
            return end_red_ci_rounds_as(
                state,
                &ctx.ticket_msg,
                run,
                &ctx.github,
                (pr.branch, pr.number, pr.url),
                &ctx.usage,
                wall_clock_secs(created_at, start),
                (&red.checks, &red.excerpt),
                &[format!("a fix round that changed nothing ({said})")],
                super::GaveUp::NoChange,
                "CoderHelm's last fix rounds found nothing to change on this branch while these \
                 checks fail. The next step is a look at the cause they missed; Retry lets \
                 CoderHelm go on.",
            )
            .await;
        }
    }
    info!(
        run_id = run,
        "The CI fix round changed nothing; the checks are read again for another way"
    );
    save_checkpoint(
        state,
        team,
        run,
        "pr",
        pr.branch,
        number.min(u8::MAX as u32) as u8,
        &ctx.usage,
    )
    .await;
    if set_run_awaiting_ci(
        state,
        &ctx.ticket_msg,
        run,
        pr.url,
        pr.number,
        pr.branch,
        &ctx.usage,
        wall_clock_secs(created_at, start),
    )
    .await?
    {
        send_delayed_resume(state, msg, 5).await;
    }
    Ok(())
}

/// A parked round, picked up by a fresh invocation with its whole budget:
/// it runs before anything else the resume would do.
async fn run_pending_round(
    state: &WorkerState,
    msg: &ResumeMessage,
    run_record: &std::collections::HashMap<String, AttributeValue>,
    pending: run_round::Round,
    created_at: Option<chrono::DateTime<chrono::Utc>>,
    start: &std::time::Instant,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let text = |k: &str| {
        run_record
            .get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let num = |k: &str| {
        run_record
            .get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<u64>().ok())
            .unwrap_or(0)
    };
    let repo_full = text("repo");
    let (owner, repo) = repo_full.split_once('/').unwrap_or(("", ""));
    let branch = text("branch");
    let pr_number = num("pr_number");
    let pr_url = text("pr_url");
    if owner.is_empty() || branch.is_empty() || pr_number == 0 {
        warn!(
            run_id = msg.run_id,
            "Parked round on a run without its pull request — dropping it"
        );
        super::round::clear(state, &msg.team_id, &msg.run_id).await;
        return Ok(());
    }
    // Claim the run, as every resume that works does.
    let claimed = claim_for_round(state, msg).await;
    if !claimed {
        info!(
            run_id = msg.run_id,
            "Could not claim the run for its parked round, skipping"
        );
        return Ok(());
    }
    let base_branch = run_record
        .get("base_branch")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_else(|| "main".to_string());
    let mut ctx = fix_context(
        state,
        msg,
        run_record,
        &FixTarget {
            owner,
            repo,
            base_branch: &base_branch,
            ticket_id: &text("ticket_id"),
            title: &text("title"),
            issue_number: num("issue_number"),
        },
    )
    .await?;
    let pr = PrRef {
        owner,
        repo,
        branch: &branch,
        number: pr_number,
        url: &pr_url,
    };
    info!(
        run_id = msg.run_id,
        kind = pending.kind.as_str(),
        number = pending.number,
        attempt = pending.attempt,
        "Running a parked fix round with its own budget"
    );
    let mut round = pending.resumed(chrono::Utc::now());
    // Planned work that needs another change still open is not built now. A
    // round with nothing else goes back to the checks, and the run waits for
    // that change once they are green (`change_wait::hold_at_end`).
    if round.kind == run_round::Kind::PlannedWork {
        let told = super::finish_planned::told(&round.feedback);
        let (now, held) =
            super::change_wait::split_planned(state, &ctx.ticket_msg, &msg.run_id, &told).await;
        if held.is_some() && now.is_empty() {
            super::round::clear(state, &msg.team_id, &msg.run_id).await;
            if set_run_awaiting_ci(
                state,
                &ctx.ticket_msg,
                &msg.run_id,
                &pr_url,
                pr_number,
                &branch,
                &ctx.usage,
                wall_clock_secs(created_at, start),
            )
            .await?
            {
                send_delayed_resume(state, msg, 5).await;
            }
            return Ok(());
        }
        if held.is_some() {
            round.feedback = super::finish_planned::round_feedback(&now);
        }
    }
    let kind = round.kind;
    let number = round.number;
    let planned = (kind == run_round::Kind::PlannedWork).then(|| round.clone());
    let mut refused = Vec::new();
    let end = if kind == run_round::Kind::Conflict {
        run_conflict_round(state, msg, &mut ctx, &pr, &round, created_at, start).await
    } else {
        run_fix_round(
            state,
            msg,
            &mut ctx,
            &pr,
            round,
            &mut refused,
            created_at,
            start,
        )
        .await?
    };
    // Planned work: the check judges the branch again and decides the next
    // round, the ready pull request, or the stop (`finish_planned`).
    if let Some(planned) = planned {
        if end != RoundEnd::Parked {
            after_planned_round(
                state, msg, &mut ctx, &pr, &planned, end, &refused, created_at, start,
            )
            .await?;
        }
        return Ok(());
    }
    // A review-fix round that pushed nothing (it answered with proof or a
    // check it ran) or used every step it had: no push starts a review, so
    // the run goes back to its review of the same head, which reads the
    // round's account and closes what it answered. It once marked the pull
    // request ready and completed here, with the finding left open on a
    // head nothing would review again.
    if kind == run_round::Kind::ReviewFix
        && matches!(end, RoundEnd::Incomplete | RoundEnd::Done { files: 0 })
    {
        if set_run_awaiting_ci(
            state,
            &ctx.ticket_msg,
            &msg.run_id,
            &pr_url,
            pr_number,
            &branch,
            &ctx.usage,
            wall_clock_secs(created_at, start),
        )
        .await?
        {
            send_delayed_resume(state, msg, 5).await;
        }
        return Ok(());
    }
    match end {
        RoundEnd::Parked => {}
        RoundEnd::Limited(why, _) => {
            super::end_at_usage_limit(
                state,
                &ctx.ticket_msg,
                &msg.run_id,
                &why,
                &ctx.usage,
                wall_clock_secs(created_at, start),
            )
            .await?;
        }
        // The fix was made and can't pass what holds it: the red CI ending,
        // with that said, never "completed" and never "changed no code".
        RoundEnd::Held { why, wip } => {
            let needed = super::held_fix::needed(&why, &wip);
            let head = super::round::branch_head(&ctx.github, owner, repo, &branch).await;
            let red = repo_red(
                &ctx.github,
                &common::repo_ci::PrCi {
                    repo: repo_full.clone(),
                    branch: branch.clone(),
                    number: pr_number,
                    url: pr_url.clone(),
                    ..Default::default()
                },
                &head,
            )
            .await;
            end_red_ci_rounds_as(
                state,
                &ctx.ticket_msg,
                &msg.run_id,
                &ctx.github,
                (&branch, pr_number, &pr_url),
                &ctx.usage,
                wall_clock_secs(created_at, start),
                (&red.checks, &red.excerpt),
                &[format!("a fix that wasn't pushed: {why}")],
                super::GaveUp::Held,
                &needed,
            )
            .await?;
        }
        RoundEnd::Incomplete => {
            complete_run_with_status(
                state,
                &ctx.ticket_msg,
                &msg.run_id,
                "completed",
                &pr_url,
                pr_number,
                &branch,
                &ctx.usage,
                wall_clock_secs(created_at, start),
            )
            .await?;
        }
        // A CI fix that changed nothing leaves CI as it was. That is no end:
        // the checks are read again and the next round takes another way.
        RoundEnd::Done { files: 0 } if kind == run_round::Kind::CiFix => {
            another_way(state, msg, &ctx, &pr, number, created_at, start).await?;
        }
        RoundEnd::Done { files: 0 } => {
            if kind == run_round::Kind::SecurityFix {
                recheck_security(state, msg, &mut ctx, &pr).await;
                // Planned work still listed starts its rounds now.
                match start_planned_work(state, msg, &ctx, &pr, created_at, start, false).await? {
                    Planned::Parked | Planned::RoundThere => return Ok(()),
                    // Not ready before somebody could read what is left.
                    Planned::Unread => {
                        waits_for_ci_again(state, msg, &ctx, &pr, created_at, start, 120).await?;
                        return Ok(());
                    }
                    Planned::Nothing => {}
                }
            }
            mark_pr_ready(state, &msg.team_id, &ctx.github, owner, repo, pr_number).await;
            complete_run_with_status(
                state,
                &ctx.ticket_msg,
                &msg.run_id,
                "completed",
                &pr_url,
                pr_number,
                &branch,
                &ctx.usage,
                wall_clock_secs(created_at, start),
            )
            .await?;
        }
        RoundEnd::Done { .. } => {
            if kind == run_round::Kind::CiFix {
                super::record_ci_outcome(
                    state,
                    &msg.team_id,
                    &msg.run_id,
                    super::CiOutcome::FixCommitted,
                )
                .await;
            }
            if kind == run_round::Kind::SecurityFix {
                recheck_security(state, msg, &mut ctx, &pr).await;
                let planned =
                    start_planned_work(state, msg, &ctx, &pr, created_at, start, false).await?;
                if planned == Planned::Parked {
                    return Ok(());
                }
            }
            save_checkpoint(
                state,
                &msg.team_id,
                &msg.run_id,
                "pr",
                &branch,
                number.min(u8::MAX as u32) as u8,
                &ctx.usage,
            )
            .await;
            let still_active = set_run_awaiting_ci(
                state,
                &ctx.ticket_msg,
                &msg.run_id,
                &pr_url,
                pr_number,
                &branch,
                &ctx.usage,
                wall_clock_secs(created_at, start),
            )
            .await?;
            if still_active {
                send_delayed_resume(state, msg, 120).await;
            }
        }
    }
    Ok(())
}

/// Starts the one conflict round on CoderHelm's own pull request after
/// auto-merge found it conflicting with its base: the run (completed or
/// waiting) gets a parked conflict round and a resume to run it. False when
/// there is no such run, or it is busy or ended: a person resolves it then.
pub(crate) async fn start_conflict_round(
    state: &WorkerState,
    team_id: &str,
    installation_id: u64,
    owner: &str,
    repo: &str,
    pr_number: u64,
) -> bool {
    let Some(run_id) =
        super::review_pr::lookup_run_by_pr(state, team_id, owner, repo, pr_number).await
    else {
        return false;
    };
    start_conflict_round_on(state, team_id, installation_id, &run_id).await
}

/// [`start_conflict_round`] on a run already known.
pub(super) async fn start_conflict_round_on(
    state: &WorkerState,
    team_id: &str,
    installation_id: u64,
    run_id: &str,
) -> bool {
    if let Err(e) = super::shared_branch::of_run(state, team_id, installation_id, run_id).await {
        info!(run_id, why = %e, "No conflict round: the base isn't brought into this branch");
        return false;
    }
    let round = run_round::Round::start(
        run_round::Kind::Conflict,
        1,
        "",
        "Merge the base branch into this pull request's branch and resolve the conflicts.",
        true,
        chrono::Utc::now(),
    )
    .parked(false);
    let claimed = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :ac, status_run_id = :sri, #round = :r, current_pass = :ac, updated_at = :t \
             REMOVE #inc",
        )
        .condition_expression("#s IN (:completed, :ac) AND attribute_not_exists(#round)")
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#round", run_round::FIELD)
        .expression_attribute_names("#inc", run_round::INCOMPLETE_FIELD)
        .expression_attribute_values(":ac", attr_s("awaiting_ci"))
        .expression_attribute_values(":completed", attr_s("completed"))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::AwaitingCi, run_id).sri_attr(),
        )
        .expression_attribute_values(":r", round.to_attr())
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
    if let Err(e) = claimed {
        if !common::run_fail::is_condition_failed(&e) {
            warn!(run_id, error = %e, "Could not start the conflict round");
        }
        return false;
    }
    if state.config.ci_fix_queue_url.is_empty() {
        return false;
    }
    let body = serde_json::json!({
        "type": "resume",
        "team_id": team_id,
        "run_id": run_id,
        "installation_id": installation_id,
    });
    state
        .sqs
        .send_message()
        .queue_url(&state.config.ci_fix_queue_url)
        .message_body(body.to_string())
        .delay_seconds(5)
        .send()
        .await
        .is_ok()
}

/// A round on the failing checks of a pull request whose run rests
/// (`pr_care`): the run waits for CI with the failure on it, as when the
/// check's own event arrives, and the resume takes it from there.
pub(super) async fn start_ci_round(
    state: &WorkerState,
    msg: &ResumeMessage,
    github: &GitHubClient,
    (owner, repo): (&str, &str),
    head: &str,
) -> bool {
    let claimed = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .update_expression(
            "SET #s = :ac, status_run_id = :sri, current_pass = :ac, updated_at = :t \
             REMOVE #inc",
        )
        .condition_expression("#s IN (:completed, :ac)")
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#inc", run_round::INCOMPLETE_FIELD)
        .expression_attribute_values(":ac", attr_s("awaiting_ci"))
        .expression_attribute_values(":completed", attr_s("completed"))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::AwaitingCi, &msg.run_id)
                .sri_attr(),
        )
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
    if let Err(e) = claimed {
        warn!(run_id = msg.run_id, error = %e, "Could not start the round on the failing checks");
        return false;
    }
    record_synthetic_ci_failed(
        state,
        &msg.team_id,
        &msg.run_id,
        Some(head),
        Some((github, owner, repo, head)),
    )
    .await;
    send_resume_message(state, msg, 0).await
}

/// The conflict round: the base branch merged into the pull request's
/// branch, the conflicting files resolved, one commit. A merge that fails
/// its checks pushes nothing and is CoderHelm's own problem: the round runs
/// again in a fresh step against the base's newest head while that makes
/// progress (`after_refused`). Only when both sides changed the same lines
/// with incompatible intent, and the model's merge of them was refused on
/// both tries, or the lines are too many to put to a model at all, is a
/// person asked: one question with the two versions. A refusal the model
/// had its say in is not tried again: the same three versions end the same
/// way, and they are kept so no later round asks about them
/// (`merge3::Refusals`).
#[allow(clippy::too_many_arguments)]
async fn run_conflict_round(
    state: &WorkerState,
    msg: &ResumeMessage,
    ctx: &mut FixContext,
    pr: &PrRef<'_>,
    round: &run_round::Round,
    created_at: Option<chrono::DateTime<chrono::Utc>>,
    start: &std::time::Instant,
) -> RoundEnd {
    let _ = super::update_pass(state, &msg.team_id, &msg.run_id, "conflict_fix").await;
    let base = ctx.ticket_msg.base_branch.clone();
    // The run's id rides along, so a refused merge is recorded on this run.
    let mut ticket = ctx.ticket_msg.clone();
    ticket.continuation_run_id = Some(msg.run_id.clone());
    // A machine's run: code merges what it can here, and the lines both
    // sides changed go to the machine. The cloud settles them only when the
    // machine doesn't.
    let on_a_machine = super::local_run::land::written_by(state, &msg.team_id, &msg.run_id)
        .await
        .is_some();
    let mut merged = super::pr::resolve_conflicts(
        state,
        &ticket,
        &ctx.github,
        pr.branch,
        &ctx.provider,
        &mut ctx.usage,
        if on_a_machine {
            super::pr::Overlap::Leave
        } else {
            super::pr::Overlap::Model
        },
    )
    .await;
    let ask = merged
        .as_ref()
        .err()
        .and_then(|e| e.downcast_ref::<super::pr::ForTheMachine>())
        .map(|m| m.0.clone());
    if let Some(ask) = ask {
        use super::local_run::fix_route::Routed;
        let files = ask.files.clone();
        let routed = super::local_run::fix_route::route_round(
            state,
            &ctx.github,
            &ctx.ticket_msg,
            &msg.run_id,
            pr.branch,
            common::local_runs::api::run::RoundKind::Conflict,
            super::local_run::fix_brief::FixSource {
                merge: Some(ask),
                ..Default::default()
            },
            files,
            "",
            &crate::models::WorkerMessage::Resume(msg.clone()),
        )
        .await;
        if matches!(routed, Routed::Local | Routed::Busy) {
            super::round::record(
                state,
                &msg.team_id,
                &msg.run_id,
                &round.clone().parked(false),
            )
            .await;
            if let Err(e) = set_run_awaiting_ci(
                state,
                &ctx.ticket_msg,
                &msg.run_id,
                pr.url,
                pr.number,
                pr.branch,
                &ctx.usage,
                wall_clock_secs(created_at, start),
            )
            .await
            {
                warn!(run_id = msg.run_id, error = %e, "Could not park the conflict round");
            }
            return RoundEnd::Parked;
        }
        super::local_run::land::in_the_cloud(
            state,
            &msg.team_id,
            &msg.run_id,
            super::local_run::land::CONFLICT_HERE,
        )
        .await;
        merged = super::pr::resolve_conflicts(
            state,
            &ticket,
            &ctx.github,
            pr.branch,
            &ctx.provider,
            &mut ctx.usage,
            super::pr::Overlap::Model,
        )
        .await;
    }
    let e = match merged {
        Ok(resolved) => {
            super::round::clear(state, &msg.team_id, &msg.run_id).await;
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &if resolved {
                    format!(
                        "Merged `{base}` into the branch and resolved the conflicts in one commit"
                    )
                } else {
                    format!("Merged `{base}` into the branch; nothing conflicted any more")
                },
            )
            .await;
            // A new head: CI runs, the review of that commit re-arms auto-merge.
            return RoundEnd::Done { files: 1 };
        }
        Err(e) => e,
    };
    let gh = super::round::Pr {
        state,
        run: (&msg.team_id, &msg.run_id),
        github: &ctx.github,
        owner: pr.owner,
        repo: pr.repo,
        branch: pr.branch,
    };
    let refused = e.downcast_ref::<super::merge3::Refused>();
    if refused.is_none() {
        // A stop or a person's push held it, or it failed: on a person's
        // pull request the next look says which and goes on from there.
        let why = common::run_fail::error_text(&*e);
        if super::pr_care::let_go(state, &msg.run_id, super::pr_care::End::Stopped(&why)).await {
            return RoundEnd::Incomplete;
        }
    }
    if let Some(shared) = e.downcast_ref::<super::shared_branch::SharedBranch>() {
        let why = shared.for_a_person(&base);
        super::round::finish_incomplete(state, &msg.team_id, &msg.run_id, &gh, round, &why).await;
        return RoundEnd::Incomplete;
    }
    let Some(refused) = refused else {
        // Any other failure is CoderHelm's own: recorded, never a person's.
        let why = format!(
            "merging `{base}` into the branch failed: {}",
            common::run_fail::error_text(&*e)
        );
        let own = common::person_only::OwnProblem {
            subject: common::person_only::OwnSubject::Tooling,
            text: why.clone(),
        };
        super::own_problems::record(state, &msg.team_id, &msg.run_id, &own).await;
        super::round::finish_incomplete(state, &msg.team_id, &msg.run_id, &gh, round, &why).await;
        return RoundEnd::Incomplete;
    };
    let base_head = ctx
        .github
        .get_ref(pr.owner, pr.repo, &base)
        .await
        .unwrap_or_default();
    match after_refused(round, refused, &base_head, &base) {
        AfterRefused::Retry(next) => {
            super::round::record(state, &msg.team_id, &msg.run_id, &next).await;
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &format!(
                    "The merge of `{base}` failed its checks, so nothing was pushed; CoderHelm \
                     merges again in a fresh step against `{base}`'s newest head (step {} of at \
                     most {}).",
                    next.attempt,
                    run_round::MAX_STEPS
                ),
            )
            .await;
            let still_active = set_run_awaiting_ci(
                state,
                &ctx.ticket_msg,
                &msg.run_id,
                pr.url,
                pr.number,
                pr.branch,
                &ctx.usage,
                wall_clock_secs(created_at, start),
            )
            .await
            .unwrap_or_else(|e| {
                warn!(run_id = msg.run_id, error = %e, "Could not park the conflict round");
                false
            });
            if still_active {
                send_delayed_resume(state, msg, CONFLICT_RETRY_SECS).await;
            }
            RoundEnd::Parked
        }
        AfterRefused::Ask { question, .. } if crate::clients::kept::current().is_some() => {
            let end = super::pr_care::End::GaveUp {
                tried: vec![format!("merging `{base}` into the branch")],
                question: question.line(),
            };
            super::pr_care::let_go(state, &msg.run_id, end).await;
            RoundEnd::Incomplete
        }
        AfterRefused::Ask { question, comment } => {
            super::round::finish_incomplete(
                state,
                &msg.team_id,
                &msg.run_id,
                &gh,
                round,
                &question.line(),
            )
            .await;
            if let Err(e) = crate::passes::conversation::github(
                &ctx.github,
                pr.owner,
                pr.repo,
                pr.number,
                common::conversation::Say::status("conflict", &comment),
            )
            .await
            {
                warn!(run_id = msg.run_id, error = %e, "Could not ask the conflict's question on the PR");
            }
            RoundEnd::Incomplete
        }
        AfterRefused::Stop(why) => {
            // A refusal known from an earlier round was recorded then: the
            // round ends on it, and nothing is alerted twice.
            if refused.again != super::merge3::Again::Known {
                let own = common::person_only::OwnProblem {
                    subject: common::person_only::OwnSubject::Tooling,
                    text: why.clone(),
                };
                super::own_problems::record(state, &msg.team_id, &msg.run_id, &own).await;
            }
            super::round::finish_incomplete(state, &msg.team_id, &msg.run_id, &gh, round, &why)
                .await;
            RoundEnd::Incomplete
        }
    }
}

/// The wait before a refused merge is tried again: time for the base to
/// move on.
const CONFLICT_RETRY_SECS: i32 = 60;

/// What a conflict round does after its merge was refused.
#[derive(Clone, PartialEq, Eq)]
pub(crate) enum AfterRefused {
    /// Tried again in a fresh step, against the base's newest head.
    Retry(Box<run_round::Round>),
    /// Both sides changed the same lines with incompatible intent and the
    /// model's merge was refused on both tries: one question, with the two
    /// versions in the pull request's comment.
    Ask {
        question: common::person_only::PersonOnly,
        comment: String,
    },
    /// CoderHelm's own problem, out of tries: the round ends unfinished with
    /// the reason, and nobody is handed anything.
    Stop(String),
}

/// Only the variant and the question's reason code: a hand-off's named
/// thing (a credential's name, say) never reaches a log.
impl std::fmt::Debug for AfterRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AfterRefused::Retry(r) => write!(f, "Retry(attempt {})", r.attempt),
            AfterRefused::Ask { question, .. } => write!(f, "Ask({})", question.code()),
            AfterRefused::Stop(_) => write!(f, "Stop"),
        }
    }
}

/// After a refused merge: tried again while the tries make progress (the
/// base's head moved since the last try, `Round::stepped`) and under the
/// round's ceiling (`Round::may_continue`). Out of tries, a contested hunk
/// is one question to a person (a typed `PersonOnly`); anything else stops
/// as CoderHelm's own problem. A refusal no other try can change
/// (`Refused::settled`: the model's merge was refused, a hunk is too large
/// to ask about, or the same three versions were refused before) is out of
/// tries at once: a fresh step would ask nothing new.
pub(crate) fn after_refused(
    round: &run_round::Round,
    refused: &super::merge3::Refused,
    base_head: &str,
    base: &str,
) -> AfterRefused {
    let next = round.stepped(base_head).parked(true);
    if !refused.settled() && next.may_continue() {
        return AfterRefused::Retry(Box::new(next));
    }
    let why = common::truncate_str(&refused.why, 400);
    let own = if refused.settled() {
        format!(
            "the merge of `{base}` can't be made from the two sides as they stand, so nothing \
             was pushed and the branch is unchanged ({why})"
        )
    } else {
        let tries = next.attempt - 1;
        format!(
            "the merge of `{base}` failed its checks on all {tries} tries, so nothing was \
             pushed and the branch is unchanged ({why})"
        )
    };
    let Some(c) = &refused.contested else {
        return AfterRefused::Stop(own);
    };
    match contested_question(c, base) {
        Ok((question, comment)) => AfterRefused::Ask { question, comment },
        Err(p) => AfterRefused::Stop(format!("{own}; {}", p.text)),
    }
}

/// The one question for a contested hunk (a product decision only a person
/// makes: which intent stands), and the comment that shows both versions.
pub(crate) fn contested_question(
    c: &super::merge3::Contested,
    base: &str,
) -> Result<(common::person_only::PersonOnly, String), common::person_only::OwnProblem> {
    let path = &c.path;
    let ask = format!(
        "In `{path}`, this branch and `{base}` changed the same lines in different ways: keep \
         this branch's version (A), keep `{base}`'s version (B), or combine them?"
    );
    let question = common::person_only::admit(common::person_only::Want::ProductDecision, &ask)?;
    // Each side as a person is shown it: a long one by its first lines,
    // with how many there are in all.
    let block = |text: &str, lines: usize| {
        let fence = if text.contains("```") { "~~~~" } else { "```" };
        let shown = text.lines().count();
        let more = if lines > shown {
            format!("\n\n(the first {shown} of {lines} lines)")
        } else {
            String::new()
        };
        format!("{fence}\n{}\n{fence}{more}", text.trim_end_matches('\n'))
    };
    let why = if c.too_large {
        "here both sides changed the same lines, and they are too many for CoderHelm to merge \
         safely"
    } else {
        "here both sides changed the same lines with different intent, and its merge of them \
         failed its checks on every try"
    };
    let comment = format!(
        "This pull request conflicts with `{base}` in `{path}`. CoderHelm merged everything \
         else, but {why}, so nothing was pushed and the branch is unchanged.\n\n**A, this \
         branch:**\n\n{}\n\n**B, `{base}`:**\n\n{}\n\n{} Reply with A, B, or how to \
         combine them, and CoderHelm makes the merge.",
        block(&c.ours, c.ours_lines),
        block(&c.theirs, c.theirs_lines),
        question.line()
    );
    Ok((question, comment))
}

#[cfg(test)]
mod conflict_retry_tests {
    use super::*;
    use crate::passes::merge3::{Again, Contested, Refused};

    fn round() -> run_round::Round {
        run_round::Round::start(
            run_round::Kind::Conflict,
            1,
            "",
            "Merge the base branch.",
            true,
            chrono::Utc::now(),
        )
    }

    /// The model's merge of one hunk, refused on both tries.
    fn contested() -> Refused {
        Refused {
            why: "merging each conflicting hunk: the reply drops what the other side added".into(),
            contested: Some(Contested::of(
                "web/src/app-frame.tsx",
                "  <Link href=\"/reviews\">Reviews</Link>\n",
                "  <Link href=\"/queue\">Queue</Link>\n",
                false,
            )),
            again: Again::Settled,
        }
    }

    /// Steps of the round until it stops retrying, the base's head moving
    /// (or not) between tries.
    fn until_done(refused: &Refused, heads: &[&str]) -> (u32, AfterRefused) {
        let mut r = round();
        let mut tries = 0;
        for head in heads.iter().cycle() {
            tries += 1;
            match after_refused(&r, refused, head, "main") {
                AfterRefused::Retry(next) => r = *next,
                end => return (tries, end),
            }
        }
        unreachable!()
    }

    #[test]
    fn a_refused_merge_is_retried_against_a_fresh_base_while_that_makes_progress() {
        let refused = Refused::own("the merged file doesn't parse");
        // The first refusal always retries.
        assert!(matches!(
            after_refused(&round(), &refused, "base-1", "main"),
            AfterRefused::Retry(_)
        ));
        // A base that stays put: two tries without progress stop it.
        let (tries, end) = until_done(&refused, &["base-1"]);
        assert_eq!(tries, 3);
        // CoderHelm's own problem: no person is handed anything.
        let AfterRefused::Stop(why) = end else {
            panic!("expected a stop")
        };
        assert!(why.contains("nothing was pushed"));
        // A base that keeps moving retries up to the round's ceiling, never
        // past it.
        let heads: Vec<String> = (0..40).map(|i| format!("base-{i}")).collect();
        let heads: Vec<&str> = heads.iter().map(String::as_str).collect();
        let (tries, end) = until_done(&refused, &heads);
        assert!(tries > 3 && tries < run_round::MAX_STEPS + 1);
        assert!(matches!(end, AfterRefused::Stop(_)));
    }

    /// A refusal the model had its say in ends the same way on any other
    /// try with the same three versions: no fresh step asks again, however
    /// the base moves.
    #[test]
    fn a_settled_refusal_is_never_tried_again() {
        let settled = Refused {
            again: Again::Settled,
            ..Refused::own("the merged file doesn't parse")
        };
        let heads: Vec<String> = (0..40).map(|i| format!("base-{i}")).collect();
        let heads: Vec<&str> = heads.iter().map(String::as_str).collect();
        let (tries, end) = until_done(&settled, &heads);
        assert_eq!(tries, 1);
        let AfterRefused::Stop(why) = end else {
            panic!("expected a stop")
        };
        assert!(why.contains("nothing was pushed") && !why.contains("tries"));
        // One known from an earlier round ends at once too.
        let known = Refused {
            again: Again::Known,
            ..settled
        };
        assert!(matches!(
            after_refused(&round(), &known, "base-1", "main"),
            AfterRefused::Stop(_)
        ));
        // A hunk too large to ask about is one question, at once, and says
        // so; a long side is shown by its first lines.
        let long: String = (0..300).map(|n| format!("row {n} of the cart\n")).collect();
        let too_large = Refused {
            why: "a hunk both sides changed is too large for a model to merge".into(),
            contested: Some(Contested::of("web/src/cart.ts", &long, "one line\n", true)),
            again: Again::Settled,
        };
        let AfterRefused::Ask { question, comment } =
            after_refused(&round(), &too_large, "base-1", "main")
        else {
            panic!("expected one question")
        };
        assert_eq!(question.code(), "product_decision");
        assert!(comment.contains("too many for CoderHelm to merge safely"));
        assert!(!comment.contains("failed its checks on every try"));
        assert!(comment.contains("of 300 lines)"), "{comment}");
        assert!(comment.len() < 20_000, "{} bytes", comment.len());
    }

    #[test]
    fn a_contested_hunk_out_of_tries_is_one_question_with_both_versions() {
        let (tries, end) = until_done(&contested(), &["base-1"]);
        // The model's merge was refused on both tries: asked at once.
        assert_eq!(tries, 1);
        let AfterRefused::Ask { question, comment } = end else {
            panic!("expected one question")
        };
        assert_eq!(question.code(), "product_decision");
        let line = question.line();
        assert!(line.contains("keep this branch's version (A)"));
        assert!(line.contains("keep `main`'s version (B), or combine them?"));
        assert!(line.contains("web/src/app-frame.tsx"));
        // The comment shows the two competing versions.
        assert!(comment.contains("**A, this branch:**\n\n```\n  <Link href=\"/reviews\">"));
        assert!(comment.contains("**B, `main`:**\n\n```\n  <Link href=\"/queue\">"));
        // Never a generic ask, never a hand-off phrase.
        let lower = comment.to_lowercase();
        assert!(!lower.contains("resolve the conflict"));
        assert!(!lower.contains("please"));
        for phrase in crate::passes::ownership::HAND_OFF_PHRASES {
            assert!(!lower.contains(phrase), "a hand-off phrase");
        }
    }
}

/// After a security fix round: the security check runs again on the pull
/// request, and its Open items say what it found. Fixed, the items go and
/// the pull request may be marked ready; still failing, or a check that
/// didn't run, the items stay (with what it found now) and it stays a draft.
/// Starts the planned-work rounds when the pull request still lists planned
/// work not done (after a parked security round): the first round is parked
/// for a fresh invocation. With `where_none`, only while no other round is on
/// the run.
async fn start_planned_work(
    state: &WorkerState,
    msg: &ResumeMessage,
    ctx: &FixContext,
    pr: &PrRef<'_>,
    created_at: Option<chrono::DateTime<chrono::Utc>>,
    start: &std::time::Instant,
    where_none: bool,
) -> Result<Planned, Box<dyn std::error::Error + Send + Sync>> {
    let body = match ctx
        .github
        .get_pull_request(pr.owner, pr.repo, pr.number)
        .await
    {
        Ok(p) => p["body"].as_str().unwrap_or("").to_string(),
        Err(e) => {
            warn!(run_id = msg.run_id, error = %e, "Could not read the PR for planned work not done");
            let known = super::proof::load_planned(state, &msg.team_id, &msg.run_id).await;
            if known.is_some_and(|v| !v.left.is_empty()) {
                let listed = Some(super::proof::OWED_LISTED);
                super::proof::save_owed(state, &msg.team_id, &msg.run_id, listed).await;
            }
            return Ok(Planned::Unread);
        }
    };
    // What a review took out is not built again unless the ticket asks for
    // it (`round_agree`).
    let items = super::finish_planned::listed(&body);
    // What the plan decided is out of scope is not built again
    // (`common::scope_ledger`).
    let items = match super::scope_ledger::load_with_people(
        state,
        &ctx.github,
        &ctx.ticket_msg,
        &msg.team_id,
        &msg.run_id,
        pr.owner,
        pr.repo,
        pr.number,
    )
    .await
    {
        Some(l) => {
            let (keep, gone) = super::scope_ledger::drop_covered(&l, items);
            if !gone.is_empty() {
                super::add_progress_note(
                    state,
                    &msg.team_id,
                    &msg.run_id,
                    &super::scope_ledger::dropped_note(&gone),
                )
                .await;
            }
            keep
        }
        None => items,
    };
    let taken = if items.is_empty() {
        Vec::new()
    } else {
        let mut t = super::round_agree::read(
            &ctx.github,
            pr.owner,
            pr.repo,
            pr.number,
            &ctx.ticket_msg.base_branch,
        )
        .await;
        t.extend(review_settled(state, msg).await);
        t
    };
    // Nor what a fix the checks passed with replaced: its owner is asked
    // instead (`green_fix`). The check's own findings are settled there.
    let listed: Vec<super::proof::Finding> = items
        .into_iter()
        .map(|detail| super::proof::Finding {
            point: "planned_work".into(),
            detail,
            ..Default::default()
        })
        .collect();
    let all = listed.len();
    let kept = if listed.is_empty() {
        None
    } else {
        super::green_fix::for_branch(state, &ctx.github, &ctx.ticket_msg, &msg.run_id, pr.branch)
            .await
            .unwrap_or_default()
    };
    let listed = match &kept {
        Some(kept) => {
            super::green_fix::settle(
                state,
                &ctx.github,
                &ctx.ticket_msg,
                &msg.run_id,
                kept,
                listed,
            )
            .await
        }
        None => listed,
    };
    let settled_green = listed.len() < all;
    let items: Vec<String> = listed.into_iter().map(|f| f.detail).collect();
    let sorted = super::round_agree::sort(
        &items,
        &taken,
        &super::stop_judge::acceptance(&ctx.ticket_msg.body),
    );
    if !sorted.skipped.is_empty() || settled_green {
        if !sorted.skipped.is_empty() {
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &super::round_agree::skipped_note(&sorted.skipped),
            )
            .await;
        }
        let left: Vec<super::proof::Finding> = sorted
            .build
            .iter()
            .map(|i| super::proof::Finding {
                point: "planned_work".into(),
                detail: i.clone(),
                ..Default::default()
            })
            .collect();
        let updated = super::completeness::with_section(
            &body,
            super::completeness::Section::Unfinished,
            super::proof::unfinished_section(&left),
        );
        if updated != body {
            if let Err(e) = crate::passes::description::save(
                &ctx.github,
                pr.owner,
                pr.repo,
                pr.number,
                &updated,
            )
            .await
            {
                warn!(run_id = msg.run_id, error = %e, "Could not update the PR's Not finished section");
            }
        }
    }
    let (build, _) =
        super::change_wait::split_planned(state, &ctx.ticket_msg, &msg.run_id, &sorted.build).await;
    let Some(mut round) = super::finish_planned::first_round_of(&build, chrono::Utc::now()) else {
        return Ok(Planned::Nothing);
    };
    // A comment's round took the last one up and pushed nothing: this one is
    // the next, under the same limits.
    if let Some(t) = super::proof::tried(state, &msg.team_id, &msg.run_id).await {
        (round.number, round.stalled) = (t.number.saturating_add(1), t.stalled);
    }
    if where_none {
        if !super::round::record_where_none(state, &msg.team_id, &msg.run_id, &round).await {
            return Ok(Planned::RoundThere);
        }
    } else {
        super::round::record(state, &msg.team_id, &msg.run_id, &round).await;
    }
    super::add_progress_note(
        state,
        &msg.team_id,
        &msg.run_id,
        &format!(
            "{} planned task(s) are still not done: CoderHelm keeps working them on the pull request in rounds of its own",
            super::finish_planned::listed(&body).len()
        ),
    )
    .await;
    waits_for_ci_again(state, msg, ctx, pr, created_at, start, 5).await?;
    Ok(Planned::Parked)
}

/// What [`start_planned_work`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Planned {
    /// A round is parked, and its step is queued.
    Parked,
    /// Nothing is left to build now.
    Nothing,
    /// The pull request couldn't be read: the run owes the round.
    Unread,
    /// Another round is on the run, or the run ended.
    RoundThere,
}

/// The run waits for its checks again, and is looked at in `secs` seconds.
/// Not a run that ended meanwhile.
async fn waits_for_ci_again(
    state: &WorkerState,
    msg: &ResumeMessage,
    ctx: &FixContext,
    pr: &PrRef<'_>,
    created_at: Option<chrono::DateTime<chrono::Utc>>,
    start: &std::time::Instant,
    secs: i32,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if set_run_awaiting_ci(
        state,
        &ctx.ticket_msg,
        &msg.run_id,
        pr.url,
        pr.number,
        pr.branch,
        &ctx.usage,
        wall_clock_secs(created_at, start),
    )
    .await?
    {
        send_delayed_resume(state, msg, secs).await;
    }
    Ok(())
}

/// The check before the pull request, run again on the branch for a
/// planned-work round: the planned work it still finds not done. `None`
/// when it couldn't answer (no plan, no diff, no reply).
async fn recheck_planned_work(
    state: &WorkerState,
    msg: &ResumeMessage,
    ctx: &mut FixContext,
    pr: &PrRef<'_>,
) -> Option<Vec<super::proof::Finding>> {
    // One verdict on planned work per head (`proof::PLANNED_FIELD`): what
    // the proof check said on this head stands.
    let head = ctx
        .github
        .get_ref(pr.owner, pr.repo, pr.branch)
        .await
        .unwrap_or_default();
    let stored = super::proof::load_planned(state, &msg.team_id, &msg.run_id).await;
    if let Some(left) = super::proof::planned_on(stored.as_ref(), &head) {
        return Some(left.to_vec());
    }
    let plan = super::run_plan_files(state, &ctx.ticket_msg).await?;
    // Generated outputs their generator settled are never planned work left.
    let settled = super::steps::load(state, &msg.team_id, &msg.run_id)
        .await
        .carry
        .map(|c| c.generated)
        .unwrap_or_default();
    let mut evidence = super::proof::RunEvidence::default();
    let found = super::proof::judge(
        state,
        &ctx.ticket_msg,
        &ctx.github,
        pr.branch,
        &plan,
        &settled,
        &mut evidence,
        &ctx.provider,
        &mut ctx.usage,
        &msg.run_id,
    )
    .await
    .map(|f| super::proof::drop_settled_generated(f, &settled))?;
    // What a review took out is not planned work left, unless the ticket
    // asks for it (`round_agree`): the rounds never undo each other.
    let mut taken = super::round_agree::read(
        &ctx.github,
        pr.owner,
        pr.repo,
        pr.number,
        &ctx.ticket_msg.base_branch,
    )
    .await;
    // Nor what CoderHelm's own review asked for less of: the plan follows
    // the review's decision (`round_agree::settled_by_review`).
    taken.extend(review_settled(state, msg).await);
    // Nor what the plan decided is out of scope (`common::scope_ledger`).
    let found = match super::scope_ledger::load_with_people(
        state,
        &ctx.github,
        &ctx.ticket_msg,
        &msg.team_id,
        &msg.run_id,
        pr.owner,
        pr.repo,
        pr.number,
    )
    .await
    {
        Some(l) => {
            let (keep, gone): (Vec<_>, Vec<_>) = found
                .into_iter()
                .partition(|f| l.covers(&f.detail).is_none());
            if !gone.is_empty() {
                let lines: Vec<(String, String)> = gone
                    .iter()
                    .map(|f| {
                        let why = l.covers(&f.detail).map(|e| e.line()).unwrap_or_default();
                        (f.detail.clone(), why)
                    })
                    .collect();
                super::add_progress_note(
                    state,
                    &msg.team_id,
                    &msg.run_id,
                    &super::scope_ledger::dropped_note(&lines),
                )
                .await;
            }
            keep
        }
        None => found,
    };
    let (found, skipped) = super::round_agree::sort_findings(
        found,
        &taken,
        &super::stop_judge::acceptance(&ctx.ticket_msg.body),
    );
    if !skipped.is_empty() {
        super::add_progress_note(
            state,
            &msg.team_id,
            &msg.run_id,
            &super::round_agree::skipped_note(&skipped),
        )
        .await;
    }
    if !head.is_empty() {
        let left: Vec<super::proof::Finding> = super::proof::planned_work(&found)
            .into_iter()
            .cloned()
            .collect();
        super::proof::save_planned(
            state,
            &msg.team_id,
            &msg.run_id,
            &super::proof::PlannedVerdict {
                head,
                repo: format!("{}/{}", pr.owner, pr.repo),
                left,
            },
        )
        .await;
    }
    Some(found)
}

/// What follows a look at a pull request's planned work.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Look {
    Done,
    /// The change was never judged and one more look is left, or its pull
    /// request couldn't be read.
    Again,
    /// Nothing more in this step: a round for the planned work is parked, or
    /// the run ended or is somebody else's now.
    Over,
}

/// The pull request lists planned work that was judged on an earlier head, or
/// no check could judge the change yet: the branch is judged as it is now,
/// and the list says what is still not done, or goes. A head is looked at
/// [`super::proof::MAX_LOOKS`] times. When none could judge it, a list stays,
/// and a change without one says under Open items that it wasn't checked.
async fn recheck_listed_work(
    state: &WorkerState,
    msg: &ResumeMessage,
    run_record: &std::collections::HashMap<String, AttributeValue>,
    head: &str,
    created_at: Option<chrono::DateTime<chrono::Utc>>,
    start: &std::time::Instant,
) -> Result<Look, Box<dyn std::error::Error + Send + Sync>> {
    use super::proof::{self, PlannedVerdict, Unjudged};
    let text = |k: &str| {
        run_record
            .get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let num = |k: &str| {
        run_record
            .get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<u64>().ok())
            .unwrap_or(0)
    };
    let before = serde_json::from_str::<PlannedVerdict>(&text(proof::PLANNED_FIELD));
    let before = before.unwrap_or_default();
    let unjudged = serde_json::from_str::<Unjudged>(&text(proof::UNJUDGED_FIELD)).ok();
    let listed = !before.left.is_empty();
    let owed = text(proof::OWED_FIELD);
    // Judged on this head, and the round for what is left never began.
    let judged_here = before.head == head;
    let nothing_to_do = match judged_here {
        true => !listed || owed.is_empty(),
        false => !listed && unjudged.is_none(),
    };
    if head.is_empty() || nothing_to_do {
        return Ok(Look::Done);
    }
    let tries = unjudged.filter(|u| u.head == head).map_or(0, |u| u.tries);
    if !judged_here && tries >= proof::MAX_LOOKS {
        return Ok(Look::Done);
    }
    // A round between two of its steps goes first: it may move the head. A
    // comment's round that nobody works on any more didn't finish.
    let on_it = run_round::Round::from_item(run_record);
    let left_behind = on_it.filter(|r| {
        r.kind == run_round::Kind::Feedback
            && !super::local_run::fix_route::a_comment_goes_first(run_record)
    });
    if run_record.contains_key(run_round::FIELD) && left_behind.is_none() {
        return Ok(Look::Again);
    }
    let tried = Unjudged {
        head: head.to_string(),
        tries: tries + 1,
    };
    let again = if judged_here || (!listed && tried.tries < proof::MAX_LOOKS) {
        Look::Again
    } else {
        Look::Done
    };
    let (repo_full, branch, url) = (text("repo"), text("branch"), text("pr_url"));
    let Some((owner, repo)) = repo_full.split_once('/') else {
        return Ok(Look::Done);
    };
    let pr = PrRef {
        owner,
        repo,
        branch: &branch,
        number: num("pr_number"),
        url: &url,
    };
    if branch.is_empty() || pr.number == 0 {
        return Ok(Look::Done);
    }
    let Ok(github) = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    ) else {
        return Ok(Look::Done);
    };
    if let Some(round) = left_behind {
        let again = crate::models::WorkerMessage::Resume(msg.clone());
        if super::local_run::fix_route::hold(state, &msg.team_id, &msg.run_id, &again).await? {
            return Ok(Look::Over);
        }
        // What it was asked stays on the run, for Resume. A round for planned
        // work comes after it.
        let (team_id, run_id) = (&msg.team_id, &msg.run_id);
        if owed.is_empty() {
            proof::save_owed(state, team_id, run_id, Some(proof::OWED_LOOK)).await;
        }
        let of = round_pr(state, msg, &github, &pr);
        let why = "its next step never came";
        super::round::finish_incomplete(state, team_id, run_id, &of, &round, why).await;
        super::webhooks::emit_run(state, team_id, run_id, "completed").await;
        return Ok(Look::Over);
    }
    // A look that was cut off may not have listed what it found yet.
    let listing = match judged_here {
        true => owed == proof::OWED_LISTED,
        false => listed,
    };
    match open_body(&github, &pr, listing).await {
        Ok(Some(_)) => {}
        Ok(None) => {
            if judged_here {
                proof::save_owed(state, &msg.team_id, &msg.run_id, None).await;
            }
            return Ok(Look::Done);
        }
        Err(()) => return Ok(Look::Again),
    }
    let base_branch = Some(text("base_branch")).filter(|b| !b.is_empty());
    let target = FixTarget {
        owner,
        repo,
        base_branch: base_branch.as_deref().unwrap_or("main"),
        ticket_id: &text("ticket_id"),
        title: &text("title"),
        issue_number: num("issue_number"),
    };
    // Counted before the look: one that is cut off counts too. A verdict
    // takes the count away, and leaves the mark that a round is owed.
    if !judged_here {
        let look = Some(proof::OWED_LOOK);
        proof::save_owed(state, &msg.team_id, &msg.run_id, look).await;
        proof::save_unjudged(state, &msg.team_id, &msg.run_id, &tried).await;
    }
    let judged = match fix_context(state, msg, run_record, &target).await {
        Ok(mut ctx) => {
            let found = recheck_planned_work(state, msg, &mut ctx, &pr).await;
            record_usage(state, &msg.team_id, &msg.run_id, &ctx.usage).await;
            found.map(|f| (f, ctx))
        }
        Err(e) => {
            warn!(run_id = msg.run_id, error = %e, "Planned work isn't checked on the new head yet");
            None
        }
    };
    // Read again: somebody may have edited it while the branch was judged.
    let body = open_body(&github, &pr, listing).await.ok().flatten();
    let Some((found, ctx)) = judged else {
        if listed || again == Look::Again {
            return Ok(again);
        }
        let note = "The change couldn't be compared with its plan: the pull request says so under \
                    Open items";
        super::add_progress_note(state, &msg.team_id, &msg.run_id, note).await;
        if let Some(body) = body {
            let updated = proof::with_not_judged(&body, true);
            if let Err(e) =
                crate::passes::description::save(&github, owner, repo, pr.number, &updated).await
            {
                warn!(run_id = msg.run_id, error = %e, "Could not say on the PR that it wasn't checked");
            }
        }
        return Ok(Look::Done);
    };
    let saved = match body {
        None => false,
        Some(body) => {
            let updated = super::completeness::with_section(
                &body,
                super::completeness::Section::Unfinished,
                proof::unfinished_section(&found),
            );
            let updated = proof::with_not_judged(&updated, false);
            let kept = if updated == body {
                Ok(())
            } else {
                crate::passes::description::save(&github, owner, repo, pr.number, &updated).await
            };
            if let Err(e) = &kept {
                warn!(run_id = msg.run_id, error = %e, "Could not update the PR's Not finished section");
            }
            kept.is_ok()
        }
    };
    if !saved {
        // The description is still the earlier head's: the next look mends it.
        if !judged_here {
            proof::save_planned(state, &msg.team_id, &msg.run_id, &before).await;
            proof::save_unjudged(state, &msg.team_id, &msg.run_id, &tried).await;
        }
        return Ok(again);
    }
    let left = proof::planned_work(&found).len();
    let owes = (left > 0).then_some(proof::OWED_LISTED);
    proof::save_owed(state, &msg.team_id, &msg.run_id, owes).await;
    let note = match (left, listed) {
        (0, true) => {
            "The planned work the pull request listed is done on its new commits".to_string()
        }
        (0, false) => "The change is checked now: no planned work is left".to_string(),
        (n, _) => {
            format!("{n} planned task(s) are still not done on the pull request's new commits")
        }
    };
    if owed != proof::OWED_LISTED || !judged_here {
        super::add_progress_note(state, &msg.team_id, &msg.run_id, &note).await;
    }
    if left == 0 {
        return Ok(Look::Done);
    }
    build_listed_work(state, msg, &ctx, &pr, created_at, start).await
}

/// The pull request `pr` of the run of `msg`, for its rounds.
fn round_pr<'a>(
    state: &'a WorkerState,
    msg: &'a ResumeMessage,
    github: &'a GitHubClient,
    pr: &PrRef<'a>,
) -> super::round::Pr<'a> {
    super::round::Pr {
        state,
        run: (&msg.team_id, &msg.run_id),
        github,
        owner: pr.owner,
        repo: pr.repo,
        branch: pr.branch,
    }
}

/// A comment is answered and nothing was pushed: when the run owes a round for
/// planned work (`proof::OWED_FIELD`), it waits for its checks again and the
/// resume starts that round. Whether it goes on. A round that didn't finish
/// (`round_incomplete`), or left work on its branch, stays the person's to
/// resume, and the mark is taken up after it: another round would take what it
/// was asked off the run and begin its branch again.
pub(crate) async fn goes_on_to_planned_work(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    installation_id: u64,
) -> bool {
    if !super::proof::is_owed(state, team_id, run_id).await {
        return false;
    }
    let msg = ResumeMessage {
        team_id: team_id.to_string(),
        run_id: run_id.to_string(),
        installation_id,
        ..Default::default()
    };
    let Ok(record) = fresh_run_record(state, &msg).await else {
        return false;
    };
    let text = |k: &str| record.get(k).and_then(|v| v.as_s().ok()).cloned();
    let (repo_full, branch) = (
        text("repo").unwrap_or_default(),
        text("branch").unwrap_or_default(),
    );
    let Some((owner, repo)) = repo_full.split_once('/').filter(|_| !branch.is_empty()) else {
        return false;
    };
    let Ok(github) = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        installation_id,
        &state.http,
    ) else {
        return false;
    };
    let pr = super::round::Pr {
        state,
        run: (team_id, run_id),
        github: &github,
        owner,
        repo,
        branch: &branch,
    };
    if super::round::planned_work_waits(&pr, &run_round::wip_branch(&branch)).await {
        info!(
            run_id,
            "The ended round left work on its branch: the planned work waits for it"
        );
        return false;
    }
    let goes_on = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :ac, status_run_id = :sri, current_pass = :ac, updated_at = :t",
        )
        .condition_expression(format!(
            "#s IN (:completed, :running) AND attribute_exists(#owed) \
             AND attribute_not_exists(#round) AND attribute_not_exists(#inc) AND {} AND {}",
            common::local_runs::store::NOT_TAKEN,
            common::local_runs::store::NO_MACHINE
        ))
        .set_expression_attribute_values(Some(
            common::local_runs::store::no_machine_values()
                .map(|(k, v)| (k.to_string(), v))
                .into(),
        ))
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#round", run_round::FIELD)
        .expression_attribute_names("#inc", run_round::INCOMPLETE_FIELD)
        .expression_attribute_names("#owed", super::proof::OWED_FIELD)
        .expression_attribute_values(":ac", attr_s("awaiting_ci"))
        .expression_attribute_values(":completed", attr_s("completed"))
        .expression_attribute_values(":running", attr_s("running"))
        .expression_attribute_values(":taken", attr_s(common::local_runs::store::TAKEN))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::AwaitingCi, run_id).sri_attr(),
        )
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
    if let Err(e) = goes_on {
        if !common::run_fail::is_condition_failed(&e) {
            warn!(run_id, error = %e, "Could not go on to the planned work the run owes");
        }
        return false;
    }
    send_delayed_resume(state, &msg, 5).await;
    true
}

/// Parks the first round for planned work a look at the pull request still
/// finds missing, as after its opening. Its rounds have their own limits
/// (`finish_planned::next`). A run that ended, or that a person has, starts
/// none, and one with another round on it owes this one until that is over
/// (`proof::OWED_FIELD`).
async fn build_listed_work(
    state: &WorkerState,
    msg: &ResumeMessage,
    ctx: &FixContext,
    pr: &PrRef<'_>,
    created_at: Option<chrono::DateTime<chrono::Utc>>,
    start: &std::time::Instant,
) -> Result<Look, Box<dyn std::error::Error + Send + Sync>> {
    // Read again: the look took a while.
    let again = crate::models::WorkerMessage::Resume(msg.clone());
    if super::local_run::fix_route::hold(state, &msg.team_id, &msg.run_id, &again).await? {
        return Ok(Look::Over);
    }
    if !claim_where_no_round(state, msg).await {
        info!(
            run_id = msg.run_id,
            "Could not claim the run for its planned work, looking again later"
        );
        send_delayed_resume(state, msg, 120).await;
        return Ok(Look::Over);
    }
    match start_planned_work(state, msg, ctx, pr, created_at, start, true).await? {
        Planned::Parked => return Ok(Look::Over),
        Planned::Unread | Planned::RoundThere => {
            waits_for_ci_again(state, msg, ctx, pr, created_at, start, 120).await?;
            return Ok(Look::Over);
        }
        Planned::Nothing => {}
    }
    // Nothing of it is to build now: the run goes on waiting for its checks.
    super::proof::save_owed(state, &msg.team_id, &msg.run_id, None).await;
    let goes_on = set_run_awaiting_ci(
        state,
        &ctx.ticket_msg,
        &msg.run_id,
        pr.url,
        pr.number,
        pr.branch,
        &ctx.usage,
        wall_clock_secs(created_at, start),
    )
    .await?;
    Ok(if goes_on { Look::Done } else { Look::Over })
}

/// The description of a pull request that is open and can be read; with
/// `listing`, only one that lists planned work not done. An error is one that
/// couldn't be read.
async fn open_body(
    github: &GitHubClient,
    pr: &PrRef<'_>,
    listing: bool,
) -> Result<Option<String>, ()> {
    let read = github.get_pull_request(pr.owner, pr.repo, pr.number).await;
    let read = match read {
        Ok(p) => p,
        Err(e) => {
            warn!(pr = pr.number, error = %e, "Could not read the PR's planned work not done");
            return Err(());
        }
    };
    if read["state"].as_str() != Some("open") {
        return Ok(None);
    }
    let body = read["body"].as_str().unwrap_or("").to_string();
    let shown = !listing || !super::finish_planned::listed(&body).is_empty();
    Ok(shown.then_some(body))
}

/// The files CoderHelm's own review settled as a whole (it asked for less
/// there), as take-outs for `round_agree::sort`.
async fn review_settled(
    state: &WorkerState,
    msg: &ResumeMessage,
) -> Vec<super::round_agree::TakenOut> {
    let ledger = super::own_review_ledger::load(state, &msg.team_id, &msg.run_id).await;
    let items: Vec<String> = ledger.findings.iter().map(|t| t.item.clone()).collect();
    super::round_agree::settled_by_review(&items)
}

/// After a planned-work round: judge the branch again, rewrite the "Not
/// finished" section to what is left, and go on (another round), finish
/// (ready) or stop (two rounds without progress) as `finish_planned` says.
#[allow(clippy::too_many_arguments)]
async fn after_planned_round(
    state: &WorkerState,
    msg: &ResumeMessage,
    ctx: &mut FixContext,
    pr: &PrRef<'_>,
    round: &run_round::Round,
    end: RoundEnd,
    refused: &[super::write_guard::Refusal],
    created_at: Option<chrono::DateTime<chrono::Utc>>,
    start: &std::time::Instant,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use super::finish_planned::{self, Next, Ran};
    // How the round ended decides whether it counts as a stall: only one
    // that ran to its end can (`finish_planned::next`).
    let ran = match end {
        RoundEnd::Done { files } => Ran::Finished { files },
        RoundEnd::Parked | RoundEnd::Incomplete | RoundEnd::Held { .. } => Ran::Unfinished,
        RoundEnd::Limited(why, _) => Ran::Limited(why),
    };
    let files = match ran {
        Ran::Finished { files } => files,
        _ => 0,
    };
    let body = match ctx
        .github
        .get_pull_request(pr.owner, pr.repo, pr.number)
        .await
    {
        Ok(p) => p["body"].as_str().unwrap_or("").to_string(),
        Err(e) => {
            warn!(run_id = msg.run_id, error = %e, "Could not read the PR after a planned-work round");
            String::new()
        }
    };
    let before = finish_planned::listed(&body);
    let _ = super::update_pass(state, &msg.team_id, &msg.run_id, "review").await;
    let (settled, refused) = finish_planned::split_undone(refused);
    let section = recheck_planned_work(state, msg, ctx, pr)
        .await
        .map(|f| super::proof::unfinished_section(&finish_planned::unsettled(f, &settled)));
    let after = section.as_deref().map(finish_planned::listed);
    // The files a review fix settled, which this round was refused for
    // undoing: planned work in them is the review's decision, not work left.
    // A plan and a review that disagree end in the review's favour, never in
    // two stalled rounds and a stop.
    let after = after.map(|a| finish_planned::drop_settled(a, &settled));
    let refused = refused.as_slice();
    // Work that needs a change still open is not this round's to finish:
    // what is left to build now decides what follows, and the rest waits
    // (`change_wait::hold_at_end`).
    let (now, held) = super::change_wait::split_planned(
        state,
        &ctx.ticket_msg,
        &msg.run_id,
        after.as_deref().unwrap_or(&before),
    )
    .await;
    let waits: Vec<String> = held.map(|d| d.planned).unwrap_or_default();
    let before: Vec<String> = before.into_iter().filter(|i| !waits.contains(i)).collect();
    let after = after.map(|_| now);
    if !settled.is_empty() {
        super::add_progress_note(
            state,
            &msg.team_id,
            &msg.run_id,
            &format!(
                "Planned work in {} follows the review fix there: not built again",
                settled
                    .iter()
                    .map(|r| format!("`{}`", r.path))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        )
        .await;
    }
    // The description says what is still not done, never the earlier list.
    if let Some(section) = &section {
        if !body.is_empty() {
            let updated = super::completeness::with_section(
                &body,
                super::completeness::Section::Unfinished,
                section.clone(),
            );
            if updated != body {
                if let Err(e) = crate::passes::description::save(
                    &ctx.github,
                    pr.owner,
                    pr.repo,
                    pr.number,
                    &updated,
                )
                .await
                {
                    warn!(run_id = msg.run_id, error = %e, "Could not update the PR's Not finished section");
                }
            }
        }
    }
    let duration = wall_clock_secs(created_at, start);
    let next = finish_planned::next(&before, after.as_deref(), &ran, refused, round);
    let status = finish_planned::status_after(&next, files);
    match next {
        Next::Ready => {
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &format!(
                    "Planned-work round {}: the check finds no planned work left; the pull request is ready once its checks pass",
                    round.number
                ),
            )
            .await;
            if files > 0 {
                // New commits: CI runs on them, then the usual resume marks
                // the pull request ready.
                save_checkpoint(
                    state,
                    &msg.team_id,
                    &msg.run_id,
                    "pr",
                    pr.branch,
                    0,
                    &ctx.usage,
                )
                .await;
                if set_run_awaiting_ci(
                    state,
                    &ctx.ticket_msg,
                    &msg.run_id,
                    pr.url,
                    pr.number,
                    pr.branch,
                    &ctx.usage,
                    duration,
                )
                .await?
                {
                    send_delayed_resume(state, msg, 120).await;
                }
            } else {
                mark_pr_ready(
                    state,
                    &msg.team_id,
                    &ctx.github,
                    pr.owner,
                    pr.repo,
                    pr.number,
                )
                .await;
                complete_run_with_status(
                    state,
                    &ctx.ticket_msg,
                    &msg.run_id,
                    status,
                    pr.url,
                    pr.number,
                    pr.branch,
                    &ctx.usage,
                    duration,
                )
                .await?;
            }
        }
        Next::Again { stalled } => {
            let items = after.unwrap_or(before);
            let next =
                finish_planned::next_round(round, &items, stalled, refused, chrono::Utc::now());
            super::round::record(state, &msg.team_id, &msg.run_id, &next).await;
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &format!(
                    "Planned-work round {} {}: {} task(s) still not done; round {} continues in a fresh step",
                    round.number,
                    if stalled == 0 {
                        "made progress"
                    } else {
                        "made no progress"
                    },
                    items.len(),
                    next.number
                ),
            )
            .await;
            if set_run_awaiting_ci(
                state,
                &ctx.ticket_msg,
                &msg.run_id,
                pr.url,
                pr.number,
                pr.branch,
                &ctx.usage,
                duration,
            )
            .await?
            {
                send_delayed_resume(state, msg, 5).await;
            }
        }
        Next::WaitLimit(why) => {
            // The round never ran: the run waits on the usage limit, as every
            // run at the limit does. The planned work stays listed and its
            // rounds go on from here on Retry.
            debug_assert_eq!(status, common::run_status::NEEDS_INPUT);
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &format!(
                    "Planned-work round {} didn't run: the team's usage limit refused its model calls. It is not counted as a round without progress.",
                    round.number
                ),
            )
            .await;
            super::end_at_usage_limit(
                state,
                &ctx.ticket_msg,
                &msg.run_id,
                &why,
                &ctx.usage,
                duration,
            )
            .await?;
        }
        Next::Stop(reason) => {
            super::add_progress_note(state, &msg.team_id, &msg.run_id, &reason).await;
            // Not completed: the run waits on a person, says which tasks and
            // why, and the pull request stays a draft.
            debug_assert_eq!(status, common::run_status::NEEDS_INPUT);
            wait_for_review(
                state,
                &ctx.ticket_msg,
                &msg.run_id,
                &reason,
                pr.url,
                pr.number,
                pr.branch,
                &ctx.usage,
                duration,
            )
            .await?;
            super::round::stopped(state, &msg.team_id, &msg.run_id, round, &reason).await;
        }
    }
    Ok(())
}

/// [`recheck_security`] for a comment's round on the run's pull request that
/// took a security fix up. Without an answer the items stay, and so does the
/// draft.
pub(crate) async fn check_security_again(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    installation_id: u64,
) {
    let msg = ResumeMessage {
        team_id: team_id.to_string(),
        run_id: run_id.to_string(),
        installation_id,
        ..Default::default()
    };
    let record = match fresh_run_record(state, &msg).await {
        Ok(r) => r,
        Err(e) => {
            warn!(run_id, error = %e, "The run wasn't read; its security items stay");
            return;
        }
    };
    let text = |k: &str| {
        let v = record.get(k).and_then(|v| v.as_s().ok());
        v.cloned().unwrap_or_default()
    };
    let num = |k: &str| {
        let v = record.get(k).and_then(|v| v.as_n().ok());
        v.and_then(|n| n.parse::<u64>().ok()).unwrap_or(0)
    };
    let (repo_full, branch, url) = (text("repo"), text("branch"), text("pr_url"));
    let Some((owner, repo)) = repo_full.split_once('/') else {
        return;
    };
    let pr = PrRef {
        owner,
        repo,
        branch: &branch,
        number: num("pr_number"),
        url: &url,
    };
    let base_branch = Some(text("base_branch")).filter(|b| !b.is_empty());
    let target = FixTarget {
        owner,
        repo,
        base_branch: base_branch.as_deref().unwrap_or("main"),
        ticket_id: &text("ticket_id"),
        title: &text("title"),
        issue_number: num("issue_number"),
    };
    match fix_context(state, &msg, &record, &target).await {
        Ok(mut ctx) => {
            recheck_security(state, &msg, &mut ctx, &pr).await;
            record_usage(state, team_id, run_id, &ctx.usage).await;
        }
        Err(e) => {
            warn!(run_id, error = %e, "The security check couldn't begin; the pull request's security items stay");
        }
    }
}

async fn recheck_security(
    state: &WorkerState,
    msg: &ResumeMessage,
    ctx: &mut FixContext,
    pr: &PrRef<'_>,
) {
    let _ = super::update_pass(state, &msg.team_id, &msg.run_id, "security").await;
    let plan = plan::PlanResult {
        proposal: String::new(),
        tasks: String::new(),
        spec: String::new(),
        design: String::new(),
        repo_tasks: vec![],
        fix: None,
    };
    let verdict = super::security::Verdict::of(
        super::security::run(
            state,
            &ctx.ticket_msg,
            &ctx.github,
            &plan,
            pr.branch,
            &ctx.repo_instructions,
            &ctx.provider,
            &mut ctx.usage,
            &FileCache::default(),
            Some(&msg.run_id),
        )
        .await,
    );
    let note = match &verdict {
        super::security::Verdict::Passed => "Security check passed after the security fix",
        super::security::Verdict::Findings(_) => {
            "Security issues remain after the security fix: they stay under Open items and the pull request stays a draft"
        }
        super::security::Verdict::NotChecked(_) => {
            "The security check couldn't run after the security fix: the pull request stays a draft"
        }
    };
    super::add_progress_note(state, &msg.team_id, &msg.run_id, note).await;
    let items = super::security::open_items(&verdict, false);
    let body = match ctx
        .github
        .get_pull_request(pr.owner, pr.repo, pr.number)
        .await
    {
        Ok(p) => p["body"].as_str().unwrap_or("").to_string(),
        Err(e) => {
            warn!(run_id = msg.run_id, error = %e, "Could not read the PR to update its security items");
            return;
        }
    };
    if let Some(updated) = super::proof::with_security_items(&body, &items) {
        if let Err(e) =
            crate::passes::description::save(&ctx.github, pr.owner, pr.repo, pr.number, &updated)
                .await
        {
            warn!(run_id = msg.run_id, error = %e, "Could not update the PR's security items");
        }
    }
}

async fn load_unprocessed_events(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Result<Vec<RunEvent>, Box<dyn std::error::Error + Send + Sync>> {
    if state.config.events_table_name.is_empty() {
        return Ok(vec![]);
    }
    let result = common::run_events::query(
        &state.dynamo,
        &state.config.events_table_name,
        run_id,
        "EVENT#",
    )
    .filter_expression("#p = :false")
    .expression_attribute_names("#p", "processed")
    .expression_attribute_values(":false", AttributeValue::Bool(false))
    .send()
    .await?;

    let today = common::run_events::today();
    let events = result
        .items()
        .iter()
        .filter(|item| common::run_events::owned_by(item, team_id, &today))
        .filter_map(|item| {
            let sk = item.get("sk")?.as_s().ok()?.clone();
            let event_type = item.get("event_type")?.as_s().ok()?.clone();
            let payload_str = item
                .get("payload")
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_else(|| "{}".to_string());
            let payload: Value = serde_json::from_str(&payload_str).unwrap_or_default();
            Some(RunEvent {
                sk,
                event_type,
                payload,
            })
        })
        .collect();

    Ok(events)
}

async fn mark_events_processed(state: &WorkerState, run_id: &str, events: &[RunEvent]) {
    if state.config.events_table_name.is_empty() {
        return;
    }
    for event in events {
        if let Err(e) = common::run_events::update(
            &state.dynamo,
            &state.config.events_table_name,
            run_id,
            &event.sk,
        )
        .update_expression("SET #p = :true")
        .expression_attribute_names("#p", "processed")
        .expression_attribute_values(":true", AttributeValue::Bool(true))
        .send()
        .await
        {
            warn!(error = %e, "Failed to mark event processed: {}", event.sk);
        }
    }
}

/// One line per failed check the events name: the workflow, its run id and
/// the jobs that failed when they are known. An event that names no check
/// says what is known (the commit) instead of "Workflow 'unknown' failed
/// (run_id: 0)", which read as a workflow of that name.
pub(crate) fn collect_ci_failure_info(events: &[RunEvent]) -> String {
    events
        .iter()
        .filter(|e| e.event_type == "ci_failed")
        .map(|e| {
            let p = &e.payload;
            let name = p["workflow_name"].as_str().filter(|n| !n.trim().is_empty());
            let run = p["workflow_run_id"].as_u64().filter(|id| *id > 0);
            let jobs: Vec<&str> = p["check_names"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .filter(|j| Some(*j) != name)
                        .collect()
                })
                .unwrap_or_default();
            let jobs = if jobs.is_empty() {
                String::new()
            } else {
                format!(", failing: {}", jobs.join(", "))
            };
            match (name, run) {
                (Some(n), Some(id)) => format!("Workflow '{n}' failed (run_id: {id}{jobs})"),
                (Some(n), None) => format!("Check '{n}' failed (not a GitHub Actions run{jobs})"),
                _ => {
                    let head = p["head_sha"].as_str().unwrap_or("");
                    let at = if head.is_empty() {
                        String::new()
                    } else {
                        format!(" on {}", &head[..head.len().min(7)])
                    };
                    format!(
                        "A check failed{at}; GitHub's checks didn't say which when it was recorded"
                    )
                }
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

type RunRecord = std::collections::HashMap<String, AttributeValue>;

/// Heads whose failed jobs this run already re-ran once.
fn rerun_heads(run_record: &RunRecord) -> Vec<String> {
    run_record
        .get("ci_rerun_heads")
        .and_then(|v| v.as_l().ok())
        .map(|l| l.iter().filter_map(|x| x.as_s().ok().cloned()).collect())
        .unwrap_or_default()
}

/// A green CI on `head`: flaky when this head failed and was re-run.
fn passed_outcome(run_record: &RunRecord, head: Option<&str>) -> super::CiOutcome {
    match head {
        Some(h) if rerun_heads(run_record).iter().any(|x| x == h) => {
            super::CiOutcome::PassedAfterRerun
        }
        _ => super::CiOutcome::Passed,
    }
}

/// A green CI on a head that failed and was re-run with nothing changed:
/// the workflows re-run on it go on the repository's record of flaky checks
/// (`flaky`), the evidence a later pull request's failure is judged with.
async fn record_flaky_pass(
    state: &WorkerState,
    msg: &ResumeMessage,
    run_record: &RunRecord,
    head: Option<&str>,
) {
    if !matches!(
        passed_outcome(run_record, head),
        super::CiOutcome::PassedAfterRerun
    ) {
        return;
    }
    let text = |k: &str| {
        run_record
            .get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let pr = run_record
        .get("pr_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    let repo = text("repo");
    if repo.is_empty() || pr == 0 {
        return;
    }
    super::flaky::passed_after_rerun(
        state,
        &msg.team_id,
        &repo,
        pr,
        head.unwrap_or_default(),
        run_record,
    )
    .await;
}

/// Workflows that passed at least once on this run's PR, any commit.
async fn ci_passed_workflows(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> std::collections::HashSet<String> {
    let mut out = std::collections::HashSet::new();
    if state.config.events_table_name.is_empty() {
        return out;
    }
    let mut start = None;
    loop {
        let resp = common::run_events::query(
            &state.dynamo,
            &state.config.events_table_name,
            run_id,
            "EVENT#",
        )
        .filter_expression("event_type = :t")
        .expression_attribute_values(":t", attr_s("ci_passed"))
        .set_exclusive_start_key(start.take())
        .send()
        .await;
        let Ok(resp) = resp else {
            return out;
        };
        let today = common::run_events::today();
        for item in resp
            .items()
            .iter()
            .filter(|item| common::run_events::owned_by(item, team_id, &today))
        {
            let payload: Value = item
                .get("payload")
                .and_then(|v| v.as_s().ok())
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default();
            if let Some(w) = payload["workflow_name"].as_str() {
                out.insert(w.to_string());
            }
        }
        match resp.last_evaluated_key() {
            Some(k) => start = Some(k.clone()),
            None => return out,
        }
    }
}

/// What a re-run that had a reason to start came to: started, or why not
/// (`Rerun::NoPermission` when the installation may not write Actions,
/// `Rerun::NotActions` when no failing check is a GitHub Actions run).
pub(crate) fn rerun_result(started: bool, refused: bool) -> Rerun {
    if started {
        Rerun::Started
    } else if refused {
        Rerun::NoPermission
    } else {
        Rerun::NotActions
    }
}

/// What the run does with a failure judged not the pull request's, after
/// the try at re-running it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotOursNext {
    /// A re-run started: wait for its result.
    Wait,
    /// No re-run could start and the check has a flaky record: finish
    /// without changing code, the pull request says why.
    Finish,
    /// A fix round reads the failure: this head was re-run already and
    /// failed again, or an infrastructure failure can't be started again.
    Fix,
}

/// `rerun` is [`try_rerun_once`]'s answer (None: this head was re-run
/// already), `known_flaky` whether every failing check has a flaky record
/// and the failure names no changed file. A second failure in a row on one
/// head is evidence too, so it is read by a fix round, never waved through.
pub(crate) fn after_rerun_try(rerun: Option<&Rerun>, known_flaky: bool) -> NotOursNext {
    match rerun {
        Some(Rerun::Started) => NotOursNext::Wait,
        Some(_) if known_flaky => NotOursNext::Finish,
        _ => NotOursNext::Fix,
    }
}

/// Re-runs this head's failed workflows once instead of spending a fix
/// attempt, when the failure looks flaky (see `should_rerun`) or the
/// repository's record says the check is (`known_flaky`, see
/// `common::flaky_checks`). None when there was no reason to re-run (or
/// this head was re-run already). `Some(Rerun::Started)` when a re-run
/// started: the re-run's result wakes the run again. Otherwise why none
/// could start, so the caller says so instead of changing code that is not
/// wrong.
#[allow(clippy::too_many_arguments)]
async fn try_rerun_once(
    state: &WorkerState,
    msg: &ResumeMessage,
    gh: &GitHubClient,
    run_record: &RunRecord,
    owner: &str,
    name: &str,
    head: Option<&str>,
    events: &[RunEvent],
    infra: Option<String>,
    known_flaky: bool,
) -> Option<Rerun> {
    let failed: Vec<&RunEvent> = events
        .iter()
        .filter(|e| e.event_type == "ci_failed")
        .filter(|e| {
            matches!(
                e.payload["conclusion"].as_str().unwrap_or(""),
                "failure" | "timed_out"
            )
        })
        .collect();
    let workflows: Vec<String> = failed
        .iter()
        .filter_map(|e| e.payload["workflow_name"].as_str().map(str::to_string))
        .collect();
    let passed_before = ci_passed_workflows(state, &msg.team_id, &msg.run_id).await;
    if !should_rerun(
        head,
        &rerun_heads(run_record),
        &workflows,
        &passed_before,
        infra.is_some() || known_flaky,
    ) {
        return None;
    }
    let mut started = false;
    let mut refused = false;
    // Without Actions: write a re-run is never tried (`outside_exec::
    // actions_write_allowed`): the run says so once and goes on.
    if !super::outside_exec::actions_write_allowed(gh.installation_id()) {
        super::outside_exec::actions_write_missing(state, &msg.team_id, &msg.run_id).await;
        return Some(rerun_result(false, true));
    }
    for e in &failed {
        let Some(wf_run) = e.payload["workflow_run_id"].as_u64() else {
            continue;
        };
        match gh.rerun_failed_jobs(owner, name, wf_run).await {
            Ok(()) => started = true,
            Err(err) => {
                warn!(run_id = msg.run_id, workflow_run_id = wf_run, error = %err, "Could not re-run failed jobs");
                if common::flaky_checks::rerun_refused_for_permission(&err.to_string()) {
                    // Remembered for the installation: no later re-run asks.
                    common::github_grants::refused_write(gh.installation_id(), "actions");
                    refused = true;
                    super::outside_exec::actions_write_missing(state, &msg.team_id, &msg.run_id)
                        .await;
                    break;
                }
            }
        }
    }
    if !started {
        return Some(rerun_result(false, refused));
    }
    info!(run_id = msg.run_id, workflows = ?workflows, infra = ?infra, known_flaky, "CI failed on a check that passed earlier on this PR, on infrastructure, or on a check with a flaky record — re-running once before a fix");
    // A green on this head later is this repository's evidence that these
    // workflows fail and pass on one commit (`flaky::passed_after_rerun`).
    super::flaky::remember_rerun(state, &msg.team_id, &msg.run_id, &workflows).await;
    super::record_ci_outcome(
        state,
        &msg.team_id,
        &msg.run_id,
        super::CiOutcome::Rerun(head.unwrap_or_default().to_string()),
    )
    .await;
    super::add_progress_note(
        state,
        &msg.team_id,
        &msg.run_id,
        &match &infra {
            Some(line) => format!(
                "CI failed on {} for a reason outside the code ({line}) — re-running the failed jobs once before changing code.",
                workflows.join(", ")
            ),
            None if known_flaky => format!(
                "CI failed on {}, which has failed and then passed on one commit of other pull requests, and the failure names no file this change touches — re-running the failed jobs once before changing code.",
                workflows.join(", ")
            ),
            None => format!(
                "CI failed on {} after passing earlier on this PR — re-running the failed jobs once before changing code.",
                workflows.join(", ")
            ),
        },
    )
    .await;
    // The failures this re-run replaces; the re-run's own result arrives as
    // new events. Comments stay for the next resume.
    let consumed: Vec<RunEvent> = failed.into_iter().cloned().collect();
    mark_events_processed(state, &msg.run_id, &consumed).await;
    send_delayed_resume(state, msg, 120).await;
    Some(Rerun::Started)
}

/// After a run was handed off red, a green CI on its current head is
/// recorded, so the run counts as ended green. Only looks when the run's last
/// CI result was red and a CI pass arrived.
async fn record_late_green(state: &WorkerState, msg: &ResumeMessage, run_record: &RunRecord) {
    let last = run_record.get("ci_last").and_then(|v| v.as_s().ok());
    if last.map(String::as_str) != Some("failed") {
        return;
    }
    let Ok(events) = load_unprocessed_events(state, &msg.team_id, &msg.run_id).await else {
        return;
    };
    let ci: Vec<RunEvent> = events
        .into_iter()
        .filter(|e| e.event_type == "ci_passed" || e.event_type == "ci_failed")
        .collect();
    if !ci.iter().any(|e| e.event_type == "ci_passed") {
        return;
    }
    let Some(repo) = run_record.get("repo").and_then(|v| v.as_s().ok()) else {
        return;
    };
    let Some((owner, name)) = repo.split_once('/') else {
        return;
    };
    let Some(head) = current_branch_head(state, msg, run_record).await else {
        return;
    };
    let Ok(gh) = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    ) else {
        return;
    };
    if evaluate_ci_verdict(&gh, owner, name, &head).await == CiVerdict::Green {
        info!(
            run_id = msg.run_id,
            "CI went green after the hand-off — recording it"
        );
        super::record_ci_outcome(
            state,
            &msg.team_id,
            &msg.run_id,
            passed_outcome(run_record, Some(&head)),
        )
        .await;
        mark_events_processed(state, &msg.run_id, &ci).await;
    }
}

fn collect_review_feedback(events: &[RunEvent]) -> String {
    events
        .iter()
        .filter(|e| e.event_type == "pr_review" || e.event_type == "pr_comment")
        .map(|e| {
            if e.event_type == "pr_review" {
                let reviewer = e.payload["reviewer"].as_str().unwrap_or("unknown");
                let state = e.payload["review_state"].as_str().unwrap_or("");
                let body = e.payload["review_body"].as_str().unwrap_or("");
                format!("@{reviewer} ({state}):\n{body}")
            } else {
                let commenter = e.payload["commenter"].as_str().unwrap_or("unknown");
                let body = e.payload["body"].as_str().unwrap_or("");
                format!("@{commenter}:\n{body}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n\n---\n\n")
}

/// Records this cycle's failure against the last one and returns the cycles
/// in a row without progress, and whether that many stops the loop (the same
/// failure came back). The pure decision (`stall_decision` /
/// `ci_failure_signature`) is unit-tested.
async fn check_and_record_stall(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    failure_text: &str,
) -> (u32, bool) {
    let current_sig = ci_failure_signature(failure_text);
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("last_error_sig, stall_count, last_fix_noop")
        .send()
        .await
        .ok()
        .and_then(|o| o.item);
    let prev_sig = item
        .as_ref()
        .and_then(|i| i.get("last_error_sig"))
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    let prev_stall = item
        .as_ref()
        .and_then(|i| i.get("stall_count"))
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0u32);
    let last_fix_noop = item
        .as_ref()
        .and_then(|i| i.get("last_fix_noop"))
        .and_then(|v| v.as_bool().ok())
        .copied()
        .unwrap_or(false);
    let (new_stall, halt) = stall_decision(&prev_sig, prev_stall, &current_sig, last_fix_noop);
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET last_error_sig = :s, stall_count = :c")
        .expression_attribute_values(":s", attr_s(&current_sig))
        .expression_attribute_values(":c", attr_n(new_stall as u64))
        .send()
        .await;
    (new_stall, halt)
}

/// After a fix lands: decide whether it moved the code at all (tree before
/// vs. after, and every tree earlier cycles produced), persist that, and
/// return true if the run has STALLED. Signature checks alone miss a fix
/// that rewrites the same bytes while the failing workflows shift. The pure
/// decisions (`fix_made_no_progress` / `noop_fix_decision`) are unit-tested.
async fn record_fix_progress(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    tree_before: Option<&str>,
    tree_after: Option<&str>,
) -> bool {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("stall_count, fix_trees")
        .send()
        .await
        .ok()
        .and_then(|o| o.item);
    let prev_stall = item
        .as_ref()
        .and_then(|i| i.get("stall_count"))
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0u32);
    let seen: Vec<String> = item
        .as_ref()
        .and_then(|i| i.get("fix_trees"))
        .and_then(|v| v.as_ss().ok())
        .cloned()
        .unwrap_or_default();
    let noop = fix_made_no_progress(tree_before, tree_after, &seen);
    let (new_stall, halt) = noop_fix_decision(prev_stall, noop);
    if noop {
        warn!(
            run_id,
            tree = tree_after.unwrap_or(""),
            stall_count = new_stall,
            "CI fix left the tree unchanged or back at an earlier state — counted as a stall"
        );
    }
    let trees: Vec<String> = [tree_before, tree_after]
        .into_iter()
        .flatten()
        .filter(|t| !t.is_empty())
        .map(String::from)
        .collect();
    let mut update = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .expression_attribute_values(":c", attr_n(new_stall as u64))
        .expression_attribute_values(":n", AttributeValue::Bool(noop));
    update = if trees.is_empty() {
        update.update_expression("SET stall_count = :c, last_fix_noop = :n")
    } else {
        update
            .update_expression("SET stall_count = :c, last_fix_noop = :n ADD fix_trees :t")
            .expression_attribute_values(":t", AttributeValue::Ss(trees))
    };
    let _ = update.send().await;
    halt
}

/// One more CI fix cycle on the run's checkpoint, for a fix round that ran
/// somewhere else than this loop (a person's machine), so the cycle cap
/// (`MAX_CI_FIX_CYCLES`) counts rounds on both executors. Only a run that
/// has a checkpoint counts it, and each round (`round`) once, however often
/// its landing is picked up.
pub(crate) async fn count_ci_cycle(state: &WorkerState, team_id: &str, run_id: &str, round: u32) {
    if state.config.checkpoints_table_name.is_empty() {
        return;
    }
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.checkpoints_table_name)
        .key("team_id", attr_s(team_id))
        .key("sk", attr_s(&format!("RUN#{run_id}")))
        .update_expression("SET ci_cycle_round = :round ADD review_cycle :one")
        .condition_expression(
            "attribute_exists(sk) AND (attribute_not_exists(ci_cycle_round) OR ci_cycle_round <> :round)",
        )
        .expression_attribute_values(":round", attr_n(u64::from(round)))
        .expression_attribute_values(":one", AttributeValue::N("1".into()))
        .send()
        .await;
}

/// A person's Retry of a run that stopped on red CI: the checkpoint's
/// cycle count starts again and the marker goes, and the run page says the
/// run went back to its red check.
async fn fresh_ci_budget(state: &WorkerState, team_id: &str, run_id: &str) {
    if !state.config.checkpoints_table_name.is_empty() {
        let _ = state
            .dynamo
            .update_item()
            .table_name(&state.config.checkpoints_table_name)
            .key("team_id", attr_s(team_id))
            .key("sk", attr_s(&format!("RUN#{run_id}")))
            .update_expression("SET review_cycle = :zero")
            .condition_expression("attribute_exists(sk)")
            .expression_attribute_values(":zero", attr_n(0))
            .send()
            .await;
    }
    let held = super::held_fix::load(state, team_id, run_id).await;
    super::held_fix::save(state, team_id, run_id, &held.retried()).await;
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("REMOVE #fresh")
        .expression_attribute_names("#fresh", run_round::RETRY_RED_CI_FIELD)
        .send()
        .await;
    super::add_progress_note(
        state,
        team_id,
        run_id,
        "Retry: back to the failing check on the pull request, going on from what the earlier fixes learned",
    )
    .await;
}

async fn load_cycle_from_checkpoint(state: &WorkerState, team_id: &str, run_id: &str) -> usize {
    if state.config.checkpoints_table_name.is_empty() {
        return 0;
    }
    state
        .dynamo
        .get_item()
        .table_name(&state.config.checkpoints_table_name)
        .key("team_id", attr_s(team_id))
        .key("sk", attr_s(&format!("RUN#{run_id}")))
        .send()
        .await
        .ok()
        .and_then(|o| o.item().cloned())
        .and_then(|item| {
            item.get("review_cycle")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse().ok())
        })
        .unwrap_or(0)
}

#[allow(clippy::too_many_arguments)]
async fn set_run_awaiting_ci(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    pr_url: &str,
    pr_number: u64,
    branch: &str,
    usage: &TokenUsage,
    duration: u64,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    let now = chrono::Utc::now().to_rfc3339();
    let delta = usage.unrecorded();

    // Conditional on the run NOT having ended meanwhile (cancelled, closed,
    // or its pull request merged): a user cancel must be
    // durable — a racing CI-fix/resume invocation used to blindly overwrite
    // "cancelled" with "awaiting_ci" and resurrect the loop. Returns
    // Ok(false) when the run was cancelled so the caller stops rescheduling.
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :s, pr_url = :pr, pr_number = :pn, branch = :b, \
             tokens_in = if_not_exists(tokens_in, :uzero) + :ti, tokens_out = if_not_exists(tokens_out, :uzero) + :to, \
             cache_read_tokens = if_not_exists(cache_read_tokens, :uzero) + :crt, cache_write_tokens = if_not_exists(cache_write_tokens, :uzero) + :cwt, \
             cost_usd = if_not_exists(cost_usd, :uzero) + :c, duration_s = :d, updated_at = :t, current_pass = :cp, \
             status_run_id = :sri \
             REMOVE error_message, #err, #inc, draft_hold",
        )
        .condition_expression(common::run_status::not_ended("#s"))
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#err", "error")
        // A round is being worked again: its earlier "didn't finish" is over.
        .expression_attribute_names("#inc", run_round::INCOMPLETE_FIELD)
        .ended_values()
        .expression_attribute_values(":s", attr_s("awaiting_ci"))
        .expression_attribute_values(":pr", attr_s(pr_url))
        .expression_attribute_values(":pn", attr_n(pr_number))
        .expression_attribute_values(":b", attr_s(branch))
        .usage_values(&delta)
        .expression_attribute_values(":d", attr_n(duration))
        .expression_attribute_values(":t", attr_s(&now))
        .expression_attribute_values(":cp", attr_s("awaiting_ci"))
        .expression_attribute_values(":sri", common::run_ending::working(common::run_ending::Working::AwaitingCi, run_id).sri_attr())
        .send()
        .await;
    match res {
        Ok(_) => {
            usage.mark_recorded(&delta);
            // A round that pushed more commits changes what the pull
            // request holds.
            super::run_files::record_with_app(state, msg, run_id, branch).await;
            Ok(true)
        }
        // Display for a service error is only "service error" — classify on
        // the typed error, or a cancelled run surfaced as a hard failure.
        Err(e)
            if e.as_service_error()
                .is_some_and(|s| s.is_conditional_check_failed_exception()) =>
        {
            info!(
                run_id,
                "Run is cancelled, closed or merged — not restoring awaiting_ci; stopping loop"
            );
            record_usage(state, &msg.team_id, run_id, usage).await;
            Ok(false)
        }
        Err(e) => Err(e.into()),
    }
}

/// Marks a finished run's pull request ready, or records why it stays a
/// draft: one decision for every caller (`ready::settle`). The run's own
/// completion squashes its history first; with a team commit template, the
/// squash keeps the message the run's first commit was given from it.
pub(crate) async fn mark_pr_ready(
    state: &WorkerState,
    team_id: &str,
    github: &GitHubClient,
    repo_owner: &str,
    repo_name: &str,
    pr_number: u64,
) {
    let keep_first = super::load_git_conventions(state, team_id, "")
        .await
        .commit
        .is_some();
    let mut ctx = super::ready::Ctx::new(state, github, team_id, repo_owner, repo_name, pr_number);
    ctx.squash_keep_first = Some(keep_first);
    // The run ends right after this decision: no round runs on its own
    // review's findings (`own_review::run_ended`).
    ctx.finishing = true;
    super::ready::settle(&ctx).await;
}

/// Marks a finished run's PR ready for review. A flaky-test fix PR starts its
/// proof first, and stays a draft while the proof runs or after the fix was
/// refused (each recorded, never silent); when no proof can run it is marked
/// ready with a note saying so.
pub(crate) async fn ready_or_prove(
    state: &WorkerState,
    github: &GitHubClient,
    team_id: &str,
    repo_owner: &str,
    repo_name: &str,
    pr_number: u64,
) {
    use super::e2e::Proof;
    let mut ctx = super::ready::Ctx::new(state, github, team_id, repo_owner, repo_name, pr_number);
    ctx.finishing = true;
    match super::e2e::start_fix_proof(state, github, team_id, repo_owner, repo_name, pr_number)
        .await
    {
        Proof::Ready => ctx.proven = true,
        Proof::Running => ctx.e2e = super::ready::E2e::Running,
        Proof::Refused => ctx.e2e = super::ready::E2e::Refused,
        Proof::NotAFix => {
            return mark_pr_ready(state, team_id, github, repo_owner, repo_name, pr_number).await
        }
    }
    super::ready::settle(&ctx).await;
}

/// Marks an E2E fix or generated-test PR ready once its repeat runs proved
/// it, through the same decision as every other PR (`ready::settle`).
pub(crate) async fn mark_e2e_pr_ready(
    state: &WorkerState,
    github: &GitHubClient,
    team_id: &str,
    repo_owner: &str,
    repo_name: &str,
    pr_number: u64,
) {
    let mut ctx = super::ready::Ctx::new(state, github, team_id, repo_owner, repo_name, pr_number);
    ctx.proven = true;
    super::ready::settle(&ctx).await;
}

/// Whether a PR title belongs to an E2E fix or generated test, which waits for
/// its repeat runs instead of green CI.
pub(crate) fn is_e2e_proof_pr(title: &str) -> bool {
    let t = title.trim_start_matches("⚠️ Partial: ");
    t.starts_with(super::e2e::FIX_TICKET_PREFIX) || t.starts_with(super::e2e::GEN_TICKET_PREFIX)
}

/// The message of the PR's first commit CoderHelm made (the squash at PR
/// open, written from the team's commit template).
pub(crate) fn first_own_commit_message(commits: &[serde_json::Value]) -> Option<String> {
    commits.iter().find_map(|c| {
        let own = [&c["committer"]["login"], &c["author"]["login"]]
            .iter()
            .any(|l| super::is_own_login(l.as_str().unwrap_or("")));
        let message = c["commit"]["message"].as_str().unwrap_or("").trim();
        (own && !message.is_empty()).then(|| message.to_string())
    })
}

/// Why an open pull request stays a draft, read from its description and
/// title (the first of `ready::body_holds`); `None` when nothing there holds
/// it. An end-to-end fix or generated test whose repeat runs haven't proved
/// it (`proven`) waits too.
#[cfg(test)]
pub(crate) fn draft_hold(body: &str, title: &str, proven: bool) -> Option<String> {
    if let Some(r) = super::ready::body_holds(body).into_iter().next() {
        return Some(r.what);
    }
    (!proven && is_e2e_proof_pr(title))
        .then(|| "an end-to-end proof PR waits for its repeat runs".to_string())
}

/// The own-review progress a run recorded.
#[derive(Debug, Default, PartialEq)]
struct OwnReviewProgress {
    /// Findings open at the previous review (`None` before the first).
    open_before: Option<usize>,
    /// Rounds without progress so far.
    stalled: u32,
    /// Fix rounds taken on the own review's findings.
    rounds: u32,
    /// What the earlier rounds were asked and looked up
    /// (`own_review::round_note`).
    notes: String,
}

fn own_review_progress(
    run_record: &std::collections::HashMap<String, AttributeValue>,
) -> OwnReviewProgress {
    let n = |k: &str| {
        run_record
            .get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse::<u64>().ok())
    };
    OwnReviewProgress {
        open_before: n("own_review_open").map(|v| v as usize),
        stalled: n("own_review_stalled").unwrap_or(0) as u32,
        rounds: n("own_review_rounds").unwrap_or(0) as u32,
        notes: run_record
            .get("own_review_notes")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default(),
    }
}

/// How the next review-fix round runs, from the finding's own record.
#[derive(Debug, Clone, Copy, Default)]
struct OwnScope {
    /// No file boundary: the last round's edit was refused.
    unscoped: bool,
    /// A fresh invocation with the full time: the last round ran out.
    fresh: bool,
}

struct OwnDecided {
    plan: super::own_review_ledger::Plan,
    /// The ticket, its comments and the plan, as the round is told them.
    ticket: String,
}

/// The ledger's decision for the findings `open` now
/// (`own_review_ledger`): what the last round fixed or met, then the next
/// round, the settled ending, or what is left unfixed. The round about to
/// run is recorded on the ledger.
async fn own_review_decide(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    run_record: &std::collections::HashMap<String, AttributeValue>,
    open: &[String],
) -> OwnDecided {
    use super::own_review_ledger as ledger;
    // Read now: the record read at the start of the step may predate the
    // round's end.
    let mut l = ledger::load(state, team_id, run_id).await;
    let ticket = ledger::ticket_text(state, team_id, run_record).await;
    l.observe(open, &ticket);
    let spent = super::run_ceiling::load(state, team_id, run_id)
        .await
        .map(|t| t.spend_usd)
        .unwrap_or(0.0);
    stop_rounds_at_budget(state, team_id, run_id, &mut l, open, spent).await;
    let plan = l.decide(open, spent, super::run_ceiling::MAX_RUN_SPEND_USD);
    if let ledger::Plan::Round { focus, .. } = &plan {
        l.start_round(focus);
    }
    ledger::save(state, team_id, run_id, &l).await;
    info!(
        run_id,
        open = open.len(),
        ?plan,
        "Own review findings: the ledger's decision"
    );
    OwnDecided { plan, ticket }
}

/// The review budget (`own_review_ledger::round_budget_usd`): once the
/// run's spend reaches it, what its own review still lists is kept open for
/// the reviewer and no round runs, with a plain note on the run.
async fn stop_rounds_at_budget(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    l: &mut super::own_review_ledger::Ledger,
    open: &[String],
    spent: f64,
) {
    use super::own_review_ledger as ledger;
    let usual = super::earned::usual_run_usd(state, team_id).await;
    let budget = ledger::round_budget_usd(usual, super::run_ceiling::MAX_RUN_SPEND_USD);
    if spent < budget {
        return;
    }
    // Said without dollars (those are on Settings, Budget): the budget as
    // a multiple of the team's usual run, or the floor before there is one.
    let why = match usual {
        Some(_) => format!(
            "the run reached its review budget ({:.0} times what the team's usual run uses)",
            ledger::ROUND_BUDGET_TIMES_USUAL
        ),
        None => "the run reached its review budget (the starting one, until the team has \
                 settled runs to measure)"
            .to_string(),
    };
    if l.stop_at_budget(open, &why) {
        info!(
            run_id,
            spent, budget, "Own review rounds stopped at the review budget"
        );
        super::add_progress_note(
            state,
            team_id,
            run_id,
            &format!(
                "CoderHelm stopped its fix rounds on its own review's findings: {why}. What the \
                 review still lists is kept open on the pull request for its reviewer."
            ),
        )
        .await;
    }
}

/// The completion guard (`own_review_ledger::completion`): a run is never
/// marked completed while its own review's latest verdict on the pull
/// request's head asks for changes, nor with a deferred finding that has no
/// person-gate reason. `Continue`: the run went back to its checks and its
/// review. `Hold`: why it can't complete.
async fn own_review_completion(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    pr_number: u64,
    _branch: &str,
) -> super::own_review_ledger::Completion {
    use super::own_review_ledger::{self as ledger, Completion};
    let Ok(github) = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    ) else {
        return Completion::Complete;
    };
    let Ok(pr) = github
        .get_pull_request(&msg.repo_owner, &msg.repo_name, pr_number)
        .await
    else {
        return Completion::Complete;
    };
    // A person's pull request, or a closed one, is not held here.
    if pr["state"].as_str() != Some("open") {
        return Completion::Complete;
    }
    let head = pr["head"]["sha"].as_str().unwrap_or("").to_string();
    let verdict = super::review_pr::own_verdict(
        state,
        &msg.team_id,
        &msg.repo_owner,
        &msg.repo_name,
        pr_number,
    )
    .await;
    let mut l = ledger::load(state, &msg.team_id, run_id).await;
    let said = ledger::completion(
        verdict.as_ref().map(|(v, s)| (v.as_str(), s.as_str())),
        &head,
        &l,
    );
    let why = match &said {
        Completion::Continue(why) => why.clone(),
        _ => return said,
    };
    l.continues += 1;
    ledger::save(state, &msg.team_id, run_id, &l).await;
    // The run goes back to its review of the head: the review reads what
    // the last round found and closes what it answered, or the ledger takes
    // the next round. Rechecking the run's own checks never reviews the
    // head, and a run once completed again on the same open finding.
    if review_head_again(state, &msg.team_id, run_id, msg.installation_id, &why).await {
        info!(run_id, pr_number, %head, "Own review asks for changes on the head: the run goes back to its review instead of completing");
        return said;
    }
    // The review couldn't be queued this moment: the pull request's watch
    // and the ready sweep take it from here (`queue_own_review_round`).
    Completion::Complete
}

/// Records the own-review progress on the run. Best-effort.
async fn record_own_review_progress(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    open: usize,
    stalled: u32,
    rounds: u32,
) {
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET own_review_open = :o, own_review_stalled = :s, own_review_rounds = :r",
        )
        .expression_attribute_values(":o", attr_n(open as u64))
        .expression_attribute_values(":s", attr_n(stalled as u64))
        .expression_attribute_values(":r", attr_n(rounds as u64))
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not record own review progress (non-fatal)");
    }
    super::run_guard::progress(
        state,
        team_id,
        run_id,
        super::run_guard::Progress::Findings("own_review", open),
    )
    .await;
}

/// The findings a review-fix round was asked to fix: the `- [ ]` lines
/// `own_review::fix_feedback` writes before the review itself.
fn own_round_items(feedback: &str) -> Vec<String> {
    let head = feedback.split("\n\nThe review:\n\n").next().unwrap_or("");
    head.lines()
        .filter_map(|l| l.trim().strip_prefix("- [ ] "))
        .map(|l| l.trim().to_string())
        .filter(|l| !l.is_empty())
        .collect()
}

/// Adds a finished review-fix round to what the run's next round is told
/// (`own_review::round_note`): the findings, its lookups and its account.
/// Best-effort.
async fn record_own_round_note(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    feedback: &str,
    evidence: &super::proof::RunEvidence,
) {
    let items = own_round_items(feedback);
    if items.is_empty() {
        return;
    }
    let earlier = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("own_review_notes")
        .send()
        .await
        .ok()
        .and_then(|o| {
            o.item()
                .and_then(|i| i.get("own_review_notes"))
                .and_then(|v| v.as_s().ok())
                .cloned()
        })
        .unwrap_or_default();
    let round = earlier.matches("### Round ").count() as u32 + 1;
    let notes = super::own_review::round_note(
        &earlier,
        round,
        &items,
        &evidence.lookups,
        evidence.latest_notes(),
    );
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET own_review_notes = :n")
        .expression_attribute_values(":n", attr_s(&notes))
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not record the fix round's notes (non-fatal)");
    }
}

/// What becomes of a finished run's PR held on its own review's findings
/// (`ready::settle`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OwnRound {
    /// A review-fix round for them, or CoderHelm's review of the head
    /// reading what the last round found, is queued or running.
    Fixing,
    /// Nothing is queued this moment for a reason that passes by itself (a
    /// race with another decision, the record or the head not read, the run
    /// still working): the next look takes them. Why, for the log. A wait,
    /// never a person's to-do.
    Later(String),
    /// Every finding left is settled: each deferred one with a typed
    /// person-only reason (`common::person_only::PersonOnly`), or ruled out
    /// by the ticket's words. The lines are listed as deferred and the pull
    /// request goes ready. Built only by [`typed_settle`]
    /// (`own_review_ledger`): no other reason defers.
    Defer(Deferred),
    /// CoderHelm's own limit (its rounds, its budget, its record): never
    /// deferred and never a person's. Its maintainers are alerted, the pull
    /// request stays CoderHelm's to finish, and the review keeps asking.
    Own(Vec<String>),
}

/// Lines a pull request lists as deferred, each with a typed person-only
/// reason or the ticket's words: made only from the ledger's typed settle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Deferred(Vec<String>);

impl Deferred {
    pub(crate) fn into_lines(self) -> Vec<String> {
        self.0
    }
}

/// The record fields that say what a finished run has left for a round on
/// its own review's findings.
pub(crate) fn own_round_budget(
    item: &std::collections::HashMap<String, AttributeValue>,
    cycles: usize,
) -> super::own_review::RoundBudget {
    let s = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let n = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(0)
    };
    super::own_review::RoundBudget {
        status: s("status"),
        guard_open: item.contains_key("guard_open"),
        handed: item.contains_key(OWN_REVIEW_HANDED),
        rounds: n("own_review_rounds"),
        pushes: n("auto_fix_pushes"),
        cycles,
        queued_head: s(OWN_FIX_HEAD),
        open_before: item
            .get("own_review_open")
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse::<usize>().ok()),
        open_now: None,
    }
}

/// Whether the run is finished (completed, or waiting on a person): no
/// loop of its own takes its review's findings any more.
pub(crate) async fn run_finished(state: &WorkerState, team_id: &str, run_id: &str) -> bool {
    use common::run_status::{COMPLETED, NEEDS_INPUT, SUCCESS};
    let status = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#s")
        .expression_attribute_names("#s", "status")
        .consistent_read(true)
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| i.get("status").and_then(|v| v.as_s().ok()).cloned())
        .unwrap_or_default();
    [COMPLETED, SUCCESS, NEEDS_INPUT].contains(&status.as_str())
}

/// CoderHelm's review reads the head again, for a run whose last word on
/// its own findings no review has read: a fix round that answered with
/// proof or a check and pushed nothing (the head didn't move, so no push
/// starts a review), or a completion its own review still asks changes of.
/// The run goes back to waiting on its CI and its review
/// (`awaiting_ci`), and the resume reviews the head with the round's
/// account in hand (`review_pr::review_for_run`). Never for a run a person
/// ended or the run guard stopped. True when the review is on its way.
pub(crate) async fn review_head_again(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    installation_id: u64,
    why: &str,
) -> bool {
    use common::run_status::AWAITING_CI;
    if state.config.ci_fix_queue_url.is_empty() || run_id.is_empty() {
        return false;
    }
    let status = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#s")
        .expression_attribute_names("#s", "status")
        .consistent_read(true)
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| i.get("status").and_then(|v| v.as_s().ok()).cloned())
        .unwrap_or_default();
    if !may_review_again(&status) {
        return false;
    }
    let claimed = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :aw, status_run_id = :sri, current_pass = :aw, updated_at = :t \
             REMOVE waiting_on, wait_reminded_at",
        )
        .condition_expression("#s = :was AND attribute_not_exists(guard_open)")
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":aw", attr_s(AWAITING_CI))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::AwaitingCi, run_id).sri_attr(),
        )
        .expression_attribute_values(":was", attr_s(&status))
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
    if let Err(e) = claimed {
        if !format!("{e:?}").contains("ConditionalCheckFailed") {
            warn!(run_id, error = %e, "Could not send the run back to its review");
        }
        return false;
    }
    let body = serde_json::json!({
        "type": "resume",
        "team_id": team_id,
        "run_id": run_id,
        "installation_id": installation_id,
    });
    let sent = state
        .sqs
        .send_message()
        .queue_url(&state.config.ci_fix_queue_url)
        .message_body(body.to_string())
        .delay_seconds(5)
        .send()
        .await;
    if let Err(e) = sent {
        warn!(run_id, error = %e, "Could not queue the review of the head");
        // Back as it was: the next look tries again.
        let _ = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(team_id))
            .key("run_id", attr_s(run_id))
            .update_expression("SET #s = :was, status_run_id = :sri")
            .condition_expression("#s = :aw")
            .expression_attribute_names("#s", "status")
            .expression_attribute_values(":was", attr_s(&status))
            .expression_attribute_values(":sri", common::run_ending::restored_sri(&status, run_id))
            .expression_attribute_values(":aw", attr_s(AWAITING_CI))
            .send()
            .await;
        return false;
    }
    super::add_progress_note(
        state,
        team_id,
        run_id,
        &format!("{why}: CoderHelm's review reads the head again with what the round found."),
    )
    .await;
    info!(run_id, why, "The run goes back to its review of the head");
    true
}

/// Whether a run in `status` may be sent back to its review: finished,
/// waiting on a person, or still working; never one a person ended.
pub(crate) fn may_review_again(status: &str) -> bool {
    use common::run_status::{COMPLETED, IN_FLIGHT, NEEDS_INPUT, SUCCESS};
    [COMPLETED, SUCCESS, NEEDS_INPUT].contains(&status) || IN_FLIGHT.contains(&status)
}

/// On the run: the head a review-fix round was queued for after the run
/// finished.
pub(crate) const OWN_FIX_HEAD: &str = "own_fix_head";
/// On the run: its rounds on its own review's findings stopped and a
/// person has them; nothing queues another.
pub(crate) const OWN_REVIEW_HANDED: &str = "own_review_handed";

/// The run ends on its own limit: its review still asks for `own`, every
/// approach was taken, and none of it is a person's. Never "completed" and
/// never deferred: an internal alert for CoderHelm's maintainers, and the
/// supervisor's ending (`wait_for_review`), whose completion guard stops
/// the run naming what its review still asks for (`Stop::ReviewOpen`).
#[allow(clippy::too_many_arguments)]
async fn end_on_own_limit(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    own: &[String],
    pr_url: &str,
    pr_number: u64,
    branch: &str,
    usage: &TokenUsage,
    duration: u64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    super::own_problems::alert_own_limit(state, &msg.team_id, run_id, own).await;
    let reason = format!(
        "CoderHelm's review still asks for changes its own rounds couldn't make:\n{}",
        own.join("\n")
    );
    wait_for_review(
        state, msg, run_id, &reason, pr_url, pr_number, branch, usage, duration,
    )
    .await
}

fn n_of(item: &std::collections::HashMap<String, AttributeValue>, k: &str) -> u64 {
    item.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0)
}

/// A finished run's PR is held on its own review's findings (`items`, on
/// `head`): the run's own plan first (a repository it still owes is built),
/// then one review-fix round for them while the run has rounds left, once
/// per head, under the same budgets as the run's own rounds. Says whether
/// one is on its way; never promises a round nothing queued. What
/// CoderHelm's own rounds can't finish is its own limit ([`OwnRound::Own`]):
/// alerted, never deferred and never a person's to-do. Only a typed
/// person-only reason defers ([`OwnRound::Defer`]).
pub(crate) async fn queue_own_review_round(
    state: &WorkerState,
    github: &GitHubClient,
    team_id: &str,
    run_id: &str,
    head: &str,
    items: &[String],
) -> OwnRound {
    // Every way out that isn't a round: CoderHelm's own limit, never
    // deferred and never held for a person. Its maintainers are alerted.
    let note = |why: String| async move {
        let lines: Vec<String> = items.iter().map(|i| format!("{i}: {why}")).collect();
        super::own_problems::alert_own_limit(state, team_id, run_id, &lines).await;
        OwnRound::Own(lines)
    };
    if run_id.is_empty() || items.is_empty() {
        return OwnRound::Later("no run or nothing listed".into());
    }
    // The run's own plan comes first: a finding its remaining tasks would
    // satisfy is never deferred and never a person's. While the plan owes a
    // repository CoderHelm can write to, the run builds it; the review reads
    // the linked pull requests after.
    match super::plan_continue::continue_if_owed(
        state,
        team_id,
        run_id,
        "its own review asks for changes the rest of the plan makes",
    )
    .await
    {
        super::plan_continue::Owed::Building => return OwnRound::Fixing,
        super::plan_continue::Owed::Nothing => {}
    }
    let item = match state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .consistent_read(true)
        .send()
        .await
    {
        Ok(o) => o.item.unwrap_or_default(),
        Err(e) => {
            warn!(run_id, error = %e, "Could not read the run to fix its own review's findings");
            return OwnRound::Later("the run couldn't be read".into());
        }
    };
    let status = item
        .get("status")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    let queued_here = item.get(OWN_FIX_HEAD).and_then(|v| v.as_s().ok()) == Some(&head.to_string());
    // The round queued for this head hasn't finished: the run is working it.
    if queued_here && common::run_status::IN_FLIGHT.contains(&status.as_str()) {
        return OwnRound::Fixing;
    }
    let cycles = load_cycle_from_checkpoint(state, team_id, run_id).await;
    let mut budget = own_round_budget(&item, cycles);
    budget.open_now = Some(items.len());
    // Each finding on its own record (`own_review_ledger`): another round
    // while a finding has an approach left, deferred only with a person-gate
    // reason or settled by the ticket, never ended by a count of rounds.
    let mut ledger = super::own_review_ledger::of_item(&item);
    // The last round's account no review has read (it answered with proof,
    // ran a check, or was cut short, and pushed nothing): the review of this
    // same head reads it first. A finding answered with proof closes there.
    if ledger.round_unread() {
        // The run is working (its own loop reviews the head when it is
        // done): nothing is sent from here.
        if common::run_status::IN_FLIGHT.contains(&status.as_str()) {
            return OwnRound::Later("the run is still working".into());
        }
        let installation_id = item
            .get("installation_id")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<u64>().ok())
            .unwrap_or_else(|| github.installation_id());
        return if review_head_again(
            state,
            team_id,
            run_id,
            installation_id,
            "The last fix round on CoderHelm's review findings pushed nothing new",
        )
        .await
        {
            OwnRound::Fixing
        } else {
            OwnRound::Later("the review of the head couldn't be queued now".into())
        };
    }
    let ticket_text = super::own_review_ledger::ticket_text(state, team_id, &item).await;
    ledger.observe(items, &ticket_text);
    let spent = super::run_ceiling::load(state, team_id, run_id)
        .await
        .map(|t| t.spend_usd)
        .unwrap_or(0.0);
    stop_rounds_at_budget(state, team_id, run_id, &mut ledger, items, spent).await;
    let plan = ledger.decide(items, spent, super::run_ceiling::MAX_RUN_SPEND_USD);
    let (focus, approach, unscoped) = match plan {
        super::own_review_ledger::Plan::Round {
            focus,
            approach,
            unscoped,
            ..
        } => (focus, approach, unscoped),
        super::own_review_ledger::Plan::Settle {
            deferred,
            by_ticket,
            noted,
            kept,
        } => {
            super::own_review_ledger::save(state, team_id, run_id, &ledger).await;
            return match super::own_review_ledger::typed_settle(
                &ledger, &deferred, &by_ticket, &noted, &kept,
            ) {
                Ok(lines) => OwnRound::Defer(Deferred(lines)),
                Err(own) => {
                    super::own_problems::alert_own_limit(state, team_id, run_id, &own).await;
                    OwnRound::Own(own)
                }
            };
        }
        super::own_review_ledger::Plan::Unfixed { why } => {
            super::own_review_ledger::save(state, team_id, run_id, &ledger).await;
            return note(why).await;
        }
        super::own_review_ledger::Plan::Ready => {
            return OwnRound::Later("nothing the review raised is open".into());
        }
    };
    if let Err(why) = super::own_review::round_left(
        &super::own_review::RoundBudget {
            // The ledger bounds the rounds, finding by finding, and the
            // review of the head reads every round before the next one
            // (`round_unread` above): a round on the same head after a
            // proof-only answer is the ledger's call, not a once-per-head
            // rule.
            rounds: 0,
            pushes: 0,
            cycles: 0,
            handed: false,
            queued_head: String::new(),
            ..budget.clone()
        },
        head,
        super::MAX_AUTO_FIX_PUSHES,
        MAX_CI_FIX_CYCLES,
    ) {
        // The run guard stopped the run: CoderHelm's limit, listed as its
        // note. Anything else (the head not read, the run still working)
        // passes by itself.
        if budget.guard_open {
            return note(why).await;
        }
        return OwnRound::Later(why);
    }
    let Some((ticket, branch)) = super::recheck::message_of(&item) else {
        return note("the run's record lacks what a fix round needs".into()).await;
    };
    if state.config.ci_fix_queue_url.is_empty() {
        return note("no queue to run a fix round on".into()).await;
    }
    // Claim it: the run is working again, on this head, with one more round
    // taken. The same conditions as `round_left`, so two deciders can't both
    // queue it.
    let now = chrono::Utc::now().to_rfc3339();
    let claim = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :aw, status_run_id = :sri, current_pass = :aw, #fh = :h, \
             own_review_rounds = if_not_exists(own_review_rounds, :zero) + :one, updated_at = :t \
             REMOVE waiting_on, wait_reminded_at",
        )
        .condition_expression(
            "#s = :was AND attribute_not_exists(guard_open) AND attribute_not_exists(#hd) \
             AND (attribute_not_exists(own_review_rounds) OR own_review_rounds < :maxr) \
             AND (attribute_not_exists(auto_fix_pushes) OR auto_fix_pushes < :maxp)",
        )
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#fh", OWN_FIX_HEAD)
        .expression_attribute_names("#hd", OWN_REVIEW_HANDED)
        .expression_attribute_values(":aw", attr_s(common::run_status::AWAITING_CI))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::AwaitingCi, run_id).sri_attr(),
        )
        .expression_attribute_values(":was", attr_s(&status))
        .expression_attribute_values(":h", attr_s(head))
        .expression_attribute_values(":zero", attr_n(0))
        .expression_attribute_values(":one", attr_n(1))
        // `round_left` decided by the supervisor's rule; the claim keeps the
        // ceilings (twice each cap) so two deciders can't overshoot them.
        .expression_attribute_values(":maxr", attr_n(super::own_review_ledger::MAX_ROUNDS))
        .expression_attribute_values(
            ":maxp",
            attr_n(
                super::supervisor::ceiling(super::MAX_AUTO_FIX_PUSHES)
                    + super::own_review_ledger::MAX_ROUNDS,
            ),
        )
        .expression_attribute_values(":t", attr_s(&now))
        .send()
        .await;
    if let Err(e) = claim {
        if !format!("{e:?}").contains("ConditionalCheckFailed") {
            warn!(run_id, error = %e, "Could not claim a fix round for the own review's findings");
            return OwnRound::Later("the fix round couldn't be claimed now".into());
        }
        // Its rounds ended (`own_review_handed`) or reached the ceiling:
        // CoderHelm's limit, its note. Otherwise another decision changed
        // the run first, and the next look sees what it did.
        if item.contains_key(OWN_REVIEW_HANDED)
            || n_of(&item, "own_review_rounds") >= u64::from(super::own_review_ledger::MAX_ROUNDS)
        {
            return note(
                "CoderHelm's fix rounds on its own review's findings reached their ceiling".into(),
            )
            .await;
        }
        return OwnRound::Later("another decision changed the run first".into());
    }
    let give_back = |why: String| async move {
        let _ = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(team_id))
            .key("run_id", attr_s(run_id))
            .update_expression(
                "SET #s = :was, status_run_id = :sri, own_review_rounds = own_review_rounds - :one \
                 REMOVE #fh",
            )
            .condition_expression("#s = :aw AND #fh = :h")
            .expression_attribute_names("#s", "status")
            .expression_attribute_names("#fh", OWN_FIX_HEAD)
            .expression_attribute_values(":was", attr_s(&status))
            .expression_attribute_values(":sri", common::run_ending::restored_sri(&status, run_id))
            .expression_attribute_values(":aw", attr_s(common::run_status::AWAITING_CI))
            .expression_attribute_values(":h", attr_s(head))
            .expression_attribute_values(":one", attr_n(1))
            .send()
            .await;
        warn!(run_id, why = %why, "The fix round for the own review's findings couldn't be queued");
        OwnRound::Later(why)
    };
    if !super::claim_auto_fix_slot_upto(
        state,
        team_id,
        run_id,
        super::supervisor::ceiling(super::MAX_AUTO_FIX_PUSHES)
            + super::own_review_ledger::MAX_ROUNDS,
    )
    .await
    {
        let _ = give_back("the run's automatic fix budget is spent".into()).await;
        return note("the run's automatic fix budget is spent".into()).await;
    }
    let base_sha =
        super::round::branch_head(github, &ticket.repo_owner, &ticket.repo_name, &branch).await;
    let progress = own_review_progress(&item);
    let mut feedback = super::own_review::fix_feedback(
        &focus,
        "The findings are listed under \"Open review findings\" at the top of the pull \
         request's description; CoderHelm's review comments on the pull request say more.",
        &progress.notes,
    );
    feedback.push_str(&super::own_review_ledger::instruction(&approach, &focus));
    feedback.push_str(&super::own_review_ledger::round_rules(&ticket_text));
    let round = run_round::Round::start(
        run_round::Kind::ReviewFix,
        (cycles + 1).min(u32::MAX as usize) as u32,
        &base_sha,
        &feedback,
        !unscoped,
        chrono::Utc::now(),
    )
    .parked(false);
    ledger.start_round(&focus);
    super::own_review_ledger::save(state, team_id, run_id, &ledger).await;
    super::round::record(state, team_id, run_id, &round).await;
    let body = serde_json::json!({
        "type": "resume",
        "team_id": team_id,
        "run_id": run_id,
        "installation_id": ticket.installation_id,
    });
    let sent = state
        .sqs
        .send_message()
        .queue_url(&state.config.ci_fix_queue_url)
        .message_body(body.to_string())
        .delay_seconds(5)
        .send()
        .await;
    if let Err(e) = sent {
        super::round::clear(state, team_id, run_id).await;
        return give_back(format!("the round couldn't be queued ({e})")).await;
    }
    super::add_progress_note(
        state,
        team_id,
        run_id,
        &format!(
            "{}: a review fix round takes {} (round {}).",
            super::own_review::fixing_why(items.len()),
            if focus.len() == items.len() {
                "them".to_string()
            } else {
                format!("this one first: {}", focus.join("; "))
            },
            budget.rounds + 1,
        ),
    )
    .await;
    info!(
        run_id,
        head,
        open = items.len(),
        "Queued a fix round for the own review's findings on a finished run"
    );
    OwnRound::Fixing
}

/// The run's rounds on its own review's findings ended (by the
/// supervisor's rule, `own_review::next`, or the fix budget): what is open
/// is deferred with the reason, moved from "Open review findings" (which
/// holds the draft) to "Deferred" on the pull request
/// (`own_review::defer_findings`). The ready decision then holds the draft
/// only while required checks are red, and the run finishes through the
/// supervisor's ending (`wait_on_person`: completed with what is deferred,
/// or failed with what fails while its checks are red). It waits on a
/// person only for a need on the human-only list.
#[allow(clippy::too_many_arguments)]
async fn finish_on_own_findings(
    state: &WorkerState,
    msg: &TicketMessage,
    github: &GitHubClient,
    run_id: &str,
    open: &[String],
    why: &str,
    pr_url: &str,
    pr_number: u64,
    branch: &str,
    usage: &TokenUsage,
    duration: u64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    warn!(
        run_id,
        pr_number,
        open = open.len(),
        "Own review rounds ended — the findings left are deferred and the run finishes"
    );
    // The run's rounds on them are over: the ready decision never queues
    // another one.
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #hd = :t")
        .expression_attribute_names("#hd", OWN_REVIEW_HANDED)
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not record that the own review's rounds ended");
    }
    let reason = super::own_review::finish_reason(open, why);
    match github
        .get_pull_request(&msg.repo_owner, &msg.repo_name, pr_number)
        .await
    {
        Ok(p) => {
            let body = p["body"].as_str().unwrap_or("");
            let now = super::own_review::defer_findings(body, open, why);
            if now != body {
                if let Err(e) = crate::passes::description::save(
                    github,
                    &msg.repo_owner,
                    &msg.repo_name,
                    pr_number,
                    &now,
                )
                .await
                {
                    warn!(run_id, error = %e, "Could not list the deferred findings on the pull request");
                }
            }
        }
        Err(e) => {
            warn!(run_id, error = %e, "Could not read the pull request to defer the findings")
        }
    }
    super::add_progress_note(state, &msg.team_id, run_id, &reason).await;
    // The one ready decision: with the findings deferred, only red
    // required checks hold the draft.
    mark_pr_ready(
        state,
        &msg.team_id,
        github,
        &msg.repo_owner,
        &msg.repo_name,
        pr_number,
    )
    .await;
    wait_for_review(
        state, msg, run_id, &reason, pr_url, pr_number, branch, usage, duration,
    )
    .await
}

/// The checks a CI failure's events name (their workflows), in order.
fn failing_workflows(events: &[RunEvent]) -> Vec<String> {
    events
        .iter()
        .filter(|e| e.event_type == "ci_failed")
        .filter_map(|e| e.payload["workflow_name"].as_str().map(str::to_string))
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// What the fix attempts said, as far as the record bears it out: a line
/// that calls the failure the base branch's, flaky or not this change's
/// with no comparison on this head that shows it, or that says the failure
/// couldn't be confirmed while its report was read (`excerpt`), is
/// replaced (`common::ci_repro::hold_blame`, `hold_unread`).
pub(crate) fn held_tried(
    tried: &[String],
    records: &[common::ci_repro::Record],
    head: &str,
    excerpt: &str,
) -> Vec<String> {
    let read = Some(excerpt).filter(|e| !e.trim().is_empty());
    tried
        .iter()
        .map(|t| {
            let (t, _) = common::ci_repro::hold_blame(t, records, head);
            let t = common::ci_repro::hold_unread(&t, read).0;
            // An unreadable job log is never the reason given.
            common::push_gate::hold_no_logs(&t, "").0
        })
        .collect()
}

/// The run's standing for a failure shown to be outside its change
/// (`common::ci_unrelated`), when it has one.
pub(crate) async fn load_unrelated(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Option<common::ci_unrelated::Standing> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#f")
        .expression_attribute_names("#f", common::ci_unrelated::FIELD)
        .consistent_read(true)
        .send()
        .await
        .ok()?
        .item?
        .get(common::ci_unrelated::FIELD)
        .and_then(|v| v.as_s().ok())
        .and_then(|s| common::ci_unrelated::from_json(s))
}

async fn save_unrelated(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    s: &common::ci_unrelated::Standing,
) {
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #f = :v")
        .expression_attribute_names("#f", common::ci_unrelated::FIELD)
        .expression_attribute_values(":v", attr_s(&common::ci_unrelated::to_json(s)))
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not keep the failure's standing on the run");
    }
}

/// Whether a CI fix round that changed no code showed the failure isn't
/// this change's (`common::ci_unrelated::classify`). A check that never runs
/// on the base branch gets its base from the failing tests' own runs there
/// first (`ci_repro::from_test_history`).
#[allow(clippy::too_many_arguments)]
async fn unrelated_standing(
    state: &WorkerState,
    ticket_msg: &TicketMessage,
    github: &GitHubClient,
    run_id: &str,
    (head, branch): (&str, &str),
    checks: &[String],
    report_tests: &[String],
    account: &str,
) -> Option<common::ci_unrelated::Standing> {
    if head.is_empty() || !common::ci_unrelated::claims_not_ours(account) {
        return None;
    }
    let mut tests = report_tests.to_vec();
    for t in common::ci_unrelated::tests_named(account) {
        if !tests.contains(&t) {
            tests.push(t);
        }
    }
    if let Some(check) = checks.first() {
        super::ci_repro::from_test_history(state, ticket_msg, run_id, head, check, &tests).await;
    }
    let records = super::ci_repro::load(state, &ticket_msg.team_id, run_id).await;
    let changed = github
        .compare_changed_files(
            &ticket_msg.repo_owner,
            &ticket_msg.repo_name,
            &ticket_msg.base_branch,
            branch,
        )
        .await
        .unwrap_or_default();
    common::ci_unrelated::classify(account, &records, head, checks, report_tests, &changed)
}

/// A failure the CI fix round showed isn't this change's: its failed jobs
/// run again once (a flake or a data race passes), and the run waits for
/// CI on them. When GitHub won't run them again, it is classified now
/// ([`finish_unrelated`]). Never a failed run, never another fix round.
#[allow(clippy::too_many_arguments)]
async fn rerun_unrelated(
    state: &WorkerState,
    msg: &ResumeMessage,
    ticket_msg: &TicketMessage,
    github: &GitHubClient,
    pr: &PrRef<'_>,
    usage: &TokenUsage,
    duration: u64,
    events: &[RunEvent],
    failed_runs: &[u64],
    mut s: common::ci_unrelated::Standing,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut started = false;
    if super::outside_exec::actions_write_allowed(github.installation_id()) {
        for id in failed_runs {
            match github.rerun_failed_jobs(pr.owner, pr.repo, *id).await {
                Ok(()) => started = true,
                Err(e) => {
                    warn!(run_id = msg.run_id, workflow_run_id = id, error = %e, "Could not re-run the failed jobs");
                    if super::outside_exec::refused_actions_write(
                        github.installation_id(),
                        &e.to_string(),
                    ) {
                        break;
                    }
                }
            }
        }
    }
    if !started && !super::outside_exec::actions_write_allowed(github.installation_id()) {
        // One status for the missing permission, never one per run id.
        super::outside_exec::actions_write_missing(state, &msg.team_id, &msg.run_id).await;
    }
    if !started {
        s.rerun = common::ci_unrelated::Rerun::CouldNot;
        return finish_unrelated(
            state,
            ticket_msg,
            &msg.run_id,
            github,
            pr,
            usage,
            duration,
            events,
            s,
        )
        .await;
    }
    s.rerun = common::ci_unrelated::Rerun::Started;
    s.at = chrono::Utc::now().to_rfc3339();
    save_unrelated(state, &msg.team_id, &msg.run_id, &s).await;
    super::record_ci_outcome(
        state,
        &msg.team_id,
        &msg.run_id,
        super::CiOutcome::Rerun(s.head.clone()),
    )
    .await;
    super::add_progress_note(
        state,
        &msg.team_id,
        &msg.run_id,
        &common::ci_unrelated::rerun_note(&s),
    )
    .await;
    mark_events_processed(state, &msg.run_id, events).await;
    if set_run_awaiting_ci(
        state,
        ticket_msg,
        &msg.run_id,
        pr.url,
        pr.number,
        pr.branch,
        usage,
        duration,
    )
    .await?
    {
        send_delayed_resume(state, msg, 120).await;
    }
    Ok(())
}

/// The change's outside steps, as the content-gap reading needs them
/// (`common::content_gap::Step`): a step is blocked when it is a person's,
/// or when its last try said CoderHelm lacks the access.
pub(crate) fn content_steps(
    d: &super::fix_location::FixDecision,
) -> Vec<common::content_gap::Step> {
    let Some(c) = d.outside_change.as_ref() else {
        return Vec::new();
    };
    c.steps
        .iter()
        .filter(|s| s.doer() != super::outside_work::Doer::ThisPr)
        .map(|s| {
            let r = s.result.to_lowercase();
            common::content_gap::Step {
                text: format!("{} {} {}", s.step, s.how, s.migration),
                writes_content: s.step_kind().writes(),
                done: s.done,
                blocked: s.doer() == super::outside_work::Doer::Person
                    || (!s.done
                        && (r.starts_with("not done")
                            || r.contains("no staging cms write connection")
                            || r.contains("grant:"))),
            }
        })
        .collect()
}

/// Reads a red check for a content gap against the run's own outside
/// steps, read fresh (an outside step's last try may be newer than the
/// record this invocation loaded).
async fn content_verdict(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    failure: &str,
    test_failed: bool,
) -> common::content_gap::Verdict {
    let steps = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("fix_decision")
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| super::outside_exec::decision_of(&i))
        .map(|d| content_steps(&d))
        .unwrap_or_default();
    common::content_gap::classify(failure, test_failed, &steps)
}

/// [`common::content_gap::after_round`] for a round that changed no code,
/// against the run's own outside steps read fresh.
async fn content_after_round(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    account: &str,
    failure: &str,
    test_failed: bool,
) -> common::content_gap::Verdict {
    let steps = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("fix_decision")
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| super::outside_exec::decision_of(&i))
        .map(|d| content_steps(&d))
        .unwrap_or_default();
    common::content_gap::after_round(account, failure, false, test_failed, &steps)
}

/// A failing test waits only on the change's own content step that
/// CoderHelm can't run: no fix round is spent on it. The pull request says
/// what to run before merge, the run's note says it, the pull request goes
/// ready by the one ready decision, and the run is completed
/// (`ci_end` = `awaits_content`), never failed.
#[allow(clippy::too_many_arguments)]
async fn finish_awaits_content(
    state: &WorkerState,
    ticket_msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    pr: &PrRef<'_>,
    usage: &TokenUsage,
    duration: u64,
    events: &[RunEvent],
    (gap, step, check, head): (&common::content_gap::Gap, &str, &str, &str),
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if super::pr_care::let_go(state, run_id, super::pr_care::End::red(&[], "")).await {
        mark_events_processed(state, run_id, events).await;
        return Ok(());
    }
    let team_id = &ticket_msg.team_id;
    super::record_ci_outcome(
        state,
        team_id,
        run_id,
        super::CiOutcome::HandedOff(super::GaveUp::AwaitsContent),
    )
    .await;
    record_ci_cause(state, team_id, run_id, &gap.line).await;
    mark_events_processed(state, run_id, events).await;
    let section =
        common::ci_lines::failing_section(head, &common::content_gap::section(gap, step, check));
    match github.get_pull_request(pr.owner, pr.repo, pr.number).await {
        Ok(p) => {
            let body = with_ci_failing(p["body"].as_str().unwrap_or(""), &section);
            if let Err(e) =
                crate::passes::description::save(github, pr.owner, pr.repo, pr.number, &body).await
            {
                warn!(run_id, error = %e, "Could not write the content step on the pull request");
            }
        }
        Err(e) => {
            warn!(run_id, error = %e, "Could not read the pull request to name the content step")
        }
    }
    let note = common::content_gap::run_note(gap, step, check);
    super::add_progress_note(state, team_id, run_id, &note).await;
    if !head.is_empty() {
        super::pr_watch::mark_ci_head(state, team_id, run_id, head).await;
    }
    mark_pr_ready(state, team_id, github, pr.owner, pr.repo, pr.number).await;
    info!(
        run_id,
        check, "Red only on a content step before merge: no fix round, the run completed"
    );
    complete_run_with_status(
        state,
        ticket_msg,
        run_id,
        common::run_status::COMPLETED,
        pr.url,
        pr.number,
        pr.branch,
        usage,
        duration,
    )
    .await
}

/// The ticket's readings of red checks (`common::red_reach::Reading`), so
/// every run on it reads the same failure the same way.
async fn load_reach_readings(
    state: &WorkerState,
    team_id: &str,
    ticket_id: &str,
) -> Vec<common::red_reach::Reading> {
    if ticket_id.trim().is_empty() {
        return Vec::new();
    }
    state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&common::red_reach::sk(ticket_id)))
        .projection_expression("#f")
        .expression_attribute_names("#f", common::red_reach::FIELD)
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| {
            i.get(common::red_reach::FIELD)
                .and_then(|v| v.as_s().ok())
                .map(|s| common::red_reach::readings_from_json(s))
        })
        .unwrap_or_default()
}

async fn save_reach_reading(
    state: &WorkerState,
    team_id: &str,
    ticket_id: &str,
    reading: common::red_reach::Reading,
) {
    if ticket_id.trim().is_empty() {
        return;
    }
    let all = load_reach_readings(state, team_id, ticket_id).await;
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&common::red_reach::sk(ticket_id)))
        .update_expression("SET #f = :v")
        .expression_attribute_names("#f", common::red_reach::FIELD)
        .expression_attribute_values(":v", attr_s(&common::red_reach::with_reading(all, reading)))
        .send()
        .await
    {
        warn!(ticket_id, error = %e, "Could not keep the red check's reading on the ticket");
    }
}

/// A red check whose fix lives outside the repository, or needs a GitHub
/// permission the app lacks (`common::red_reach`): no further fix round.
/// The reading is kept on the ticket (unless it came from there:
/// `earlier`), the pull request says once what is needed and where, it
/// goes ready by the one ready decision, and the run is completed
/// (`ci_end` = `needs_outside` or `needs_permission`), never failed.
#[allow(clippy::too_many_arguments)]
async fn finish_reach(
    state: &WorkerState,
    ticket_msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    pr: &PrRef<'_>,
    (usage, duration): (&TokenUsage, u64),
    events: &[RunEvent],
    (reach, red, head, earlier): (
        &common::red_reach::Reach,
        &common::red_reach::Red<'_>,
        &str,
        bool,
    ),
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if super::pr_care::let_go(state, run_id, super::pr_care::End::red(&[], "")).await {
        mark_events_processed(state, run_id, events).await;
        return Ok(());
    }
    use common::red_reach::Reach;
    let team_id = &ticket_msg.team_id;
    let why = match reach {
        Reach::Permission { grant, .. } => {
            // One status for the missing permission, however many runs
            // meet it.
            if grant.trim().to_ascii_lowercase().starts_with("actions") {
                super::outside_exec::actions_write_missing(state, team_id, run_id).await;
            }
            super::GaveUp::NeedsPermission
        }
        _ => super::GaveUp::NeedsOutside,
    };
    if !earlier {
        let at = chrono::Utc::now().to_rfc3339();
        if let Some(r) = common::red_reach::Reading::of(red, reach, run_id, &at) {
            save_reach_reading(state, team_id, &ticket_msg.ticket_id, r).await;
        }
    }
    super::outside_wait::keep(state, team_id, run_id, reach, (red.check, red.error, head)).await;
    super::record_ci_outcome(state, team_id, run_id, super::CiOutcome::HandedOff(why)).await;
    let note = common::red_reach::run_note(reach, red.check, earlier);
    record_ci_cause(state, team_id, run_id, &note).await;
    mark_events_processed(state, run_id, events).await;
    if let Some(inner) = common::red_reach::section(reach, red.check) {
        let section = common::ci_lines::failing_section(head, &inner);
        match github.get_pull_request(pr.owner, pr.repo, pr.number).await {
            Ok(p) => {
                let body = with_ci_failing(p["body"].as_str().unwrap_or(""), &section);
                if let Err(e) =
                    crate::passes::description::save(github, pr.owner, pr.repo, pr.number, &body)
                        .await
                {
                    warn!(run_id, error = %e, "Could not write what the red check needs on the pull request");
                }
            }
            Err(e) => {
                warn!(run_id, error = %e, "Could not read the pull request to name what the red check needs")
            }
        }
    }
    super::add_progress_note(state, team_id, run_id, &note).await;
    if !head.is_empty() {
        super::pr_watch::mark_ci_head(state, team_id, run_id, head).await;
    }
    mark_pr_ready(state, team_id, github, pr.owner, pr.repo, pr.number).await;
    info!(
        run_id,
        check = red.check,
        ending = why.as_str(),
        earlier,
        "Red only on what this branch can't change: no further fix round, the run completed"
    );
    complete_run_with_status(
        state,
        ticket_msg,
        run_id,
        common::run_status::COMPLETED,
        pr.url,
        pr.number,
        pr.branch,
        usage,
        duration,
    )
    .await
}

/// Keeps what a CI fix round concluded, for the next round that meets the
/// same failure (`common::content_gap::repeat_brief`).
async fn save_fix_account(state: &WorkerState, team_id: &str, run_id: &str, account: &str) {
    let account = common::truncate_str(account.trim(), 1500);
    if account.is_empty() {
        return;
    }
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET last_fix_account = :a")
        .expression_attribute_values(":a", attr_s(account))
        .send()
        .await;
}

/// The failure stays red after its one re-run (or none could start): it is
/// the run's own CI outcome (`ci_end` = `unrelated_test`), named with its
/// proof on the pull request and the run, the failing test is handed to
/// its own fix, the pull request goes ready by the one ready decision, and
/// the run is completed.
#[allow(clippy::too_many_arguments)]
async fn finish_unrelated(
    state: &WorkerState,
    ticket_msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    pr: &PrRef<'_>,
    usage: &TokenUsage,
    duration: u64,
    events: &[RunEvent],
    mut s: common::ci_unrelated::Standing,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if super::pr_care::let_go(state, run_id, super::pr_care::End::red(&[], "")).await {
        mark_events_processed(state, run_id, events).await;
        return Ok(());
    }
    let team_id = &ticket_msg.team_id;
    if s.fix.is_empty() {
        if let Some(test) = s.tests.first().cloned() {
            s.fix = super::e2e::fix_unrelated_test(
                state,
                ticket_msg,
                pr.number,
                &test,
                &s.proof.join("\n"),
            )
            .await;
        }
    }
    save_unrelated(state, team_id, run_id, &s).await;
    super::record_ci_outcome(
        state,
        team_id,
        run_id,
        super::CiOutcome::HandedOff(super::GaveUp::UnrelatedTest),
    )
    .await;
    mark_events_processed(state, run_id, events).await;
    let section = common::ci_lines::failing_section(&s.head, &common::ci_unrelated::section(&s));
    match github.get_pull_request(pr.owner, pr.repo, pr.number).await {
        Ok(p) => {
            let body = with_ci_failing(p["body"].as_str().unwrap_or(""), &section);
            if let Err(e) =
                crate::passes::description::save(github, pr.owner, pr.repo, pr.number, &body).await
            {
                warn!(run_id, error = %e, "Could not write the failure outside the change on the pull request");
            }
        }
        Err(e) => warn!(run_id, error = %e, "Could not read the pull request to name the failure"),
    }
    let note = common::ci_unrelated::run_note(&s);
    super::add_progress_note(state, team_id, run_id, &note).await;
    super::pr_watch::mark_ci_head(state, team_id, run_id, &s.head).await;
    mark_pr_ready(state, team_id, github, pr.owner, pr.repo, pr.number).await;
    info!(run_id, checks = ?s.checks, tests = ?s.tests, "A failure outside the change, red after its re-run: classified, the run completed");
    complete_run_with_status(
        state,
        ticket_msg,
        run_id,
        common::run_status::COMPLETED,
        pr.url,
        pr.number,
        pr.branch,
        usage,
        duration,
    )
    .await
}

/// The one way a run stops fixing a red CI: the pull request says what
/// fails (the check, the error, what was tried, what is needed), stays a
/// draft through the one ready decision (`ready::decide` holds on a failing
/// check), and the run waits on a person (`needs_input`, notified like every
/// run that needs attention). Never "completed", never marked ready.
#[allow(clippy::too_many_arguments)]
async fn hand_off_red_ci(
    state: &WorkerState,
    msg: &ResumeMessage,
    ticket_msg: &TicketMessage,
    github: &GitHubClient,
    pr: &PrRef<'_>,
    usage: &TokenUsage,
    duration: u64,
    events: &[RunEvent],
    why: super::GaveUp,
    excerpt: &str,
    tried: &[String],
    needed: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let end = super::pr_care::End::red(tried, needed);
    if super::pr_care::let_go(state, &msg.run_id, end).await {
        mark_events_processed(state, &msg.run_id, events).await;
        return Ok(());
    }
    // A dependency fix run's newest set of bumps comes out first, deferred
    // with why, and CI decides again. Nothing else ever comes out: a ticket
    // run's branch keeps its work, and the pull request says exactly what
    // fails (`wait_on_person`), never as a wait.
    // A mode CoderHelm's own commits dropped is its own cause: put back,
    // and CI decides again; never a person's to look at.
    if let Some(done) =
        mode_cause(state, msg, ticket_msg, github, pr, usage, duration, events).await
    {
        return done;
    }
    if let Some(note) = take_out_failing_bumps(state, msg, ticket_msg, github, pr, excerpt).await {
        mark_events_processed(state, &msg.run_id, events).await;
        super::add_progress_note(state, &msg.team_id, &msg.run_id, &note).await;
        if set_run_awaiting_ci(
            state,
            ticket_msg,
            &msg.run_id,
            pr.url,
            pr.number,
            pr.branch,
            usage,
            duration,
        )
        .await?
        {
            info!(
                run_id = msg.run_id,
                "Reverted what broke the checks; waiting for CI on the result"
            );
        }
        return Ok(());
    }
    super::record_ci_outcome(
        state,
        &msg.team_id,
        &msg.run_id,
        super::CiOutcome::HandedOff(why),
    )
    .await;
    // A loop that ends on its own count, a dead end or its own fault is
    // CoderHelm's own problem, typed and alerted: never a person's to-do.
    // The run stops here, so the page never says it "is taking another
    // route": the maintainers' alert and the counts only. The one note a
    // person reads is the reason below.
    if let Some(p) = why.own_problem(needed) {
        super::own_problems::alert_quietly(state, &msg.team_id, &msg.run_id, &p).await;
    }
    mark_events_processed(state, &msg.run_id, events).await;
    let checks = failing_workflows(events);
    if red_ci_ending(&ticket_msg.ticket_id) == RedCiEnding::NoteAndReady {
        return finish_security_red(
            state,
            ticket_msg,
            &msg.run_id,
            github,
            pr,
            usage,
            duration,
            &checks,
            excerpt,
            tried,
        )
        .await;
    }
    // The base branch is read again now, at the ending, not only when the
    // round started: a base that turned red on these checks since then
    // makes them the base's, and the run finishes with its own work done.
    let red = red_ci_now(
        state,
        &msg.team_id,
        &msg.run_id,
        github,
        (pr.owner, pr.repo, pr.branch),
        &checks,
        excerpt,
    )
    .await;
    if red.all_on_base() {
        return finish_red_on_base(
            state,
            ticket_msg,
            &msg.run_id,
            github,
            pr,
            &red,
            usage,
            duration,
        )
        .await;
    }
    // What the fix rounds said goes on the pull request only as far as the
    // record bears it out (`common::ci_repro`).
    let head = super::round::branch_head(github, pr.owner, pr.repo, pr.branch).await;
    let records = super::ci_repro::load(state, &msg.team_id, &msg.run_id).await;
    let tried = held_tried(tried, &records, &head, excerpt);
    let section = ci_failing_section(&head, &checks, excerpt, &tried, needed);
    match github.get_pull_request(pr.owner, pr.repo, pr.number).await {
        Ok(p) => {
            let body = with_ci_failing(p["body"].as_str().unwrap_or(""), &section);
            if let Err(e) =
                crate::passes::description::save(github, pr.owner, pr.repo, pr.number, &body).await
            {
                warn!(run_id = msg.run_id, error = %e, "Could not write what fails on the pull request");
            }
        }
        Err(e) => {
            warn!(run_id = msg.run_id, error = %e, "Could not read the pull request to say what fails")
        }
    }
    let tally = ci_tally(state, &msg.team_id, &msg.run_id).await;
    let reason = ci_failing_reason(&checks, excerpt, tally);
    super::add_progress_note(state, &msg.team_id, &msg.run_id, &reason).await;
    // The one ready decision: a failing check is its note, named.
    mark_pr_ready(state, &msg.team_id, github, pr.owner, pr.repo, pr.number).await;
    wait_for_review(
        state,
        ticket_msg,
        &msg.run_id,
        &reason,
        pr.url,
        pr.number,
        pr.branch,
        usage,
        duration,
    )
    .await
}

/// The CI fix rounds outside the run's own CI loop (the CI-only rounds on a
/// finished run's pull request) ended by the supervisor's rule with checks
/// still red: the supervisor's ending, as [`hand_off_red_ci`] has it. A
/// dependency run's newest set of bumps comes out first
/// ([`take_out_failing_bumps`]), deferred and named on the pull request,
/// and the run waits for CI on the result. Otherwise the run ends failed, with
/// the failing checks, the error and what was tried on the pull request
/// and as the run's cause (`supervisor::end_of_rounds`); the ready decision
/// lists them as CoderHelm's note. Never a wait on a person.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn end_red_ci_rounds(
    state: &WorkerState,
    ticket_msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    (branch, number, url): (&str, u64, &str),
    usage: &TokenUsage,
    duration: u64,
    checks: &[String],
    excerpt: &str,
    tried: &[String],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    end_red_ci_rounds_as(
        state,
        ticket_msg,
        run_id,
        github,
        (branch, number, url),
        usage,
        duration,
        (checks, excerpt),
        tried,
        super::GaveUp::NoProgress,
        "Nothing on this branch can come out to make these checks pass, so the run ended \
         failed with this cause.",
    )
    .await
}

/// [`end_red_ci_rounds`], ended for `why`, with what is `needed` on the pull
/// request.
#[allow(clippy::too_many_arguments)]
async fn end_red_ci_rounds_as(
    state: &WorkerState,
    ticket_msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    (branch, number, url): (&str, u64, &str),
    usage: &TokenUsage,
    duration: u64,
    (checks, excerpt): (&[String], &str),
    tried: &[String],
    why: super::GaveUp,
    needed: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let msg = ResumeMessage {
        team_id: ticket_msg.team_id.clone(),
        run_id: run_id.to_string(),
        installation_id: ticket_msg.installation_id,
        ..Default::default()
    };
    let pr = PrRef {
        owner: &ticket_msg.repo_owner,
        repo: &ticket_msg.repo_name,
        branch,
        number,
        url,
    };
    if let Some(note) = take_out_failing_bumps(state, &msg, ticket_msg, github, &pr, excerpt).await
    {
        super::add_progress_note(state, &msg.team_id, run_id, &note).await;
        set_run_awaiting_ci(
            state, ticket_msg, run_id, url, number, branch, usage, duration,
        )
        .await?;
        return Ok(());
    }
    super::record_ci_outcome(
        state,
        &msg.team_id,
        run_id,
        super::CiOutcome::HandedOff(why),
    )
    .await;
    if red_ci_ending(&ticket_msg.ticket_id) == RedCiEnding::NoteAndReady {
        return finish_security_red(
            state, ticket_msg, run_id, github, &pr, usage, duration, checks, excerpt, tried,
        )
        .await;
    }
    let failing = if checks.is_empty() {
        vec!["the repository's CI".to_string()]
    } else {
        checks.to_vec()
    };
    let ending = super::supervisor::end_of_rounds(&[], &tried.join("; "), &failing);
    let head = super::round::branch_head(github, pr.owner, pr.repo, branch).await;
    let records = super::ci_repro::load(state, &msg.team_id, run_id).await;
    let held = held_tried(tried, &records, &head, excerpt);
    let section = ci_failing_section(&head, checks, excerpt, &held, needed);
    match github.get_pull_request(pr.owner, pr.repo, number).await {
        Ok(p) => {
            let body = with_ci_failing(p["body"].as_str().unwrap_or(""), &section);
            if let Err(e) =
                crate::passes::description::save(github, pr.owner, pr.repo, number, &body).await
            {
                warn!(run_id, error = %e, "Could not write what fails on the pull request");
            }
        }
        Err(e) => warn!(run_id, error = %e, "Could not read the pull request to say what fails"),
    }
    // The one ready decision: a failing check is its note, named.
    mark_pr_ready(state, &msg.team_id, github, pr.owner, pr.repo, number).await;
    if ending != super::supervisor::Ending::Failed {
        error!(
            run_id,
            ?ending,
            "Red checks after the rounds must end the run failed"
        );
    }
    stop_red(
        state,
        ticket_msg,
        run_id,
        github,
        &pr,
        (checks, excerpt, tried),
        if why == super::GaveUp::Held {
            "The fix is kept for CoderHelm's next round on this pull request"
        } else {
            "Nothing on this branch can come out to make these checks pass"
        },
        usage,
        duration,
    )
    .await
}

/// The red checks as they stand at a run's ending: the head's failing checks
/// (`fallback` when the head's can't be read) and, read now, those of them
/// the base branch has red too. An end-to-end check red on the base names a
/// check, not a test, so it is never called the base's here (as at the
/// round's start: `ci_repro` compares those test by test).
pub(crate) fn red_of(
    head: &str,
    head_failing: &std::collections::BTreeSet<String>,
    base: &str,
    base_failing: &std::collections::BTreeSet<String>,
    fallback: &[String],
    excerpt: &str,
) -> common::run_ending::RedCi {
    let checks: Vec<String> = if head_failing.is_empty() {
        fallback.to_vec()
    } else {
        head_failing.iter().cloned().collect()
    };
    let set: std::collections::BTreeSet<String> = checks.iter().cloned().collect();
    let (_, on_base) = split_base_failures(&set, base_failing);
    common::run_ending::RedCi {
        checks,
        head: head.to_string(),
        base: base.to_string(),
        base_red: on_base
            .into_iter()
            .filter(|c| !super::e2e_reads::is_e2e_name(c))
            .collect(),
        excerpt: excerpt.trim().to_string(),
    }
}

/// [`red_of`] from GitHub, now: the head of `branch` and the run's base
/// branch, both read at the ending.
pub(crate) async fn red_ci_now(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    github: &GitHubClient,
    (owner, repo, branch): (&str, &str, &str),
    fallback: &[String],
    excerpt: &str,
) -> common::run_ending::RedCi {
    let head = super::round::branch_head(github, owner, repo, branch).await;
    let at = if head.is_empty() {
        branch
    } else {
        head.as_str()
    };
    let head_failing = match github.list_ci_for_ref(owner, repo, at).await {
        Ok(c) => failing_check_names(&c),
        Err(e) => {
            warn!(run_id, error = %e, "Could not read the head's checks at the ending");
            Default::default()
        }
    };
    let mut base = run_text(state, team_id, run_id, "base_branch").await;
    if base.trim().is_empty() {
        base = "main".to_string();
    }
    let base_failing = match github.list_ci_for_ref(owner, repo, &base).await {
        Ok(b) => failing_check_names(&b),
        Err(e) => {
            warn!(run_id, error = %e, "Could not read the base branch's checks at the ending");
            Default::default()
        }
    };
    let fallback: Vec<String> = if fallback.is_empty() {
        vec!["the pull request's checks".to_string()]
    } else {
        fallback.to_vec()
    };
    red_of(at, &head_failing, &base, &base_failing, &fallback, excerpt)
}

/// Every failing check fails on the base branch too, read at the ending:
/// red before this change. The run finishes with its own work done
/// (`ci_end` = `red_on_base`), the pull request goes ready by the one ready
/// decision, and those checks are the base's to fix.
#[allow(clippy::too_many_arguments)]
async fn finish_red_on_base(
    state: &WorkerState,
    ticket_msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    pr: &PrRef<'_>,
    red: &common::run_ending::RedCi,
    usage: &TokenUsage,
    duration: u64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if super::pr_care::let_go(state, run_id, super::pr_care::End::Done).await {
        return Ok(());
    }
    let team_id = &ticket_msg.team_id;
    super::record_ci_outcome(
        state,
        team_id,
        run_id,
        super::CiOutcome::RedOnBase(red.base_red.clone()),
    )
    .await;
    super::record_ci_outcome(
        state,
        team_id,
        run_id,
        super::CiOutcome::HandedOff(super::GaveUp::RedOnBase),
    )
    .await;
    info!(run_id, checks = ?red.checks, base = %red.base, "Read again at the ending, every failing check is red on the base too: finishing");
    super::add_progress_note(
        state,
        team_id,
        run_id,
        &format!(
            "Read again at the ending, every failing check ({}) also fails on {}, so this pull request didn't cause them. CoderHelm finished the run with this change's own work done; those checks are the base branch's to fix.",
            red.checks.join(", "),
            red.base
        ),
    )
    .await;
    mark_pr_ready(state, team_id, github, pr.owner, pr.repo, pr.number).await;
    end_run(
        state,
        ticket_msg,
        run_id,
        common::run_status::COMPLETED,
        None,
        (pr.url, pr.number, pr.branch),
        usage,
        duration,
        None,
        None,
    )
    .await
}

/// The run's own checks stay red at its ending: the base is read again
/// ([`red_ci_now`]); red on the base too, the run finishes
/// ([`finish_red_on_base`]); else it stops with the typed reason, the
/// checks and head named, and what was tried (`common::run_ending::Stop::RedCi`).
/// Never handed to the error classifier.
#[allow(clippy::too_many_arguments)]
async fn stop_red(
    state: &WorkerState,
    ticket_msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    pr: &PrRef<'_>,
    (checks, excerpt, tried): (&[String], &str, &[String]),
    context: &str,
    usage: &TokenUsage,
    duration: u64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if super::pr_care::let_go(state, run_id, super::pr_care::End::red(tried, context)).await {
        return Ok(());
    }
    let red = red_ci_now(
        state,
        &ticket_msg.team_id,
        run_id,
        github,
        (pr.owner, pr.repo, pr.branch),
        checks,
        excerpt,
    )
    .await;
    if red.all_on_base() {
        return finish_red_on_base(state, ticket_msg, run_id, github, pr, &red, usage, duration)
            .await;
    }
    let tally = ci_tally(state, &ticket_msg.team_id, run_id).await;
    let rounds =
        common::ci_unrelated::rounds_said(tally.rounds, tally.pushed, &tally.held, tally.short);
    let context = context.trim().trim_end_matches('.');
    let reason = [red.reason(), rounds, context.to_string()]
        .into_iter()
        .filter(|p| !p.trim().is_empty())
        .collect::<Vec<_>>()
        .join(". ");
    let reason = if tally.held.is_empty() {
        format!(
            "{reason}. Every fix and revert CoderHelm tried is on pull request #{}.",
            pr.number
        )
    } else {
        format!("{reason}.")
    };
    warn!(run_id, reason = %reason, "CI stays red at the ending: the run stops with the checks named");
    super::stop_run(
        state,
        ticket_msg,
        run_id,
        &reason,
        common::run_ending::Stopped {
            reason: common::run_ending::Stop::RedCi(red),
            tried: common::run_ending::Tried {
                retries: 0,
                rounds: tally.rounds,
                pushed: tally.pushed,
                held: !tally.held.is_empty(),
                steps: tried.to_vec(),
            },
        },
        usage,
        duration,
    )
    .await;
    Ok(())
}

/// How a run ends when its checks stay red and nothing more can come out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RedCiEnding {
    /// A security fix: every set of bumps that could come out did (each
    /// deferred with the check that failed and why); what is left is
    /// CoderHelm's note on a pull request that goes ready, the run is
    /// completed, and nothing merges while CI fails. Never a person's
    /// to-do: a security fix once stayed a draft "for a person" with
    /// "Fix the failing checks on this branch".
    NoteAndReady,
    /// Any other run: the run ends failed with exactly what fails.
    Failed,
}

/// [`RedCiEnding`] for the run's ticket.
pub(crate) fn red_ci_ending(ticket_id: &str) -> RedCiEnding {
    if common::security_fixes::is_ticket(ticket_id) {
        RedCiEnding::NoteAndReady
    } else {
        RedCiEnding::Failed
    }
}

/// What the pull request says when a security fix's CI stays red after
/// every set of bumps that could come out did.
pub(crate) const SECURITY_RED_NEEDED: &str = "CoderHelm took out every set of bumps that could \
     come out, each listed under \"Deferred\" with the check that failed; what is left is \
     listed here as its note. The pull request is ready for review and isn't merged while these \
     checks fail; CoderHelm's CI fix rounds take it again when the checks or the base branch \
     change.";

/// The [`RedCiEnding::NoteAndReady`] ending: the failing checks named on
/// the pull request as CoderHelm's note, the pull request marked ready by
/// the one ready decision (a failing check is a note there, never a
/// person's hold), and the run completed.
#[allow(clippy::too_many_arguments)]
async fn finish_security_red(
    state: &WorkerState,
    ticket_msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    pr: &PrRef<'_>,
    usage: &TokenUsage,
    duration: u64,
    checks: &[String],
    excerpt: &str,
    tried: &[String],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let head = super::round::branch_head(github, pr.owner, pr.repo, pr.branch).await;
    let section = ci_failing_section(&head, checks, excerpt, tried, SECURITY_RED_NEEDED);
    match github.get_pull_request(pr.owner, pr.repo, pr.number).await {
        Ok(p) => {
            let body = with_ci_failing(p["body"].as_str().unwrap_or(""), &section);
            if let Err(e) =
                crate::passes::description::save(github, pr.owner, pr.repo, pr.number, &body).await
            {
                warn!(run_id, error = %e, "Could not write what fails on the pull request");
            }
        }
        Err(e) => warn!(run_id, error = %e, "Could not read the pull request to say what fails"),
    }
    let reason = format!(
        "{}{}",
        super::ready::NOTE_PREFIX,
        ci_failing_reason(
            checks,
            excerpt,
            ci_tally(state, &ticket_msg.team_id, run_id).await
        )
    );
    super::add_progress_note(state, &ticket_msg.team_id, run_id, &reason).await;
    mark_pr_ready(
        state,
        &ticket_msg.team_id,
        github,
        pr.owner,
        pr.repo,
        pr.number,
    )
    .await;
    warn!(run_id, reason = %reason, "A security fix's CI stays red after every set that could come out: ready with CoderHelm's note");
    end_run(
        state,
        ticket_msg,
        run_id,
        common::run_status::COMPLETED,
        None,
        (pr.url, pr.number, pr.branch),
        usage,
        duration,
        None,
        None,
    )
    .await
}

/// What comes out of a pull request whose checks stay red after the fix
/// attempts: only a dependency fix run's newest set of verified bumps
/// ([`revert_dep_commit`]), deferred with the check that failed; a set of
/// bumps is the run's own scope to narrow. Never a rollback of the code: a
/// ticket run's branch is never put back to an older green head or stripped
/// of a planned task to turn CI green. Two pull requests had seven and one
/// of their files put back that way, each with tests left behind that
/// expected the reverted code. Their rounds stop instead, naming the
/// failing test and its error (`common::push_gate::FixLedger`). Returns the
/// note to record, or `None` when nothing comes out.
async fn take_out_failing_bumps(
    state: &WorkerState,
    msg: &ResumeMessage,
    ticket_msg: &TicketMessage,
    github: &GitHubClient,
    pr: &PrRef<'_>,
    excerpt: &str,
) -> Option<String> {
    revert_dep_commit(state, msg, ticket_msg, github, pr, excerpt).await
}

/// What fails, for a deferral's reason: the cause the fix round recorded
/// (`ci_cause`), else the failing checks' own line.
async fn recorded_failure(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    excerpt: &str,
) -> String {
    let cause = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("ci_cause")
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| i.get("ci_cause").and_then(|v| v.as_s().ok()).cloned())
        .unwrap_or_default();
    if cause.trim().is_empty() {
        excerpt.trim().to_string()
    } else {
        cause
    }
}

/// The revert for a dependency fix run whose pull request's CI stays red:
/// the branch goes back to the files it had before the run's newest commit
/// of verified bumps, those bumps are deferred with what CI printed, and
/// the commits before it stay (`DepRun::take_out_last_commit`). The
/// findings follow the run's state, and the pull request names each bump
/// under "Deferred".
/// `None` when the run isn't one, or one commit or none is left.
async fn revert_dep_commit(
    state: &WorkerState,
    msg: &ResumeMessage,
    ticket_msg: &TicketMessage,
    github: &GitHubClient,
    pr: &PrRef<'_>,
    excerpt: &str,
) -> Option<String> {
    if !common::security_fixes::is_ticket(&ticket_msg.ticket_id) {
        return None;
    }
    let mut run = super::dep_fix::load(state, ticket_msg, &msg.run_id).await?;
    let failure = recorded_failure(state, &msg.team_id, &msg.run_id, excerpt).await;
    let out = run.take_out_last_commit(&common::dep_fix::ci_deferral_reason(&failure))?;
    let changed = github
        .compare_changed_files(pr.owner, pr.repo, &out.restore_to, pr.branch)
        .await
        .ok()?;
    let mut files = Vec::new();
    for path in &changed {
        let was = github
            .read_file_if_exists(pr.owner, pr.repo, path, &out.restore_to)
            .await
            .ok()?;
        files.push((path.clone(), was));
    }
    let note = dep_revert_note(&out.lines, run.commits.len());
    apply_revert(state, msg, github, pr, files, &note, None).await?;
    super::dep_fix::save(state, ticket_msg, &msg.run_id, &run).await;
    super::dep_fix::settle(state, ticket_msg, &run).await;
    // The head lost a set of bumps: the table and the headline say what it
    // resolves now.
    super::description::dependency_sections(
        state,
        github,
        &msg.team_id,
        pr.owner,
        pr.repo,
        pr.number,
        &ticket_msg.ticket_id,
    )
    .await;
    Some(note)
}

/// The same revert for a check CoderHelm ran itself in its sandbox before
/// the run finished (`settle`): the newest verified set of bumps comes out
/// with `why`, the sets before it stay, and the pull request names each
/// bump under "Deferred". `None` when the run isn't a dependency fix, or
/// one set or none is left.
pub(crate) async fn take_out_dep_set(
    state: &WorkerState,
    ticket_msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    branch: &str,
    pr_number: u64,
    why: &str,
) -> Option<String> {
    if !common::security_fixes::is_ticket(&ticket_msg.ticket_id) {
        return None;
    }
    let mut run = super::dep_fix::load(state, ticket_msg, run_id).await?;
    let out = run.take_out_last_commit(why)?;
    let (owner, repo) = (&ticket_msg.repo_owner, &ticket_msg.repo_name);
    let changed = github
        .compare_changed_files(owner, repo, &out.restore_to, branch)
        .await
        .ok()?;
    let mut files = Vec::new();
    for path in &changed {
        let was = github
            .read_file_if_exists(owner, repo, path, &out.restore_to)
            .await
            .ok()?;
        files.push((path.clone(), was));
    }
    let note = settle_revert_note(&out.lines, run.commits.len());
    let msg = ResumeMessage {
        team_id: ticket_msg.team_id.clone(),
        run_id: run_id.to_string(),
        installation_id: ticket_msg.installation_id,
        ..Default::default()
    };
    let pr = PrRef {
        owner,
        repo,
        branch,
        number: pr_number,
        url: "",
    };
    apply_revert(state, &msg, github, &pr, files, &note, None).await?;
    super::dep_fix::save(state, ticket_msg, run_id, &run).await;
    super::dep_fix::settle(state, ticket_msg, &run).await;
    Some(note)
}

/// The pull request's "Deferred" line for a set of bumps a sandbox check
/// took out.
pub(crate) fn settle_revert_note(lines: &[String], commits_left: usize) -> String {
    format!(
        "The repository's checks failed in CoderHelm's sandbox with the newest verified set \
         applied: took out that set of {} bump{} and kept the {} set{} before it. {}. The checks \
         run again on what is left.",
        lines.len(),
        if lines.len() == 1 { "" } else { "s" },
        commits_left,
        if commits_left == 1 { "" } else { "s" },
        lines.join("; ")
    )
}

/// The pull request's "Deferred" line for a commit of bumps CI took out.
pub(crate) fn dep_revert_note(lines: &[String], commits_left: usize) -> String {
    format!(
        "CI stayed red after the fix attempts: took out the newest verified set of {} bump{} and \
         kept the {} set{} before it. {}. CI decides again.",
        lines.len(),
        if lines.len() == 1 { "" } else { "s" },
        commits_left,
        if commits_left == 1 { "" } else { "s" },
        lines.join("; ")
    )
}

/// Writes a revert as one commit and names it under "Deferred" on the pull
/// request. `None` when there is nothing to write or GitHub refused it.
/// `mark`: the ref the files went back to and the files, kept on the line
/// so the description drops it once that work is back
/// (`common::ci_lines::reconcile`).
async fn apply_revert(
    state: &WorkerState,
    msg: &ResumeMessage,
    github: &GitHubClient,
    pr: &PrRef<'_>,
    files: Vec<(String, Option<String>)>,
    note: &str,
    mark: Option<(&str, &[String])>,
) -> Option<()> {
    use crate::clients::github::FileOp;
    if files.is_empty() {
        return None;
    }
    let ops: Vec<FileOp> = files
        .into_iter()
        .map(|(path, was)| match was {
            Some(content) => FileOp::Write { path, content },
            None => FileOp::Delete { path },
        })
        .collect();
    if let Err(e) = github
        .batch_write(
            pr.owner,
            pr.repo,
            pr.branch,
            "Take out the newest set of dependency bumps; CI failed with it, and it is deferred on the pull request",
            &ops,
        )
        .await
    {
        warn!(run_id = msg.run_id, error = %e, "Could not revert what broke the checks");
        return None;
    }
    add_run_number(state, &msg.team_id, &msg.run_id, "sup_reverts").await;
    if let Ok(p) = github.get_pull_request(pr.owner, pr.repo, pr.number).await {
        let body = p["body"].as_str().unwrap_or("");
        let line = match mark {
            Some((to, paths)) => common::ci_lines::revert_line(note, to, paths),
            None => format!("- {note}"),
        };
        let now = if body.contains("## Deferred") {
            format!("{}\n{line}", body.trim_end())
        } else {
            format!("{}\n\n## Deferred\n{line}", body.trim_end())
        };
        let _ = crate::passes::description::save(github, pr.owner, pr.repo, pr.number, &now).await;
    }
    Some(())
}

/// A number kept on the run record (0 when absent).
async fn run_number(state: &WorkerState, team_id: &str, run_id: &str, field: &str) -> u32 {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#f")
        .expression_attribute_names("#f", field)
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| {
            i.get(field)
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse().ok())
        })
        .unwrap_or(0)
}

/// Adds one to a number kept on the run record.
async fn add_run_number(state: &WorkerState, team_id: &str, run_id: &str, field: &str) {
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("ADD #f :one")
        .expression_attribute_names("#f", field)
        .expression_attribute_values(":one", attr_n(1))
        .send()
        .await;
}

/// The run stops with its work on its pull request and something open on
/// it: it waits on a person (`needs_input`), named as the pull request's
/// review with `reason` as what is open (never a wait for nothing).
#[allow(clippy::too_many_arguments)]
async fn wait_for_review(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    reason: &str,
    pr_url: &str,
    pr_number: u64,
    branch: &str,
    usage: &TokenUsage,
    duration: u64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if super::pr_care::let_go(state, run_id, super::pr_care::End::Stopped(reason)).await {
        return Ok(());
    }
    // Handing the run to a person is the stop judge's call: a named blocker
    // for the person, or the draft carries the assumption it went on.
    let mut judge_usage = TokenUsage::default();
    let judged = super::stop_judge::decide_for_team(
        state,
        &mut judge_usage,
        &msg.team_id,
        &super::stop_judge::run_subject(run_id),
        "",
        super::stop_judge::handoff_picture(msg, "fix_rounds", reason, &[]),
    )
    .await;
    wait_on_person(
        state, msg, run_id, reason, pr_url, pr_number, branch, usage, duration, &judged,
    )
    .await
}

/// The run waits on its pull request's review, with the judge's blocker or
/// assumption beside what is open.
#[allow(clippy::too_many_arguments)]
async fn wait_on_person(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    reason: &str,
    pr_url: &str,
    pr_number: u64,
    branch: &str,
    usage: &TokenUsage,
    duration: u64,
    judged: &super::stop_judge::Judged,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if super::pr_care::let_go(state, run_id, super::pr_care::End::Stopped(reason)).await {
        return Ok(());
    }
    // The supervisor's rule: only a need on the human-only list waits on a
    // person. Everything else the run finishes: its pull request carries
    // what is left, named, and the run is completed (its own review's
    // leftovers are held by `own_review_completion` first); or, when
    // its own checks are still red after every fix and revert
    // (`hand_off_red_ci`), it failed with exactly what fails.
    let red = red_ci_blocks_completion(state, &msg.team_id, run_id).await;
    let ending = super::supervisor::end(&super::supervisor::EndFacts {
        blocker: super::supervisor::hand_back_for(judged, reason),
        ci_failing: red.iter().cloned().collect(),
        has_work: pr_number > 0,
        ladder_spent: true,
        ..Default::default()
    });
    let super::supervisor::Ending::HandBack(hand_back) = ending else {
        if let Some(red) = red {
            // A typed stop with the checks named and the base read again at
            // the ending (`stop_red`), never prose for the error classifier.
            let why = red_ending_text(reason, &red, pr_number);
            let github = GitHubClient::new(
                &state.secrets.github_app_id,
                &state.secrets.github_private_key,
                msg.installation_id,
                &state.http,
            )?;
            let pr = PrRef {
                owner: &msg.repo_owner,
                repo: &msg.repo_name,
                branch,
                number: pr_number,
                url: pr_url,
            };
            return stop_red(
                state,
                msg,
                run_id,
                &github,
                &pr,
                (&[], "", &[]),
                &why,
                usage,
                duration,
            )
            .await;
        }
        // The completion guard: never "completed" while the run's own
        // review asks for changes on the head. It goes on while it can; past
        // every approach it ends naming what its review still asks for.
        if pr_number > 0 {
            match Box::pin(own_review_completion(state, msg, run_id, pr_number, branch)).await {
                // Its review doesn't ask for changes on the head, and every
                // deferred finding has a typed person-only reason
                // (`own_review_completion`): the run completes.
                super::own_review_ledger::Completion::Complete => {}
                super::own_review_ledger::Completion::Continue(_) => return Ok(()),
                super::own_review_ledger::Completion::Hold(open) => {
                    let why = format!("{reason}\n{open}");
                    warn!(run_id, reason = %why, "Own review still asks for changes after every approach: the run is not completed");
                    super::stop_run(
                        state,
                        msg,
                        run_id,
                        &why,
                        common::run_ending::Stopped {
                            reason: common::run_ending::Stop::ReviewOpen { items: open },
                            tried: common::run_ending::Tried {
                                steps: vec![
                                    "every approach its own review ledger holds".to_string()
                                ],
                                ..Default::default()
                            },
                        },
                        usage,
                        duration,
                    )
                    .await;
                    return Ok(());
                }
            }
        }
        super::add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &format!(
                "Finished with what is left deferred and listed on pull request #{pr_number}: {}",
                common::truncate_str(reason, 400)
            ),
        )
        .await;
        return end_run(
            state,
            msg,
            run_id,
            common::run_status::COMPLETED,
            None,
            (pr_url, pr_number, branch),
            usage,
            duration,
            None,
            None,
        )
        .await;
    };
    let detail = match (judged.hold_words(), judged.assumption()) {
        (Some(h), _) => format!("{reason}\nBlocked on: {h}"),
        (None, Some(a)) => format!("{reason}\nAssumed: {a}"),
        _ => reason.to_string(),
    };
    let wait = super::stop_pr::review_wait(pr_number, pr_url, &detail);
    end_run(
        state,
        msg,
        run_id,
        common::run_status::NEEDS_INPUT,
        Some(&wait),
        (pr_url, pr_number, branch),
        usage,
        duration,
        Some(judged),
        Some(&hand_back),
    )
    .await
}

/// The outcome rule over the run's CI record: `Some(why)` when its last CI
/// result on the pull request is a failure that is this change's (not one the
/// base branch has too, not an unrelated test fixed elsewhere).
pub(crate) async fn red_ci_blocks_completion(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Option<String> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("ci_last, ci_end, ci_cause")
        .consistent_read(true)
        .send()
        .await
        .ok()?
        .item?;
    let read = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let facts = super::outcome::Facts {
        tasks_remaining: vec![],
        ci: ci_state_with_cause(&read("ci_last"), &read("ci_end"), &read("ci_cause")),
        review: super::outcome::Review::Missing,
        stop: None,
    };
    let o = super::outcome::decide(&facts);
    let broken = super::outcome::broken_rules(&facts, &o);
    if !broken.is_empty() {
        error!(run_id, broken = ?broken, "The run's outcome breaks a rule");
    }
    (o.status != super::outcome::RunStatus::Completed).then(|| o.reasons.join("; "))
}

/// The run's CI standing from its record: `ci_last` and why the fix loop
/// ended (`ci_end`).
pub(crate) fn ci_state_of_record(ci_last: &str, ci_end: &str) -> super::outcome::CiState {
    use super::outcome::CiState;
    match (ci_last, ci_end) {
        ("failed", end) if common::content_gap::allows_done(end) => CiState::RedOnBase,
        ("failed", _) => CiState::Failing("the pull request's checks".to_string()),
        _ => CiState::Green,
    }
}

/// [`ci_state_of_record`], with what fails named from the record's
/// `ci_cause` when the fix round kept one.
pub(crate) fn ci_state_with_cause(
    ci_last: &str,
    ci_end: &str,
    ci_cause: &str,
) -> super::outcome::CiState {
    use super::outcome::CiState;
    match ci_state_of_record(ci_last, ci_end) {
        CiState::Failing(_) if !ci_cause.trim().is_empty() => {
            CiState::Failing(ci_cause.trim().to_string())
        }
        other => other,
    }
}

/// A run about to be completed with its pull request's checks red goes back
/// to fixing them, once: a failing-CI event is recorded and the run waits
/// for CI like any other, so the CI fix round (its repairs by code, its
/// attempts, its reverts) takes it. Returns false when that was already
/// done for this run or its fix cycles are used; the supervisor's ending
/// then applies.
#[allow(clippy::too_many_arguments)]
async fn redrive_red_ci(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    pr_url: &str,
    pr_number: u64,
    branch: &str,
    usage: &TokenUsage,
    duration: u64,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    let redrives = run_number(state, &msg.team_id, run_id, "red_redrives").await;
    let cycle = load_cycle_from_checkpoint(state, &msg.team_id, run_id).await;
    if !may_redrive_red_ci(redrives, cycle) {
        return Ok(false);
    }
    add_run_number(state, &msg.team_id, run_id, "red_redrives").await;
    // The checks that are red now, by name, so the round reads them.
    let github = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    )
    .ok();
    record_synthetic_ci_failed(
        state,
        &msg.team_id,
        run_id,
        None,
        github
            .as_ref()
            .map(|g| (g, msg.repo_owner.as_str(), msg.repo_name.as_str(), branch)),
    )
    .await;
    if !set_run_awaiting_ci(
        state, msg, run_id, pr_url, pr_number, branch, usage, duration,
    )
    .await?
    {
        return Ok(true);
    }
    super::add_progress_note(
        state,
        &msg.team_id,
        run_id,
        "The pull request's checks are red, so the run isn't done: CoderHelm goes back to fixing them.",
    )
    .await;
    send_delayed_resume(
        state,
        &ResumeMessage {
            team_id: msg.team_id.clone(),
            run_id: run_id.to_string(),
            installation_id: msg.installation_id,
            ..Default::default()
        },
        30,
    )
    .await;
    Ok(true)
}

/// A run about to be completed whose pull request lists Open items written
/// on an earlier head goes back to its checks in a fresh step
/// (`settle::redrive_due`): the items are derived again from the head as it
/// is, what CoderHelm can run is run, and the run finishes from there.
/// Once per head and at most `settle::MAX_REDRIVES` times a run. False when
/// there is nothing stale, or the step couldn't be queued (the run then
/// finishes as it stands).
async fn redrive_stale_items(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    pr_number: u64,
    branch: &str,
) -> bool {
    let Ok(github) = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    ) else {
        return false;
    };
    let Ok(pr) = github
        .get_pull_request(&msg.repo_owner, &msg.repo_name, pr_number)
        .await
    else {
        return false;
    };
    let body = pr["body"].as_str().unwrap_or("");
    let head = pr["head"]["sha"].as_str().unwrap_or("");
    let redrives = run_number(state, &msg.team_id, run_id, "items_redrives").await;
    let last = run_text(state, &msg.team_id, run_id, "items_redrive_head").await;
    if !super::settle::redrive_due(body, head, redrives, &last) {
        return false;
    }
    add_run_number(state, &msg.team_id, run_id, "items_redrives").await;
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET items_redrive_head = :h")
        .expression_attribute_values(":h", attr_s(head))
        .send()
        .await;
    // The step after the run's last one, from its record (the message in
    // hand may be a resume's, which carries no step number).
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .consistent_read(true)
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .unwrap_or_default();
    let Some((ticket, _)) = super::recheck::message_of(&item) else {
        return false;
    };
    let why = "The pull request's open items were written before its last changes";
    match super::recheck_at_checks(
        state,
        &ticket,
        run_id,
        branch,
        super::recheck::carry_of(body).as_ref(),
        why,
    )
    .await
    {
        super::Handoff::Continued => {
            info!(run_id, pr_number, %head, "Open items are of an earlier head: deriving them again before the run finishes");
            true
        }
        super::Handoff::Stopped(reason) => {
            warn!(run_id, pr_number, reason = %reason, "Could not derive the open items again: the run finishes as it stands");
            false
        }
    }
}

/// A text kept on the run record (empty when absent).
async fn run_text(state: &WorkerState, team_id: &str, run_id: &str, field: &str) -> String {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#f")
        .expression_attribute_names("#f", field)
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| i.get(field).and_then(|v| v.as_s().ok()).cloned())
        .unwrap_or_default()
}

/// Whether a run with red checks goes back to its CI fix round instead of
/// ending: once per run, while fix cycles are left.
pub(crate) fn may_redrive_red_ci(redrives: u32, cycle: usize) -> bool {
    redrives < super::round::MAX_REDRIVES && cycle < MAX_CI_FIX_CYCLES
}

/// Ends the run as `status`. A wait on a person goes through
/// [`wait_for_review`], which names what it waits for.
#[allow(clippy::too_many_arguments)]
async fn complete_run_with_status(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    status: &str,
    pr_url: &str,
    pr_number: u64,
    branch: &str,
    usage: &TokenUsage,
    duration: u64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if super::pr_care::let_go(state, run_id, super::pr_care::End::Done).await {
        return Ok(());
    }
    debug_assert_ne!(status, "needs_input", "use wait_for_review");
    // A run never completes on a description built for another head: it is
    // rebuilt for the head first, and when that cannot be done this step
    // ends in an error and is tried again.
    if status == common::run_status::COMPLETED && pr_number > 0 {
        if let Ok(github) = GitHubClient::new(
            &state.secrets.github_app_id,
            &state.secrets.github_private_key,
            msg.installation_id,
            &state.http,
        ) {
            if let super::description::Reconciled::Failed(why) = super::description::reconcile(
                state,
                &github,
                &msg.team_id,
                &msg.repo_owner,
                &msg.repo_name,
                pr_number,
                &msg.ticket_id,
            )
            .await
            {
                return Err(format!(
                    "the pull request's description is not of its head and could not be rebuilt: {why}"
                )
                .into());
            }
        }
    }
    // Open items written on an earlier head are not this run's last word: a
    // later round may have settled one. The run goes back to its checks on
    // the head first, and finishes from there.
    if status == common::run_status::COMPLETED
        && pr_number > 0
        && redrive_stale_items(state, msg, run_id, pr_number, branch).await
    {
        return Ok(());
    }
    // The one outcome rule (`outcome::decide`): a run whose pull request's CI
    // is red, by its own record, is never completed. It waits on a person,
    // with why, on every path that would have said "completed".
    if status == common::run_status::COMPLETED && pr_number > 0 {
        if let Some(reason) = red_ci_blocks_completion(state, &msg.team_id, run_id).await {
            // Red checks are work left, not an ending: the CI fix round
            // takes them first.
            if redrive_red_ci(
                state, msg, run_id, pr_url, pr_number, branch, usage, duration,
            )
            .await?
            {
                return Ok(());
            }
            warn!(run_id, reason = %reason, "A run whose CI is red is never completed: the supervisor's ending applies");
            return wait_for_review(
                state, msg, run_id, &reason, pr_url, pr_number, branch, usage, duration,
            )
            .await;
        }
    }
    // Never completed while its own review asks for changes on the head:
    // the run goes on, or ends saying what is open (`wait_on_person`).
    if status == common::run_status::COMPLETED && pr_number > 0 {
        match Box::pin(own_review_completion(state, msg, run_id, pr_number, branch)).await {
            super::own_review_ledger::Completion::Complete => {}
            super::own_review_ledger::Completion::Continue(_) => return Ok(()),
            // CoderHelm's own limit: through the supervisor's ending, which
            // stops the run naming what its review asks (never a person's
            // wait without a human-only reason, never deferred).
            super::own_review_ledger::Completion::Hold(why) => {
                return wait_for_review(
                    state, msg, run_id, &why, pr_url, pr_number, branch, usage, duration,
                )
                .await;
            }
        }
    }
    if status == common::run_status::COMPLETED && pr_number > 0 {
        if let Ok(gh) = GitHubClient::new(
            &state.secrets.github_app_id,
            &state.secrets.github_private_key,
            msg.installation_id,
            &state.http,
        ) {
            super::skipped_checks::say_not_run(
                state,
                &gh,
                (&msg.team_id, run_id),
                (&msg.repo_owner, &msg.repo_name),
                pr_number,
            )
            .await;
        }
    }
    // Everything is built except planned work that needs a change still
    // open: the run waits for it, never complete and never failed.
    if status == common::run_status::COMPLETED
        && pr_number > 0
        && super::change_wait::hold_at_end(state, msg, run_id, pr_number, usage).await
    {
        return Ok(());
    }
    end_run(
        state,
        msg,
        run_id,
        status,
        None,
        (pr_url, pr_number, branch),
        usage,
        duration,
        None,
        None,
    )
    .await
}

/// The write that ends a run on its pull request ([`end_run`]): delivered
/// (`completed`, `merged`), or waiting on a person (`wait`). Built apart
/// from its send, so the request can be read as DynamoDB reads it.
///
/// The run's own condition (never over a run a person ended) is set before
/// the status write, which joins the plan gate to it. It was set after,
/// which replaced the gate and left the gate's name and value unused:
/// DynamoDB refused the whole write, and a fix round that had finished
/// read "didn't finish: the review fix round hit an error".
#[allow(clippy::too_many_arguments)]
pub(crate) fn ending_update(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    (team_id, run_id): (&str, &str),
    status: &str,
    wait: Option<(
        &super::stop_judge::Judged,
        &super::supervisor::HandBack,
        &WaitingOn,
    )>,
    (pr_url, pr_number, branch): (&str, u64, &str),
    delta: &crate::models::UsageDelta,
    duration: u64,
    now: &str,
) -> common::run_ending::StatusUpdate {
    let set_status = if wait.is_some() {
        "#s = :s, status_run_id = :sri, waiting_on = :wo"
    } else {
        "#s = :s, status_run_id = :sri"
    };
    let update = dynamo
        .update_item()
        .table_name(table)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(format!(
            "SET {set_status}, pr_url = :pr, pr_number = :pn, branch = :b, \
             tokens_in = if_not_exists(tokens_in, :uzero) + :ti, tokens_out = if_not_exists(tokens_out, :uzero) + :to, \
             cache_read_tokens = if_not_exists(cache_read_tokens, :uzero) + :crt, cache_write_tokens = if_not_exists(cache_write_tokens, :uzero) + :cwt, \
             cost_usd = if_not_exists(cost_usd, :uzero) + :c, duration_s = :d, updated_at = :t, current_pass = :cp \
             REMOVE error_message, #err",
        ))
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#err", "error")
        // A person ending the run is final: never written over.
        .condition_expression(common::run_status::not_ended("#s"))
        .ended_values();
    // Every ending through the one gate (`common::run_ending`): a wait on a
    // person with what they do, or the pull request it delivered.
    let update = match wait {
        // Only with the stop judge's decision in hand.
        Some((_judged, hb, w)) => update.needs_input(run_id, w, hb),
        None => update.run_status(
            ":s",
            &common::run_ending::gate(
                run_id,
                &common::run_ending::delivered(status, pr_number, pr_url),
            ),
        ),
    };
    update
        .expression_attribute_values(":pr", attr_s(pr_url))
        .expression_attribute_values(":pn", attr_n(pr_number))
        .expression_attribute_values(":b", attr_s(branch))
        .usage_values(delta)
        .expression_attribute_values(":d", attr_n(duration))
        .expression_attribute_values(":t", attr_s(now))
        .expression_attribute_values(":cp", attr_s("done"))
}

/// Adds what this invocation's model calls used to the run's record, in a
/// write of its own (see [`end_run`]; a ticket step that ends in a wait
/// writes them the same way). What was written is marked on `usage`, so a
/// later write adds only what is left.
pub(crate) async fn record_usage(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    usage: &TokenUsage,
) {
    let delta = usage.unrecorded();
    if delta.input_tokens == 0
        && delta.output_tokens == 0
        && delta.cache_read_tokens == 0
        && delta.cache_write_tokens == 0
        && delta.cost_usd <= 0.0
    {
        return;
    }
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET tokens_in = if_not_exists(tokens_in, :uzero) + :ti, tokens_out = if_not_exists(tokens_out, :uzero) + :to, \
             cache_read_tokens = if_not_exists(cache_read_tokens, :uzero) + :crt, cache_write_tokens = if_not_exists(cache_write_tokens, :uzero) + :cwt, \
             cost_usd = if_not_exists(cost_usd, :uzero) + :c",
        )
        .condition_expression("attribute_exists(run_id)")
        .usage_values(&delta)
        .send()
        .await;
    match res {
        Ok(_) => usage.mark_recorded(&delta),
        Err(e) => {
            warn!(run_id, error = %e, "Could not record the round's tokens before its ending")
        }
    }
}

/// Why the condition of a run's ending refused the write ([`end_refused`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EndRefused {
    /// A person cancelled or closed the run, or its pull request merged:
    /// that ending stands.
    EndedByPerson,
    /// The run's plan still has tasks in a repository it can write to
    /// (`run_ending::PLAN_GATE`): it isn't ended, and the owed step runs.
    PlanOwes,
    /// Neither, by the record.
    Unknown,
}

/// Which half of the ending's condition refused it, from the run's status
/// and what its plan owes, as the record has them now. The log once said
/// "Run is cancelled" for both.
pub(crate) fn end_refused(status: &str, plan_owed: u64) -> EndRefused {
    if common::run_status::ended_by_person(status) {
        EndRefused::EndedByPerson
    } else if plan_owed > 0 {
        EndRefused::PlanOwes
    } else if status == common::run_status::MERGED {
        EndRefused::EndedByPerson
    } else {
        EndRefused::Unknown
    }
}

/// The run's status and how many repositories its plan still owes.
async fn ending_record(state: &WorkerState, team_id: &str, run_id: &str) -> (String, u64) {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .consistent_read(true)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#s, #o")
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#o", common::plan_repos::OWED_FIELD)
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .unwrap_or_default();
    let status = item
        .get("status")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    let owed = item
        .get(common::plan_repos::OWED_FIELD)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    (status, owed)
}

#[allow(clippy::too_many_arguments)]
async fn end_run(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    status: &str,
    wait: Option<&WaitingOn>,
    (pr_url, pr_number, branch): (&str, u64, &str),
    usage: &TokenUsage,
    duration: u64,
    judged: Option<&super::stop_judge::Judged>,
    hand_back: Option<&super::supervisor::HandBack>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if super::pr_care::let_go(state, run_id, super::pr_care::End::Done).await {
        return Ok(());
    }
    let now = chrono::Utc::now().to_rfc3339();
    // The round's tokens first, in their own write: an ending that is
    // refused (a person ended the run meanwhile, its plan still owes a
    // repository) or fails never loses them. They rode on the ending's own
    // write, and went with it whenever it was refused.
    record_usage(state, &msg.team_id, run_id, usage).await;
    let delta = usage.unrecorded();
    // Waiting on a person is always for something named, only after the
    // stop judge decided it, and only for a reason on the human-only list.
    let wait = (status == common::run_status::NEEDS_INPUT)
        .then_some(judged.zip(hand_back))
        .flatten()
        .map(|(judged, hb)| {
            (
                judged,
                hb,
                wait.cloned()
                    .unwrap_or_else(|| super::stop_pr::review_wait(pr_number, pr_url, "")),
            )
        });
    debug_assert!(
        wait.is_some()
            || status == common::run_status::COMPLETED
            || status == common::run_status::MERGED,
        "end_run ends a run delivered on its pull request: {status}"
    );
    let res = ending_update(
        &state.dynamo,
        &state.config.runs_table_name,
        (&msg.team_id, run_id),
        status,
        wait.as_ref().map(|(judged, hb, w)| (*judged, *hb, w)),
        (pr_url, pr_number, branch),
        &delta,
        duration,
        &now,
    )
    .send()
    .await;
    match res {
        Ok(_) => {
            usage.mark_recorded(&delta);
            // The pull request as the run leaves it, its last round included.
            super::run_files::record_with_app(state, msg, run_id, branch).await;
            super::webhooks::emit_run(state, &msg.team_id, run_id, status).await
        }
        Err(e) if common::run_fail::is_condition_failed(&e) => {
            // Which half of the condition refused, from the record: a
            // person ended the run, or its plan still owes a repository
            // (the step that asked queues it, `plan_continue::after_step`).
            let (now_status, owed) = ending_record(state, &msg.team_id, run_id).await;
            match end_refused(&now_status, owed) {
                EndRefused::EndedByPerson => {
                    info!(run_id, status = %now_status, "A person ended the run: its ending is left as they set it")
                }
                EndRefused::PlanOwes => {
                    info!(run_id, owed, "The run's plan still owes a repository: it is not ended, and the owed step is queued")
                }
                EndRefused::Unknown => {
                    warn!(run_id, status = %now_status, "The run's ending was refused and its record doesn't say why")
                }
            }
            return Ok(());
        }
        Err(e) => return Err(e.into()),
    }

    // The team's counters already have these tokens: each model call is
    // counted as it happens (common::usage).
    info!(run_id, status, "Run completed");
    // One more finished run on the release this install runs (only the count:
    // the release evidence stable promotion waits for, common::release_use).
    if status == common::run_status::COMPLETED {
        common::release_use::record(
            &state.dynamo,
            &state.config.settings_table_name,
            common::release_use::Done::Run,
        )
        .await;
    }
    // The pull request's ready decision runs before this write: a hold it
    // recorded makes the finished run `needs_input`, never plain completed.
    if status == common::run_status::COMPLETED {
        super::ready::after_completion(state, &msg.team_id, run_id).await;
    }
    // CoderHelm's own pushes during the run weren't reviewed by the PR
    // reviewer (`review_scope::own_loop_holds_push`): a run that hands its
    // PR over asks for the review of its head now. A head the run's own ask
    // already reviewed costs nothing (its verdict stands).
    if status == common::run_status::COMPLETED {
        if let Some((owner, repo, number)) = common::pr_outcome::parse_pr_url(pr_url) {
            super::review_pr::review_on_handoff(
                state,
                &msg.team_id,
                msg.installation_id,
                (&owner, &repo, number),
                run_id,
            )
            .await;
        }
        // Where the pull request stands on its way to merge, written for
        // the run page now and not at the next sweep.
        super::pr_watch::after_completion(state, &msg.team_id, run_id).await;
    }
    Ok(())
}

/// A fix round GitHub refused for a while (its rate limit, a 5xx, no
/// answer) is sent again once GitHub's reset passes, in hops, without
/// spending a model retry or a CI poll (`common::github_wait`). False when
/// the error isn't GitHub's or every wait is taken.
async fn wait_for_github(
    state: &WorkerState,
    msg: &ResumeMessage,
    e: &(dyn std::error::Error + 'static),
) -> bool {
    let Some((cause, wait)) = crate::clients::github::outside_wait(e) else {
        return false;
    };
    send_github_wait(state, msg, cause, wait).await
}

/// Sends this resume on for GitHub's reset in `wait` seconds, in hops, and
/// says so on the run page. False when every wait is taken or the message
/// couldn't be sent.
async fn send_github_wait(
    state: &WorkerState,
    msg: &ResumeMessage,
    cause: common::github_wait::Cause,
    wait: u64,
) -> bool {
    if !super::round::may_wait_for_github(cause, msg.github_wait.waits) {
        return false;
    }
    let now = chrono::Utc::now().timestamp().max(0) as u64;
    let wait = common::github_wait::paced(cause, wait, msg.github_wait.waits);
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
    if !send_resume_message(state, &next, first).await {
        return false;
    }
    let text = common::github_wait::waiting_text(cause, until);
    warn!(run_id = %msg.run_id, until, "github_wait: the fix round waits for GitHub");
    super::note_github_wait(state, &msg.team_id, &msg.run_id, &text).await;
    true
}

/// A resume that ended on GitHub refusing for a while (its hourly limit, a
/// 5xx, no answer) waits for GitHub as the same run: the resume is sent for
/// the reset, the run goes back to waiting on it, and a round that was
/// being worked is parked as it stands (its attempt, its work branch).
/// Nothing is marked failed or unfinished, no finding is deferred, and no
/// attempt is spent. False when the error isn't GitHub's, or every wait is
/// taken (`common::github_wait::may_wait`): the caller's usual way follows.
pub(crate) async fn wait_out_github(
    state: &WorkerState,
    msg: &ResumeMessage,
    e: &(dyn std::error::Error + Send + Sync + 'static),
) -> bool {
    let Some(paused) = super::github_pause_of(e, msg.installation_id) else {
        return false;
    };
    let now = chrono::Utc::now().timestamp().max(0) as u64;
    let wait = paused.until.saturating_sub(now).max(1);
    if !send_github_wait(state, msg, paused.cause, wait).await {
        return false;
    }
    release_for_wait(state, &msg.team_id, &msg.run_id).await;
    true
}

/// Runs again the round GitHub's rate limit ended on a finished run (its
/// record says "didn't finish" for the limit), or one an older reader
/// stopped after a fixed count of steps (`round::runs_again`; on the first
/// sweep after a deploy, those rounds go on): the round is parked with
/// what it was asked, its work branch and where it started, the run goes
/// back to waiting on it, and a resume is sent, as pressing Resume does
/// (the gateway's `resume_round`), with nobody pressing it. A round with
/// nothing kept to run is read again from CI and the review on the head.
/// False when the run isn't in that state any more or nothing was sent.
pub(crate) async fn resume_limit_ended(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    installation_id: u64,
) -> bool {
    if state.config.ci_fix_queue_url.is_empty() {
        return false;
    }
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .consistent_read(true)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .unwrap_or_default();
    let status = item
        .get("status")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    let pr_number = item
        .get("pr_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    let Some(inc) = run_round::Incomplete::from_item(&item) else {
        return false;
    };
    // A person's comments are read again by the feedback round, which
    // waits out a limit by itself; a held round waits on its checks.
    if !run_round::may_resume(&status, pr_number, true)
        || inc.held
        || inc.kind == Some(run_round::Kind::Feedback)
        || !super::round::runs_again(&inc.reason)
    {
        return false;
    }
    let by_limit = super::round::ended_by_limit(&inc.reason);
    let now = chrono::Utc::now();
    let parked = Some(&inc)
        .filter(|i| !i.feedback.trim().is_empty())
        .and_then(|i| i.resume_round(now));
    let mut update = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .condition_expression("#s = :from")
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#inc", run_round::INCOMPLETE_FIELD)
        .expression_attribute_names("#round", run_round::FIELD)
        .expression_attribute_values(":from", attr_s(&status))
        .expression_attribute_values(":s", attr_s(common::run_status::AWAITING_CI))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::AwaitingCi, run_id).sri_attr(),
        )
        .expression_attribute_values(":t", attr_s(&now.to_rfc3339()));
    update = match &parked {
        Some(round) => update
            .update_expression(
                "SET #s = :s, status_run_id = :sri, current_pass = :s, updated_at = :t, \
                 #round = :r REMOVE #inc",
            )
            .expression_attribute_values(":r", round.to_attr()),
        None => update.update_expression(
            "SET #s = :s, status_run_id = :sri, current_pass = :s, updated_at = :t \
             REMOVE #inc, #round",
        ),
    };
    if update.send().await.is_err() {
        return false;
    }
    let msg = ResumeMessage {
        team_id: team_id.to_string(),
        run_id: run_id.to_string(),
        installation_id,
        ..Default::default()
    };
    let sent = send_resume_message(state, &msg, 0).await;
    info!(
        run_id,
        sent, "A round GitHub's limit ended is run again, now that the budget allows"
    );
    if sent {
        super::add_progress_note(
            state,
            team_id,
            run_id,
            if by_limit {
                "GitHub's hourly limit ended the last fix round; the limit has reset, so CoderHelm \
                 is running that round again from the work it kept."
            } else {
                "The last fix round stopped after a fixed count of steps, not at a dead end; \
                 CoderHelm is running it again from the work it kept, and it now goes on while \
                 its steps save work."
            },
        )
        .await;
    }
    sent
}

/// The run a resume claimed goes back to `awaiting_ci` for the resume that
/// follows the wait, and its round, if one was being worked, is parked
/// without a new attempt.
async fn release_for_wait(state: &WorkerState, team_id: &str, run_id: &str) {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .consistent_read(true)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .unwrap_or_default();
    if let Some(round) =
        run_round::Round::from_item(&item).filter(|r| r.state == run_round::State::Running)
    {
        super::round::record(state, team_id, run_id, &round.parked(false)).await;
    }
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :aw, status_run_id = :sri, current_pass = :aw, updated_at = :t \
             REMOVE error_message, #err",
        )
        .condition_expression("#s = :running")
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#err", "error")
        .expression_attribute_values(":aw", attr_s(common::run_status::AWAITING_CI))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::AwaitingCi, run_id).sri_attr(),
        )
        .expression_attribute_values(":running", attr_s(common::run_status::RUNNING))
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
    if let Err(e) = res {
        if !common::run_fail::is_condition_failed(&e) {
            warn!(run_id, error = %e, "Could not put the run back to waiting for GitHub");
        }
    }
}

/// Sends this resume message, as it is, to the CI fix queue after `delay`
/// seconds (at most one SQS delay).
async fn send_resume_message(state: &WorkerState, msg: &ResumeMessage, delay: u64) -> bool {
    if state.config.ci_fix_queue_url.is_empty() {
        return false;
    }
    let Ok(body) = serde_json::to_string(&crate::models::WorkerMessage::Resume(msg.clone())) else {
        return false;
    };
    state
        .sqs
        .send_message()
        .queue_url(&state.config.ci_fix_queue_url)
        .message_body(body)
        .delay_seconds(delay.min(common::github_wait::MAX_HOP_SECS) as i32)
        .send()
        .await
        .map_err(|e| warn!(run_id = %msg.run_id, error = %e, "Could not send the resume on"))
        .is_ok()
}

/// The mode diagnosis of a red pull request (`mode_repair::on_red`), as
/// the CI loop acts on it: `None` when CoderHelm dropped no mode on the
/// branch, so the loop goes on. Modes put back: the run waits on CI for
/// the restore commit. Modes CoderHelm dropped and couldn't put back yet:
/// its own problem (an internal alert and the run page's line), the run
/// waits on CI and is resumed to try again. Never `failed`, never a
/// person's to-do.
#[allow(clippy::too_many_arguments)]
async fn mode_cause(
    state: &WorkerState,
    msg: &ResumeMessage,
    ticket_msg: &TicketMessage,
    github: &GitHubClient,
    pr: &PrRef<'_>,
    usage: &TokenUsage,
    duration: u64,
    events: &[RunEvent],
) -> Option<Result<(), Box<dyn std::error::Error + Send + Sync>>> {
    let base = github
        .get_pull_request(pr.owner, pr.repo, pr.number)
        .await
        .ok()?["base"]["ref"]
        .as_str()?
        .to_string();
    let prev = read_stuck(state, &msg.team_id, &msg.run_id).await;
    let (read, keep) = read_modes(state, msg, github, pr, &base, prev.as_ref()).await;
    if read == ModeRead::Nothing {
        return None;
    }
    save_stuck(state, &msg.team_id, &msg.run_id, keep.as_ref()).await;
    mark_events_processed(state, &msg.run_id, events).await;
    let waiting = set_run_awaiting_ci(
        state,
        ticket_msg,
        &msg.run_id,
        pr.url,
        pr.number,
        pr.branch,
        usage,
        duration,
    )
    .await;
    if read == ModeRead::Retry && matches!(waiting, Ok(true)) {
        send_delayed_resume(state, msg, 300).await;
    }
    Some(waiting.map(|_| ()))
}

/// What a mode diagnosis came to, for either CI loop.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ModeRead {
    /// CoderHelm dropped no mode on the branch.
    Nothing,
    /// The modes were put back in one commit: CI decides again on it.
    Fixed,
    /// Modes CoderHelm dropped and couldn't put back yet: tried again
    /// later while the tries make progress.
    Retry,
    /// Its tries made no progress: it stopped retrying, with why. Its own
    /// problem, recorded once.
    Stopped(String),
}

/// Diagnoses a red pull request's modes against `base` and puts back what
/// CoderHelm's own commits dropped (`mode_repair::on_red`), with `prev` the
/// pull request's stuck record. Returns what it came to and the stuck
/// record to keep (`None` clears it). A stuck repair is CoderHelm's own
/// problem, alerted and on the run page, never a person's.
async fn read_modes(
    state: &WorkerState,
    msg: &ResumeMessage,
    github: &GitHubClient,
    pr: &PrRef<'_>,
    base: &str,
    prev: Option<&super::mode_repair::StuckState>,
) -> (ModeRead, Option<super::mode_repair::StuckState>) {
    use super::mode_repair::{self as mr, ModeFix, StuckStep};
    match mr::on_red(github, pr.owner, pr.repo, base, pr.branch).await {
        ModeFix::Nothing => (ModeRead::Nothing, prev.cloned()),
        ModeFix::Fixed(note) => {
            super::add_progress_note(state, &msg.team_id, &msg.run_id, &note).await;
            (ModeRead::Fixed, None)
        }
        ModeFix::Stuck { why, paths } => {
            let own = |text: String| common::person_only::OwnProblem {
                subject: common::person_only::OwnSubject::Tooling,
                text,
            };
            match mr::stuck_step(prev, paths, why) {
                StuckStep::Retry(s) => {
                    let p = own(format!(
                        "{} (try {} of {})",
                        s.why,
                        s.tries,
                        mr::MAX_STUCK_TRIES
                    ));
                    super::own_problems::record(state, &msg.team_id, &msg.run_id, &p).await;
                    (ModeRead::Retry, Some(s))
                }
                StuckStep::Stop { state: s, first } => {
                    let why = format!(
                        "{}. {} tries made no progress, so CoderHelm stopped retrying",
                        s.why,
                        mr::MAX_STUCK_TRIES
                    );
                    if first {
                        super::own_problems::record(
                            state,
                            &msg.team_id,
                            &msg.run_id,
                            &own(why.clone()),
                        )
                        .await;
                    }
                    (ModeRead::Stopped(why), Some(s))
                }
            }
        }
    }
}

/// A stuck mode repair's record on the run (`mode_repair::StuckState`).
async fn read_stuck(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Option<super::mode_repair::StuckState> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .consistent_read(true)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#f")
        .expression_attribute_names("#f", super::mode_repair::STUCK_FIELD)
        .send()
        .await
        .ok()?
        .item?;
    let raw = item.get(super::mode_repair::STUCK_FIELD)?.as_s().ok()?;
    serde_json::from_str(raw).ok()
}

/// Saves (or, with `None`, clears) a stuck mode repair's record.
async fn save_stuck(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    s: Option<&super::mode_repair::StuckState>,
) {
    let base = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_names("#f", super::mode_repair::STUCK_FIELD);
    let req = match s.and_then(|s| serde_json::to_string(s).ok()) {
        Some(json) => base
            .update_expression("SET #f = :v")
            .expression_attribute_values(":v", attr_s(&json)),
        None => base.update_expression("REMOVE #f"),
    };
    if let Err(e) = req.send().await {
        warn!(run_id, error = %e, "Could not keep the stuck mode repair's record");
    }
}

/// A run that ended on red CI (its error kind `red_ci`) whose pull
/// request just got back the file modes CoderHelm's own commits dropped
/// (`mode_repair`) goes back to `awaiting_ci` and is resumed, so CI on the
/// repaired head decides again. False when the run isn't such a run any
/// more (one conditional write: two sweeps never resume it twice).
pub(crate) async fn resume_after_mode_repair(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    installation_id: u64,
) -> bool {
    let now = chrono::Utc::now().to_rfc3339();
    let back = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .condition_expression("#s = :failed AND #k = :red")
        .update_expression(
            "SET #s = :s, status_run_id = :sri, current_pass = :s, updated_at = :t REMOVE #e, #k",
        )
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#e", common::run_ending::FIELD_ENDING)
        .expression_attribute_names("#k", common::run_recovery::FIELD_ERROR_KIND)
        .expression_attribute_values(":failed", attr_s(common::run_status::FAILED))
        .expression_attribute_values(":red", attr_s(RED_CI_KIND))
        .expression_attribute_values(":s", attr_s(common::run_status::AWAITING_CI))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::AwaitingCi, run_id).sri_attr(),
        )
        .expression_attribute_values(":t", attr_s(&now))
        .send()
        .await;
    if back.is_err() {
        return false;
    }
    let msg = ResumeMessage {
        team_id: team_id.to_string(),
        run_id: run_id.to_string(),
        installation_id,
        ..Default::default()
    };
    // CI starts on the restore commit; the resume reads its result.
    send_resume_message(state, &msg, 120).await
}

/// The `run_ending` kind a red CI hand-off is written with.
pub(crate) const RED_CI_KIND: &str = "red_ci";

/// A fix that failed on a transient model error is sent again later (the
/// one requeue policy, [`common::model_retry::requeue_delay`]) instead of
/// completing the run with the fix unapplied. False when the error isn't
/// transient or the policy is spent.
async fn requeue_after_model_error(
    state: &WorkerState,
    msg: &ResumeMessage,
    e: &(dyn std::error::Error + 'static),
) -> bool {
    if !common::model_retry::is_transient_model_error(e) {
        return false;
    }
    let Some(delay) = common::model_retry::requeue_delay(msg.model_retries) else {
        return false;
    };
    let mut next = msg.clone();
    next.model_retries = msg.model_retries + 1;
    warn!(run_id = %msg.run_id, retry = next.model_retries, delay, "model_error_requeued: fix sent again after a transient model error");
    send_delayed_resume(state, &next, delay as i32).await;
    true
}

/// The team's usage limit in a round's error, with its words: the model call
/// that refused says so by its kind (`model_retry::ModelErrorKind`); an
/// error that lost its type keeps the limit's own words (the daily limit's
/// `token_watch::refusal_text`, the month's `token_room` refusal), read the
/// way `run_recovery::classify` reads them. `None` for any other error.
pub(crate) fn limit_refused(e: &(dyn std::error::Error + 'static)) -> Option<String> {
    if let Some(m) = common::model_retry::model_error(e)
        .filter(|m| m.kind == common::model_retry::ModelErrorKind::LimitReached)
    {
        return Some(m.to_string());
    }
    let text = common::run_fail::error_text(e);
    (common::token_watch::read_refusal(&text).is_some()
        || common::token_room::refusal(&text).is_some())
    .then_some(text)
}

/// Claims a waiting run for a round (`awaiting_ci` to `running`), as every
/// resume that works does. False when it isn't waiting (another invocation
/// has it, or it ended).
async fn claim_for_round(state: &WorkerState, msg: &ResumeMessage) -> bool {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .update_expression(
            "SET #s = :new_s, status_run_id = :sri, current_pass = :cp, updated_at = :t",
        )
        .condition_expression("#s = :expected")
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":expected", attr_s("awaiting_ci"))
        .expression_attribute_values(":new_s", attr_s("running"))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::Running, &msg.run_id)
                .sri_attr(),
        )
        .expression_attribute_values(":cp", attr_s("implement"))
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await
        .is_ok()
}

/// [`claim_for_round`], and only while no round is on the run.
async fn claim_where_no_round(state: &WorkerState, msg: &ResumeMessage) -> bool {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .update_expression(
            "SET #s = :new_s, status_run_id = :sri, current_pass = :cp, updated_at = :t",
        )
        .condition_expression("#s = :expected AND attribute_not_exists(#round)")
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#round", run_round::FIELD)
        .expression_attribute_values(":expected", attr_s("awaiting_ci"))
        .expression_attribute_values(":new_s", attr_s("running"))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::Running, &msg.run_id)
                .sri_attr(),
        )
        .expression_attribute_values(":cp", attr_s("implement"))
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await
        .is_ok()
}

/// CI for a run that opened pull requests in several repositories
/// (`common::repo_ci`). Each pull request's own head is read. A red one gets
/// the CI fix round a single repository's run takes (the mode diagnosis
/// first, `read_modes`, with a stuck record of its own; then `run_fix_round` on
/// that pull request's branch),
/// counted on its own entry of the ledger, and the run waits for CI on what
/// it pushed. A pull request whose change builds on another repository's
/// waits while that one is red or its CI runs. Rounds on a pull request go
/// on while they make progress; past the bound they stop as CoderHelm's own
/// problem. The run ends only when every pull request is settled: all green
/// (or merged), each is offered in the plan's order and the run completes; a
/// stop ends it with CoderHelm's typed stop and the checks named; a red one
/// only a person can clear (a typed `PersonOnly`) is named as such.
/// Otherwise it checks again later.
async fn resume_multi_repo(
    state: &WorkerState,
    msg: &ResumeMessage,
    run_record: &RunRecord,
    created_at: Option<chrono::DateTime<chrono::Utc>>,
    start: &std::time::Instant,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use common::repo_ci::{Begin, Ci, Next, RepoCi};
    let github = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    )?;
    let text = |k: &str| {
        run_record
            .get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    // The plan's repositories in its order: the merge order, and what
    // builds on what.
    let order: Vec<String> =
        common::plan_repos::PlanRepos::from_json(&text(common::plan_repos::FIELD))
            .map(|p| p.parts.into_iter().map(|p| p.repo).collect())
            .unwrap_or_default();
    let prev = RepoCi::from_json(&text(common::repo_ci::FIELD));
    let mut ledger = RepoCi::of(
        &common::run_prs::from_item(run_record),
        &order,
        prev.as_ref(),
    );

    // The round this step runs: a round parked for one of them first, with
    // its whole budget; else the next red one's (`RepoCi::next`).
    let (p, mut ctx, round) = 'pick: {
        if let Some(pending) =
            run_round::Round::from_item(run_record).filter(|r| r.state == run_round::State::Pending)
        {
            if let Some(p) = ledger.entry(&ledger.fixing).cloned() {
                let base = pr_base(&github, &p).await;
                let Some(ctx) = context_or_retry(state, msg, run_record, &p, &base).await else {
                    return Ok(());
                };
                if !claim_for_round(state, msg).await {
                    info!(run_id = %msg.run_id, "Could not claim the run for its parked round, skipping");
                    return Ok(());
                }
                info!(run_id = %msg.run_id, pr = %p.url, "Multi-repo run: running a parked CI fix round");
                break 'pick (p, ctx, pending.resumed(chrono::Utc::now()));
            }
        }
        let mut seen = std::collections::HashMap::new();
        let mut heads = std::collections::HashMap::new();
        let mut bases = std::collections::HashMap::new();
        for p in &ledger.prs {
            let Some((owner, name)) = p.repo.split_once('/') else {
                continue;
            };
            let pr = match github.get_pull_request(owner, name, p.number).await {
                Ok(pr) => pr,
                Err(e) => {
                    warn!(run_id = %msg.run_id, pr = %p.url, error = %e, "Could not read a pull request — checking again later");
                    seen.insert(p.url.clone(), Ci::Pending);
                    continue;
                }
            };
            if pr["state"].as_str() == Some("closed") {
                let merged = pr["merged"].as_bool() == Some(true) || pr["merged_at"].is_string();
                seen.insert(p.url.clone(), if merged { Ci::Merged } else { Ci::Closed });
                continue;
            }
            let head = pr["head"]["sha"].as_str().unwrap_or("").to_string();
            bases.insert(
                p.url.clone(),
                pr["base"]["ref"].as_str().unwrap_or("main").to_string(),
            );
            let ci = match evaluate_ci_verdict(&github, owner, name, &head).await {
                CiVerdict::Failed => Ci::Red,
                CiVerdict::Pending => Ci::Pending,
                // CI's green result settles the checks the PR opened without.
                CiVerdict::Green => {
                    super::pr::settle_unverified_by_ci(&github, owner, name, p.number).await;
                    Ci::Green
                }
                CiVerdict::NoChecks => Ci::Green,
            };
            heads.insert(p.url.clone(), head);
            seen.insert(p.url.clone(), ci);
        }
        let events = load_unprocessed_events(state, &msg.team_id, &msg.run_id)
            .await
            .unwrap_or_default();
        // What was read of each red pull request stopped in this invocation.
        let mut reds: std::collections::HashMap<String, RepoRed> = Default::default();
        loop {
            match ledger.next(&seen) {
                Next::Fix(url) => {
                    let Some(p) = ledger.entry(&url).cloned() else {
                        return Ok(());
                    };
                    let head = heads.get(&url).cloned().unwrap_or_default();
                    let base = bases
                        .get(&url)
                        .cloned()
                        .unwrap_or_else(|| "main".to_string());
                    let (owner, repo) = p.repo.split_once('/').unwrap_or_default();
                    let pr_ref = PrRef {
                        owner,
                        repo,
                        branch: &p.branch,
                        number: p.number,
                        url: &p.url,
                    };
                    // A mode CoderHelm's own commits dropped is put back first,
                    // as on a single repository's pull request: not a round. Its
                    // stuck record is this pull request's own, and whatever the
                    // repair came to, the step goes on to the others: CI runs on
                    // a restore commit, a retry waits for the next look, and a
                    // repair that stopped making progress stops this pull
                    // request's work as CoderHelm's own problem.
                    let prev = serde_json::from_str(&p.mode_stuck).ok();
                    let (read, keep) =
                        read_modes(state, msg, &github, &pr_ref, &base, prev.as_ref()).await;
                    if read != ModeRead::Nothing {
                        ledger.keep_mode(
                            &url,
                            &keep
                                .and_then(|k| serde_json::to_string(&k).ok())
                                .unwrap_or_default(),
                        );
                    }
                    match read {
                        ModeRead::Nothing => {}
                        ModeRead::Fixed | ModeRead::Retry => {
                            seen.insert(url, Ci::Pending);
                            save_repo_ci(state, msg, &ledger).await;
                            continue;
                        }
                        ModeRead::Stopped(why) => {
                            warn!(run_id = %msg.run_id, pr = %url, reason = %why, "Multi-repo run: the mode repair on this pull request stopped");
                            ledger.stop(&url, &format!("{}: {why}", p.label()));
                            save_repo_ci(state, msg, &ledger).await;
                            continue;
                        }
                    }
                    // What the round works with is built before anything
                    // is claimed or counted: a failure here leaves the run
                    // waiting and the ledger as it was, and the next step
                    // picks the same pull request again.
                    let Some(ctx) = context_or_retry(state, msg, run_record, &p, &base).await
                    else {
                        return Ok(());
                    };
                    // So is whether a round that didn't finish on this head
                    // left its work on its WIP branch: this one goes on from
                    // it.
                    let carried = match super::round::carried(&github, owner, repo, &p.branch).await
                    {
                        Ok(wip) => wip,
                        Err(e) => {
                            warn!(run_id = %msg.run_id, pr = %url, error = %e, "Multi-repo run: could not read whether an earlier fix is left; trying the step again shortly");
                            send_delayed_resume(state, msg, 120).await;
                            return Ok(());
                        }
                    };
                    let red = repo_red(&github, &p, &head).await;
                    match ledger.begin(&url, &red.sig, MAX_CI_FIX_CYCLES as u32) {
                        Begin::Stop(why) => {
                            let p = ledger.entry(&url).cloned().unwrap_or(p);
                            warn!(run_id = %msg.run_id, pr = %url, reason = %why, "Multi-repo run: CI fix rounds on this pull request stop");
                            stop_repo_rounds(state, msg, &github, &p, &head, &red, &why).await;
                            save_repo_ci(state, msg, &ledger).await;
                            reds.insert(url, red);
                            // The next red one, or the run's ending.
                            continue;
                        }
                        Begin::Go(number) => {
                            if !claim_for_round(state, msg).await {
                                info!(run_id = %msg.run_id, "Could not claim the run for a CI fix round, skipping");
                                return Ok(());
                            }
                            save_repo_ci(state, msg, &ledger).await;
                            mark_events_processed(state, &msg.run_id, &events).await;
                            super::record_ci_outcome(
                                state,
                                &msg.team_id,
                                &msg.run_id,
                                super::CiOutcome::FixAttempt,
                            )
                            .await;
                            let mut feedback = format!(
                            "CI workflow failed on PR #{} (branch: {}) in {}. Fix the failures.\n\n\
                             {CI_FIX_RULES}{}\n\nFailure summary:\n{}{}",
                            p.number,
                            p.branch,
                            p.repo,
                            ledger.brief(&url).trim_start(),
                            red.excerpt,
                            run_round::logs_part(&red.logs)
                        );
                            // The same failure met again: this round is told what
                            // the last one concluded and takes another approach.
                            let idle = ledger.entry(&url).map_or(0, |e| e.idle);
                            if idle > 0 {
                                let last =
                                    run_text(state, &msg.team_id, &msg.run_id, "last_fix_account")
                                        .await;
                                let gap = common::content_gap::names_gap(&format!(
                                    "{}\n{}",
                                    red.excerpt, red.logs
                                ));
                                feedback.push_str(&common::content_gap::repeat_brief(
                                    idle,
                                    &last,
                                    gap.as_ref(),
                                ));
                            }
                            feedback.push_str(common::content_gap::CAUSE_ASK);
                            feedback.push_str(common::red_reach::ASK);
                            let checks =
                                super::push_checks::failing_keys(&[], &red.logs, &red.checks);
                            let held = super::held_fix::load(state, &msg.team_id, &msg.run_id)
                                .await
                                .begin(&p.repo, &[], &red.logs, &checks, !carried.is_empty());
                            super::held_fix::save(state, &msg.team_id, &msg.run_id, &held).await;
                            if !carried.is_empty() {
                                feedback = format!("{feedback}\n\n{}", super::round::CONTINUING);
                                feedback = super::held_fix::held_first(&feedback, &held);
                            }
                            let mut round = run_round::Round::start(
                                run_round::Kind::CiFix,
                                number,
                                &head,
                                &feedback,
                                true,
                                chrono::Utc::now(),
                            );
                            round.wip_branch = carried;
                            info!(run_id = %msg.run_id, pr = %url, number, "Multi-repo run: CI fix round on this pull request");
                            break 'pick (p, ctx, round);
                        }
                    }
                }
                Next::Wait(waiting) => {
                    save_repo_ci(state, msg, &ledger).await;
                    info!(run_id = %msg.run_id, waiting = ?waiting, "Multi-repo run: CI still running, or waiting on the repositories it builds on — checking again later");
                    send_delayed_resume(state, msg, 120).await;
                    return Ok(());
                }
                Next::Done => {
                    info!(run_id = %msg.run_id, prs = ledger.prs.len(), "Multi-repo run: CI green on every pull request — completing");
                    save_repo_ci(state, msg, &ledger).await;
                    ready_in_merge_order(state, msg, &github, &ledger, &seen).await;
                    mark_events_processed(state, &msg.run_id, &events).await;
                    set_run_complete(state, &msg.team_id, &msg.run_id, created_at).await;
                    return Ok(());
                }
                Next::Settled { stopped, person } => {
                    save_repo_ci(state, msg, &ledger).await;
                    ready_in_merge_order(state, msg, &github, &ledger, &seen).await;
                    mark_events_processed(state, &msg.run_id, &events).await;
                    let held = ledger.lines(&person, |p| format!("{}: {}", p.url, p.person));
                    if let Some(url) = stopped.first() {
                        // CoderHelm's own stop, already recorded as its own
                        // problem: the run ends with its typed stop and the
                        // checks named, never a person's to-do.
                        let Some(p) = ledger.entry(url).cloned() else {
                            return Ok(());
                        };
                        let head = heads.get(url).cloned().unwrap_or_default();
                        let red = match reds.remove(url) {
                            Some(r) => r,
                            None => repo_red(&github, &p, &head).await,
                        };
                        let base = bases
                            .get(url)
                            .cloned()
                            .unwrap_or_else(|| "main".to_string());
                        let Some(ctx) = context_or_retry(state, msg, run_record, &p, &base).await
                        else {
                            return Ok(());
                        };
                        let (owner, repo) = p.repo.split_once('/').unwrap_or_default();
                        let mut context = ledger.lines(&stopped, |e| e.stopped.clone()).join(". ");
                        if !held.is_empty() {
                            context.push_str(&format!(
                                ". Only a person can clear {}",
                                held.join("; ")
                            ));
                        }
                        let tried = vec![format!("{} CI fix round(s) on {}", p.rounds, p.label())];
                        return stop_red(
                            state,
                            &ctx.ticket_msg,
                            &msg.run_id,
                            &github,
                            &PrRef {
                                owner,
                                repo,
                                branch: &p.branch,
                                number: p.number,
                                url: &p.url,
                            },
                            (&red.checks, &red.excerpt, &tried),
                            &context,
                            &ctx.usage,
                            wall_clock_secs(created_at, start),
                        )
                        .await;
                    }
                    // Only a typed person-only reason keeps these red: the run
                    // says so, named, and nothing else.
                    info!(run_id = %msg.run_id, held = ?held, "Multi-repo run: what is left red waits on a person-only reason");
                    super::add_progress_note(
                        state,
                        &msg.team_id,
                        &msg.run_id,
                        &format!(
                        "CI is green on every other pull request of this run. Only a person can \
                         clear what keeps the rest red: {}. The ready decision holds each red one \
                         while its checks fail.",
                        held.join("; ")
                    ),
                    )
                    .await;
                    set_run_complete(state, &msg.team_id, &msg.run_id, created_at).await;
                    return Ok(());
                }
            }
        }
    };
    // The round every CI fix takes (`run_fix_round`), on this pull
    // request's branch; what it came to is kept on its entry. A round that
    // changed no code and found the fix needs a GitHub permission only a
    // person grants holds that pull request for them (`common::red_reach`,
    // typed by `common::person_only::admit`); any other round is read by
    // CI on its head next.
    let (owner, repo) = p.repo.split_once('/').unwrap_or_default();
    let pr = PrRef {
        owner,
        repo,
        branch: &p.branch,
        number: p.number,
        url: &p.url,
    };
    let mut refused = Vec::new();
    let end = run_fix_round(
        state,
        msg,
        &mut ctx,
        &pr,
        round,
        &mut refused,
        created_at,
        start,
    )
    .await;
    // The record names its primary pull request again: a round that
    // waited wrote this one's number and branch.
    restore_primary(state, msg, run_record).await;
    match end? {
        // Parked for a fresh step: the round stays this pull request's.
        RoundEnd::Parked => {
            save_repo_ci(state, msg, &ledger).await;
            return Ok(());
        }
        RoundEnd::Limited(why, kept) => {
            // One that stays is still this pull request's.
            if !kept {
                ledger.after_round(&p.url);
            }
            save_repo_ci(state, msg, &ledger).await;
            return super::end_at_usage_limit(
                state,
                &ctx.ticket_msg,
                &msg.run_id,
                &why,
                &ctx.usage,
                wall_clock_secs(created_at, start),
            )
            .await;
        }
        RoundEnd::Done { files: 0 } => {
            let account = run_text(state, &msg.team_id, &msg.run_id, "last_fix_account").await;
            let reach = common::red_reach::after_round(
                &common::red_reach::Red {
                    repo: &p.repo,
                    ..Default::default()
                },
                &account,
            );
            if let common::red_reach::Reach::Permission { grant, what } = reach {
                use common::person_only::{admit, Grantor, Want};
                match admit(
                    Want::Grant(Grantor::RepoAdmin),
                    &format!("{grant} for the GitHub App on {}, to {what}", p.repo),
                ) {
                    Ok(person) => ledger.hold_for_person(&p.url, &person),
                    // Words that name what CoderHelm owns: its own problem,
                    // and the bound decides its next round.
                    Err(own) => {
                        super::own_problems::record(state, &msg.team_id, &msg.run_id, &own).await
                    }
                }
            }
            ledger.after_round(&p.url);
        }
        RoundEnd::Done { .. } => {
            super::record_ci_outcome(
                state,
                &msg.team_id,
                &msg.run_id,
                super::CiOutcome::FixCommitted,
            )
            .await;
            ledger.after_round(&p.url);
        }
        // A round at a dead end: CI on the head says whether anything moved,
        // and the bound decides the next one.
        RoundEnd::Incomplete => ledger.after_round(&p.url),
        // The fix stays on its WIP branch: the next round, when the bound
        // allows one, goes on from it, and the run says what held it.
        RoundEnd::Held { why, wip } => {
            let said = super::held_fix::needed(&why, &wip);
            super::add_progress_note(state, &msg.team_id, &msg.run_id, &said).await;
            ledger.after_round(&p.url);
        }
    }
    save_repo_ci(state, msg, &ledger).await;
    let waiting = set_run_awaiting_ci(
        state,
        &ctx.ticket_msg,
        &msg.run_id,
        &p.url,
        p.number,
        &p.branch,
        &ctx.usage,
        wall_clock_secs(created_at, start),
    )
    .await;
    restore_primary(state, msg, run_record).await;
    if waiting? {
        send_delayed_resume(state, msg, 120).await;
    }
    Ok(())
}

/// What a red pull request's CI says: its failing checks, their logs (the
/// failing step's own output, the checks' annotations and what CI
/// reporters posted), the one line that names the failure, and that
/// failure's signature (as the single repository loop reads it).
struct RepoRed {
    checks: Vec<String>,
    logs: String,
    excerpt: String,
    sig: String,
}

async fn repo_red(github: &GitHubClient, p: &common::repo_ci::PrCi, head: &str) -> RepoRed {
    let (owner, repo) = p.repo.split_once('/').unwrap_or_default();
    let git_ref = if head.is_empty() { &p.branch } else { head };
    let failing = failing_now(github, owner, repo, git_ref).await;
    let checks: Vec<String> = failing
        .iter()
        .map(|(c, w)| w.clone().unwrap_or_else(|| c.name.clone()))
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let run_ids: std::collections::BTreeSet<u64> = failing
        .iter()
        .filter_map(|(c, _)| c.workflow_run_id)
        .collect();
    let mut all = Vec::new();
    for id in &run_ids {
        match github.get_workflow_run_logs(owner, repo, *id).await {
            Ok(l) => all.push(focus_failing_log(&l, MAX_LOG_CHARS / run_ids.len().max(1))),
            Err(e) => {
                warn!(owner, repo, workflow_run_id = id, error = %e, "Could not read a failing job's log")
            }
        }
    }
    let logs = ci_evidence(
        github,
        owner,
        repo,
        &p.branch,
        p.number,
        &all.join("\n\n--- Next workflow ---\n\n"),
    )
    .await;
    let excerpt = failure_excerpt(&logs);
    let sig = ci_failure_signature(&format!("{}\n{excerpt}\n{logs}", checks.join("\n")));
    RepoRed {
        checks,
        logs,
        excerpt,
        sig,
    }
}

/// The base branch of a pull request of the run.
async fn pr_base(github: &GitHubClient, p: &common::repo_ci::PrCi) -> String {
    let (owner, repo) = p.repo.split_once('/').unwrap_or_default();
    github
        .get_pull_request(owner, repo, p.number)
        .await
        .ok()
        .and_then(|pr| pr["base"]["ref"].as_str().map(str::to_string))
        .unwrap_or_else(|| "main".to_string())
}

/// [`repo_fix_context`], or `None` when it can't be built now (the team's
/// model settings or GitHub didn't answer): nothing is claimed or counted
/// yet, the run stays waiting, and a resume shortly tries the same step
/// again. Never an error that leaves the run stranded.
async fn context_or_retry(
    state: &WorkerState,
    msg: &ResumeMessage,
    run_record: &RunRecord,
    p: &common::repo_ci::PrCi,
    base: &str,
) -> Option<FixContext> {
    match repo_fix_context(state, msg, run_record, p, base).await {
        Ok(ctx) => Some(ctx),
        Err(e) => {
            warn!(run_id = %msg.run_id, pr = %p.url, error = %e, "Multi-repo run: could not build what the round works with — trying the step again shortly");
            send_delayed_resume(state, msg, 120).await;
            None
        }
    }
}

/// What a round on one pull request of the run works with: its repository,
/// with the run's ticket.
async fn repo_fix_context(
    state: &WorkerState,
    msg: &ResumeMessage,
    run_record: &RunRecord,
    p: &common::repo_ci::PrCi,
    base: &str,
) -> Result<FixContext, Box<dyn std::error::Error + Send + Sync>> {
    let text = |k: &str| {
        run_record
            .get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let issue_number = run_record
        .get("issue_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    let (owner, repo) = p.repo.split_once('/').unwrap_or_default();
    fix_context(
        state,
        msg,
        run_record,
        &FixTarget {
            owner,
            repo,
            base_branch: base,
            ticket_id: &text("ticket_id"),
            title: &text("title"),
            issue_number,
        },
    )
    .await
}

/// A pull request's CI fix rounds stopped: CoderHelm's own problem, typed
/// and alerted, and the pull request says what fails, with the checks and
/// the rounds it took. Never a person's to-do.
async fn stop_repo_rounds(
    state: &WorkerState,
    msg: &ResumeMessage,
    github: &GitHubClient,
    p: &common::repo_ci::PrCi,
    head: &str,
    red: &RepoRed,
    why: &str,
) {
    let gave_up = if p.idle > 0 {
        super::GaveUp::Stalled
    } else {
        super::GaveUp::Budget
    };
    if let Some(problem) = gave_up.own_problem(why) {
        super::own_problems::record(state, &msg.team_id, &msg.run_id, &problem).await;
    }
    let (owner, repo) = p.repo.split_once('/').unwrap_or_default();
    let tried = vec![format!("{} CI fix round(s) on this pull request", p.rounds)];
    let section = ci_failing_section(head, &red.checks, &red.excerpt, &tried, why);
    match github.get_pull_request(owner, repo, p.number).await {
        Ok(pr) => {
            let body = with_ci_failing(pr["body"].as_str().unwrap_or(""), &section);
            if let Err(e) =
                crate::passes::description::save(github, owner, repo, p.number, &body).await
            {
                warn!(run_id = %msg.run_id, error = %e, "Could not write what fails on the pull request");
            }
        }
        Err(e) => {
            warn!(run_id = %msg.run_id, error = %e, "Could not read the pull request to say what fails")
        }
    }
}

/// Every open pull request of the run goes through the one ready decision,
/// in the plan's order (the merge order): a green one is offered, a red
/// one stays a draft with what fails named.
async fn ready_in_merge_order(
    state: &WorkerState,
    msg: &ResumeMessage,
    github: &GitHubClient,
    ledger: &common::repo_ci::RepoCi,
    seen: &std::collections::HashMap<String, common::repo_ci::Ci>,
) {
    use common::repo_ci::Ci;
    for p in &ledger.prs {
        if matches!(seen.get(&p.url), Some(Ci::Merged | Ci::Closed)) {
            continue;
        }
        if let Some((owner, repo)) = p.repo.split_once('/') {
            mark_pr_ready(state, &msg.team_id, github, owner, repo, p.number).await;
        }
    }
}

/// Keeps the ledger on the run record (`common::repo_ci::FIELD`).
async fn save_repo_ci(state: &WorkerState, msg: &ResumeMessage, ledger: &common::repo_ci::RepoCi) {
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .condition_expression("attribute_exists(run_id)")
        .update_expression("SET #f = :v")
        .expression_attribute_names("#f", common::repo_ci::FIELD)
        .expression_attribute_values(":v", attr_s(&ledger.to_json()))
        .send()
        .await
    {
        warn!(run_id = %msg.run_id, error = %e, "Could not keep the run's CI ledger");
    }
}

/// A round on one pull request of a run that spans several repositories
/// waits with that pull request's number and branch on the record
/// (`set_run_awaiting_ci`): the record's `pr_url`, `pr_number` and `branch`
/// are put back to its primary pull request's (`common::run_prs::primary`),
/// so they keep describing one pull request with its `repo`.
async fn restore_primary(state: &WorkerState, msg: &ResumeMessage, run_record: &RunRecord) {
    let text = |k: &str| {
        run_record
            .get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let url = text("pr_url");
    let number = run_record
        .get("pr_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    if url.is_empty() || number == 0 {
        return;
    }
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .condition_expression("attribute_exists(run_id)")
        .update_expression("SET pr_url = :u, pr_number = :n, branch = :b")
        .expression_attribute_values(":u", attr_s(&url))
        .expression_attribute_values(":n", attr_n(number))
        .expression_attribute_values(":b", attr_s(&text("branch")))
        .send()
        .await
    {
        warn!(run_id = %msg.run_id, error = %e, "Could not put the run's primary pull request back on its record");
    }
}

/// The CI wait kept for the pull request's current head while something
/// else (an outside step) holds the run: a head with nothing pending
/// replaces whatever an older head left (its pending checks are dropped);
/// one with checks still running goes through [`ci_wait_watchdog`], so the
/// wait has its end. Returns true when the run finished.
async fn track_ci_for_head(
    state: &WorkerState,
    msg: &ResumeMessage,
    run_record: &RunRecord,
    head: Option<&str>,
    created_at: Option<chrono::DateTime<chrono::Utc>>,
) -> bool {
    use common::ci_watch;
    let text = |k: &str| {
        run_record
            .get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let repo_full = text("repo");
    let branch = text("branch");
    let Some((owner, repo)) = repo_full.split_once('/') else {
        return false;
    };
    let head = head.map(str::to_string).unwrap_or(branch);
    if head.is_empty() {
        return false;
    }
    let pr_number = run_record
        .get("pr_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    let Ok(github) = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    ) else {
        return false;
    };
    let Ok(checks) = github.list_ci_for_ref(owner, repo, &head).await else {
        return false;
    };
    let pending = ci_watch::pending_of(&checks);
    if pending.is_empty() {
        let prev =
            ci_watch::from_json(&run_text(state, &msg.team_id, &msg.run_id, ci_watch::FIELD).await);
        let fresh = ci_watch::for_head(prev.as_ref(), &head, chrono::Utc::now().timestamp());
        if prev.as_ref() != Some(&fresh) {
            let _ = state
                .dynamo
                .update_item()
                .table_name(&state.config.runs_table_name)
                .key("team_id", attr_s(&msg.team_id))
                .key("run_id", attr_s(&msg.run_id))
                .update_expression("SET #w = :w")
                .expression_attribute_names("#w", ci_watch::FIELD)
                .expression_attribute_values(":w", attr_s(&ci_watch::to_json(&fresh)))
                .send()
                .await;
        }
        return false;
    }
    ci_wait_watchdog(
        state,
        msg,
        &github,
        (owner, repo, pr_number),
        &head,
        created_at,
    )
    .await
}

/// One look at a CI wait with no result yet (`common::ci_watch`): the
/// pending set is kept with when it last changed; an hour without progress
/// re-runs the stuck checks' workflows once, and a second hour stops the
/// wait. Returns true when the run finished (the caller stops).
async fn ci_wait_watchdog(
    state: &WorkerState,
    msg: &ResumeMessage,
    github: &GitHubClient,
    (owner, repo, pr_number): (&str, &str, u64),
    head: &str,
    created_at: Option<chrono::DateTime<chrono::Utc>>,
) -> bool {
    use common::ci_watch::{self, Step};
    let Ok(checks) = github.list_ci_for_ref(owner, repo, head).await else {
        return false;
    };
    let pending = ci_watch::pending_of(&checks);
    let now = chrono::Utc::now().timestamp();
    let prev =
        ci_watch::from_json(&run_text(state, &msg.team_id, &msg.run_id, ci_watch::FIELD).await);
    let (wait, step) = ci_watch::step(prev.as_ref(), head, &pending, now);
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .update_expression("SET #w = :w")
        .expression_attribute_names("#w", ci_watch::FIELD)
        .expression_attribute_values(":w", attr_s(&ci_watch::to_json(&wait)))
        .send()
        .await;
    match step {
        Step::Wait => false,
        Step::Rerun => {
            let mut started = 0;
            if super::outside_exec::actions_write_allowed(github.installation_id()) {
                for id in ci_watch::pending_run_ids(&checks) {
                    match github.rerun_workflow_run(owner, repo, id).await {
                        Ok(_) => started += 1,
                        Err(e) => {
                            if super::outside_exec::refused_actions_write(
                                github.installation_id(),
                                &e.to_string(),
                            ) {
                                break;
                            }
                        }
                    }
                }
            }
            if started == 0 && !super::outside_exec::actions_write_allowed(github.installation_id())
            {
                super::outside_exec::actions_write_missing(state, &msg.team_id, &msg.run_id).await;
            }
            warn!(run_id = msg.run_id, pending = ?wait.pending, started, "CI made no progress for an hour: re-running the stuck checks once");
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &ci_watch::rerun_note(&wait, started),
            )
            .await;
            false
        }
        Step::Stop => {
            warn!(run_id = msg.run_id, pending = ?wait.pending, "CI made no progress after a re-run: the wait stops");
            super::outside_exec::end_all_waits(
                state,
                &msg.team_id,
                &msg.run_id,
                "the run stopped waiting on CI that made no progress",
            )
            .await;
            if pr_number > 0 {
                mark_pr_ready(state, &msg.team_id, github, owner, repo, pr_number).await;
            }
            super::add_progress_note(
                state,
                &msg.team_id,
                &msg.run_id,
                &ci_watch::stop_note(&wait, now),
            )
            .await;
            set_run_complete(state, &msg.team_id, &msg.run_id, created_at).await;
            true
        }
    }
}

/// Arms the run's one delayed CI check (`common::ci_watch::may_arm`):
/// false when another is already due, so a webhook resume never starts a
/// second wait chain.
async fn arm_delayed_check(state: &WorkerState, msg: &ResumeMessage, delay_seconds: i32) -> bool {
    use common::ci_watch;
    let now = chrono::Utc::now().timestamp();
    let due = now + i64::from(delay_seconds.max(0));
    match state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .update_expression("SET #d = :due")
        .condition_expression("attribute_not_exists(#d) OR #d <= :late")
        .expression_attribute_names("#d", ci_watch::DUE_FIELD)
        .expression_attribute_values(":due", attr_n(due as u64))
        .expression_attribute_values(":late", attr_n((now + ci_watch::DUE_SLACK_SECS) as u64))
        .send()
        .await
    {
        Ok(_) => true,
        Err(e) => !format!("{e:?}").contains("ConditionalCheckFailed"),
    }
}

/// Counts one more re-arm of the CI wait loop and says whether it may go on.
async fn may_poll_again(state: &WorkerState, msg: &ResumeMessage) -> bool {
    let polls = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .update_expression("ADD ci_resume_polls :one")
        .expression_attribute_values(":one", AttributeValue::N("1".into()))
        .return_values(aws_sdk_dynamodb::types::ReturnValue::UpdatedNew)
        .send()
        .await
        .ok()
        .and_then(|o| o.attributes)
        .and_then(|a| {
            a.get("ci_resume_polls")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse::<i64>().ok())
        })
        .unwrap_or(0);
    polls <= MAX_RESUME_POLLS
}

/// Hands a run whose CI never concluded to a person: its pull requests are
/// marked ready and the run completes with a note saying why.
async fn hand_off_after_ci_wait(state: &WorkerState, msg: &ResumeMessage) {
    let rec = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .unwrap_or_default();
    let mut urls: Vec<String> = rec
        .get("pr_urls")
        .and_then(|v| v.as_l().ok())
        .map(|l| l.iter().filter_map(|x| x.as_s().ok().cloned()).collect())
        .unwrap_or_default();
    if let Some(u) = rec.get("pr_url").and_then(|v| v.as_s().ok()) {
        if !u.is_empty() && !urls.contains(u) {
            urls.push(u.clone());
        }
    }
    if let Ok(github) = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    ) {
        for u in &urls {
            if let Some((o, n, num)) = common::pr_outcome::parse_pr_url(u) {
                mark_pr_ready(state, &msg.team_id, &github, &o, &n, num).await;
            }
        }
    }
    // What the run still waited on outside the code stops with it, and the
    // poll count starts again for a later wait (a review picking the pull
    // request up again): a count that never reset handed the run off at
    // its first look every time it was picked up, while its outside step
    // kept it waiting again.
    super::outside_exec::end_all_waits(
        state,
        &msg.team_id,
        &msg.run_id,
        "the run stopped waiting after about a day of checks",
    )
    .await;
    // The due check `send_delayed_resume` armed before it met the cap goes
    // too: left in place, it refused the next wait's check (the review
    // that picks the run up again), and that wait had no chain at all.
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .update_expression("REMOVE ci_resume_polls, #d")
        .expression_attribute_names("#d", common::ci_watch::DUE_FIELD)
        .send()
        .await;
    super::add_progress_note(
        state,
        &msg.team_id,
        &msg.run_id,
        "CI didn't finish after about a day of checks, so CoderHelm stopped waiting on it and \
         finished the run with the pull requests open; the ready decision holds each one until \
         its checks pass.",
    )
    .await;
    let created_at = rec
        .get("created_at")
        .and_then(|v| v.as_s().ok())
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|t| t.with_timezone(&chrono::Utc));
    set_run_complete(state, &msg.team_id, &msg.run_id, created_at).await;
}

/// Picks back up every run still waiting on CI that nothing will look at
/// again (`common::ci_watch::parked`): a wait handed off before the
/// hand-off cleared its due check, or one whose queued check was lost. Each
/// is claimed with one conditional write (its due check set to now, its
/// poll count started again, its pick-ups counted), so two sweeps never
/// both send it, and gets one resume now, the same message a delayed check
/// sends. The resume reads the pull request as it stands: the outside steps'
/// limits, the current head's checks, the review. Returns how many it sent.
pub(crate) async fn redrive_parked_waits(state: &WorkerState) -> usize {
    use common::ci_watch;
    if state.config.ci_fix_queue_url.is_empty() {
        return 0;
    }
    let filter = super::team_runs::Filter {
        expr: "#s = :aw",
        names: vec![("#s", "status")],
        values: vec![(":aw", attr_s(common::run_status::AWAITING_CI))],
        projection: None,
    };
    let now = chrono::Utc::now().timestamp();
    let mut sent = 0;
    for item in super::team_runs::matching(state, "Parked CI waits", &filter).await {
        let s = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
        let n = |k: &str| {
            item.get(k).and_then(|v| {
                v.as_n()
                    .ok()
                    .or_else(|| v.as_s().ok())
                    .and_then(|x| x.parse::<i64>().ok())
            })
        };
        let (Some(team_id), Some(run_id)) = (s("team_id"), s("run_id")) else {
            continue;
        };
        let installation_id = n("installation_id").unwrap_or(0).max(0) as u64;
        let Some(updated) = s("updated_at")
            .or_else(|| s("created_at"))
            .and_then(|t| chrono::DateTime::parse_from_rfc3339(&t).ok())
            .map(|t| t.timestamp())
        else {
            continue;
        };
        let wait = ci_watch::WaitState {
            due: n(ci_watch::DUE_FIELD),
            updated,
            waits_for_github: item.contains_key("github_wait"),
            writer_until: n("writer_until"),
            redrives: n(ci_watch::REDRIVES_FIELD).unwrap_or(0).max(0) as u32,
        };
        if installation_id == 0 || !ci_watch::parked(&wait, now) {
            continue;
        }
        let claimed = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(&team_id))
            .key("run_id", attr_s(&run_id))
            .update_expression("SET #d = :now REMOVE ci_resume_polls ADD #r :one")
            .condition_expression(
                "#s = :aw AND (attribute_not_exists(#d) OR #d <= :stale) \
                 AND (attribute_not_exists(#r) OR #r < :max)",
            )
            .expression_attribute_names("#s", "status")
            .expression_attribute_names("#d", ci_watch::DUE_FIELD)
            .expression_attribute_names("#r", ci_watch::REDRIVES_FIELD)
            .expression_attribute_values(":aw", attr_s(common::run_status::AWAITING_CI))
            .expression_attribute_values(":now", attr_n(now.max(0) as u64))
            .expression_attribute_values(
                ":stale",
                attr_n((now - ci_watch::PARKED_AFTER_SECS).max(0) as u64),
            )
            .expression_attribute_values(":one", attr_n(1))
            .expression_attribute_values(":max", attr_n(ci_watch::MAX_PARKED_REDRIVES))
            .send()
            .await
            .is_ok();
        if !claimed {
            continue;
        }
        let msg = ResumeMessage {
            team_id: team_id.clone(),
            run_id: run_id.clone(),
            installation_id,
            model_retries: 0,
            github_wait: Default::default(),
        };
        if !send_resume_message(state, &msg, 0).await {
            warn!(run_id, "Parked CI wait: the resume couldn't be queued");
            continue;
        }
        info!(
            run_id,
            redrive = wait.redrives + 1,
            "Parked CI wait: picked the run back up"
        );
        super::add_progress_note(state, &team_id, &run_id, ci_watch::REDRIVE_NOTE).await;
        sent += 1;
    }
    sent
}

/// The delay of a resume that checks again later, given GitHub's budget:
/// while less than the runs' share is left of the hour, a check that would
/// come back within minutes (a CI poll every two) waits ten, so a run
/// waiting on CI doesn't spend the budget polling. CI's own events still
/// wake the run at once; an immediate resume (0) is never delayed.
pub(crate) fn poll_delay(
    asked: i32,
    budget: Option<common::github_budget::Budget>,
    now: u64,
) -> i32 {
    /// The poll interval while the budget is low.
    const LOW_BUDGET_POLL_SECS: i32 = 600;
    let low = budget.is_some_and(|b| !b.is_past(now) && b.background_left() == 0);
    if low && asked >= 60 {
        asked.max(LOW_BUDGET_POLL_SECS)
    } else {
        asked
    }
}

/// Asks the run's pull request before anything is fixed on it. `Err` when no
/// round may start and the next look, if one is due, is on its way
/// (`pull_ended::settle`); else what it said.
async fn pull_is_over(
    state: &WorkerState,
    msg: &ResumeMessage,
    run_record: &RunRecord,
) -> Result<super::pull_ended::Pull, ()> {
    use super::pull_ended::{settle, Pull, CLOSED_LOOK_SECS, RETRY_SECS};
    match settle(state, msg, run_record).await {
        Pull::Ended => Err(()),
        Pull::Closed => {
            info!(run_id = %msg.run_id, "The run's pull request is closed: no fix round starts while it is");
            send_delayed_resume(state, msg, CLOSED_LOOK_SECS).await;
            Err(())
        }
        Pull::Later => {
            send_delayed_resume(state, msg, RETRY_SECS).await;
            Err(())
        }
        said => Ok(said),
    }
}

/// Send a delayed resume message to the CI fix queue.
/// `delay_seconds` can be 0 (immediate) or up to 900 (15 min, SQS max).
async fn send_delayed_resume(state: &WorkerState, msg: &ResumeMessage, delay_seconds: i32) {
    let delay_seconds = poll_delay(
        delay_seconds,
        crate::clients::github::budget_of(msg.installation_id),
        chrono::Utc::now().timestamp().max(0) as u64,
    );
    if state.config.ci_fix_queue_url.is_empty() {
        warn!("CI_FIX_QUEUE_URL not configured — cannot send delayed resume");
        return;
    }
    // One wait chain per run: a delayed check while another is due adds
    // nothing but a second chain (`common::ci_watch::may_arm`). An
    // immediate re-drive (a short delay) always goes.
    if delay_seconds >= 60 && !arm_delayed_check(state, msg, delay_seconds).await {
        info!(run_id = %msg.run_id, "A delayed CI check is already due — not arming another");
        return;
    }
    if !may_poll_again(state, msg).await {
        warn!(run_id = %msg.run_id, "CI wait loop reached its cap — handing off instead of checking again");
        hand_off_after_ci_wait(state, msg).await;
        return;
    }
    // Final backstop: never re-arm the resume loop for a run that ended
    // meanwhile (cancelled, closed, or its pull request merged).
    let cancelled = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .consistent_read(true)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .projection_expression("#s")
        .expression_attribute_names("#s", "status")
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|i| i.get("status").and_then(|v| v.as_s().ok()).cloned())
        .map(|st| common::run_status::ended_elsewhere(&st))
        .unwrap_or(false);
    if cancelled {
        info!(
            run_id = msg.run_id,
            "Run cancelled, closed or merged — not scheduling delayed resume"
        );
        return;
    }
    let body = serde_json::json!({
        "type": "resume",
        "team_id": msg.team_id,
        "run_id": msg.run_id,
        "installation_id": msg.installation_id,
    });
    match state
        .sqs
        .send_message()
        .queue_url(&state.config.ci_fix_queue_url)
        .message_body(body.to_string())
        .delay_seconds(delay_seconds)
        .send()
        .await
    {
        Ok(_) => info!(
            run_id = msg.run_id,
            delay_seconds, "Delayed resume scheduled"
        ),
        Err(e) => error!(run_id = msg.run_id, error = %e, "Failed to send delayed resume"),
    }
}

/// Mark a run as completed (success) without needing full token usage context.
async fn set_run_complete(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    created_at: Option<chrono::DateTime<chrono::Utc>>,
) {
    if super::pr_care::let_go(state, run_id, super::pr_care::End::Done).await {
        return;
    }
    let now = chrono::Utc::now();
    let duration = created_at
        .map(|t| now.signed_duration_since(t).num_seconds().max(0) as u64)
        .unwrap_or(0);
    // A requirement the ticket needs that no connection let CoderHelm do
    // leaves the run open: it ends as needing that outside change, never as
    // completed, and the note says what is not done and the access to grant.
    let undone = super::outside_exec::left_undone(state, team_id, run_id).await;
    // Steps CoderHelm can still do: it goes back to them (another way when
    // a tool is down) instead of ending, a bounded number of times.
    if !undone.left.doable.is_empty()
        && undone.retries < super::outside_exec::MAX_OWN_RETRIES
        && undone.installation_id > 0
        && super::outside_exec::retry_own(state, team_id, run_id).await
    {
        super::add_progress_note(
            state,
            team_id,
            run_id,
            &format!(
                "Continuing: {} outside step(s) CoderHelm can still do ({}); trying them again",
                undone.left.doable.len(),
                undone.left.doable.join("; ")
            ),
        )
        .await;
        let msg = ResumeMessage {
            team_id: team_id.to_string(),
            run_id: run_id.to_string(),
            installation_id: undone.installation_id,
            model_retries: 0,
            github_wait: Default::default(),
        };
        Box::pin(send_delayed_resume(state, &msg, 120)).await;
        return;
    }
    let status = end_status(&undone.left);
    if !undone.left.human.is_empty() {
        // Delivered: the pull request is open with the work; what only a
        // person can do is listed once, under "Needed from you", there and
        // on the ticket. The run does not wait on it.
        super::add_progress_note(
            state,
            team_id,
            run_id,
            &format!(
                "Delivered: the pull request is open. Needed from a person ({}), listed once under \"Needed from you\": {}",
                undone.left.human.len(),
                undone.left.human.join("; ")
            ),
        )
        .await;
    }
    if !undone.left.doable.is_empty() {
        super::add_progress_note(
            state,
            team_id,
            run_id,
            &format!(
                "CoderHelm's own outside steps are not finished ({}): its own problem, on this page; nothing is asked of a person",
                undone.left.doable.join("; ")
            ),
        )
        .await;
    }
    // Delivered on the pull request the record names, through the one gate
    // (`common::run_ending`).
    let (pr_number, pr_url) = record_pr(state, team_id, run_id).await;
    let ending = common::run_ending::gate(
        run_id,
        &common::run_ending::delivered(status, pr_number, &pr_url),
    );
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :s, updated_at = :t, current_pass = :cp, status_run_id = :sri, duration_s = :d \
             REMOVE error_message, #err",
        )
        .condition_expression(common::run_status::not_ended("#s"))
        .ended_values()
        .expression_attribute_names("#err", "error")
        .expression_attribute_names("#s", "status")
        // "completed" — the single terminal-success status. This path used
        // to write "success", which every status filter in the gateway and
        // dashboard missed (dedup, comment routing, retry eligibility).
        .run_status(":s", &ending)
        .expression_attribute_values(":t", attr_s(&now.to_rfc3339()))
        .expression_attribute_values(":cp", attr_s("done"))
        .expression_attribute_values(":d", attr_n(duration))
        .send()
        .await;
    if res
        .as_ref()
        .is_err_and(common::run_fail::is_condition_failed)
    {
        let (now, owed) = ending_record(state, team_id, run_id).await;
        if end_refused(&now, owed) == EndRefused::EndedByPerson {
            info!(run_id, status = %now, "The run ended meanwhile: its ending is left as it is");
            return;
        }
    }
    super::webhooks::emit_run(state, team_id, run_id, status).await;
    info!(
        run_id,
        duration, status, "Run marked complete (no CI / CI passed)"
    );
    // This ending skips the review step every other ending goes through:
    // a run that pushed a fix and then found CI green (or no CI) finished
    // with its reviewer's verdict still on the commit before the fix. The
    // pull request is looked at now: a verdict missing on the head asks for
    // the review, and changes requested on it get their fix round.
    if status == common::run_status::COMPLETED {
        super::pr_watch::after_completion(state, team_id, run_id).await;
    }
}

/// The write for a run delivered on the pull request its record names,
/// through the one gate (`common::run_ending`).
pub(crate) async fn delivered_now(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> common::run_ending::Write {
    let (number, url) = record_pr(state, team_id, run_id).await;
    common::run_ending::gate(
        run_id,
        &common::run_ending::delivered(common::run_status::COMPLETED, number, &url),
    )
}

/// The pull request a run record names (0 and empty when none).
pub(crate) async fn record_pr(state: &WorkerState, team_id: &str, run_id: &str) -> (u64, String) {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("pr_number, pr_url")
        .consistent_read(true)
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .unwrap_or_default();
    let number = item
        .get("pr_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0);
    let url = item
        .get("pr_url")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    (number, url)
}

/// How a run whose CI passed ends: completed. The work was asked for and
/// its pull request is open, so the run is delivered; what is left for a
/// person (only what the gate let through: `may_wait_on_person` counts
/// them) is attached to it under "Needed from you", never a waiting status
/// that reads as "do this, then I'll do it".
fn end_status(left: &super::outside_work::Left) -> &'static str {
    let waiting = common::person_gate::may_wait_on_person(left.human.len(), left.doable.len());
    if waiting {
        tracing::info!(
            items = left.human.len(),
            "Delivered with items only a person can do, listed on the pull request"
        );
    }
    common::run_status::COMPLETED
}

#[cfg(test)]
mod end_status_tests {
    use super::end_status;

    #[test]
    fn a_requirement_left_for_a_person_never_keeps_the_delivered_run_open() {
        use crate::passes::outside_work::Left;
        assert_eq!(end_status(&Left::default()), "completed");
        let human = Left {
            human: vec!["1. Replace the hero on production".to_string()],
            doable: Vec::new(),
        };
        // The pull request is open with the work: delivered, with the item
        // attached to it.
        assert_eq!(end_status(&human), "completed");
        // Never waits on a person while CoderHelm holds steps it can do.
        let both = Left {
            doable: vec!["Read the preview run".to_string()],
            ..human
        };
        assert_eq!(end_status(&both), "completed");
    }
}

#[cfg(test)]
mod own_round_tests {
    use super::*;

    #[test]
    fn a_round_records_what_it_was_asked_and_the_next_reads_it_back() {
        let feedback = super::super::own_review::fix_feedback(
            &["A (`a.rs:1`)".into(), "B (`b.rs`)".into()],
            "- [ ] a checklist in the review body is not a finding",
            "### Round 1\nAsked to fix:\n- A (`a.rs:1`)\n",
        );
        assert_eq!(
            own_round_items(&feedback),
            vec!["A (`a.rs:1`)".to_string(), "B (`b.rs`)".to_string()]
        );
        let mut record = std::collections::HashMap::new();
        record.insert("own_review_open".to_string(), AttributeValue::N("2".into()));
        record.insert(
            "own_review_rounds".to_string(),
            AttributeValue::N("1".into()),
        );
        record.insert(
            "own_review_notes".to_string(),
            AttributeValue::S("### Round 1".into()),
        );
        assert_eq!(
            own_review_progress(&record),
            OwnReviewProgress {
                open_before: Some(2),
                stalled: 0,
                rounds: 1,
                notes: "### Round 1".into(),
            }
        );
        assert_eq!(
            own_review_progress(&std::collections::HashMap::new()),
            OwnReviewProgress::default()
        );
    }
}

/// Claims a run that waits for CI: `awaiting_ci` to `running`, for one
/// resume only. A run its person gave back has gone on with it, so nothing
/// sends that round again.
pub(crate) async fn claim_waiting(state: &WorkerState, team_id: &str, run_id: &str) -> bool {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :new_s, status_run_id = :sri, current_pass = :cp, updated_at = :t \
             REMOVE #given",
        )
        .condition_expression(format!(
            "#s = :expected AND {}",
            common::local_runs::store::NOT_TAKEN
        ))
        .expression_attribute_values(":taken", attr_s(common::local_runs::store::TAKEN))
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#given", common::local_runs::given::BRANCH)
        .expression_attribute_values(":expected", attr_s("awaiting_ci"))
        .expression_attribute_values(":new_s", attr_s("running"))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::Running, run_id).sri_attr(),
        )
        .expression_attribute_values(":cp", attr_s("test"))
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await
        .is_ok()
}

/// Sends a round's own resume, or one that waited (`local_run::fix_route`),
/// not another check on CI: whether the queue has it.
pub(crate) async fn resume_round(state: &WorkerState, msg: &ResumeMessage, delay: u64) -> bool {
    send_resume_message(state, msg, delay).await
}

#[cfg(test)]
mod at_time_tests {
    use super::super::implement::{checked_alone, ImplementResult};
    use super::super::proof::SandboxRecord;
    use super::super::push_checks::{self, Gate};
    use super::super::round::{time_up, TimeUp};
    use super::*;
    use crate::passes::checks::CheckKind;

    const FILES: [&str; 2] = ["src/cart/total.ts", "src/cart/total.test.ts"];

    fn green() -> SandboxRecord {
        SandboxRecord {
            ran: vec![CheckKind::Typecheck, CheckKind::Tests],
            passed: vec![CheckKind::Typecheck, CheckKind::Tests],
            ..Default::default()
        }
    }

    /// A CI fix round on a check that needs a browser on the preview, at
    /// its last step: every step it may take (twice its usual while they
    /// save work, `run_round::ci_cycle_goes_on`) is taken.
    fn ci_only_round() -> run_round::Round {
        let mut r = run_round::Round::start(
            run_round::Kind::CiFix,
            1,
            "base",
            "Fix the preview check.",
            true,
            chrono::Utc::now(),
        );
        r.ci_only = "the failing check needs a browser on the preview".into();
        r.wip_branch = run_round::wip_branch("feat/cart");
        r.attempt = 2 * run_round::CI_FIX_MAX_STEPS;
        r
    }

    /// The step edited its files, the sandbox ran green on the last edit,
    /// and the coder closed with its own account, inside the wrap-up
    /// window: `implement::run` says timed out with nothing owed.
    fn finished_in_the_window() -> ImplementResult {
        let mut r = checked_alone("Fixed the total.".into(), Vec::new(), green());
        r.files_modified = FILES.iter().map(|f| f.to_string()).collect();
        r.timed_out = true;
        r.ended_by_itself = true;
        r
    }

    fn files() -> Vec<String> {
        FILES.iter().map(|f| f.to_string()).collect()
    }

    /// The exact case: the last step, used; finished, checked work at the
    /// wrap-up window. It goes to the push gate, which pushes it, and the
    /// round never says it changed no code.
    #[test]
    fn a_finished_step_in_the_wrap_up_window_reaches_the_push_gate() {
        let round = ci_only_round();
        let result = finished_in_the_window();
        let ended = ended_at_time(&round, "head-1", &result, files(), true);
        assert!(!ended.may_continue, "the round's last step is used");
        assert_eq!(time_up(&ended), TimeUp::Gate);
        match push_checks::decide(&result.evidence.sandbox, &result.evidence.checks, &files()) {
            Gate::Push(_) => {}
            other => panic!("a green, finished fix is pushed: {other:?}"),
        }
        // The gate keeps its own rules: a red last run is still held.
        let red = SandboxRecord {
            passed: vec![CheckKind::Typecheck],
            ..green()
        };
        assert!(matches!(
            push_checks::decide(&red, &[], &files()),
            Gate::Hold(_)
        ));
    }

    /// Written, never checked on the last edit: a step for the checks and
    /// the push with no model call; once it is used, the fix is kept on its
    /// WIP branch with its reason.
    #[test]
    fn an_unchecked_fix_gets_its_checks_then_is_kept() {
        let round = ci_only_round();
        let mut result = finished_in_the_window();
        result.evidence.sandbox.refused_for_time = true;
        let ended = ended_at_time(&round, "head-1", &result, files(), true);
        assert_eq!(time_up(&ended), TimeUp::Check);
        let spent = ended_at_time(&round, "head-1", &result, files(), false);
        match time_up(&spent) {
            TimeUp::Keep(why) => {
                let said = common::ci_unrelated::rounds_said(1, 0, &why, false);
                assert!(said.contains("isn't pushed"), "{said}");
                assert!(!said.contains("no change"), "{said}");
            }
            other => panic!("{other:?}"),
        }
    }

    /// Cut off mid-work: a fresh step while steps remain; with none left
    /// and nothing written, the words say it ran out of time.
    #[test]
    fn a_cut_step_goes_on_or_says_it_ran_out_of_time() {
        let mut round = ci_only_round();
        round.ci_only.clear();
        round.attempt = 1;
        let mut result = finished_in_the_window();
        result.ended_by_itself = false;
        result.files_modified.clear();
        let ended = ended_at_time(&round, "head-1", &result, Vec::new(), true);
        assert!(ended.may_continue);
        assert_eq!(time_up(&ended), TimeUp::GoOn);
        let last = ended_at_time(&ci_only_round(), "head-1", &result, Vec::new(), true);
        assert_eq!(time_up(&last), TimeUp::Nothing);
        let said = common::ci_unrelated::rounds_said(1, 0, "", true);
        assert!(
            said.contains("ran out of time before it had a fix"),
            "{said}"
        );
        // Closed by itself with no edits: the one ending that found nothing.
        let mut quiet = finished_in_the_window();
        quiet.files_modified.clear();
        let none = ended_at_time(&ci_only_round(), "head-1", &quiet, Vec::new(), true);
        assert_eq!(time_up(&none), TimeUp::Gate);
        assert!(common::ci_unrelated::rounds_said(1, 0, "", false).contains("changed no code"));
    }

    /// The runs that ended on red CI, by kind (invented checks and errors):
    /// what ended them before, and what the loop does with each now.
    #[test]
    fn the_red_ci_endings_go_on_where_coderhelm_can_act() {
        use common::round_step::{self as rs, Seen};
        struct Case {
            checks: &'static [&'static str],
            error: &'static str,
            // Steps that saved new work, then steps that saved nothing.
            saved: u32,
            idle: u32,
            // Before: one step, then a person. Now: does it go on?
            goes_on: bool,
        }
        let cases = [
            // A visual check on the preview, one fix pushed and still red:
            // it went to a person after one push.
            Case {
                checks: &["Visual check"],
                error: "Error: expect(page).toHaveScreenshot('plan.png') failed: 812 pixels are different",
                saved: 1,
                idle: 0,
                goes_on: true,
            },
            // A browser test on the preview whose fix was written in the
            // last step's wrap-up: dropped, and "changed no code".
            Case {
                checks: &["E2E on preview"],
                error: "Error: heading contrast 3.1 is below 4.5 on the preview",
                saved: 1,
                idle: 0,
                goes_on: true,
            },
            // A content service's data on the preview.
            Case {
                checks: &["Preview checks"],
                error: "fetch failed: content entries 404 for plans-page on the preview",
                saved: 1,
                idle: 0,
                goes_on: true,
            },
            // The sandbox's own checks, at a real dead end: two steps in a
            // row saved nothing. It still stops, and says so.
            Case {
                checks: &["the pull request's checks"],
                error: "expected 3 to equal 4",
                saved: 4,
                idle: 2,
                goes_on: false,
            },
        ];
        for c in cases {
            let checks: Vec<String> = c.checks.iter().map(|x| x.to_string()).collect();
            let mut r = run_round::Round::start(
                run_round::Kind::CiFix,
                1,
                "base",
                "Fix CI.",
                true,
                chrono::Utc::now(),
            );
            r.ci_only = rs::sandbox_reach(&checks, c.error).unwrap_or_default();
            r.failing = c.error.to_string();
            r.last_head = "h0".into();
            let mut head = 0;
            for _ in 0..c.saved {
                head += 1;
                let h = format!("h{head}");
                // In the sandbox the failing check only changes on a check
                // it can run.
                let failing = if r.ci_only.is_empty() {
                    Some(format!("{} ({head})", c.error))
                } else {
                    None
                };
                r = r
                    .stepped_on(&Seen {
                        head: &h,
                        failing,
                        written: &[],
                    })
                    .parked(true)
                    .resumed(chrono::Utc::now());
            }
            for _ in 0..c.idle {
                let h = format!("h{head}");
                r = r
                    .stepped_on(&Seen {
                        head: &h,
                        failing: None,
                        written: &[],
                    })
                    .parked(true)
                    .resumed(chrono::Utc::now());
            }
            assert_eq!(r.may_continue(), c.goes_on, "{}", c.error);
            assert_eq!(rs::hand_off_line(&r).is_none(), c.goes_on, "{}", c.error);
        }
    }

    /// A person's Retry of a red CI stop removes the fields this loop
    /// counts by: the last failure's signature and the test ledger. With
    /// the signature kept, the first cycle after Retry was already a
    /// repeat, and one push with the same error ended it as stalled.
    #[test]
    fn after_a_retry_the_same_failure_is_not_yet_a_repeat() {
        let removes = run_round::RETRY_RED_CI_REMOVES;
        assert!(removes.contains(&crate::passes::push_checks::LEDGER_FIELD));
        assert!(removes.contains(&"last_error_sig"));
        assert!(include_str!("resume.rs")
            .contains(".projection_expression(\"last_error_sig, stall_count, last_fix_noop\")"));
        let sig = ci_failure_signature("Error: heading contrast 3.1 is below 4.5");
        // As the record is after Retry: no signature, no count.
        assert_eq!(stall_decision("", 0, &sig, false), (0, false));
        // As it was with only the count reset: a repeat at once, and the
        // next cycle with the same error stopped the loop.
        assert_eq!(stall_decision(&sig, 0, &sig, false), (1, false));
        assert_eq!(stall_decision(&sig, 1, &sig, false), (2, true));
    }

    /// Every ending of the CI fix loop and of the run guard is decided in
    /// `common::endings`: who acts next and what a person reads. A new
    /// variant fails here until it is.
    #[test]
    fn every_ending_is_in_the_one_table() {
        use crate::passes::run_guard::Trip;
        use crate::passes::GaveUp;
        for g in GaveUp::ALL {
            assert!(common::endings::of(g.as_str()).is_some(), "{}", g.as_str());
        }
        for t in Trip::ALL {
            assert!(common::endings::of(t.code()).is_some(), "{}", t.code());
        }
        // `ALL` lists every variant the enums declare.
        let count = |src: &str, head: &str| {
            let body = &src[src.find(head).expect(head)..];
            let body = &body[body.find('{').unwrap() + 1..body.find("\n}").unwrap()];
            body.lines()
                .map(str::trim)
                .filter(|l| {
                    !l.is_empty() && !l.starts_with("//") && l.ends_with(',') && !l.contains(' ')
                })
                .count()
        };
        assert_eq!(
            count(include_str!("mod.rs"), "pub(crate) enum GaveUp"),
            GaveUp::ALL.len()
        );
        assert_eq!(
            count(include_str!("run_guard.rs"), "pub enum Trip"),
            Trip::ALL.len()
        );
    }

    /// Both CI fix steps decide a step at its time before anything ends
    /// the round, and a kept fix is on the record for Retry.
    #[test]
    fn every_ci_fix_step_decides_at_its_time_first() {
        let src = include_str!("resume.rs");
        let first = &src[src.find("let ran = match ran {").expect("the first step")..];
        let first = &first[..first.find("let fault: Option<String>").unwrap()];
        assert!(first.contains("at_time(state"));
        assert!(first.contains("super::round::hold("));
        let later = &src[src.find("async fn run_fix_round(").expect("later steps")..];
        let later = &later[..later.find("\nasync fn ").unwrap_or(later.len())];
        let decided = later.find("at_time(state").expect("later steps decide");
        let ended = later.find("stop_landing").expect("the old ending");
        assert!(decided < ended);
    }
}
